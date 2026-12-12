package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.volatility.realized.PointInTimeVolatility;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Map;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.WindowStore;

/** Existing volatility kernels run outside shard admission on immutable selected candle inputs. */
final class VolatilityCutWork extends ContextualProcessor<String, byte[], String, byte[]> {
    static final String REVISIONS = "live-volatility-revisions-v2";
    static final ZoneId MARKET_ZONE = ZoneId.of("Asia/Kolkata");
    record Policy(UUID instrument, String timeFrame, int bars, double periodsPerYear) {
        Policy {
            if (instrument == null || timeFrame == null
                    || CanonicalObservation.Candle.nominalSeconds(timeFrame) == 0 || bars < 3 || bars > 32
                    || !Double.isFinite(periodsPerYear) || periodsPerYear <= 0) {
                throw new IllegalArgumentException("Invalid live intraday volatility policy");
            }
        }
    }
    record CalendarDay(Instant start, Instant end, Instant recordedAt) {
        boolean contradicts(PointInTimeVolatility.Slot slot) {
            return !slot.start().equals(start) || !slot.end().equals(end);
        }
    }
    record Intent(String epoch, PointInTimeVolatility.Request request, List<CanonicalObservation> candles,
                  Map<Instant, Integer> disputes, List<UUID> calendarEvidence, Instant calendarRecordedAt,
                  Instant calendarKnownBy, Map<LocalDate, CalendarDay> coveredDays, boolean incompleteCalendar) {
        Intent(String epoch, PointInTimeVolatility.Request request, List<CanonicalObservation> candles,
               Map<Instant, Integer> disputes) {
            this(epoch, request, candles, disputes, List.of(), null, null, Map.of(), false);
        }
        Intent {
            candles = List.copyOf(candles);
            disputes = Map.copyOf(disputes);
            calendarEvidence = calendarEvidence == null ? List.of() : List.copyOf(calendarEvidence);
            coveredDays = coveredDays == null ? Map.of() : Map.copyOf(coveredDays);
        }
        String policy() {
            if (request.basis() == PointInTimeVolatility.Basis.SUCCESSIVE_TRADING_SESSIONS) {
                return CutIdentity.hash("verified-daily-v1", request.windowId(), request.periodsPerYear(), request.referenceGeneration());
            }
            return CutIdentity.hash("nominal-intraday-v2", request.windowId(), request.periodsPerYear(),
                request.referenceGeneration(), request.basis(), request.expected()); }
        String key() { return request.instrument() + "/" + request.provider() + "/" + request.marketCut() + "/" + policy(); }
    }
    record Evidence(int sequence, String digest, boolean conflicting) {}
    record Head(Instant knownAt, UUID eventId, UUID revisionId, Map<String, Evidence> evidence, Instant calendarRecordedAt,
                Instant calendarKnownBy, List<UUID> calendarEvidence, List<PointInTimeVolatility.Slot> dailySlots,
                boolean calendarUnavailable) {}
    record Envelope(int schemaVersion, String eventType, String authority, String logicalKey, UUID eventId,
                    UUID revisionId, UUID supersedesEventId, Instant cutoffAt, Instant knowledgeCut,
                    Instant calculatedAt, Instant durablyAvailableAt, boolean eligibleForPointInTime,
                    String referenceSnapshotId, String formulaVersion, String calculationConfigHash,
                    String topologyEpoch, List<ChainCutAnalytics.Input> inputs, PointInTimeVolatility.Result payload,
                    PointInTimeVolatility.Coverage coverage, List<UUID> calendarEvidence) {}

    private final ObjectMapper json;
    private final Clock clock;
    private final MeterRegistry metrics;
    private final PointInTimeVolatility calculation = new PointInTimeVolatility();
    private WindowStore<String, byte[]> revisions;

    VolatilityCutWork(ObjectMapper json, Clock clock, MeterRegistry metrics) {
        this.json = json;
        this.clock = clock;
        this.metrics = metrics;
    }

    @Override
    public void init(ProcessorContext<String, byte[]> context) {
        super.init(context);
        revisions = context.getStateStore(REVISIONS);
    }

    @Override
    public void process(Record<String, byte[]> record) {
        metrics.timer("qfae.shadow.volatility.work").record(() -> apply(record));
    }

    private void apply(Record<String, byte[]> record) {
        Intent work;
        try {
            work = record.value() == null || record.value().length > 192 * 1024 ? null
                    : json.readValue(record.value(), Intent.class);
        } catch (IOException | IllegalArgumentException invalid) {
            work = null;
        }
        var proof = work == null || work.request() == null ? null : evidence(work);
        if (proof == null || !work.key().equals(record.key())) {
            var source = context().recordMetadata().orElseThrow();
            var position = new ShadowTopology.Coordinate(source.topic(), source.partition(), source.offset());
            String id = CutIdentity.id("rejected-volatility-work", position).toString();
            context().forward(new Record<>(id, encode(new ShadowTopology.CutLifecycle(id, "volatility", "REJECTED",
                    "INVALID_WORK", position)), record.timestamp()), "volatility-lifecycle-v1");
            return;
        }
        var request = work.request();
        long window = request.marketCut().toEpochMilli();
        var existing = revisions.fetch(record.key(), window);
        var past = existing == null ? null : read(existing);
        if (work.incompleteCalendar() && (past == null || !contradicts(work, past))) return;
        if (past != null && !advances(past, work, proof)) return;
        boolean disputed = proof.values().stream().anyMatch(Evidence::conflicting);
        var result = disputed ? PointInTimeVolatility.conflicting(request) : calculation.calculate(request, work.candles());
        var inputs = work.candles().stream().map(ChainCutAnalytics.Input::of).toList();
        String config = work.policy();
        UUID revision = work.calendarEvidence().isEmpty() ? CutIdentity.id("realized-revision-v2", config, result, proof)
                : CutIdentity.id("realized-daily-revision-v1", config, result, proof, work.calendarEvidence());
        if (past != null && past.revisionId().equals(revision)) return;
        UUID event = CutIdentity.id("realized-shadow-v1", work.epoch(), revision);
        var envelope = new Envelope(2, "REALIZED_VOLATILITY", "SHADOW", record.key(), event, revision,
                past == null ? null : past.eventId(), request.marketCut(), request.knowledgeCut(), clock.instant(),
                null, false, request.referenceGeneration(), result.formulaVersion(), config, work.epoch(), inputs,
                result, result.coverage(), work.calendarEvidence().isEmpty() ? null : work.calendarEvidence());
        context().forward(new Record<>(record.key(), encode(envelope), record.timestamp()), "volatility-shadow-v2");
        var dailySlots = work.incompleteCalendar() ? past.dailySlots()
                : work.calendarRecordedAt() == null ? null : request.expected();
        revisions.put(record.key(), encode(new Head(request.knowledgeCut(), event, revision,
                work.incompleteCalendar() ? past.evidence() : proof, work.calendarRecordedAt(),
                work.calendarKnownBy(), work.calendarEvidence(), dailySlots, work.incompleteCalendar())), window);
    }

    private boolean contradicts(Intent work, Head past) {
        var marketCut = work.request().marketCut();
        var anchor = work.coveredDays().get(marketCut.minusNanos(1).atZone(MARKET_ZONE).toLocalDate());
        if (anchor != null && !marketCut.equals(anchor.end())) return true;
        if (past.dailySlots() != null) {
            return past.dailySlots().stream().anyMatch(slot -> {
                var day = work.coveredDays().get(slot.start().atZone(MARKET_ZONE).toLocalDate());
                return day != null && day.contradicts(slot);
            });
        }
        // Pre-G3 heads retained admitted starts but no calendar slot ends. A newer observed
        // calendar row replacing that date cannot certify the old interval.
        return past.evidence().keySet().stream().map(Instant::parse).anyMatch(start -> {
            var day = work.coveredDays().get(start.atZone(MARKET_ZONE).toLocalDate());
            return day != null && (!start.equals(day.start())
                    || past.calendarRecordedAt() != null && day.recordedAt().isAfter(past.calendarRecordedAt()));
        });
    }

    private boolean advances(Head past, Intent work, Map<String, Evidence> proof) {
        if (past.knownAt().isAfter(work.request().knowledgeCut())) return false;
        if (past.calendarKnownBy() != null) {
            if (work.calendarKnownBy() == null || work.calendarKnownBy().isBefore(past.calendarKnownBy())) return false;
            if (!work.calendarEvidence().equals(past.calendarEvidence())) {
                return work.calendarKnownBy().isAfter(past.calendarKnownBy());
            }
            if (work.incompleteCalendar() || past.calendarUnavailable()) return false;
        }
        if (past.calendarRecordedAt() != null) {
            if (work.calendarRecordedAt() == null || work.calendarRecordedAt().isBefore(past.calendarRecordedAt())) return false;
            if (work.calendarRecordedAt().isAfter(past.calendarRecordedAt())) return true;
        }
        return advances(past.evidence(), proof);
    }

    static boolean advances(Map<String, Evidence> previous, Map<String, Evidence> next) {
        if (previous.equals(next)) return false;
        for (var entry : previous.entrySet()) {
            var before = entry.getValue();
            var after = next.get(entry.getKey());
            if (after == null || after.sequence() < before.sequence()
                    || after.sequence() == before.sequence() && !after.equals(before) && !after.conflicting()) return false;
        }
        return true;
    }

    private static Map<String, Evidence> evidence(Intent work) {
        var request = work.request();
        if (request.basis() == PointInTimeVolatility.Basis.SUCCESSIVE_TRADING_SESSIONS
                && (work.calendarEvidence().size() < request.expected().size() || work.calendarEvidence().size() > 64
                    || work.calendarRecordedAt() == null || work.calendarRecordedAt().isAfter(request.knowledgeCut()))) return null;
        if (work.incompleteCalendar() && (request.basis() != PointInTimeVolatility.Basis.SUCCESSIVE_TRADING_SESSIONS
                || work.calendarKnownBy() == null || work.coveredDays().isEmpty() || !request.expected().isEmpty())) return null;
        if (work.calendarKnownBy() != null && (work.calendarKnownBy().isAfter(request.knowledgeCut())
                || work.calendarRecordedAt() == null || work.calendarRecordedAt().isAfter(work.calendarKnownBy())
                || work.coveredDays().size() != work.calendarEvidence().size()
                || work.coveredDays().values().stream().anyMatch(day -> day.recordedAt() == null
                        || day.recordedAt().isAfter(work.calendarKnownBy())))) return null;
        if (request.expected().size() > 32 || work.candles().size() + work.disputes().size() > 32) return null;
        var slots = new java.util.HashMap<Instant, Instant>();
        for (var slot : request.expected()) slots.put(slot.start(), slot.end());
        var proof = new java.util.TreeMap<String, Evidence>();
        for (var dispute : work.disputes().entrySet()) {
            if (!slots.containsKey(dispute.getKey()) || dispute.getValue() < -1) return null;
            proof.put(dispute.getKey().toString(), new Evidence(dispute.getValue(), null, true));
        }
        for (var o : work.candles()) {
            var correction = o.body() instanceof CanonicalObservation.Correction c ? c : null;
            var candle = correction == null && o.body() instanceof CanonicalObservation.Candle c ? c
                    : correction == null ? null : correction.correctedCandle();
            if (candle == null || !request.instrument().equals(o.instrument().canonicalId())
                    || !request.provider().equals(o.instrument().provider()) || !o.quality().eligible()
                    || !request.referenceGeneration().equals(o.quality().referenceGeneration())
                    || o.clocks().knownAt().isAfter(request.knowledgeCut())
                    || !request.timeFrame().equals(candle.timeFrame()) || !candle.bucketEndTime().equals(slots.get(candle.bucketStartTime()))
                    || correction != null && (correction.correctionSequence() < 1 || correction.appliedAt().isAfter(request.knowledgeCut()))) return null;
            if (proof.putIfAbsent(candle.bucketStartTime().toString(), new Evidence(
                    correction == null ? 0 : correction.correctionSequence(), CutIdentity.hash(o.instrument(), o.body()), false)) != null) return null;
        }
        return proof;
    }

    static boolean sameCandle(CanonicalObservation.Candle a, CanonicalObservation.Candle b) {
        return a.bucketStartTime().equals(b.bucketStartTime()) && a.bucketEndTime().equals(b.bucketEndTime())
                && a.timeFrame().equals(b.timeFrame()) && a.open().compareTo(b.open()) == 0 && a.high().compareTo(b.high()) == 0
                && a.low().compareTo(b.low()) == 0 && a.close().compareTo(b.close()) == 0 && a.volume() == b.volume()
                && java.util.Objects.equals(a.openInterest(), b.openInterest()) && a.tickCount() == b.tickCount()
                && a.isClosed() == b.isClosed() && a.isSynthetic() == b.isSynthetic();
    }

    private Head read(byte[] data) {
        try {
            return json.readValue(data, Head.class);
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot restore volatility revision", failure);
        }
    }

    private byte[] encode(Object value) {
        try {
            return json.writeValueAsBytes(value);
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot serialize volatility work", failure);
        }
    }

    static Duration revisionRetention() { return Duration.ofDays(7); }
}
