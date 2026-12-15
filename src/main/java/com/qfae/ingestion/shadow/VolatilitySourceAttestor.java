package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.volatility.realized.PointInTimeVolatility;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;

/** Reads the raw candle prefix independently of the Streams journal and its selected window. */
final class VolatilitySourceAttestor {
    private static final int MAX_SOURCE_OFFSETS = 32_768;
    private static final int MAX_REVISIONS_PER_BUCKET = 64;
    private static final Duration BROKER_CALL = Duration.ofSeconds(2);
    static final String CORRECTIONS = "marketdata.candles.corrected";
    private static final Map<String, String> BASE = Map.of(
            "ONE_MINUTE", "marketdata.candles.1m",
            "FIVE_MINUTE", "marketdata.candles.5m",
            "FIFTEEN_MINUTE", "marketdata.candles.15m");

    record Fence(String topic, int partition, String topicId, long retainedStart, long stableEndExclusive) {
        TopicPartition coordinate() { return new TopicPartition(topic, partition); }
    }
    record Prefix(Instant sampledAt, Instant certifiedAt, List<Fence> fences, String revisionChainDigest) {
        Prefix { fences = List.copyOf(fences); }
    }
    record Sample(Instant sampledAt, List<Fence> fences) {}
    record CertifiedWork(VolatilityCutWork.Intent work, Prefix sourcePrefix) {}
    private record Bucket(UUID instrument, String frame, Instant start) {}
    private record Revision(CanonicalObservation observation, int sequence, CanonicalObservation.Candle candle) {}
    private record RevisionIdentity(UUID eventId, String digest) {}

    static final class Unavailable extends IllegalStateException {
        Unavailable(String message) { super(message); }
    }

    private final ObjectMapper json;
    private final ReferenceSnapshot references;
    private final MbdcObservationDecoder decoder;
    private final Clock clock;
    private final MeterRegistry metrics;
    private final BrokerCutAttestor broker;
    private final Admin admin;
    private final KafkaConsumer<String, byte[]> reader;
    private final Map<String, String> topicIds;
    private final List<String> topics;
    private final Set<VolatilityCutWork.Policy> policies;
    private final Map<String, UUID> instrumentKeys;
    private final Map<Long, Set<UUID>> instrumentsByToken = new HashMap<>();
    private final Map<Bucket, List<Revision>> records = new HashMap<>();
    private final Set<Bucket> invalidBuckets = new HashSet<>();
    private final Set<UUID> unscopedInvalid = new HashSet<>();
    private final Map<TopicPartition, Long> indexedNext = new HashMap<>();
    private final Map<UUID, Bucket> eventBuckets = new HashMap<>();
    private final Map<UUID, RevisionIdentity> indexedEvents = new HashMap<>();
    private final AtomicLong indexedOffsets = new AtomicLong();

    VolatilitySourceAttestor(ObjectMapper json, ReferenceSnapshot.Manifest manifest, List<VolatilityCutWork.Policy> policies,
                             List<String> sources, Map<String, String> topicIds, Clock clock, MeterRegistry metrics,
                             Admin admin, KafkaConsumer<String, byte[]> reader) {
        this.json = json;
        this.references = new ReferenceSnapshot(manifest);
        this.decoder = new MbdcObservationDecoder(json, references);
        this.policies = policies.stream().filter(p -> BASE.containsKey(p.timeFrame()))
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        this.topics = requiredTopics(policies, sources);
        this.topicIds = Map.copyOf(topicIds);
        this.clock = clock;
        this.metrics = metrics;
        this.admin = admin;
        this.reader = reader;
        this.broker = new BrokerCutAttestor("", topicIds, clock);
        instrumentKeys = this.policies.stream().map(VolatilityCutWork.Policy::instrument).distinct()
                .collect(java.util.stream.Collectors.toUnmodifiableMap(UUID::toString, id -> id));
        for (var entry : manifest.entries()) {
            var binding = entry.binding();
            if (instrumentKeys.containsValue(binding.canonicalId())) {
                instrumentsByToken.computeIfAbsent(binding.providerToken(), ignored -> new HashSet<>()).add(binding.canonicalId());
            }
        }
        metrics.gauge("qfae.shadow.volatility.prefix.indexed.offsets", indexedOffsets);
    }

    static List<String> requiredTopics(List<VolatilityCutWork.Policy> policies, List<String> sources) {
        var required = new java.util.TreeSet<String>();
        policies.stream().map(policy -> BASE.get(policy.timeFrame())).filter(Objects::nonNull).forEach(required::add);
        if (required.isEmpty()) throw new IllegalArgumentException("Volatility certification requires an intraday candle policy");
        required.add(CORRECTIONS);
        if (!sources.containsAll(required)) throw new IllegalArgumentException("Volatility certification requires all configured candle sources");
        return List.copyOf(required);
    }

    Sample sample(Instant deadline) throws Exception {
        var budget = broker.new Budget(deadline);
        brokerCall("topic_metadata");
        var partitions = broker.partitions(admin, topics, budget);
        if (partitions.size() > BrokerCutAttestor.MAX_PROOF_PARTITIONS
                || !partitions.containsAll(indexedNext.keySet())
                || !partitions.stream().map(TopicPartition::topic).collect(java.util.stream.Collectors.toSet())
                        .equals(Set.copyOf(topics))) throw new Unavailable("PARTITION_COVERAGE");
        brokerCall("topic_configuration");
        var configs = budget.await(admin.describeConfigs(topics.stream()
                .map(topic -> new ConfigResource(ConfigResource.Type.TOPIC, topic)).toList()).all());
        if (configs.size() != topics.size() || configs.values().stream().anyMatch(config ->
                config.get("cleanup.policy") == null || !"delete".equals(config.get("cleanup.policy").value()))) {
            throw new Unavailable("SOURCE_CAN_COMPACT");
        }
        brokerCall("retained_starts");
        var starts = reader.beginningOffsets(partitions, budget.limit(BROKER_CALL));
        var latest = new HashMap<TopicPartition, OffsetSpec>();
        partitions.forEach(partition -> latest.put(partition, OffsetSpec.latest()));
        brokerCall("stable_ends");
        var stable = budget.await(admin.listOffsets(latest, new ListOffsetsOptions(IsolationLevel.READ_COMMITTED)).all());
        brokerCall("high_water");
        var highWater = budget.await(admin.listOffsets(latest, new ListOffsetsOptions(IsolationLevel.READ_UNCOMMITTED)).all());
        Instant sampledAt = clock.instant();
        if (!starts.keySet().equals(latest.keySet()) || !stable.keySet().equals(latest.keySet())
                || !highWater.keySet().equals(latest.keySet())) throw new Unavailable("PARTITION_COVERAGE");
        var fences = new ArrayList<Fence>();
        long total = 0;
        for (var partition : partitions) {
            long end = stable.get(partition).offset();
            if (starts.get(partition) != 0 || end < indexedNext.getOrDefault(partition, 0L)) {
                throw new Unavailable("SOURCE_RETENTION_GAP");
            }
            if (end != highWater.get(partition).offset()) throw new Unavailable("UNSTABLE_SOURCE_PREFIX");
            if (end > MAX_SOURCE_OFFSETS - total) throw new Unavailable("SOURCE_OFFSET_BUDGET");
            total += end;
            fences.add(new Fence(partition.topic(), partition.partition(), topicIds.get(partition.topic()), starts.get(partition), end));
        }
        index(fences, sampledAt, budget);
        brokerCall("retained_starts");
        var after = reader.beginningOffsets(partitions, budget.limit(BROKER_CALL));
        brokerCall("topic_metadata");
        if (!starts.equals(after) || !partitions.equals(broker.partitions(admin, topics, budget))) {
            throw new Unavailable("SOURCE_CHANGED_DURING_SCAN");
        }
        indexedOffsets.set(total);
        return new Sample(sampledAt, List.copyOf(fences));
    }

    private void brokerCall(String operation) {
        metrics.counter("qfae.shadow.volatility.prefix.broker", "operation", operation).increment();
    }

    private void index(List<Fence> fences, Instant sampledAt, BrokerCutAttestor.Budget budget) throws IOException {
        var pending = new ArrayList<>(fences.stream().filter(fence -> fence.stableEndExclusive()
                > indexedNext.getOrDefault(fence.coordinate(), 0L)).toList());
        if (pending.isEmpty()) return;
        var assigned = pending.stream().map(Fence::coordinate).toList();
        reader.assign(assigned);
        reader.resume(assigned);
        for (var partition : assigned) reader.seek(partition, indexedNext.getOrDefault(partition, 0L));
        while (!pending.isEmpty()) {
            brokerCall("poll");
            var batch = reader.poll(budget.limit(Duration.ofMillis(100)));
            for (var iterator = pending.iterator(); iterator.hasNext();) {
                var fence = iterator.next();
                var partition = fence.coordinate();
                for (var raw : batch.records(partition)) {
                    if (raw.offset() >= fence.stableEndExclusive()) break;
                    index(raw, sampledAt);
                    indexedNext.put(partition, raw.offset() + 1);
                    metrics.counter("qfae.shadow.volatility.prefix.source.records").increment();
                }
                long next = Math.min(fence.stableEndExclusive(), reader.position(partition, budget.limit(BROKER_CALL)));
                indexedNext.put(partition, next);
                if (next == fence.stableEndExclusive()) {
                    reader.pause(List.of(partition));
                    iterator.remove();
                }
            }
        }
    }

    private void index(ConsumerRecord<String, byte[]> raw, Instant sampledAt) throws IOException {
        if (raw.value() == null || raw.value().length > 65_536) throw new Unavailable("INVALID_SOURCE_ENVELOPE");
        var root = json.readTree(raw.value());
        if (root == null || !root.path("metadata").isObject() || !root.path("payload").isObject()) {
            throw new Unavailable("INVALID_SOURCE_ENVELOPE");
        }
        var metadata = root.path("metadata");
        var payload = root.path("payload");
        var candle = raw.topic().equals(CORRECTIONS) ? payload.path("correctedCandle") : payload;
        var possible = new HashSet<UUID>();
        addInstrument(possible, raw.key());
        addInstrument(possible, metadata.path("canonicalInstrumentId").asText());
        long token = metadata.path("instrumentToken").asLong();
        possible.addAll(instrumentsByToken.getOrDefault(token, Set.of()));
        possible.addAll(instrumentsByToken.getOrDefault(candle.path("instrumentToken").asLong(), Set.of()));
        if (raw.key() != null && raw.key().startsWith("kite:")) {
            try {
                possible.addAll(instrumentsByToken.getOrDefault(Long.parseLong(raw.key().substring(5)), Set.of()));
            } catch (NumberFormatException invalid) {
                throw new Unavailable("INVALID_SOURCE_KEY");
            }
        }
        if (possible.isEmpty()) {
            if (token <= 0 || raw.key() == null) throw new Unavailable("UNSCOPED_SOURCE_ENVELOPE");
            return;
        }
        var decoded = decoder.decode(new MbdcObservationDecoder.Input(raw.topic(), raw.partition(), raw.offset(),
                raw.key(), raw.timestamp()), raw.value(), sampledAt).observation();
        if (decoded == null || !decoded.quality().eligible()) {
            String frame = BASE.entrySet().stream().filter(entry -> entry.getValue().equals(raw.topic()))
                    .map(Map.Entry::getKey).findFirst().orElse(candle.path("timeFrame").asText());
            for (var id : possible) {
                markInvalid(id, frame, candle.path("bucketStartTime").asText());
                if (raw.topic().equals(CORRECTIONS)) {
                    markInvalid(id, payload.path("timeFrame").asText(), payload.path("bucketStartTime").asText());
                }
            }
            return;
        }
        var revision = revision(decoded);
        UUID id = decoded.instrument().canonicalId();
        if (!instrumentKeys.containsValue(id)) return;
        var key = new Bucket(id, revision.candle().timeFrame(), revision.candle().bucketStartTime());
        var previousIdentity = indexedEvents.putIfAbsent(decoded.id(), identity(revision));
        var previousBucket = eventBuckets.putIfAbsent(decoded.id(), key);
        if (previousIdentity != null && !previousIdentity.equals(identity(revision))) {
            invalidBuckets.add(previousBucket);
            invalidBuckets.add(key);
        }
        var versions = records.computeIfAbsent(key, ignored -> new ArrayList<>());
        if (versions.size() == MAX_REVISIONS_PER_BUCKET) invalidBuckets.add(key);
        else versions.add(revision);
    }

    private void addInstrument(Set<UUID> ids, String key) {
        if (key == null) return;
        UUID id = instrumentKeys.get(key.toLowerCase(java.util.Locale.ROOT));
        if (id != null) ids.add(id);
    }

    private void markInvalid(UUID instrument, String frame, String bucket) {
        try {
            var start = Instant.parse(bucket);
            if (CanonicalObservation.Candle.nominalSeconds(frame) == 0) unscopedInvalid.add(instrument);
            else invalidBuckets.add(new Bucket(instrument, frame, start));
        } catch (java.time.format.DateTimeParseException invalidTime) {
            unscopedInvalid.add(instrument);
        }
    }

    boolean canCertify(VolatilityCutWork.Intent work) {
        var request = work.request();
        return request != null && request.basis() == PointInTimeVolatility.Basis.ADJACENT_INTRADAY
                && BASE.containsKey(request.timeFrame())
                && request.expected().size() >= 3 && request.expected().size() <= 32
                && work.disputes().isEmpty() && work.candles().size() == request.expected().size()
                && !work.incompleteCalendar();
    }

    Prefix attest(VolatilityCutWork.Intent work, Sample sample) {
        if (!canCertify(work)) throw new Unavailable("WINDOW_INCOMPLETE");
        var request = work.request();
        var policy = new VolatilityCutWork.Policy(request.instrument(), request.timeFrame(),
                request.expected().size(), request.periodsPerYear());
        if (!policies.contains(policy) || !references.generation().equals(request.referenceGeneration())
                || !request.windowId().equals(policy.timeFrame() + "/" + policy.bars())
                || request.knowledgeCut().isAfter(sample.sampledAt())
                || request.marketCut().isAfter(request.knowledgeCut())
                || unscopedInvalid.contains(request.instrument())) throw new Unavailable("UNVERIFIED_WINDOW_SCOPE");
        var selected = new HashMap<Instant, CanonicalObservation>();
        for (var observation : work.candles()) {
            if (selected.put(revision(observation).candle().bucketStartTime(), observation) != null) {
                throw new Unavailable("DUPLICATE_WINDOW_SLOT");
            }
        }
        var chains = new ArrayList<List<RevisionIdentity>>();
        long seconds = CanonicalObservation.Candle.nominalSeconds(policy.timeFrame());
        Instant start = request.marketCut().minusSeconds(seconds * policy.bars());
        for (var slot : request.expected()) {
            Instant end = start.plusSeconds(seconds);
            var candidate = selected.get(start);
            if (!slot.start().equals(start) || !slot.end().equals(end) || candidate == null
                    || !candidate.instrument().canonicalId().equals(policy.instrument())
                    || !candidate.instrument().provider().equals(request.provider())
                    || candidate.clocks().knownAt().isAfter(request.knowledgeCut())
                    || candidate.clocks().upstreamPublishedAt().isAfter(request.knowledgeCut())
                    || !references.sameSession(candidate.instrument(), start,
                            request.marketCut().minusNanos(1), request.knowledgeCut())) {
                throw new Unavailable("UNVERIFIED_WINDOW_SLOT");
            }
            var bucket = new Bucket(request.instrument(), policy.timeFrame(), start);
            chains.add(chain(bucket, candidate, end, sample));
            start = end;
        }
        return new Prefix(sample.sampledAt(), clock.instant(), sample.fences(), CutIdentity.hash(work.key(), chains));
    }

    private List<RevisionIdentity> chain(Bucket bucket, CanonicalObservation candidate, Instant end, Sample sample) {
        if (invalidBuckets.contains(bucket)) throw new Unavailable("INVALID_SOURCE_REVISION");
        var revisions = new TreeMap<Integer, Revision>();
        boolean exactSource = false;
        for (var revision : records.getOrDefault(bucket, List.of())) {
            var observation = revision.observation();
            var source = observation.source();
            var fence = sample.fences().stream().filter(f -> f.topic().equals(source.topic())
                    && f.partition() == source.partition()).findFirst().orElseThrow(() -> new Unavailable("PARTITION_COVERAGE"));
            if (source.offset() >= fence.stableEndExclusive()) continue;
            if (!revision.candle().bucketEndTime().equals(end)
                    || !observation.instrument().equals(candidate.instrument())) throw new Unavailable("SOURCE_SCOPE_MISMATCH");
            var previous = revisions.putIfAbsent(revision.sequence(), revision);
            if (previous != null && !identity(previous).equals(identity(revision))) {
                throw new Unavailable("CONFLICTING_SOURCE_REVISIONS");
            }
            exactSource |= source.equals(candidate.source()) && identity(revision).equals(identity(revision(candidate)));
        }
        if (!exactSource || revisions.isEmpty() || revisions.lastKey() != revision(candidate).sequence()) {
            throw new Unavailable("SOURCE_HEAD_MISMATCH");
        }
        int expected = 0;
        Revision previous = null;
        var evidence = new ArrayList<RevisionIdentity>();
        for (var revision : revisions.values()) {
            if (revision.sequence() != expected++ || !follows(previous, revision)
                    || revision.observation().clocks().upstreamPublishedAt().isAfter(sample.sampledAt())) {
                throw new Unavailable("INCOMPLETE_REVISION_CHAIN");
            }
            evidence.add(identity(revision));
            previous = revision;
        }
        return List.copyOf(evidence);
    }

    private static boolean follows(Revision previous, Revision revision) {
        var body = revision.observation().body();
        if (previous == null) return body instanceof CanonicalObservation.Candle;
        if (!(body instanceof CanonicalObservation.Correction correction)) return false;
        Instant earlierKnowledge = previous.observation().body() instanceof CanonicalObservation.Correction prior
                ? prior.appliedAt() : previous.candle().generatedAt();
        return !correction.appliedAt().isBefore(earlierKnowledge)
                && !revision.candle().generatedAt().isBefore(previous.candle().generatedAt())
                && VolatilityCutWork.sameCandle(previous.candle(), correction.originalCandle());
    }

    private static Revision revision(CanonicalObservation observation) {
        if (observation.body() instanceof CanonicalObservation.Correction correction) {
            return new Revision(observation, correction.correctionSequence(), correction.correctedCandle());
        }
        if (observation.body() instanceof CanonicalObservation.Candle candle) return new Revision(observation, 0, candle);
        throw new Unavailable("NON_CANDLE_SOURCE");
    }

    private static RevisionIdentity identity(Revision revision) {
        return new RevisionIdentity(revision.observation().source().eventId(),
                CutIdentity.hash(revision.observation().instrument(), revision.observation().body()));
    }
}
