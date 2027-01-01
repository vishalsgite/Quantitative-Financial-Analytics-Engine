package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.data.Offset.offset;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CandleEvidenceTopologyTest {
    @TempDir Path state;
    private final RoutingPlan plan = routing(1);
    private final ShadowTopology.Topics topics = ShadowTopology.Topics.from("qfae-shadow-f1", plan.epoch());
    private final ShadowTopology.CutTopics cuts = ShadowTopology.CutTopics.from("qfae-shadow-f1", plan.epoch());
    private final Serdes.StringSerde keys = new Serdes.StringSerde();
    private final Serdes.ByteArraySerde bytes = new Serdes.ByteArraySerde();

    @Test void correctionRecoveryChecksBothImagesAgainstTheEffectiveTick() throws Exception {
        var decoder = new MbdcObservationDecoder(JSON, references());
        var end = START.plusSeconds(60);
        var id = UUID.randomUUID();
        var prior = bar(START, end, "ONE_MINUTE", 101);
        var next = bar(START, end, "ONE_MINUTE", 102);
        var valid = payload(prior, next, 1, id);
        var request = new CandleEvidenceControl.Request(CALL, "KITE", 201, "ONE_MINUTE", START, end, 0, 1, id, NOW);
        var job = new CandleEvidenceControl.Job("local", 0, "synthetic", request);
        var complete = new CandleEvidenceControl.Result(job, "COMPLETE", recovered(valid), NOW);
        assertThat(decoder.recover(complete)).hasSize(2).allMatch(o -> o.quality().eligible());
        for (var image : List.of("originalCandle", "correctedCandle")) {
            var invalid = valid.deepCopy();
            ((ObjectNode) invalid.get(image)).put("high", new BigDecimal("104.01"));
            var conflict = new CandleEvidenceControl.Result(job, "COMPLETE", recovered(invalid), NOW);
            assertThatThrownBy(() -> decoder.recover(conflict)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void outboxPrefixReconcilesBeforeImagesOnTheOwningTask(boolean missingOriginal) throws Exception {
        try (var driver = launch(references(), "ONE_MINUTE", 94500, CANDLES, CORRECTED)) {
            var originals = input(driver, CANDLES);
            var corrections = input(driver, CORRECTED);
            var responses = input(driver, topics.shards());
            var requests = driver.createOutputTopic(cuts.candleEvidence(), keys.deserializer(), bytes.deserializer());
            var realized = driver.createOutputTopic(cuts.volatility(), keys.deserializer(), bytes.deserializer());
            var first = bar(START, START.plusSeconds(60), "ONE_MINUTE", 101);
            var middle = bar(START.plusSeconds(60), START.plusSeconds(120), "ONE_MINUTE", 101);
            var last = bar(START.plusSeconds(120), NOW, "ONE_MINUTE", 101);
            originals.pipeInput(CALL.toString(), envelope("CANDLE_ONE_MINUTE", first, first, 0, null), NOW);
            if (!missingOriginal) originals.pipeInput(CALL.toString(), envelope("CANDLE_ONE_MINUTE", middle, middle, 0, null), NOW);
            originals.pipeInput(CALL.toString(), envelope("CANDLE_ONE_MINUTE", last, last, 0, null), NOW);
            realized.readValuesToList();

            var one = middle.deepCopy().put("close", 102).put("tickCount", 121);
            var two = middle.deepCopy().put("close", 103).put("tickCount", 122);
            var three = middle.deepCopy().put("close", 104).put("tickCount", 123);
            var firstCorrection = payload(middle, one, 1, UUID.randomUUID());
            var secondCorrection = payload(one, two, 2, UUID.randomUUID());
            var anchor = payload(two, three, 3, UUID.randomUUID());
            var source = (ObjectNode) JSON.readTree(envelope("CANDLE_CORRECTED", two, three, 3, UUID.randomUUID()));
            source.set("payload", anchor);
            corrections.pipeInput(CALL.toString(), JSON.writeValueAsBytes(source), NOW);
            var job = JSON.readValue(requests.readValue(), CandleEvidenceControl.Job.class);
            assertThat(job.request().firstSequence()).isEqualTo(missingOriginal ? 0 : 1);
            assertThat(job.request().lastSequence()).isEqualTo(3);
            var withdrawn = JSON.readValue(realized.readValue(), VolatilityCutWork.Envelope.class);
            assertThat(withdrawn.payload().intradayRealizedVariance()).isNull();

            var wrong = firstCorrection.deepCopy().put("recoveryProvider", "DHAN");
            evidence(responses, job, "COMPLETE", recovered(wrong, secondCorrection, anchor));
            assertThat(realized.isEmpty()).isTrue();

            evidence(responses, job, "COMPLETE", recovered(firstCorrection, secondCorrection, anchor));
            var rebuilt = JSON.readValue(realized.readValue(), VolatilityCutWork.Envelope.class);
            assertThat(rebuilt.supersedesEventId()).isEqualTo(withdrawn.eventId());
            assertThat(rebuilt.payload().intradayRealizedVariance())
                    .isCloseTo(2 * Math.pow(Math.log(104d / 101d), 2), offset(1e-14));
            evidence(responses, job, "COMPLETE", recovered(firstCorrection, secondCorrection, anchor));
            assertThat(realized.isEmpty()).isTrue();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"NSE,NFO", "NFO,NFO-OPT"})
    void automaticDailyWindowUsesFridayCloseAcrossVerifiedWeekendAndRevisesIt(String exchange, String segment) throws Exception {
        var dates = List.of(LocalDate.parse("2026-12-03"), LocalDate.parse("2026-12-04"), LocalDate.parse("2026-12-07"));
        var replacementDate = dates.getFirst().minusDays(1);
        var start = replacementDate.atTime(3, 45).toInstant(ZoneOffset.UTC);
        var spot = new ReferenceSnapshot.Entry(new CanonicalObservation.Binding(SPOT, SPOT, "kite", 101, "NSE", "EQ",
                "CONTROLLED", CanonicalObservation.Product.SPOT, null, null, null, null, null, "fixture"),
                start.minusSeconds(60), null, start.minusSeconds(60), null);
        var entries = List.of(spot, new ReferenceSnapshot.Entry(new CanonicalObservation.Binding(CALL, SPOT, "kite", 201,
                exchange, segment, "CONTROLLED", CanonicalObservation.Product.OPTION, EXPIRY, BigDecimal.valueOf(100),
                CanonicalObservation.Side.CE, new BigDecimal("0.05"), 1, "fixture"),
                start.minusSeconds(60), null, start.minusSeconds(60), NOW.plus(Duration.ofDays(19))));
        var sessions = dates.stream().map(date -> {
            var open = date.atTime(3, 45).toInstant(ZoneOffset.UTC);
            long seconds = date.equals(dates.getLast()) ? 3600 : 22500;
            return new ReferenceSnapshot.Session(exchange, segment, open, open.plusSeconds(seconds), start.minusSeconds(60));
        }).toList();
        var replacementSession = new ReferenceSnapshot.Session(exchange, segment, start, start.plusSeconds(22500),
                start.minusSeconds(60));
        var admittedSessions = new ArrayList<>(sessions);
        admittedSessions.addFirst(replacementSession);
        var references = new ReferenceSnapshot(new ReferenceSnapshot.Manifest("daily-fixture", entries, admittedSessions));
        try (var driver = launch(references, "ONE_DAY", 252, "marketdata.candles.htf", CORRECTED)) {
            var originals = input(driver, "marketdata.candles.htf");
            var corrections = input(driver, CORRECTED);
            var responses = input(driver, topics.shards());
            var requests = driver.createOutputTopic(cuts.candleEvidence(), keys.deserializer(), bytes.deserializer());
            var realized = driver.createOutputTopic(cuts.volatility(), keys.deserializer(), bytes.deserializer());
            var replacementCandle = bar(replacementSession.from(), replacementSession.to(), "ONE_DAY", 94).put("low", 93);
            originals.pipeInput(CALL.toString(), envelope("CANDLE_HIGHER_TIMEFRAME", replacementCandle, replacementCandle, 0, null), NOW);
            var candles = new ArrayList<ObjectNode>();
            for (int i = 0; i < dates.size(); i++) {
                var session = sessions.get(i);
                var candle = bar(session.from(), session.to(), "ONE_DAY", 100 + i);
                candles.add(candle);
                originals.pipeInput(CALL.toString(), envelope("CANDLE_HIGHER_TIMEFRAME", candle, candle, 0, null), NOW);
            }
            assertThat(requests.getQueueSize()).isEqualTo(4);
            var job = JSON.readValue(requests.readValuesToList().getLast(), CandleEvidenceControl.Job.class);
            assertThat(job.daily().endDate()).isEqualTo(dates.getLast());
            assertThat(job.daily().segment()).isEqualTo("NSE_FNO");
            evidence(responses, job, "UNAVAILABLE", null);
            assertThat(realized.isEmpty()).isTrue();

            var active = calendar(job, sessions, dates);
            evidence(responses, job, "COMPLETE", active);
            var initial = JSON.readValue(realized.readValue(), VolatilityCutWork.Envelope.class);
            assertThat(initial.payload().status().name()).isEqualTo("COMPLETE");
            assertThat(initial.payload().returns()).isEqualTo(2);
            assertThat(initial.payload().closeToClose().annualVolatility())
                    .isCloseTo(expectedDailyVol(100, 101, 102), offset(1e-14));
            assertThat(initial.payload().yangZhang()).isNotNull();
            assertThat(initial.calendarEvidence()).hasSize(5);

            var corrected = candles.get(1).deepCopy().put("close", 103).put("tickCount", 121);
            var correction = (ObjectNode) JSON.readTree(envelope("CANDLE_CORRECTED", candles.get(1), corrected, 1, UUID.randomUUID()));
            correction.set("payload", payload(candles.get(1), corrected, 1, UUID.randomUUID()));
            corrections.pipeInput(CALL.toString(), JSON.writeValueAsBytes(correction), NOW);
            var successorJob = JSON.readValue(requests.readValuesToList().getLast(), CandleEvidenceControl.Job.class);
            evidence(responses, successorJob, "COMPLETE", active);
            var successor = JSON.readValue(realized.readValue(), VolatilityCutWork.Envelope.class);
            assertThat(successor.supersedesEventId()).isEqualTo(initial.eventId());
            assertThat(successor.payload().closeToClose().annualVolatility())
                    .isCloseTo(expectedDailyVol(100, 103, 102), offset(1e-14));

            clock.advance(Duration.ofMinutes(5));
            driver.advanceWallClockTime(Duration.ofMinutes(5));
            var recheck = requests.readValuesToList().stream().map(this::readJob)
                    .filter(work -> work.daily().endDate().equals(dates.getLast())).findFirst().orElseThrow();
            assertThat(recheck.daily().knownBy()).isEqualTo(clock.instant());
            assertThat(recheck.daily().marketCut()).isEqualTo(job.daily().marketCut());
            evidence(responses, recheck, "TEMPORARILY_UNAVAILABLE", null);
            assertThat(realized.isEmpty()).isTrue();
            var revisedCalendar = active.deepCopy().put("status", "UNAVAILABLE")
                    .put("knownBy", recheck.daily().knownBy().toString());
            revisedCalendar.putArray("sessions");
            var days = revisedCalendar.withArray("coveredDays");
            ((ObjectNode) days.get(1)).put("type", "CLOSED").putNull("start").putNull("end")
                    .put("recordedAt", clock.instant().minusSeconds(1).toString()).put("evidenceId", UUID.randomUUID().toString());
            evidence(responses, recheck, "UNAVAILABLE", revisedCalendar);
            var withdrawn = JSON.readValue(realized.readValue(), VolatilityCutWork.Envelope.class);
            assertThat(withdrawn.supersedesEventId()).isEqualTo(successor.eventId());
            assertThat(withdrawn.knowledgeCut()).isAfter(successor.knowledgeCut());
            assertThat(withdrawn.cutoffAt()).isEqualTo(successor.cutoffAt());
            assertThat(withdrawn.payload().status().name()).isIn("INSUFFICIENT", "MISSING_COVERAGE");
            assertThat(withdrawn.payload().closeToClose()).isNull();
            evidence(responses, recheck, "UNAVAILABLE", revisedCalendar);
            assertThat(realized.isEmpty()).isTrue();

            clock.advance(Duration.ofMinutes(5));
            driver.advanceWallClockTime(Duration.ofMinutes(5));
            var recovery = requests.readValuesToList().stream().map(this::readJob)
                    .filter(work -> work.daily().endDate().equals(dates.getLast())).findFirst().orElseThrow();
            var complete = calendar(recovery, List.of(replacementSession, sessions.getFirst(), sessions.getLast()),
                    List.of(replacementDate, dates.getFirst(), dates.getLast()));
            var replacementDay = complete.withArray("coveredDays").get(0);
            complete.putArray("coveredDays").add(replacementDay).addAll(days);
            complete.putArray("sessions").add(replacementDay).add(days.get(0)).add(days.get(days.size() - 1));
            evidence(responses, recovery, "COMPLETE", complete);
            var restored = JSON.readValue(realized.readValue(), VolatilityCutWork.Envelope.class);
            assertThat(restored.supersedesEventId()).isEqualTo(withdrawn.eventId());
            assertThat(restored.payload().status().name()).isEqualTo("COMPLETE");
            assertThat(restored.payload().closeToClose().annualVolatility())
                    .isCloseTo(expectedDailyVol(94, 100, 102), offset(1e-14));
            assertThat(restored.eligibleForPointInTime()).isFalse();
            evidence(responses, recheck, "UNAVAILABLE", revisedCalendar);
            assertThat(realized.isEmpty()).isTrue();
        }
    }

    @org.junit.jupiter.api.Test
    void witnessedIndexExpiryClosePrecedesSegmentsEnd() throws Exception {
        String exchange="NFO", segment="NFO-OPT";
        var expiry = LocalDate.parse("2026-12-08");
        var dates=List.of(expiry.minusDays(4),expiry.minusDays(1),expiry);
        var placement = RoutingPlan.from("test",1,BigDecimal.TEN,List.of(
                new RoutingPlan.Placement(new RoutingPlan.Shard(SPOT,expiry,10),0)));
        var start=dates.getFirst().atTime(3,45).toInstant(ZoneOffset.UTC);
        var spot = new ReferenceSnapshot.Entry(new CanonicalObservation.Binding(SPOT, SPOT, "kite", 101, "NSE", "INDICES",
                "CONTROLLED", CanonicalObservation.Product.SPOT, null, null, null, null, null, "fixture"),
                start.minusSeconds(60), null, start.minusSeconds(60), null);
        var entries = List.of(spot, new ReferenceSnapshot.Entry(new CanonicalObservation.Binding(CALL, SPOT, "kite", 201,
                exchange, segment, "CONTROLLED", CanonicalObservation.Product.OPTION, expiry, BigDecimal.valueOf(100),
                CanonicalObservation.Side.CE, new BigDecimal("0.05"), 1, "fixture"),
                start.minusSeconds(60), null, start.minusSeconds(60), expiry.atTime(10,0).toInstant(ZoneOffset.UTC)));
        var sessions = dates.stream().map(date -> {
            var open = date.atTime(3, 45).toInstant(ZoneOffset.UTC);
            long seconds = date.equals(expiry) ? 22500 : date.equals(dates.getFirst()) ? 23100 : 23400;
            return new ReferenceSnapshot.Session(exchange, segment, open, open.plusSeconds(seconds), start.minusSeconds(60));
        }).toList();
        var refs = new ReferenceSnapshot(new ReferenceSnapshot.Manifest("daily-fixture",entries,sessions));
        try (var driver = launch(refs,placement,"ONE_DAY",252,"marketdata.candles.htf",CORRECTED)) {
            var originals = input(driver, "marketdata.candles.htf");
            var responses = input(driver, topics.shards());
            var requests = driver.createOutputTopic(cuts.candleEvidence(), keys.deserializer(), bytes.deserializer());
            var realized = driver.createOutputTopic(cuts.volatility(), keys.deserializer(), bytes.deserializer());
            var candles = new ArrayList<ObjectNode>();
            for (int i = 0; i < dates.size(); i++) {
                var session = sessions.get(i);
                var candle = bar(session.from(), session.to(), "ONE_DAY", 100 + i);
                candles.add(candle);
                originals.pipeInput(CALL.toString(), envelope("CANDLE_HIGHER_TIMEFRAME", candle, candle, 0, null), NOW);
            }
            assertThat(requests.getQueueSize()).isEqualTo(3);
            var job = JSON.readValue(requests.readValuesToList().getLast(), CandleEvidenceControl.Job.class);
            assertThat(job.daily().endDate()).isEqualTo(dates.getLast());
            assertThat(job.daily().segment()).isEqualTo("NSE_FNO");
            var active = calendar(job, sessions, dates);
            ((ObjectNode) active.path("sessions").get(2)).put("type","REGULAR")
                    .put("expiringIndexContractsEnd",sessions.getLast().to().toString())
                    .put("end",sessions.getLast().to().plusSeconds(900).toString());
            evidence(responses,job,"COMPLETE",active);
            assertThat(realized.isEmpty()).as("Expiring contract has three complete verified days").isFalse();
            var initial = JSON.readValue(realized.readValue(), VolatilityCutWork.Envelope.class);
            assertThat(initial.payload().status().name()).isEqualTo("COMPLETE");
            assertThat(initial.payload().returns()).isEqualTo(2);
            assertThat(initial.payload().closeToClose().annualVolatility())
                    .isCloseTo(expectedDailyVol(100, 101, 102), offset(1e-14));
            assertThat(initial.payload().yangZhang()).isNotNull();
            assertThat(initial.payload().window().expected().getLast().end()).isEqualTo(sessions.getLast().to());
        }
    }

    private final TestClock clock = new TestClock();

    private static final class TestClock extends Clock {
        private Instant time = NOW;
        @Override public java.time.ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return Clock.fixed(time, zone); }
        @Override public Instant instant() { return time; }
        void advance(Duration interval) { time = time.plus(interval); }
    }

    private CandleEvidenceControl.Job readJob(byte[] value) {
        try {
            return JSON.readValue(value, CandleEvidenceControl.Job.class);
        } catch (java.io.IOException invalid) {
            throw new AssertionError(invalid);
        }
    }

    private TopologyTestDriver launch(ReferenceSnapshot reference, String frame, double periods, String... sources) {
        return launch(reference,plan,frame,periods,sources);
    }

    private TopologyTestDriver launch(ReferenceSnapshot reference, RoutingPlan plan, String frame, double periods, String... sources) {
        var coordinator = new ChainCutCoordinator(new com.qfae.pricing.service.AlignedOptionValuation(
                new com.qfae.pricing.iv.BrentImpliedVolatilitySolver(100, 1e-7, .0001, 5)));
        var topology = new ShadowTopology(JSON, reference, plan, topics, clock,
                new SimpleMeterRegistry(), "f1-test", 8, Duration.ofMinutes(1)).buildCuts(cuts, coordinator,
                List.of(), List.of(new VolatilityCutWork.Policy(CALL, frame, 3, periods)), false, true, sources);
        var settings = new Properties();
        settings.put(StreamsConfig.APPLICATION_ID_CONFIG, "shadow-evidence-fixture");
        settings.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        settings.put(StreamsConfig.STATE_DIR_CONFIG, state.toString());
        return new TopologyTestDriver(topology, settings, NOW);
    }

    private TestInputTopic<String, byte[]> input(TopologyTestDriver driver, String topic) {
        return driver.createInputTopic(topic, keys.serializer(), bytes.serializer());
    }

    private void evidence(TestInputTopic<String, byte[]> topic, CandleEvidenceControl.Job job,
                          String status, com.fasterxml.jackson.databind.JsonNode payload) throws Exception {
        var headers = new RecordHeaders().add(ShadowTopology.EVIDENCE_HEADER, new byte[]{1});
        var result = new CandleEvidenceControl.Result(job, status, payload, clock.instant());
        topic.pipeInput(new TestRecord<>(job.route(), JSON.writeValueAsBytes(result), headers, clock.instant()));
    }

    private ObjectNode bar(Instant from, Instant to, String frame, int close) throws Exception {
        return fixture("frozen-candle.json").put("bucketStartTime", from.toString()).put("bucketEndTime", to.toString())
                .put("generatedAt", NOW.toString()).put("timeFrame", frame).put("close", close);
    }

    private ObjectNode payload(ObjectNode old, ObjectNode next, int sequence, UUID id) throws Exception {
        var root = JSON.readTree(envelope("CANDLE_CORRECTED", old, next, sequence, id));
        return ((ObjectNode) root.path("payload")).put("bucketStartTime", old.path("bucketStartTime").asText())
                .put("timeFrame", old.path("timeFrame").asText()).put("recoveryProvider", "KITE")
                .put("recoveryCanonicalId", CALL.toString());
    }

    private com.fasterxml.jackson.databind.node.ArrayNode recovered(ObjectNode... payloads) {
        var rows = JSON.createArrayNode();
        for (var payload : payloads) rows.addObject().put("recordedAt", NOW.toString()).putNull("publishedAt").set("payload", payload);
        return rows;
    }

    private ObjectNode calendar(CandleEvidenceControl.Job job, List<ReferenceSnapshot.Session> sessions, List<LocalDate> dates) {
        var calendar = JSON.createObjectNode().put("status", "COMPLETE").put("segment", job.daily().segment())
                .put("endDate", job.daily().endDate().toString()).put("knownBy", job.daily().knownBy().toString());
        var listed = calendar.putArray("sessions");
        var covered = calendar.putArray("coveredDays");
        for (var date = dates.getFirst(); !date.isAfter(dates.getLast()); date = date.plusDays(1)) {
            int index = dates.indexOf(date);
            var day = covered.addObject().put("date", date.toString()).put("evidenceId", UUID.randomUUID().toString())
                    .put("recordedAt", NOW.minusSeconds(60).toString()).put("type", index == -1 ? "CLOSED" : index == 2 ? "SPECIAL" : "REGULAR");
            if (index != -1) {
                day.put("start", sessions.get(index).from().toString()).put("end", sessions.get(index).to().toString());
                listed.add(day);
            }
        }
        return calendar;
    }

    private double expectedDailyVol(double first, double second, double third) {
        return Math.sqrt(252d / 2d) * Math.abs(Math.log(second / first) - Math.log(third / second));
    }
}
