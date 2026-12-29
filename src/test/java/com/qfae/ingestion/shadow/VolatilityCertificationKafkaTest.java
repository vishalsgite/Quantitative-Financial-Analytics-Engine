package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.data.Offset.offset;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.AlignedOptionValuation;
import com.qfae.volatility.realized.PointInTimeVolatility;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

@EnabledIfSystemProperty(named = "qfae.shadow.kafka-test", matches = "true")
class VolatilityCertificationKafkaTest {
    private static final String FIVE = "marketdata.candles.5m";
    private static final String FIFTEEN = "marketdata.candles.15m";
    private static final List<String> SOURCES = List.of(CANDLES, FIVE, FIFTEEN, CORRECTED);
    private static final List<VolatilityCutWork.Policy> POLICIES = List.of(
            new VolatilityCutWork.Policy(CALL, "ONE_MINUTE", 3, 94_500),
            new VolatilityCutWork.Policy(CALL, "FIVE_MINUTE", 3, 18_900),
            new VolatilityCutWork.Policy(CALL, "FIFTEEN_MINUTE", 3, 6_300));
    @TempDir Path state;

    @Test
    void committedBrokerWindowsCertifyAndWithdrawThroughCorrectionAndRestart() throws Exception {
        var clock = Clock.systemUTC();
        var metrics = new SimpleMeterRegistry();
        String namespace = "qfae-shadow-rv-" + UUID.randomUUID().toString().substring(0, 8);
        var plan = routing(1);
        var topics = ShadowTopology.Topics.from(namespace, plan.epoch());
        var cuts = ShadowTopology.CutTopics.from(namespace, plan.epoch());
        var names = new LinkedHashSet<>(SOURCES);
        names.addAll(topics.all());
        names.addAll(cuts.all());
        names.add(cuts.volatilityCertified());
        var broker = new EmbeddedKafkaKraftBroker(1, 1, names.toArray(String[]::new))
                .brokerProperties(Map.of("offsets.topic.replication.factor", "1", "transaction.state.log.replication.factor", "1",
                        "transaction.state.log.min.isr", "1", "group.initial.rebalance.delay.ms", "0"));
        try {
            startIsolatedBroker(broker);
            String servers = broker.getBrokersAsString();
            Instant first = clock.instant().truncatedTo(ChronoUnit.HOURS).minus(2, ChronoUnit.HOURS);
            var manifest = manifest(first, clock.instant().plusSeconds(600));
            try (var admin = Admin.create(Map.of("bootstrap.servers", servers));
                 var source = consumer(servers);
                 var read = consumer(servers);
                 var writer = producer(servers, null);
                 var transactions = producer(servers, namespace + "-transaction-fixture")) {
                var pins = new java.util.HashMap<String, String>();
                admin.describeTopics(names).allTopicNames().get(10, TimeUnit.SECONDS)
                        .forEach((name, description) -> pins.put(name, description.topicId().toString()));
                var deployment = new ShadowConfiguration.Deployment(plan.epoch(), 1, null, List.of(), manifest,
                        Map.copyOf(pins), List.of(), POLICIES, null, null);
                var readTopics = List.of(cuts.volatility(), cuts.lifecycle(), cuts.volatilityCertified())
                        .stream().map(topic -> new TopicPartition(topic, 0)).toList();
                read.assign(readTopics);
                read.seekToBeginning(readTopics);
                var capture = new Capture(read, cuts);
                var checkpoint = testCheckpoint(namespace);
                var middle = new ArrayList<ObjectNode>();
                long workOffsetLag;
                try (var streams = streams(servers, namespace, plan, topics, cuts, manifest, clock, metrics);
                     var worker = worker(servers, namespace, plan, deployment, clock, metrics, checkpoint)) {
                    var listener = new VolatilityCertificationControl().volatilityCertificationListener(worker);
                    listener.start();
                    streams.start();
                    try {
                        await().atMost(25, TimeUnit.SECONDS).until(() -> streams.state() == KafkaStreams.State.RUNNING);
                        for (var policy : POLICIES) {
                            long seconds = CanonicalObservation.Candle.nominalSeconds(policy.timeFrame());
                            for (int i = 0; i < 3; i++) {
                                var bar = bar(first.plusSeconds(seconds * i), seconds, policy.timeFrame(), 100 + 2 * i);
                                if (i == 1) middle.add(bar);
                                send(writer, SOURCES.get(POLICIES.indexOf(policy)), base(bar));
                            }
                        }
                        await().atMost(35, TimeUnit.SECONDS).until(() -> capture.eligible() == 3);
                        assertThat(capture.results).anyMatch(r -> "MISSING_COVERAGE".equals(r.path("payload").path("status").asText())
                                && !r.path("eligibleForPointInTime").asBoolean());
                        for (var output : capture.results.stream().filter(VolatilityCertificationKafkaTest::eligible).toList()) {
                            assertOracle(output);
                            assertThat(output.path("sourcePrefix").path("fences").size()).isEqualTo(4);
                            assertThat(output.path("authority").asText()).isEqualTo("SHADOW");
                            assertThat(output.path("durablyAvailableAt").isNull()).isTrue();
                            var predecessor = capture.predecessor(output);
                            assertThat(output.path("cutoffAt")).isEqualTo(predecessor.path("cutoffAt"));
                            assertThat(Instant.parse(output.path("knowledgeCut").asText()))
                                    .isAfter(Instant.parse(predecessor.path("knowledgeCut").asText()));
                        }
                        transactions.initTransactions();
                        transactions.beginTransaction();
                        var original = middle.getFirst();
                        var after = revised(original, 106, clock.instant());
                        byte[] initialCorrection = correction(original, after, 1);
                        send(transactions, CORRECTED, correction(original, after, 99));
                        var attestor = new VolatilitySourceAttestor(JSON, manifest, POLICIES, SOURCES, pins,
                                clock, new SimpleMeterRegistry(), admin, source);
                        assertThatThrownBy(() -> attestor.sample(clock.instant().plusSeconds(5)))
                                .hasMessage("UNSTABLE_SOURCE_PREFIX");
                        transactions.abortTransaction();
                        var lastCertificate = capture.certificates.stream().filter(c ->
                                c.work().request().timeFrame().equals("ONE_MINUTE")).findFirst().orElseThrow();
                        var sample = attestor.sample(clock.instant().plusSeconds(5));
                        assertThat(attestor.attest(lastCertificate.work(), sample).revisionChainDigest())
                                .isEqualTo(lastCertificate.sourcePrefix().revisionChainDigest());
                        var wrongPins = new java.util.HashMap<>(pins);
                        wrongPins.put(CANDLES, org.apache.kafka.common.Uuid.randomUuid().toString());
                        var wrong = new VolatilitySourceAttestor(JSON, manifest, POLICIES, SOURCES, wrongPins,
                                clock, new SimpleMeterRegistry(), admin, source);
                        assertThatThrownBy(() -> wrong.sample(clock.instant().plusSeconds(5)))
                                .hasMessageContaining("Topic identity changed");
                        var oldWork = lastCertificate.work();
                        assertThatThrownBy(() -> attestor.attest(withCut(oldWork, oldWork.request().marketCut().plusSeconds(1)), sample))
                                .hasMessage("UNVERIFIED_WINDOW_SLOT");

                        send(writer, CORRECTED, initialCorrection);
                        await().atMost(30, TimeUnit.SECONDS).until(() -> capture.eligible() == 4);
                        var second = revised(after, 108, clock.instant());
                        var third = revised(second, 110, clock.instant());
                        var gap = correction(second, third, 3);
                        var gapPosition = send(writer, CORRECTED, gap);
                        await().atMost(30, TimeUnit.SECONDS).until(() -> {
                            capture.poll();
                            return capture.results.stream().anyMatch(r -> "CONFLICTING_REVISIONS"
                                    .equals(r.path("payload").path("status").asText()));
                        });
                        var withheld = capture.results.getLast();
                        assertThat(eligible(withheld)).isFalse();
                        assertThat(eligible(capture.predecessor(withheld))).isTrue();
                        var advanced = attestor.sample(clock.instant().plusSeconds(5));
                        assertThatThrownBy(() -> attestor.attest(oldWork, advanced)).hasMessage("SOURCE_HEAD_MISMATCH");
                        var selectedGap = new MbdcObservationDecoder(JSON, new ReferenceSnapshot(manifest)).decode(
                                new MbdcObservationDecoder.Input(CORRECTED, 0, gapPosition.offset(), CALL.toString(),
                                        gapPosition.timestamp()), gap, advanced.sampledAt()).observation();
                        var gapCandles = oldWork.candles().stream().map(candle -> candle.body() instanceof CanonicalObservation.Candle c
                                && c.bucketStartTime().toString().equals(original.path("bucketStartTime").asText())
                                ? selectedGap : candle).toList();
                        var gapWork = new VolatilityCutWork.Intent(oldWork.epoch(), cut(oldWork.request(),
                                oldWork.request().marketCut(), advanced.sampledAt()), gapCandles, Map.of());
                        assertThatThrownBy(() -> attestor.attest(gapWork, advanced)).hasMessage("INCOMPLETE_REVISION_CHAIN");
                        send(writer, CORRECTED, correction(after, second, 2));
                        await().atMost(35, TimeUnit.SECONDS).until(() -> capture.eligible() == 5);
                        assertThat(capture.results.getLast().path("payload").path("latestAction").path("change").asDouble())
                                .isEqualTo(-6d);
                        assertThat(capture.results.getLast().path("payload").path("intradayRealizedVariance").asDouble())
                                .isCloseTo(square(Math.log(110.0 / 100)) + square(Math.log(104.0 / 110)), offset(1e-14));
                        send(writer, CORRECTED, initialCorrection);
                        var stale = writer.send(new ProducerRecord<>(cuts.volatilityCertified(), oldWork.key(),
                                JSON.writeValueAsBytes(lastCertificate))).get(6, TimeUnit.SECONDS);
                        var certifiedPartition = new TopicPartition(stale.topic(), stale.partition());
                        await().atMost(15, TimeUnit.SECONDS).until(() -> {
                            var positions = admin.listConsumerGroupOffsets(namespace + "-v1-" + plan.epoch())
                                    .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                            return positions.containsKey(certifiedPartition) && positions.get(certifiedPartition).offset() > stale.offset();
                        });
                        assertThat(capture.eligible()).isEqualTo(5);
                    } finally {
                        listener.stop();
                    }
                }
                try (var streams = streams(servers, namespace, plan, topics, cuts, manifest, clock, metrics);
                     var worker = worker(servers, namespace, plan, deployment, clock, metrics, checkpoint)) {
                    var listener = new VolatilityCertificationControl().volatilityCertificationListener(worker);
                    listener.start();
                    streams.start();
                    try {
                        await().atMost(25, TimeUnit.SECONDS).until(() -> streams.state() == KafkaStreams.State.RUNNING);
                        for (var original : middle.subList(1, 3)) {
                            send(writer, CORRECTED, correction(original, revised(original, 106, clock.instant()), 1));
                        }
                        await().atMost(35, TimeUnit.SECONDS).until(() -> capture.eligible() == 7);
                        assertThat(capture.results.stream().filter(VolatilityCertificationKafkaTest::eligible)
                                .map(r -> r.path("payload").path("window").path("timeFrame").asText()).toList())
                                .containsExactlyInAnyOrder("ONE_MINUTE", "ONE_MINUTE", "ONE_MINUTE",
                                        "FIVE_MINUTE", "FIVE_MINUTE", "FIFTEEN_MINUTE", "FIFTEEN_MINUTE");
                        assertThat(capture.results.stream().map(r -> r.path("eventId").asText()).toList()).doesNotHaveDuplicates();
                        var certificate = capture.certificates.getLast();
                        var attemptedForgery = writer.send(new ProducerRecord<>(cuts.volatilityWork(), certificate.work().key(),
                                JSON.writeValueAsBytes(certificate))).get(6, TimeUnit.SECONDS);
                        await().atMost(15, TimeUnit.SECONDS).until(() -> {
                            capture.poll();
                            return capture.lifecycle.stream().anyMatch(report -> "volatility-certification".equals(report.path("stage").asText())
                                    && "INVALID_WORK".equals(report.path("reason").asText()));
                        });
                        var workPartition = new TopicPartition(cuts.volatilityWork(), attemptedForgery.partition());
                        long committedNext = admin.listConsumerGroupOffsets(cuts.volatilityWork() + ".attestor-v1")
                                .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS).get(workPartition).offset();
                        assertThat(committedNext).isGreaterThan(attemptedForgery.offset());
                        workOffsetLag = read.endOffsets(List.of(workPartition)).get(workPartition) - committedNext;
                        assertThat(workOffsetLag).isBetween(0L, 1L);
                        assertThat(capture.eligible()).isEqualTo(7);
                    } finally {
                        listener.stop();
                    }
                }
                var attestor = new VolatilitySourceAttestor(JSON, manifest, POLICIES, SOURCES, pins,
                        clock, new SimpleMeterRegistry(), admin, source);
                admin.deleteRecords(Map.of(new TopicPartition(CANDLES, 0), RecordsToDelete.beforeOffset(1)))
                        .all().get(8, TimeUnit.SECONDS);
                assertThatThrownBy(() -> attestor.sample(clock.instant().plusSeconds(5))).hasMessage("SOURCE_RETENTION_GAP");
                if (checkpoint != null) {
                    var restored = new VolatilitySourceAttestor(JSON, manifest, POLICIES, SOURCES, pins, clock,
                            new SimpleMeterRegistry(), admin, source, checkpoint, Duration.ZERO);
                    var prior = capture.certificates.stream().filter(c ->
                            c.work().request().timeFrame().equals("ONE_MINUTE"))
                            .max(java.util.Comparator.comparing(c -> c.sourcePrefix().sampledAt())).orElseThrow();
                    var replacement = restored.attest(prior.work(), restored.sample(clock.instant().plusSeconds(5)));
                    assertThat(replacement.continuation()).isNotNull();
                    assertThat(replacement.revisionChainDigest()).isEqualTo(prior.sourcePrefix().revisionChainDigest());
                }
                assertThat(capture.lifecycle).anyMatch(r -> "SOURCE_PREFIX_VERIFIED".equals(r.path("reason").asText()));
                assertThat(metrics.get("qfae.shadow.volatility.prefix.attempts").counter().count()).isPositive();
                System.out.printf("RV certification: eligible=%d results=%d attempts=%.0f retry=%.0f broker-calls=%.0f "
                                + "source-reads=%.0f sampling-max-ms=%.2f qualification-max-ms=%.2f work-offset-lag=%d%n",
                        capture.eligible(), capture.results.size(), counter(metrics, "qfae.shadow.volatility.prefix.attempts"),
                        counter(metrics, "qfae.shadow.volatility.prefix.retries"), counter(metrics, "qfae.shadow.volatility.prefix.broker"),
                        counter(metrics, "qfae.shadow.volatility.prefix.source.records"),
                        metrics.get("qfae.shadow.volatility.prefix.sample").timer().max(TimeUnit.MILLISECONDS),
                        metrics.get("qfae.shadow.volatility.certified.output.delay").timer().max(TimeUnit.MILLISECONDS), workOffsetLag);
            }
        } finally {
            broker.destroy();
        }
    }

    private static double counter(SimpleMeterRegistry metrics, String name) {
        return metrics.find(name).counters().stream().mapToDouble(io.micrometer.core.instrument.Counter::count).sum();
    }

    private KafkaStreams streams(String servers, String namespace, RoutingPlan plan, ShadowTopology.Topics topics,
                                 ShadowTopology.CutTopics cuts, ReferenceSnapshot.Manifest manifest, Clock clock,
                                 SimpleMeterRegistry metrics) {
        var settings = new ShadowConfiguration.Settings(servers, namespace, state.resolve("manifest.json"), state,
                true, 1, 8, Duration.ofHours(1), 4_294_967_296L, SOURCES);
        var props = ShadowRuntime.configuration(settings, plan.epoch());
        props.put("consumer.session.timeout.ms", 8_000);
        props.put("consumer.heartbeat.interval.ms", 2_000);
        var solver = new BrentImpliedVolatilitySolver(100, 1e-7, .0001, 5);
        var topology = new ShadowTopology(JSON, new ReferenceSnapshot(manifest), plan, topics, clock, metrics,
                "isolated-volatility-fixture", 8, Duration.ofHours(1)).buildCuts(cuts,
                new ChainCutCoordinator(new AlignedOptionValuation(solver)), List.of(), POLICIES,
                false, false, true, SOURCES.toArray(String[]::new));
        return new KafkaStreams(topology, props);
    }

    private static VolatilityCertificationControl.Worker worker(String servers, String namespace, RoutingPlan plan,
            ShadowConfiguration.Deployment deployment, Clock clock, SimpleMeterRegistry metrics, VolatilityPrefixCheckpoint checkpoint) {
        return new VolatilityCertificationControl.Worker(servers, namespace, plan.epoch(), deployment, SOURCES, JSON,
                clock, metrics, checkpoint, Duration.ZERO);
    }

    private static VolatilityPrefixCheckpoint testCheckpoint(String namespace) throws IOException {
        if (!Boolean.getBoolean("qfae.chain.projection-test")) return null;
        var jdbc = VolatilityPrefixCheckpointPostgresTest.isolatedJdbc();
        byte[] key = new byte[32];
        new java.security.SecureRandom().nextBytes(key);
        return new VolatilityPrefixCheckpoint(jdbc, JSON, key, namespace, "fixture");
    }

    private static ReferenceSnapshot.Manifest manifest(Instant first, Instant end) {
        var spot = new CanonicalObservation.Binding(SPOT, SPOT, "kite", 101, "NSE", "TEST",
                "SPOT", CanonicalObservation.Product.SPOT, null, null, null, null, null, "test");
        var option = new CanonicalObservation.Binding(CALL, SPOT, "kite", 201, "NSE", "TEST",
                "CALL", CanonicalObservation.Product.OPTION, EXPIRY, java.math.BigDecimal.valueOf(100),
                CanonicalObservation.Side.CE, new java.math.BigDecimal("0.05"), 1, "test");
        Instant open = first.minusSeconds(3600);
        return new ReferenceSnapshot.Manifest("test", List.of(new ReferenceSnapshot.Entry(spot, open, null, open, null),
                new ReferenceSnapshot.Entry(option, open, null, open, end.plusSeconds(3600))),
                List.of(new ReferenceSnapshot.Session("NSE", "TEST", open, end, open)));
    }

    private static ObjectNode bar(Instant start, long seconds, String frame, int close) throws IOException {
        return fixture("frozen-candle.json").put("bucketStartTime", start.toString())
                .put("bucketEndTime", start.plusSeconds(seconds).toString()).put("timeFrame", frame)
                .put("generatedAt", start.plusSeconds(seconds).toString()).put("open", close - 1)
                .put("high", close + 2).put("low", close - 2).put("close", close);
    }

    private static ObjectNode revised(ObjectNode previous, int close, Instant applied) {
        return previous.deepCopy().put("close", close).put("high", close + 2).put("generatedAt", applied.toString());
    }

    private static byte[] base(ObjectNode bar) throws IOException {
        var root = (ObjectNode) JSON.readTree(envelope("CANDLE_" + bar.path("timeFrame").asText(), bar, bar, 0, null));
        ((ObjectNode) root.path("metadata")).put("timestamp", bar.path("generatedAt").asText());
        return JSON.writeValueAsBytes(root);
    }

    private static byte[] correction(ObjectNode before, ObjectNode after, int revision) throws IOException {
        var root = (ObjectNode) JSON.readTree(envelope("CANDLE_CORRECTED", before, after, revision, UUID.randomUUID()));
        var known = after.path("generatedAt").asText();
        ((ObjectNode) root.path("metadata")).put("timestamp", known);
        ((ObjectNode) root.path("payload")).put("reason", "COMMITTED_TICK_RECONSTRUCTION")
                .put("bucketStartTime", before.path("bucketStartTime").asText())
                .put("timeFrame", before.path("timeFrame").asText()).put("appliedAt", known);
        return JSON.writeValueAsBytes(root);
    }

    private static KafkaProducer<String, byte[]> producer(String bootstrap, String transaction) {
        var settings = new java.util.HashMap<String, Object>(Map.of("bootstrap.servers", bootstrap));
        if (transaction != null) settings.put("transactional.id", transaction);
        return new KafkaProducer<>(settings, Serdes.String().serializer(), Serdes.ByteArray().serializer());
    }

    private static KafkaConsumer<String, byte[]> consumer(String bootstrap) {
        return new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap, "enable.auto.commit", false,
                "isolation.level", "read_committed"), Serdes.String().deserializer(), Serdes.ByteArray().deserializer());
    }

    private static org.apache.kafka.clients.producer.RecordMetadata send(
            KafkaProducer<String, byte[]> producer, String source, byte[] payload) throws Exception {
        return producer.send(new ProducerRecord<>(source, CALL.toString(), payload)).get(6, TimeUnit.SECONDS);
    }

    private static VolatilityCutWork.Intent withCut(VolatilityCutWork.Intent work, Instant cutoff) {
        return new VolatilityCutWork.Intent(work.epoch(), cut(work.request(), cutoff, work.request().knowledgeCut()),
                work.candles(), work.disputes());
    }

    private static PointInTimeVolatility.Request cut(PointInTimeVolatility.Request request, Instant cutoff, Instant known) {
        return new PointInTimeVolatility.Request(request.instrument(), request.provider(), request.referenceGeneration(),
                request.datasetRevision(), request.windowId(), request.timeFrame(), request.basis(),
                cutoff, known, request.periodsPerYear(), request.expected());
    }

    private static boolean eligible(JsonNode event) { return event.path("eligibleForPointInTime").asBoolean(); }

    private static void assertOracle(JsonNode output) {
        var result = output.path("payload");
        double periods = result.path("window").path("periodsPerYear").asDouble();
        double p = 0, g = 0, rs = 0;
        for (int close : List.of(100, 102, 104)) {
            double high = close + 2.0, low = close - 2.0, open = close - 1.0;
            double range = square(Math.log(high / low));
            p += range / (4 * Math.log(2));
            g += range / 2 - (2 * Math.log(2) - 1) * square(Math.log(close / open));
            rs += Math.log(high / open) * Math.log(high / close) + Math.log(low / open) * Math.log(low / close);
        }
        double r1 = Math.log(102.0 / 100), r2 = Math.log(104.0 / 102);
        assertThat(result.path("intradayRealizedVariance").asDouble()).isCloseTo(square(r1) + square(r2), offset(1e-14));
        assertThat(result.path("closeToClose").path("annualVariance").asDouble()).isCloseTo(periods * square(r1 - r2) / 2, offset(1e-10));
        assertThat(result.path("parkinson").path("annualVariance").asDouble()).isCloseTo(periods * p / 3, offset(1e-10));
        assertThat(result.path("garmanKlass").path("annualVariance").asDouble()).isCloseTo(periods * g / 3, offset(1e-10));
        assertThat(result.path("rogersSatchell").path("annualVariance").asDouble()).isCloseTo(periods * rs / 3, offset(1e-10));
        assertThat(result.path("yangZhang").isNull()).isTrue();
    }

    private static double square(double value) { return value * value; }

    private static final class Capture {
        private final KafkaConsumer<String, byte[]> reader;
        private final ShadowTopology.CutTopics cuts;
        private final List<JsonNode> results = new ArrayList<>();
        private final List<JsonNode> lifecycle = new ArrayList<>();
        private final List<VolatilitySourceAttestor.CertifiedWork> certificates = new ArrayList<>();

        Capture(KafkaConsumer<String, byte[]> reader, ShadowTopology.CutTopics cuts) {
            this.reader = reader;
            this.cuts = cuts;
        }

        void poll() throws IOException {
            for (var row : reader.poll(Duration.ofMillis(200))) {
                if (row.topic().equals(cuts.volatility())) results.add(JSON.readTree(row.value()));
                else if (row.topic().equals(cuts.lifecycle())) lifecycle.add(JSON.readTree(row.value()));
                else certificates.add(JSON.readValue(row.value(), VolatilitySourceAttestor.CertifiedWork.class));
            }
        }

        long eligible() throws IOException {
            poll();
            return results.stream().filter(VolatilityCertificationKafkaTest::eligible).count();
        }

        JsonNode predecessor(JsonNode event) {
            return results.stream().filter(old -> old.path("eventId").equals(event.path("supersedesEventId")))
                    .findFirst().orElseThrow();
        }
    }
}
