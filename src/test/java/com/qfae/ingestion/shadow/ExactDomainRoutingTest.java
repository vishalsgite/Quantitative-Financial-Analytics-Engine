package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.Product.OPTION;
import static com.qfae.ingestion.shadow.CanonicalObservation.Side.CE;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.AlignedOptionValuation;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ExactDomainRoutingTest {
    private static final Instant EARLY = Instant.parse("2026-12-29T09:30:00Z");
    private static final Instant REGULAR = Instant.parse("2026-12-29T10:00:00Z");
    private static final RoutingPlan.Domain FIRST = new RoutingPlan.Domain(SPOT, "NSE", "TEST", EARLY);
    private static final RoutingPlan.Domain SECOND = new RoutingPlan.Domain(SPOT, "NSE", "TEST", REGULAR);
    private final RoutingPlan.Shard early = new RoutingPlan.Shard(FIRST, 10);
    private final RoutingPlan.Shard regular = new RoutingPlan.Shard(SECOND, 10);
    private final RoutingPlan plan = new RoutingPlan("test", 2, BigDecimal.TEN, Map.of(early, 0, regular, 1));

    @TempDir Path state;

    @Test
    void exactExpiryDeterminesScopeIndependentlyOfConfiguredPlacement() throws Exception {
        assertThat(early.expiry()).isEqualTo(regular.expiry());
        assertThat(early.key()).isNotEqualTo(regular.key());
        assertThat(FIRST.key()).isEqualTo(cut(EARLY, null).scope());
        assertThat(plan.requiredPartitions(cut(EARLY, null))).containsExactly(0);
        assertThat(plan.requiredPartitions(cut(REGULAR, null))).containsExactly(1);
        assertThat(plan.maxRequiredShardPartitions()).isEqualTo(1);
        var moved = new RoutingPlan("test", 2, BigDecimal.TEN, Map.of(early, 1, regular, 0));
        assertThat(moved.requiredPartitions(cut(EARLY, null))).containsExactly(1);
        assertThat(moved.route(early)).isEqualTo("1|test|" + early.key());
        var oldManifestRow = JSON.readValue("""
                {"shard":{"underlyingId":"%s","expiry":"2026-12-29","bucket":10},"partition":0}
                """.formatted(SPOT), RoutingPlan.Placement.class);
        var legacy = RoutingPlan.from("test", 2, BigDecimal.TEN, List.of(oldManifestRow));
        assertThat(legacy.route(oldManifestRow.shard())).isEqualTo("0|test|" + SPOT + "/2026-12-29/10");
        assertThat(legacy.requiredPartitions(cut(EARLY, null))).isEmpty();
        assertThat(legacy.maxRequiredShardPartitions()).isEqualTo(2);
        assertThatThrownBy(() -> new RoutingPlan("test", 2, BigDecimal.TEN,
                Map.of(early, 0, oldManifestRow.shard(), 1)))
                .hasMessageContaining("separate epochs");
        assertThatThrownBy(() -> new RoutingPlan.Shard(SPOT, EXPIRY.plusDays(1), 10, "NSE", "TEST", EARLY))
                .hasMessageContaining("disagrees");
    }

    @Test
    void everyExactShardMustHaveAnAuthoritativeBindingAndViceVersa() {
        var bindings = new ReferenceSnapshot.Manifest("test", List.of(entry(CALL, 201, EARLY), entry(OTHER, 301, REGULAR)),
                List.of());
        plan.validateReferences(bindings);
        var omitted = new RoutingPlan("test", 2, BigDecimal.TEN, Map.of(early, 0));
        assertThatThrownBy(() -> omitted.validateReferences(bindings)).hasMessageContaining("lacks a shard placement");
        var orphan = new ReferenceSnapshot.Manifest("test", List.of(entry(CALL, 201, EARLY)), List.of());
        assertThatThrownBy(() -> plan.validateReferences(orphan)).hasMessageContaining("lacks a matching option reference");
    }

    @Test
    void captureRequiresTheExactDomainFenceAndRetainsPredecessorAnchoredWithdrawal() throws Exception {
        var topics = ShadowTopology.Topics.from("qfae-shadow-domain-test", plan.epoch());
        var cuts = ShadowTopology.CutTopics.from("qfae-shadow-domain-test", plan.epoch());
        var singlePartition = new RoutingPlan("test", 1, BigDecimal.TEN, Map.of(early, 0));
        try (var driver = driver(singlePartition, topics, cuts)) {
            var keys = Serdes.String();
            var bytes = Serdes.ByteArray();
            var input = driver.createInputTopic(cuts.certified(), keys.serializer(), bytes.serializer());
            var lifecycle = driver.createOutputTopic(cuts.lifecycle(), keys.deserializer(), bytes.deserializer());
            var observations = driver.createOutputTopic(cuts.observations(), keys.deserializer(), bytes.deserializer());
            var wrongFence = cut(EARLY, prefix(topics, 1));
            input.pipeInput(wrongFence.scope(), JSON.writeValueAsBytes(wrongFence), NOW);
            assertThat(observations.isEmpty()).isTrue();
            assertThat(JSON.readTree(lifecycle.readValue()).path("reason").asText()).isEqualTo("DOMAIN_SHARD_FENCES_MISSING");

            seed(driver);
            var scoped = cut(EARLY, prefix(topics, 0));
            input.pipeInput(scoped.scope(), JSON.writeValueAsBytes(scoped), NOW);
            var eligible = JSON.readValue(observations.readValue(), ChainCutAnalytics.Envelope.class);
            assertThat(eligible.eligibleForPointInTime()).isTrue();
            assertThat(eligible.payload().coverage().observed()).isEqualTo(2);

            var authority = new ChainCut.RevisionAuthority(eligible.eventId(), CutIdentity.hash("withdrawal"),
                    NOW, ChainCut.RevisionAction.WITHDRAW);
            var withdrawal = new ChainCut(scoped.epoch(), scoped.underlying(), scoped.exchange(), scoped.segment(),
                    scoped.expiry(), scoped.marketCut(), scoped.knowledgeCut(), scoped.deadline(), scoped.generation(),
                    scoped.carry(), List.of(), null, scoped.prefix(), authority);
            input.pipeInput(withdrawal.scope(), JSON.writeValueAsBytes(withdrawal), NOW);
            var retracted = JSON.readValue(observations.readValue(), ChainCutAnalytics.Envelope.class);
            assertThat(retracted.supersedesEventId()).isEqualTo(eligible.eventId());
            assertThat(retracted.eligibleForPointInTime()).isFalse();
        }
    }

    @Test
    void certifiedDerivativeCutAcceptsPinnedCashSpotFromItsOwnVenue() throws Exception {
        var domain = new RoutingPlan.Domain(SPOT, "NFO", "TEST", EARLY);
        var layout = new RoutingPlan("test", 1, BigDecimal.TEN, Map.of(new RoutingPlan.Shard(domain, 10), 0));
        var pinned = new ReferenceSnapshot(new ReferenceSnapshot.Manifest("test", List.of(
                new ReferenceSnapshot.Entry(new CanonicalObservation.Binding(SPOT, SPOT, "kite", 101, "NSE",
                        "TEST", "SYNTHETIC", CanonicalObservation.Product.SPOT, null, null, null,
                        new BigDecimal("0.05"), 1, "test-v1"), START, null, START, null),
                derivativeEntry(CALL, 201, CE), derivativeEntry(PUT, 202, CanonicalObservation.Side.PE)),
                List.of(new ReferenceSnapshot.Session("NSE", "TEST", START, NOW.plusSeconds(1), START),
                        new ReferenceSnapshot.Session("NFO", "TEST", START, NOW.plusSeconds(1), START))));
        var topics = ShadowTopology.Topics.from("qfae-shadow-venue-test", layout.epoch());
        var cuts = ShadowTopology.CutTopics.from("qfae-shadow-venue-test", layout.epoch());
        try (var driver = driver(layout, topics, cuts, JSON, pinned)) {
            var keys = Serdes.String();
            var bytes = Serdes.ByteArray();
            var input = driver.createInputTopic(cuts.certified(), keys.serializer(), bytes.serializer());
            var output = driver.createOutputTopic(cuts.observations(), keys.deserializer(), bytes.deserializer());
            seed(driver);
            var original = cut(EARLY, prefix(topics, 0));
            var scoped = new ChainCut(original.epoch(), SPOT, domain.exchange(), domain.segment(), EARLY,
                    original.marketCut(), original.knowledgeCut(), original.deadline(), original.generation(),
                    original.carry()).withPrefix(original.prefix());
            input.pipeInput(scoped.scope(), JSON.writeValueAsBytes(scoped), NOW);
            var observation = JSON.readValue(output.readValue(), ChainCutAnalytics.Envelope.class);
            assertThat(observation.eligibleForPointInTime()).isTrue();
            assertThat(observation.payload().coverage().observed()).isEqualTo(2);
        }
    }

    private static ReferenceSnapshot.Entry derivativeEntry(UUID id, long token, CanonicalObservation.Side side) {
        return new ReferenceSnapshot.Entry(new CanonicalObservation.Binding(id, SPOT, "kite", token, "NFO",
                "TEST", "SYNTHETIC", OPTION, EXPIRY, BigDecimal.valueOf(100), side,
                new BigDecimal("0.05"), 1, "test-v1"), START, null, START, EARLY);
    }

    @Test
    void frozenCutKeepsIdenticalChainRevisionAndContractAnalyticsAcrossLayouts() throws Exception {
        var legacy = new RoutingPlan("test", 1, BigDecimal.TEN, Map.of(new RoutingPlan.Shard(SPOT, EXPIRY, 10), 0));
        var exact = new RoutingPlan("test", 1, BigDecimal.TEN, Map.of(early, 0));
        assertThat(frozenPublications(exact)).isEqualTo(frozenPublications(legacy));
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "bench.smile-test", matches = "true")
    void frozenCutKeepsIdenticalFinancialOutputsAcrossPrivateCodecs() throws Exception {
        var exact = new RoutingPlan("test", 1, BigDecimal.TEN, Map.of(early, 0));
        assertThat(frozenPublications(exact, ShadowPerformance.observationWire("smile")))
                .isEqualTo(frozenPublications(exact, JSON));
    }

    private record Publications(ObjectNode chain, List<ContractCutObservation> contracts) {}

    private Publications frozenPublications(RoutingPlan layout) throws Exception {
        return frozenPublications(layout, JSON);
    }

    private Publications frozenPublications(RoutingPlan layout, com.fasterxml.jackson.databind.ObjectMapper wire) throws Exception {
        var topics = ShadowTopology.Topics.from("qfae-shadow-domain-test", plan.epoch());
        var cuts = ShadowTopology.CutTopics.from("qfae-shadow-domain-test", plan.epoch());
        try (var driver = driver(layout, topics, cuts, wire)) {
            var keys = Serdes.String();
            var bytes = Serdes.ByteArray();
            var input = driver.createInputTopic(cuts.certified(), keys.serializer(), bytes.serializer());
            var chainOutput = driver.createOutputTopic(cuts.observations(), keys.deserializer(), bytes.deserializer());
            var contractOutput = driver.createOutputTopic(cuts.contracts(), keys.deserializer(), bytes.deserializer());
            seed(driver);
            var scoped = cut(EARLY, prefix(topics, 0));
            input.pipeInput(scoped.scope(), JSON.writeValueAsBytes(scoped), NOW);
            var chain = (ObjectNode) JSON.readTree(chainOutput.readValue());
            assertThat(chain.path("eligibleForPointInTime").asBoolean()).isTrue();
            var contracts = new java.util.ArrayList<ContractCutObservation>();
            for (var publication : contractOutput.readValuesToList()) {
                contracts.add(JSON.readValue(publication, ContractCutObservation.class));
            }
            assertThat(contracts).hasSize(2).allMatch(ContractCutObservation::eligibleForPointInTime);
            ((ObjectNode) chain.path("payload")).remove(List.of("observedShardPositions", "causalPrefix"));
            return new Publications(chain, List.copyOf(contracts));
        }
    }

    private TopologyTestDriver driver(RoutingPlan layout, ShadowTopology.Topics topics, ShadowTopology.CutTopics cuts) {
        return driver(layout, topics, cuts, JSON);
    }

    private TopologyTestDriver driver(RoutingPlan layout, ShadowTopology.Topics topics, ShadowTopology.CutTopics cuts,
                                      com.fasterxml.jackson.databind.ObjectMapper wire) {
        return driver(layout, topics, cuts, wire, cutReferences(EARLY));
    }

    private TopologyTestDriver driver(RoutingPlan layout, ShadowTopology.Topics topics, ShadowTopology.CutTopics cuts,
                                      com.fasterxml.jackson.databind.ObjectMapper wire, ReferenceSnapshot references) {
        var runtime = new ShadowTopology(JSON, references, layout, topics,
                Clock.fixed(NOW, ZoneOffset.UTC), new SimpleMeterRegistry(), "domain-fixture",
                8, Duration.ofMinutes(1), false, wire);
        var coordinator = new ChainCutCoordinator(new AlignedOptionValuation(
                new BrentImpliedVolatilitySolver(100, 1e-7, .0001, 5)));
        var topology = runtime.buildCuts(cuts, coordinator, List.of(), List.of(), true, TICKS);
        var settings = new Properties();
        settings.put(StreamsConfig.APPLICATION_ID_CONFIG, "shadow-domain-" + (layout.exactDomains() ? "exact" : "legacy"));
        settings.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        settings.put(StreamsConfig.STATE_DIR_CONFIG, state.toString());
        return new TopologyTestDriver(topology, settings, NOW);
    }

    private static void seed(TopologyTestDriver driver) throws java.io.IOException {
        var ticks = driver.createInputTopic(TICKS, Serdes.String().serializer(), Serdes.ByteArray().serializer());
        ticks.pipeInput(SPOT.toString(), chainTick(SPOT, 101, "100", null), NOW);
        ticks.pipeInput(CALL.toString(), chainTick(CALL, 201, "5", 20L), NOW);
        ticks.pipeInput(PUT.toString(), chainTick(PUT, 202, "5", 10L), NOW);
    }

    private static ReferenceSnapshot.Entry entry(UUID id, long token, Instant expiry) {
        return new ReferenceSnapshot.Entry(new CanonicalObservation.Binding(id, SPOT, "kite", token, "NSE", "TEST",
                "SYNTHETIC", OPTION, EXPIRY, BigDecimal.valueOf(100), CE, new BigDecimal("0.05"), 1, "test-v1"),
                START, null, START, expiry);
    }

    private static ChainCut cut(Instant expiry, CausalPrefix prefix) {
        return new ChainCut("test", SPOT, "NSE", "TEST", expiry, NOW, NOW, NOW.plusSeconds(10), "test",
                new ChainCut.Carry(0, 0, "fixture-rates", "fixture-yield", START, NOW.plusSeconds(60), START),
                List.of(), null, prefix);
    }

    private static CausalPrefix prefix(ShadowTopology.Topics topics, int shard) {
        return new CausalPrefix(NOW, List.of(
                new CausalPrefix.Fence(CausalPrefix.Stage.SOURCE, TICKS, 0, "source", 0, 3, 3),
                new CausalPrefix.Fence(CausalPrefix.Stage.JOURNAL, topics.journal(), 0, "journal", 0, 3, 3),
                new CausalPrefix.Fence(CausalPrefix.Stage.CONTEXT, topics.context(), 0, "context", 0, 1, 1),
                new CausalPrefix.Fence(CausalPrefix.Stage.SHARD, topics.shards(), shard, "shards", 0, 3, 3)));
    }
}
