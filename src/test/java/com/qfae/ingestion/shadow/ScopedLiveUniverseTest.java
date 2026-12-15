package com.qfae.ingestion.shadow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

import com.qfae.instrument.client.MarketDataInstrumentClient;
import com.qfae.instrument.client.MarketDataInstrumentClient.UpstreamLiveScope;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.nio.file.Files;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.context.config.ConfigDataEnvironmentPostProcessor;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

class ScopedLiveUniverseTest {
    private static final ScopedLiveUniverse.DeploymentPolicy GENERIC = ScopedLiveUniverse.DeploymentPolicy.GENERIC;
    private static final Instant ANCHOR = Instant.parse("2026-03-02T05:00:00Z");
    @TempDir Path stateDirectory;

    @Test
    void selectingNiftyFirstIncludesTheExistingShadowWorkerProfile() {
        var env = new StandardEnvironment();
        env.setActiveProfiles("nifty-first");
        ConfigDataEnvironmentPostProcessor.applyTo(env);
        assertThat(env.getActiveProfiles()).contains("nifty-first", "shadow-worker");
        assertThat(env.getProperty("qfae.shadow.restricted-live")).isEqualTo("true");
        assertThat(env.getProperty("qfae.runtime.legacy-enabled")).isEqualTo("false");
        assertThat(env.getProperty("qfae.shadow.chain-causal-enabled")).isEqualTo("true");
    }

    @Test
    void singleUnderlyingRejectsDisabledShadowAndLegacyTriggers() {
        var env = new org.springframework.mock.env.MockEnvironment()
                .withProperty("qfae.shadow.deployment-policy", "SINGLE_UNDERLYING")
                .withProperty("qfae.runtime.legacy-enabled", "false")
                .withProperty("qfae.shadow.restricted-live", "true");
        assertThatThrownBy(() -> ShadowDeploymentPreflight.validate(env)).hasMessageContaining("restricted shadow");
        env.setProperty("qfae.shadow.enabled", "true");
        ShadowDeploymentPreflight.validate(env);
        env.setProperty("qfae.trigger.enabled", "true");
        assertThatThrownBy(() -> ShadowDeploymentPreflight.validate(env)).hasMessageContaining("legacy processing disabled");
    }

    @Test
    void sameShadowArtifactValidatesBankNiftyManifestAndRejectsWrongContextOrGatewayPolicy() throws Exception {
        var market = new PerformanceMarket(ANCHOR, 1, 2, 3, 3, false, 400, true);
        var bank = market.spots.getLast().binding();
        var nifty = market.spots.getFirst().binding();
        var vix = market.vix.binding();
        var policy = ScopedLiveUniverse.DeploymentPolicy.SINGLE_UNDERLYING;
        var scope = new ScopedLiveUniverse(Map.of("NIFTY BANK", bank.canonicalId()),
                Map.of("INDIA VIX", vix.canonicalId()), true, policy);
        var entries = market.manifest.entries().stream()
                .filter(e -> e.binding().underlyingId().equals(bank.canonicalId())
                        || e.binding().canonicalId().equals(vix.canonicalId()))
                .map(e -> {
                    var b = e.binding();
                    if (b.product() != CanonicalObservation.Product.SPOT) return e;
                    var renamed = new CanonicalObservation.Binding(b.canonicalId(), b.underlyingId(),
                            b.provider(), b.providerToken(), b.exchange(), b.segment(),
                            b.canonicalId().equals(vix.canonicalId()) ? "INDIA VIX" : "NIFTY BANK",
                            b.product(), b.expiry(), b.strike(), b.side(), b.tickSize(), b.lotSize(), b.specVersion());
                    return new ReferenceSnapshot.Entry(renamed, e.effectiveFrom(), e.effectiveTo(), e.knownAt(), e.expiresAt());
                }).toList();
        var manifest = new ReferenceSnapshot.Manifest(market.manifest.generation(), entries, market.manifest.sessions());
        var cuts = market.cuts.stream().filter(cut -> cut.underlying().equals(bank.canonicalId())).toList();
        var placements = market.plan.placements().entrySet().stream()
                .filter(p -> p.getKey().underlyingId().equals(bank.canonicalId()))
                .map(p -> new RoutingPlan.Placement(p.getKey(), p.getValue())).toList();
        var config = new ShadowConfiguration.Deployment(market.plan.epoch(), market.plan.partitions(),
                market.plan.strikeBucketWidth(), placements, manifest, Map.of(), cuts, List.of(), null, scope);
        var json = ShadowFoundationTest.JSON;
        var bytes = json.writeValueAsBytes(config);
        var roundTrip = json.readValue(bytes, ShadowConfiguration.Deployment.class);
        roundTrip.liveScope().validate(roundTrip);
        var digest = MbdcObservationDecoder.digest(bytes);
        ScopedLiveUniverse.requireMatchingGateway(digest, new UpstreamLiveScope(true, true, digest,
                "SINGLE_UNDERLYING"), policy);
        assertThatThrownBy(() -> ScopedLiveUniverse.requireMatchingGateway(digest,
                new UpstreamLiveScope(true, true, digest, null), policy))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new ScopedLiveUniverse(Map.of("NIFTY BANK", bank.canonicalId(), "NIFTY 50", nifty.canonicalId()),
                scope.context(), true, policy).validate(config)).hasMessageContaining("one primary");
        assertThatThrownBy(() -> new ScopedLiveUniverse(scope.underlyings(),
                Map.of("OTHER INDEX", vix.canonicalId()), true, policy).validate(config)).hasMessageContaining("INDIA VIX");
        var reference = new ReferenceSnapshot(manifest);
        var firstCut = cuts.getFirst().at(market.plan.epoch(), manifest.generation(), ANCHOR);
        var expected = reference.cohort(firstCut, CanonicalObservation.Product.OPTION);
        assertThat(expected).hasSize(6).allMatch(binding -> binding.underlyingId().equals(bank.canonicalId()));
        assertThat(reference.cohort(firstCut, CanonicalObservation.Product.SPOT)).extracting(
                CanonicalObservation.Binding::canonicalId).containsExactly(bank.canonicalId());
    }

    @Test
    void scopedManifestRetainsContextAndRejectsUnsubscribedDomainsOrSchedules() throws Exception {
        var single = new PerformanceMarket(ANCHOR, 2, 2, 11, 3, false, 400, true, 1);
        var dual = new PerformanceMarket(ANCHOR, 2, 2, 11, 3, false, 400, true);
        var spot = single.spots.getFirst().binding();
        var vix = single.vix.binding();
        var scope = new ScopedLiveUniverse(Map.of(spot.symbol(), spot.canonicalId()),
                Map.of(vix.symbol(), vix.canonicalId()), true);
        assertThat(single.all).hasSize(48);
        assertThat(dual.all).hasSize(95);
        assertThat(single.cuts).hasSize(2);
        scope.validate(deployment(single, single.manifest, single.cuts, scope));
        var extra = dual.cuts.stream().filter(cut -> !cut.underlying().equals(spot.canonicalId())).findFirst().orElseThrow();
        assertThatThrownBy(() -> scope.validate(deployment(single, single.manifest, List.of(single.cuts.getFirst(), extra), scope)))
                .isInstanceOf(IllegalArgumentException.class);
        var withoutContext = new ReferenceSnapshot.Manifest(single.manifest.generation(), single.manifest.entries().stream()
                .filter(row -> !row.binding().canonicalId().equals(vix.canonicalId())).toList(), single.manifest.sessions());
        assertThatThrownBy(() -> scope.validate(deployment(single, withoutContext, single.cuts, scope)))
                .isInstanceOf(IllegalArgumentException.class);
        var wrongUnderlying = new ReferenceSnapshot.Manifest(single.manifest.generation(),
                java.util.stream.Stream.concat(single.manifest.entries().stream(), dual.manifest.entries().stream()
                        .filter(row -> row.binding().underlyingId().equals(extra.underlying())
                                && row.binding().product() == CanonicalObservation.Product.OPTION)).toList(), single.manifest.sessions());
        assertThatThrownBy(() -> scope.validate(deployment(single, wrongUnderlying, single.cuts, scope)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("disabled live underlying");
    }

    @Test
    void observationFromDisabledDomainAdvancesOriginalSourceProgressWithoutRouting() throws Exception {
        var single = new PerformanceMarket(ANCHOR, 1, 2, 11, 3, false, 400, true, 1);
        var dual = new PerformanceMarket(ANCHOR, 1, 2, 11, 3, false, 400, true);
        var topics = ShadowTopology.Topics.from("qfae-shadow-single", single.plan.epoch());
        var json = ShadowFoundationTest.JSON;
        var topology = new ShadowTopology(json, single.reference, single.plan, topics,
                Clock.fixed(ANCHOR, ZoneOffset.UTC), new SimpleMeterRegistry(), "single-test", 8,
                Duration.ofMinutes(1)).build(ShadowFoundationTest.TICKS);
        var config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "qfae-scope-isolation-test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        config.put(StreamsConfig.STATE_DIR_CONFIG, stateDirectory.toString());
        try (var driver = new TopologyTestDriver(topology, config, ANCHOR)) {
            var input = driver.createInputTopic(ShadowFoundationTest.TICKS,
                    Serdes.String().serializer(), Serdes.ByteArray().serializer());
            var progress = driver.createOutputTopic(topics.progress(),
                    Serdes.String().deserializer(), Serdes.ByteArray().deserializer());
            var bank = dual.spots.getLast();
            input.pipeInput(bank.binding().canonicalId().toString(), dual.quote(bank, ANCHOR, 1).body(), ANCHOR);
            var rejected = json.readValue(progress.readValue(), ShadowTopology.Progress.class);
            assertThat(rejected.disposition()).isEqualTo(CanonicalObservation.Reason.MISSING_REFERENCE);
            assertThat(rejected.source().offset()).isZero();
            assertThat(progress.isEmpty()).isTrue();

            var option = single.options.getFirst();
            input.pipeInput(option.binding().canonicalId().toString(), single.quote(option, ANCHOR, 2).body(), ANCHOR);
            var routed = new java.util.ArrayList<ShadowTopology.Progress>();
            for (byte[] bytes : progress.readValuesToList()) {
                routed.add(json.readValue(bytes, ShadowTopology.Progress.class));
            }
            assertThat(routed).anySatisfy(decision -> {
                assertThat(decision.stage()).isEqualTo("shard");
                assertThat(decision.source().offset()).isEqualTo(1);
                assertThat(decision.disposition()).isEqualTo(CanonicalObservation.Reason.ACCEPTED);
            });
        }
    }

    @Test
    void gatewayMustBeActiveRestrictedAndPinnedToIdenticalManifestBytes() {
        String digest = "a".repeat(64);
        ScopedLiveUniverse.requireMatchingGateway(digest, new UpstreamLiveScope(true, true, digest, null), GENERIC);
        for (var mismatch : List.of(new UpstreamLiveScope(false, true, digest, null),
                new UpstreamLiveScope(true, false, digest, null), new UpstreamLiveScope(true, true, "b".repeat(64), null))) {
            assertThatThrownBy(() -> ScopedLiveUniverse.requireMatchingGateway(digest, mismatch, GENERIC))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("same restricted live manifest");
        }
        assertThatThrownBy(() -> ScopedLiveUniverse.requireMatchingGateway(digest, null, GENERIC))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void mismatchedGatewayRestResponseStopsShadowStartupBeforeSqlEpochPin() throws Exception {
        var market = new PerformanceMarket(ANCHOR, 2, 2, 11, 3, false, 400, true, 1);
        var spot = market.spots.getFirst().binding();
        var context = market.vix.binding();
        var scope = new ScopedLiveUniverse(Map.of(spot.symbol(), spot.canonicalId()),
                Map.of(context.symbol(), context.canonicalId()), true);
        var file = stateDirectory.resolve("manifest.json");
        var json = ShadowFoundationTest.JSON;
        Files.write(file, json.writeValueAsBytes(deployment(market, market.manifest, market.cuts, scope)));
        var settings = new ShadowConfiguration.Settings("unused:9092", "qfae-shadow-scope", file,
                stateDirectory, false, 1, 8, Duration.ofMinutes(1), 1_048_576, List.of(ShadowFoundationTest.TICKS));
        var builder = RestClient.builder().baseUrl("http://fixture");
        var server = MockRestServiceServer.bindTo(builder).build();
        server.expect(requestTo("http://fixture/api/v1/subscriptions/live-scope"))
                .andRespond(withSuccess("""
                        {"gateway":true,"restricted":true,"manifestSha256":"different"}
                        """, MediaType.APPLICATION_JSON));
        var sql = mock(JdbcTemplate.class);
        assertThatThrownBy(() -> new ShadowConfiguration().shadowMarketState(settings, json,
                new SimpleMeterRegistry(), new BrentImpliedVolatilitySolver(100, 1e-7, .0001, 5), sql,
                new MarketDataInstrumentClient(builder.build()), true, GENERIC, true, true, false,
                "", Duration.ofDays(7), Duration.ofMinutes(2), false, false))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("same restricted live manifest");
        verifyNoInteractions(sql);
        server.verify();
    }

    private static ShadowConfiguration.Deployment deployment(PerformanceMarket market, ReferenceSnapshot.Manifest references,
                                                             List<ChainCut.Automatic> schedules, ScopedLiveUniverse scope) {
        var placements = market.plan.placements().entrySet().stream()
                .map(p -> new RoutingPlan.Placement(p.getKey(), p.getValue())).toList();
        return new ShadowConfiguration.Deployment(market.plan.epoch(), market.plan.partitions(),
                market.plan.strikeBucketWidth(), placements, references, Map.of(), schedules, market.volatility, null, scope);
    }
}
