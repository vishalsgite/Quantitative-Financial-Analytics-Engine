package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.instrument.client.MarketDataInstrumentClient;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.AlignedOptionValuation;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.streams.Topology;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "qfae.shadow", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(ShadowConfiguration.Settings.class)
class ShadowConfiguration {
    @Value("${qfae.shadow.cut-evidence-limit:65536}")
    private int cutLimit=ShadowTopology.DEFAULT_CUT_LIMIT;

    @Value("${qfae.shadow.pending-bytes-per-task:67108864}")
    private long pendingBytes = ChainCutCoordinator.Budget.DEFAULT.pendingBytes();
    @Value("${qfae.shadow.quote-index-pages:" + ShardQuoteStore.DEFAULT_INDEX_PAGES + "}")
    private int quoteIndexPages = ShardQuoteStore.DEFAULT_INDEX_PAGES;
    @Value("${qfae.shadow.maintenance-rows:128}")
    private int maintenanceRows = ChainCutCoordinator.Budget.DEFAULT.sweepRows();

    // Optional transport-only tuning. No effect on the evidence, retention or scheduling policies.
    record Transport(int pollMs,int commitMs,int batchBytes,int lingerMs,int retryMs,
                     int fetchBytes,int fetchWaitMs,int pollRecords,boolean lz4) {
        Transport {
            if(pollMs<1 || pollMs>100 || commitMs<1 || commitMs>500 || batchBytes<1 || batchBytes>1048576 ||
                    lingerMs<0 || lingerMs>commitMs || retryMs<1 || retryMs>1000 || fetchBytes<1 || fetchBytes>1048576 ||
                    fetchWaitMs<1 || fetchWaitMs>500 || pollRecords<1 || pollRecords>1000)
                throw new IllegalArgumentException("Invalid bounded shadow transport settings");
        }
    }

    @ConfigurationProperties("qfae.shadow")
    record Settings(String bootstrapServers,
                    @DefaultValue("qfae-shadow") String namespace,
                    Path manifest,
                    @DefaultValue("./.qfae-streams") Path stateDirectory,
                    @DefaultValue("false") boolean bootstrapFromEarliest,
                    @DefaultValue("1") int threads,
                    @DefaultValue("32") int quoteHistory,
                    @DefaultValue("1h") Duration dedupRetention,
                    @DefaultValue("4294967296") long topicBudgetBytes,
                    @DefaultValue({"marketdata.ticks.normalized", "marketdata.candles.1m",
                            "marketdata.candles.5m", "marketdata.candles.15m", "marketdata.candles.corrected"})
                    List<String> sourceTopics, Transport transport) {
        Settings(String servers,String namespace,Path manifest,Path state,boolean earliest,int threads,int history,
                 Duration retention,long budget,List<String> topics) {
            this(servers,namespace,manifest,state,earliest,threads,history,retention,budget,topics,null);
        }
        @org.springframework.boot.context.properties.bind.ConstructorBinding
        Settings {
            if (bootstrapServers == null || bootstrapServers.isBlank() || manifest == null
                    || !namespace.matches("qfae-shadow[a-z0-9-]{0,35}") || threads < 1 || threads > 8
                    || quoteHistory < 1 || quoteHistory > 64 || dedupRetention.compareTo(Duration.ofMinutes(1)) < 0
                    || dedupRetention.compareTo(Duration.ofDays(2)) > 0
                    || topicBudgetBytes < 1_048_576L
                    || sourceTopics.isEmpty() || sourceTopics.stream().anyMatch(t -> !MbdcObservationDecoder.isObservationTopic(t))
                    || sourceTopics.stream().distinct().count() != sourceTopics.size()) {
                throw new IllegalArgumentException("Invalid shadow runtime configuration");
            }
        }
    }

    record Deployment(String epoch, int partitions, BigDecimal strikeBucketWidth,
                      List<RoutingPlan.Placement> placements, ReferenceSnapshot.Manifest references,
                      Map<String, String> topicIds, List<ChainCut.Automatic> autoCuts,
                      List<VolatilityCutWork.Policy> volatilityWindows, LiveIvHistory.Policy ivHistory,
                      ScopedLiveUniverse liveScope, ChainCutAnalytics.Policy analytics) {
        Deployment(String epoch, int partitions, BigDecimal strikeBucketWidth,
                   List<RoutingPlan.Placement> placements, ReferenceSnapshot.Manifest references,
                   Map<String, String> topicIds, List<ChainCut.Automatic> autoCuts,
                   List<VolatilityCutWork.Policy> volatilityWindows, LiveIvHistory.Policy ivHistory,
                   ScopedLiveUniverse liveScope) {
            this(epoch, partitions, strikeBucketWidth, placements, references, topicIds, autoCuts,
                    volatilityWindows, ivHistory, liveScope, null);
        }
    }

    static ObjectMapper codec(ObjectMapper base) {
        return base.copy()
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Bean
    @DependsOnDatabaseInitialization
    ShadowRuntime shadowMarketState(Settings settings, ObjectMapper mapper, MeterRegistry metrics,
                                   BrentImpliedVolatilitySolver solver, JdbcTemplate jdbc,
                                   MarketDataInstrumentClient instrumentClient,
                                   @Value("${qfae.shadow.restricted-live:false}") boolean restrictedLive,
                                   @Value("${qfae.shadow.deployment-policy:GENERIC}") ScopedLiveUniverse.DeploymentPolicy deploymentPolicy,
                                   @Value("${qfae.shadow.chain-cuts-enabled:false}") boolean cutsEnabled,
                                   @Value("${qfae.shadow.chain-causal-enabled:false}") boolean causalEnabled,
                                   @Value("${qfae.shadow.reference-refresh-enabled:false}") boolean refreshEnabled,
                                   @Value("${qfae.shadow.reference-rate-series:}") String rateSeries,
                                   @Value("${qfae.shadow.reference-max-rate-age:PT168H}") Duration rateMaxAge,
                                   @Value("${qfae.shadow.reference-lease:PT2M}") Duration referenceLease,
                                   @Value("${qfae.shadow.candle-evidence-enabled:false}") boolean candleEvidenceEnabled,
                                   @Value("${qfae.shadow.volatility-certification-enabled:false}") boolean volatilityCertification) throws java.io.IOException {
        ObjectMapper json = codec(mapper);
        if (Files.size(settings.manifest()) > 8 * 1024 * 1024) {
            throw new IllegalArgumentException("Shadow deployment manifest exceeds 8 MiB");
        }
        byte[] manifest = Files.readAllBytes(settings.manifest());
        if (manifest.length > 8 * 1024 * 1024) {
            throw new IllegalArgumentException("Shadow deployment manifest exceeds 8 MiB");
        }
        Deployment config = json.readValue(manifest, Deployment.class);
        if (config.analytics() != null && config.analytics().providers() != null) {
            var policy = config.analytics().providers();
            policy.validate(config.references(),cutsEnabled);
            metrics.gauge("qfae.provider.configured",java.util.List.of(
                    io.micrometer.core.instrument.Tag.of("mode",policy.mode().name())),policy,p -> 1.0);
        }
        if (config.autoCuts() != null) {
            for (var schedule : config.autoCuts()) {
                var pricing = schedule.carry().pricing();
                if (pricing != null && (restrictedLive || refreshEnabled || !causalEnabled || !cutsEnabled
                        || json.writeValueAsBytes(schedule).length > ChainCut.MAX_ADMISSION_BYTES - 1024
                        || config.autoCuts().stream().filter(other -> ShadowReferenceRefresh.scopeName(other)
                                .equals(ShadowReferenceRefresh.scopeName(schedule))).count() != 1
                        || !pricing.underlying().equals(schedule.underlying()) || !pricing.expiry().equals(schedule.expiry())
                        || !pricing.generation().equals(config.references().generation()))) {
                    throw new IllegalArgumentException("Offline pricing requires a matching private causal deployment");
                }
            }
        }
        String manifestDigest = MbdcObservationDecoder.digest(manifest);
        var routing = RoutingPlan.from(config.epoch(), config.partitions(), config.strikeBucketWidth(), config.placements());
        var references = new ReferenceSnapshot(config.references());
        routing.validateReferences(config.references());
        if (!restrictedLive && deploymentPolicy != ScopedLiveUniverse.DeploymentPolicy.GENERIC) {
            throw new IllegalArgumentException("SINGLE_UNDERLYING requires a restricted live manifest");
        }
        if (restrictedLive != (config.liveScope() != null)) {
            throw new IllegalArgumentException("Restricted live profile and manifest scope must be selected together");
        }
        if (restrictedLive) {
            if (!cutsEnabled || !causalEnabled || !routing.exactDomains()) {
                throw new IllegalArgumentException("Restricted live scope requires causal cuts and exact expiry routing");
            }
            if (config.liveScope().deploymentPolicy() != deploymentPolicy) {
                throw new IllegalArgumentException("Configured deployment policy disagrees with the pinned live manifest");
            }
            config.liveScope().validate(config);
            ScopedLiveUniverse.requireMatchingGateway(manifestDigest, instrumentClient.fetchLiveScope(), deploymentPolicy);
        }
        var topics = ShadowTopology.Topics.from(settings.namespace(), config.epoch());
        // Include state-shaping policies so inconsistent workers cannot share an active epoch.
        String fingerprint = MbdcObservationDecoder.digest(json.writeValueAsBytes(List.of(
                "source-event-dedup-v3|candle-correction-lineage-v1|contract-clock-v2", manifestDigest, settings.quoteHistory(), settings.dedupRetention().toMillis(),
                settings.sourceTopics().stream().sorted().toList())));
        if (cutsEnabled) fingerprint = MbdcObservationDecoder.digest((fingerprint + "|chain-cuts-v10|" + causalEnabled + "|" + cutLimit
                + "|" + CutIdentity.hash(solver.numericalPolicy()))
                .getBytes(java.nio.charset.StandardCharsets.UTF_8));
        if (refreshEnabled) {
            if (!cutsEnabled || !causalEnabled) throw new IllegalArgumentException("Reference refresh requires causal cuts");
            fingerprint = CutIdentity.hash(fingerprint, "managed-reference-v2", rateSeries);
            if (routing.exactDomains()) {
                fingerprint = CutIdentity.hash(fingerprint, "managed-reference-freshness", rateMaxAge, referenceLease);
            }
        }
        if (candleEvidenceEnabled) {
            if (!cutsEnabled) throw new IllegalArgumentException("Candle evidence requires shadow cuts");
            fingerprint = CutIdentity.hash(fingerprint, "bounded-candle-evidence-v1");
        }
        var volatility = config.volatilityWindows() == null ? List.<VolatilityCutWork.Policy>of() : config.volatilityWindows();
        if (volatilityCertification) {
            if (!cutsEnabled) throw new IllegalArgumentException("Volatility certification requires shadow cuts");
            VolatilitySourceAttestor.requiredTopics(volatility, settings.sourceTopics());
            fingerprint = CutIdentity.hash(fingerprint, "volatility-source-certification-v2");
        }
        var builder = new ShadowTopology(json, references, routing, topics, Clock.systemUTC(), metrics,
                fingerprint, settings.quoteHistory(), settings.dedupRetention());
        builder.quoteIndexPages(quoteIndexPages);
        var budget = new ChainCutCoordinator.Budget(pendingBytes, maintenanceRows);
        if (cutsEnabled) {
            builder.cutEvidenceLimit(cutLimit);
            builder.maintenanceBatch(budget.sweepRows());
        }
        var sourceTopics = settings.sourceTopics().toArray(String[]::new);
        var additional = cutsEnabled ? ShadowTopology.CutTopics.from(settings.namespace(), config.epoch()) : null;
        Topology topology = cutsEnabled ? builder.buildCuts(additional, new ChainCutCoordinator(new AlignedOptionValuation(solver),
                        config.ivHistory() == null ? LiveIvHistory.DEFAULT : config.ivHistory(),
                        config.analytics() == null ? ChainCutAnalytics.Policy.defaults() : config.analytics(), budget),
                config.autoCuts() == null ? List.of() : config.autoCuts(),
                volatility, causalEnabled, candleEvidenceEnabled, volatilityCertification, sourceTopics)
                : builder.build(sourceTopics);
        pinRoutingEpoch(jdbc, settings.namespace(), routing.epoch(), fingerprint);
        if (additional != null) registerScopes(jdbc, settings.namespace(), additional.observations(), config, refreshEnabled);
        var owned = new java.util.ArrayList<>(additional == null ? List.<String>of() : additional.all());
        if (candleEvidenceEnabled) owned.add(owned.size() - 1, additional.candleEvidence());
        if (volatilityCertification) owned.add(owned.size() - 1, additional.volatilityCertified());
        return new ShadowRuntime(settings, routing, topics, topology, metrics, owned,
                config.topicIds() == null ? Map.of() : config.topicIds(), config);
    }

    static void pinRoutingEpoch(JdbcTemplate jdbc, String namespace, String epoch, String fingerprint) {
        jdbc.update("""
                INSERT INTO shadow_routing_epoch_contract(namespace, routing_epoch, fingerprint)
                VALUES (?, ?, ?) ON CONFLICT (namespace, routing_epoch) DO NOTHING
                """, namespace, epoch, fingerprint);
        String pinned = jdbc.queryForObject("""
                SELECT fingerprint FROM shadow_routing_epoch_contract WHERE namespace = ? AND routing_epoch = ?
                """, String.class, namespace, epoch);
        if (!fingerprint.equals(pinned)) {
            throw new IllegalStateException("Routing epoch already belongs to an incompatible manifest or policy");
        }
    }

    static void registerScopes(JdbcTemplate jdbc, String namespace, String topic, Deployment deployment, boolean managed) {
        var configured = managed && deployment.autoCuts() != null
                ? deployment.autoCuts().stream().map(ShadowReferenceRefresh::scopeName).collect(java.util.stream.Collectors.toSet())
                : java.util.Set.<String>of();
        var scopes = deployment.references().entries().stream()
                .filter(entry -> entry.binding().product() == CanonicalObservation.Product.OPTION)
                .map(entry -> {
                    var binding = entry.binding();
                    return binding.underlyingId() + "/" + binding.exchange() + "/" + binding.segment() + "/" + entry.expiresAt();
                }).distinct().sorted().toList();
        var rows = scopes.stream().map(scope -> new Object[]{namespace, scope, topic + "|" + scope,
                configured.contains(scope) ? "MANAGED" : "UNMANAGED"}).toList();
        jdbc.batchUpdate("""
                INSERT INTO shadow_scope_authority(namespace, logical_scope, projected_scope, reference_mode)
                VALUES (?, ?, ?, ?) ON CONFLICT (namespace, logical_scope) DO NOTHING
                """, rows);
    }
}
