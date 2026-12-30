package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;

final class ShadowTopology {
    static final String SEEN = "source-identities-v1";
    static final String CANDLES = "candle-versions-v1";
    static final String TIMELINES = "quote-timelines-v1";
    static final String QUOTE_COUNTS = "quote-counts-v1";
    static final String PROGRESS = "route-progress-v1";
    static final String CONTEXT = "context-latest-v1";
    static final String DIRTY_CUTS = "dirty-chain-cuts-v1";
    private static final List<String> STAGES = List.of("ingress", "router", "context", "shard");
    private static final List<String> PROCESSORS = List.of("decode-v1", "route-v1", "context-owner-v1", "shard-owner-v1");
    private static final Duration CANDLE_RETENTION = Duration.ofDays(7);
    private static final String DAILY_CANDLES = "daily-candle-versions-v1";
    private static final String DAILY_CALENDAR = "daily-calendar-watch-v1";
    private static final Duration CALENDAR_RECHECK = Duration.ofMinutes(5);
    private static final int MAX_CALENDAR_WATCHES = 512;
    private static final Duration DAILY_RETENTION = Duration.ofDays(64);
    static final String EVIDENCE_HEADER = "qfae-candle-evidence-v1";
    static final String AUTOMATIC_ADMISSION_HEADER = "qfae-automatic-admission-v1";
    static final String AUTOMATIC_SLOT_HEADER = "qfae-automatic-slot-v1";

    record Topics(String journal, String rejected, String context, String shards, String progress) {
        static Topics from(String namespace, String epoch) {
            String prefix = namespace + ".v1." + epoch + ".";
            return new Topics(prefix + "journal", prefix + "disposition", prefix + "context",
                    prefix + "shard-input", prefix + "progress");
        }
        java.util.List<String> all() {
            return java.util.List.of(journal, rejected, context, shards, progress);
        }
    }
    record Coordinate(String topic, int partition, long offset) {}
    record CutTopics(String requests, String work, String lifecycle, String admissions, String certified,
                     String volatilityWork, String volatility, String contracts, String observations) {
        static CutTopics from(String namespace, String epoch) {
            String prefix = namespace + ".v1." + epoch + ".";
            return new CutTopics(prefix + "cut-requests", prefix + "cut-work", prefix + "cut-lifecycle",
                    prefix + "cut-admit", prefix + "cut-certified", prefix + "volatility-work",
                    prefix + "v2-realized", prefix + "v2-contract", prefix + "v2-chain");
        }
        List<String> all() { return List.of(requests, work, lifecycle, admissions, certified, volatilityWork, volatility, contracts, observations); }
        String candleEvidence() { return volatilityWork.replaceFirst("volatility-work$", "candle-evidence"); }
        String volatilityCertified() { return volatilityWork.replaceFirst("volatility-work$", "volatility-certified"); }
    }
    record CutLifecycle(String requestId, String stage, String disposition, String reason, Coordinate position) {}
    record Progress(int version, String stage, String epoch, Coordinate position, Coordinate upstream,
                    Coordinate source, UUID observationId, String route, Reason disposition) {}
    record Routed(int version, String planFingerprint, CanonicalObservation observation,
                  Coordinate contextVersion, Coordinate routerVersion) {}
    record JournalEntry(int version, String planFingerprint, CanonicalObservation observation) {}
    record Seen(String fingerprint) {}
    record AutomaticSlot(int policy, long second, String fingerprint) {}
    record StoredBar(int sequence, UUID correctionId, Candle original, Candle current, String reason, Instant appliedAt,
                     Coordinate source, UUID observationId, CanonicalObservation latest, boolean conflicting) {
        boolean sameRevision(StoredBar other) {
            return sequence == other.sequence && java.util.Objects.equals(correctionId, other.correctionId)
                    && (original == null ? other.original == null
                        : other.original != null && VolatilityCutWork.sameCandle(original, other.original))
                    && VolatilityCutWork.sameCandle(current, other.current)
                    && java.util.Objects.equals(reason, other.reason) && java.util.Objects.equals(appliedAt, other.appliedAt);
        }
    }

    private final ObjectMapper json;
    private final ObjectMapper observationWire;
    private final WireMemo<JournalEntry> journals;
    private final WireMemo<Routed> routes;
    private final MbdcObservationDecoder decoder;
    private final RoutingPlan plan;
    private final Topics topics;
    private final Clock clock;
    private final MeterRegistry metrics;
    private final String fingerprint;
    private final int history;
    static final int DEFAULT_CUT_LIMIT = 65_536;
    private int cutLimit = DEFAULT_CUT_LIMIT;
    private Duration protection;
    private int maintenanceBatch = ChainCutCoordinator.Budget.DEFAULT.sweepRows();

    private int quoteIndexPages = ShardQuoteStore.DEFAULT_INDEX_PAGES;

    void quoteIndexPages(int pages) {
        quoteIndexPages = ShardQuoteStore.validatePages(pages);
    }

    void maintenanceBatch(int size) {
        maintenanceBatch = size;
    }

    void cutEvidenceLimit(int limit) {
        if (limit < history) throw new IllegalArgumentException("Insufficient cut evidence limit");
        cutLimit = limit;
    }
    private final Duration dedupRetention;
    private final boolean diagnosticTiming;
    private final Map<UUID, List<RoutingPlan.Shard>> contextTargets;
    private final Map<String, RoutingPlan.Shard> shardsByRoute;
    private final ReferenceSnapshot references;
    private CutTopics cutTopics;
    private boolean candleEvidence;
    private boolean volatilityCertification;
    private boolean dailyWindows;
    private List<ChainCut.Automatic> autoCuts = List.of();
    private Map<UUID, List<Integer>> autoByUnderlying = Map.of();
    private List<java.util.Optional<RoutingPlan.Shard>> automaticOwners = List.of();
    private boolean causalAutomatic;
    private Map<UUID, List<VolatilityCutWork.Policy>> volatilityPolicies = Map.of();

    ShadowTopology(ObjectMapper json, ReferenceSnapshot references, RoutingPlan plan, Topics topics,
                   Clock clock, MeterRegistry metrics, String fingerprint, int history, Duration dedupRetention) {
        this(json, references, plan, topics, clock, metrics, fingerprint, history, dedupRetention, false);
    }

    ShadowTopology(ObjectMapper json, ReferenceSnapshot references, RoutingPlan plan, Topics topics,
                   Clock clock, MeterRegistry metrics, String fingerprint, int history, Duration dedupRetention,
                   boolean diagnosticTiming) {
        this(json, references, plan, topics, clock, metrics, fingerprint, history, dedupRetention, diagnosticTiming, json);
    }

    // The serving factory uses the JSON constructor. The isolated benchmark supplies its own private wire mapper.
    ShadowTopology(ObjectMapper json, ReferenceSnapshot references, RoutingPlan plan, Topics topics,
                   Clock clock, MeterRegistry metrics, String fingerprint, int history, Duration dedupRetention,
                   boolean diagnosticTiming, ObjectMapper observationWire) {
        this.json = json;
        this.observationWire = observationWire;
        // Only memoize this topology's own canonical JSON quotes. The binary
        // benchmark and alternate codecs always execute their own round trip.
        int entries = observationWire == json ? history * ShardQuoteStore.DEFAULT_INDEX_PAGES : 0;
        journals = new WireMemo<>(entries, ChainCut.MAX_ADMISSION_BYTES);
        routes = new WireMemo<>(entries, ChainCut.MAX_ADMISSION_BYTES);
        this.references = references;
        this.decoder = new MbdcObservationDecoder(json, references);
        this.plan = plan;
        this.topics = topics;
        this.clock = clock;
        this.metrics = metrics;
        this.fingerprint = fingerprint;
        this.history = history;
        this.dedupRetention = dedupRetention;
        this.diagnosticTiming = diagnosticTiming;
        this.contextTargets = plan.placements().keySet().stream()
                .sorted(java.util.Comparator.comparing(RoutingPlan.Shard::key))
                .collect(Collectors.groupingBy(RoutingPlan.Shard::underlyingId));
        this.shardsByRoute = plan.placements().keySet().stream()
                .collect(Collectors.toUnmodifiableMap(plan::route, shard -> shard));
    }

    Topology buildCuts(CutTopics additions, ChainCutCoordinator coordinator, String... sources) {
        return buildCuts(additions, coordinator, List.of(), List.of(), false, sources);
    }

    Topology buildCuts(CutTopics additions, ChainCutCoordinator coordinator, List<ChainCut.Automatic> schedules,
                       List<VolatilityCutWork.Policy> volatility, boolean causal, String... sources) {
        return buildCuts(additions, coordinator, schedules, volatility, causal, false, sources);
    }

    Topology buildCuts(CutTopics additions, ChainCutCoordinator coordinator, List<ChainCut.Automatic> schedules,
                       List<VolatilityCutWork.Policy> volatility, boolean causal, boolean candleEvidence, String... sources) {
        return buildCuts(additions, coordinator, schedules, volatility, causal, candleEvidence, false, sources);
    }

    Topology buildCuts(CutTopics additions, ChainCutCoordinator coordinator, List<ChainCut.Automatic> schedules,
                       List<VolatilityCutWork.Policy> volatility, boolean causal, boolean candleEvidence,
                       boolean volatilityCertification, String... sources) {
        cutTopics = additions;
        var chainPolicy=coordinator.policy();
        Duration span=chainPolicy.pricing().maxOptionAge().plus(chainPolicy.baselineAge()).plusNanos(1);
        Duration contextAge=chainPolicy.pricing().maxContextAge();
        protection=ChainCut.REVISION_DEADLINE.plus(span.compareTo(contextAge)>0 ? span : contextAge);
        this.candleEvidence = candleEvidence;
        this.volatilityCertification = volatilityCertification;
        dailyWindows = volatility.stream().anyMatch(policy -> "ONE_DAY".equals(policy.timeFrame()));
        if (dailyWindows && !candleEvidence) throw new IllegalArgumentException("Daily windows require verified calendar evidence");
        autoCuts = List.copyOf(schedules);
        if (autoCuts.size() > 64) throw new IllegalArgumentException("Too many automatic cut policies");
        autoByUnderlying = java.util.stream.IntStream.range(0, autoCuts.size()).boxed()
                .collect(Collectors.groupingBy(i -> autoCuts.get(i).underlying()));
        causalAutomatic = causal && !autoCuts.isEmpty();
        if (causalAutomatic || plan.exactDomains()) {
            automaticOwners = autoCuts.stream().map(schedule -> contextTargets
                    .getOrDefault(schedule.underlying(), List.of()).stream()
                    .filter(shard -> shard.matches(schedule.underlying(), schedule.exchange(), schedule.segment(), schedule.expiry()))
                    .findFirst()).toList();
            if (plan.exactDomains() && automaticOwners.stream().anyMatch(java.util.Optional::isEmpty)) {
                throw new IllegalArgumentException("Automatic policy has no exact domain placement");
            }
        }
        volatilityPolicies = volatility.stream().collect(Collectors.groupingBy(VolatilityCutWork.Policy::instrument));
        if (volatility.size() > 64 || volatility.size() != volatility.stream().distinct().count()
                || volatilityPolicies.values().stream().anyMatch(policies -> policies.size() > 4)) {
            throw new IllegalArgumentException("Too many live volatility policies");
        }
        Topology topology = build(sources);
        if (candleEvidence) topology.addSink("candle-evidence-v1", additions.candleEvidence(),
                Serdes.String().serializer(), Serdes.ByteArray().serializer(), this::partition, "shard-owner-v1");
        if (candleEvidence || !volatilityPolicies.isEmpty()) {
            topology.addSink("volatility-intent-lifecycle-v1", additions.lifecycle(), Serdes.String().serializer(),
                    Serdes.ByteArray().serializer(), "shard-owner-v1");
        }
        if (dailyWindows) topology.addStateStore(Stores.windowStoreBuilder(Stores.persistentWindowStore(DAILY_CANDLES,
                DAILY_RETENTION, Duration.ofMillis(1), false), Serdes.String(), Serdes.ByteArray()), "shard-owner-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(DAILY_CALENDAR),
                        Serdes.String(), Serdes.ByteArray()), "shard-owner-v1");
        if (!volatilityPolicies.isEmpty()) {
            String[] volatilityInputs = volatilityCertification
                    ? new String[]{additions.volatilityWork(), additions.volatilityCertified()}
                    : new String[]{additions.volatilityWork()};
            topology.addSink("volatility-work-v1", additions.volatilityWork(), Serdes.String().serializer(),
                            Serdes.ByteArray().serializer(), "shard-owner-v1")
                    .addSource("volatility-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(),
                            volatilityInputs)
                    .addProcessor("realized-volatility-v1", () -> new VolatilityCutWork(json, clock, metrics,
                            volatilityCertification ? additions.volatilityCertified() : null), "volatility-source-v1")
                    .addStateStore(Stores.windowStoreBuilder(Stores.persistentWindowStore(VolatilityCutWork.REVISIONS,
                                    VolatilityCutWork.revisionRetention(), Duration.ofMillis(1), false),
                            Serdes.String(), Serdes.ByteArray()), "realized-volatility-v1")
                    .addSink("volatility-shadow-v2", additions.volatility(), Serdes.String().serializer(),
                            Serdes.ByteArray().serializer(), "realized-volatility-v1")
                    .addSink("volatility-lifecycle-v1", additions.lifecycle(), Serdes.String().serializer(),
                            Serdes.ByteArray().serializer(), "realized-volatility-v1");
        }
        if (!autoCuts.isEmpty()) {
            topology.addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(DIRTY_CUTS),
                            Serdes.String(), Serdes.Long()), "shard-owner-v1")
                    .addSink("automatic-cut-v1", causal ? additions.admissions() : additions.requests(),
                            Serdes.String().serializer(), Serdes.ByteArray().serializer(), "shard-owner-v1");
        }
        if (causalAutomatic) {
            topology.addSink("automatic-slot-owner-v1", topics.shards(), Serdes.String().serializer(),
                    Serdes.ByteArray().serializer(), this::partition, "shard-owner-v1");
        }
        topology.addSource("cut-requests-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(),
                        additions.requests(), additions.certified())
                .addProcessor("capture-cut-v1", () -> new CutCapture(coordinator.policy()), "cut-requests-v1")
                .connectProcessorAndStateStores("capture-cut-v1", TIMELINES, PROGRESS)
                .addSink("cut-fanout-v1", additions.requests(), Serdes.String().serializer(), Serdes.ByteArray().serializer(),
                        this::partition, "capture-cut-v1")
                .addSink("certified-cut-fanout-v1", additions.certified(), Serdes.String().serializer(),
                        Serdes.ByteArray().serializer(), this::partition, "capture-cut-v1")
                .addSink("cut-work-v1", additions.work(), Serdes.String().serializer(), Serdes.ByteArray().serializer(),
                        "capture-cut-v1")
                .addSink("cut-capture-lifecycle-v1", additions.lifecycle(), Serdes.String().serializer(),
                        Serdes.ByteArray().serializer(), "capture-cut-v1")
                .addSource("cut-work-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(),
                        additions.work())
                .addProcessor("coordinate-cut-v1", () -> coordinator.worker(json, clock, metrics, additions.observations(), additions.contracts()),
                        "cut-work-source-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(ChainCutCoordinator.PENDING),
                        Serdes.String(), Serdes.ByteArray()), "coordinate-cut-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(ChainCutCoordinator.PRIOR),
                        Serdes.String(), Serdes.ByteArray()), "coordinate-cut-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(LiveIvHistory.STORE),
                        Serdes.String(), Serdes.ByteArray()), "coordinate-cut-v1")
                .addStateStore(Stores.windowStoreBuilder(Stores.persistentWindowStore(ChainCutCoordinator.FINISHED,
                        Duration.ofMinutes(5), Duration.ofMillis(1), false), Serdes.String(), Serdes.ByteArray()),
                        "coordinate-cut-v1")
                .addStateStore(Stores.windowStoreBuilder(Stores.persistentWindowStore(ChainCutCoordinator.REVISIONS,
                        Duration.ofMinutes(5), Duration.ofMillis(1), false), Serdes.String(), Serdes.ByteArray()),
                        "coordinate-cut-v1")
                .addSink("chain-shadow-v2", additions.observations(), Serdes.String().serializer(),
                        Serdes.ByteArray().serializer(), "coordinate-cut-v1")
                .addSink("contract-shadow-v2", additions.contracts(), Serdes.String().serializer(),
                        Serdes.ByteArray().serializer(), "coordinate-cut-v1")
                .addSink("cut-worker-lifecycle-v1", additions.lifecycle(), Serdes.String().serializer(),
                        Serdes.ByteArray().serializer(), "coordinate-cut-v1");
        return topology;
    }

    Topology build(String... sources) {
        Topology topology = new Topology()
                .addSource("mbdc-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(), sources)
                .addProcessor("decode-v1", Ingress::new, "mbdc-source-v1")
                .addSink("journal-v1", topics.journal(), Serdes.String().serializer(), Serdes.ByteArray().serializer(), "decode-v1")
                .addSource("canonical-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(), topics.journal())
                .addProcessor("route-v1", Router::new, "canonical-source-v1")
                .addSink("context-sink-v1", topics.context(), Serdes.String().serializer(), Serdes.ByteArray().serializer(), "route-v1")
                .addSource("context-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(), topics.context())
                .addProcessor("context-owner-v1", ContextOwner::new, "context-source-v1")
                .addSink("router-shards-v1", topics.shards(), Serdes.String().serializer(), Serdes.ByteArray().serializer(),
                        this::partition, "route-v1")
                .addSink("context-shards-v1", topics.shards(), Serdes.String().serializer(), Serdes.ByteArray().serializer(),
                        this::partition, "context-owner-v1")
                .addSource("shard-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(), topics.shards())
                .addProcessor("shard-owner-v1", ShardOwner::new, "shard-source-v1")
                .addSink("disposition-v1", topics.rejected(), Serdes.String().serializer(), Serdes.ByteArray().serializer(), "decode-v1");
        for (int i = 0; i < STAGES.size(); i++) {
            String stage = STAGES.get(i);
            String processor = PROCESSORS.get(i);
            topology.addSink(stage + "-progress-v1", topics.progress(), Serdes.String().serializer(),
                            Serdes.ByteArray().serializer(), processor)
                    .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(epochStoreName(stage)),
                            Serdes.String(), Serdes.String()), processor);
        }
        return topology
                .addStateStore(Stores.windowStoreBuilder(Stores.persistentWindowStore(SEEN, dedupRetention,
                        Duration.ofMillis(1), false), Serdes.String(), Serdes.ByteArray()), "route-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(CONTEXT),
                        Serdes.String(), Serdes.ByteArray()), "context-owner-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(TIMELINES),
                        Serdes.String(), Serdes.ByteArray()), "shard-owner-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(QUOTE_COUNTS),
                        Serdes.String(), Serdes.Long()), "shard-owner-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(PROGRESS),
                        Serdes.String(), Serdes.Long()), "shard-owner-v1")
                .addStateStore(Stores.windowStoreBuilder(Stores.persistentWindowStore(CANDLES, CANDLE_RETENTION,
                        Duration.ofMillis(1), false), Serdes.String(), Serdes.ByteArray()), "shard-owner-v1");
    }

    static String epochStoreName(String stage) {
        return stage + "-epoch-contract-v1";
    }

    private Integer partition(String topic, String key, byte[] value, int partitionCount) {
        int partition = Integer.parseInt(key.substring(0, key.indexOf('|')));
        if (partitionCount != plan.partitions() || partition < 0 || partition >= partitionCount) {
            throw new IllegalStateException("Shadow route does not match topic partitions");
        }
        return partition;
    }

    private abstract class Stage extends ContextualProcessor<String, byte[], String, byte[]> {
        private final String stage;
        private KeyValueStore<String, String> epochStore;
        private final io.micrometer.core.instrument.Timer routeEncode;
        private final io.micrometer.core.instrument.Timer serviceTime;

        Stage(String stage) {
            this.stage = stage;
            routeEncode = metrics.timer("qfae.shadow.route.encode", "stage", stage);
            serviceTime = diagnosticTiming ? metrics.timer("qfae.shadow.stage.service", "stage", stage) : null;
        }

        @Override
        public final void process(Record<String, byte[]> record) {
            if (serviceTime == null) processRecord(record);
            else serviceTime.record(() -> processRecord(record));
        }

        abstract void processRecord(Record<String, byte[]> record);

        @Override
        public void init(ProcessorContext<String, byte[]> context) {
            super.init(context);
            epochStore = context.getStateStore(epochStoreName(stage));
            // Task restore precedes first processing; validation also occurs after restore.
        }

        void verifyEpoch() {
            String restored = epochStore.get("fingerprint");
            if (restored == null) {
                epochStore.put("fingerprint", fingerprint);
            } else if (!fingerprint.equals(restored)) {
                throw new IllegalStateException("Routing or reference contract changed within the same shadow epoch");
            }
        }

        Coordinate coordinate() {
            RecordMetadata metadata = context().recordMetadata().orElseThrow();
            return new Coordinate(metadata.topic(), metadata.partition(), metadata.offset());
        }

        void send(String sink, String key, Object value, long timestamp) {
            var mapper = value instanceof JournalEntry ? observationWire : json;
            byte[] encoded = encode(mapper, value);
            if (value instanceof JournalEntry entry && entry.observation().body() instanceof Quote)
                journals.remember(encoded, entry);
            context().forward(new Record<>(key, encoded, timestamp), sink);
        }

        void progress(String route, Coordinate upstream, Coordinate source, UUID observationId,
                      Reason disposition, long timestamp) {
            Coordinate position = coordinate();
            send(stage + "-progress-v1", stage + "/" + position.topic() + "/" + position.partition() + "/" + route,
                    new Progress(1, stage, plan.epoch(), position, upstream, source, observationId, route, disposition), timestamp);
            metrics.counter("qfae.shadow.outcomes", "stage", stage, "reason", disposition.name()).increment();
        }

        void route(List<RoutingPlan.Shard> shards, CanonicalObservation observation, Coordinate contextVersion, long ts) {
            if (shards.isEmpty()) return;
            var routed = new Routed(1, fingerprint, observation, contextVersion, coordinate());
            byte[] payload = routeEncode.record(() -> encode(observationWire, routed));
            if (observation.body() instanceof Quote) routes.remember(payload, routed);
            for (var shard : shards) {
                context().forward(new Record<>(plan.route(shard), payload, ts), stage + "-shards-v1");
            }
            metrics.counter("qfae.shadow.routed", "kind", contextVersion == null ? "option" : "context").increment(shards.size());
        }
    }

    private final class Ingress extends Stage {
        Ingress() {
            super("ingress");
        }

        @Override
        void processRecord(Record<String, byte[]> record) {
            verifyEpoch();
            Coordinate source = coordinate();
            Instant at = clock.instant();
            var result = metrics.timer("qfae.shadow.decode").record(() -> decoder.decode(
                    new MbdcObservationDecoder.Input(source.topic(), source.partition(), source.offset(),
                            record.key(), record.timestamp()), record.value(), at));
            if (result.observation() != null) {
                var observation = result.observation();
                send("journal-v1", observation.source().eventId().toString(),
                        new JournalEntry(1, fingerprint, observation), record.timestamp());
                progress("", source, source, observation.id(), observation.quality().reason(), record.timestamp());
            } else {
                send("disposition-v1", source.topic() + "/" + source.partition() + "/" + source.offset(),
                        result.disposition(), record.timestamp());
                progress("", source, source, null, result.disposition().reason(), record.timestamp());
            }
        }
    }

    private final class Router extends Stage {
        private WindowStore<String, byte[]> seen;

        Router() {
            super("router");
        }

        @Override
        public void init(ProcessorContext<String, byte[]> context) {
            super.init(context);
            seen = context.getStateStore(SEEN);
        }

        @Override
        void processRecord(Record<String, byte[]> record) {
            verifyEpoch();
            CanonicalObservation observation = journalObservation(record.value());
            var source = observation.source();
            Coordinate original = new Coordinate(source.topic(), source.partition(), source.offset());
            if (!source.eventId().toString().equals(record.key())) {
                throw new IllegalStateException("Journal record is not keyed by source event UUID");
            }
            Reason decision = apply(observation, record.timestamp(), record.value());
            progress("", original, original, observation.id(), decision, record.timestamp());
        }

        private Reason apply(CanonicalObservation observation, long ts, byte[] journal) {
            String key = observation.source().eventId().toString();
            var clocks = observation.clocks();
            String content = MbdcObservationDecoder.digest(encode(java.util.Arrays.asList(observation.instrument(),
                    observation.body(), clocks.marketAt(), clocks.exchangeAt(), clocks.lastTradeAt(),
                    clocks.providerAt(), clocks.upstreamReceivedAt(), clocks.upstreamPublishedAt(), clocks.source())));
            Instant knownAt = observation.clocks().knownAt();
            try (var versions = seen.fetch(key, knownAt.minus(dedupRetention), knownAt.plus(dedupRetention))) {
                if (versions.hasNext()) {
                    var previous = versions.next();
                    return read(previous.value, Seen.class).fingerprint().equals(content)
                            ? Reason.DUPLICATE : Reason.CONFLICTING_EVENT;
                }
            }
            seen.put(key, encode(new Seen(content)), knownAt.toEpochMilli());
            if (!observation.quality().eligible()) {
                return observation.quality().reason();
            }
            if (observation.instrument().product() == Product.OPTION) {
                RoutingPlan.Shard shard = plan.optionShard(observation.instrument(), observation.quality().effectiveExpiry());
                if (!plan.placements().containsKey(shard)) {
                    return Reason.MISSING_REFERENCE;
                }
                route(List.of(shard), observation, null, ts);
            } else {
                // The journal passed key, schema, epoch, identity and eligibility checks.
                // Only repartition the immutable record. Do not encode the same body again.
                context().forward(new Record<>(observation.instrument().underlyingId().toString(), journal, ts),
                        "context-sink-v1");
            }
            return Reason.ACCEPTED;
        }
    }

    private final class ContextOwner extends Stage {
        private static final int HOT_CONTEXTS = 256;
        private KeyValueStore<String, byte[]> latest;
        private final java.util.LinkedHashMap<String, CanonicalObservation> hot =
                new java.util.LinkedHashMap<>(64, .75f, true);
        private final io.micrometer.core.instrument.Timer restoreLookup = metrics.timer("qfae.shadow.context.cold.lookup");

        ContextOwner() {
            super("context");
        }

        @Override
        public void init(ProcessorContext<String, byte[]> context) {
            super.init(context);
            latest = context.getStateStore(CONTEXT);
            hot.clear();
        }

        @Override
        void processRecord(Record<String, byte[]> record) {
            verifyEpoch();
            CanonicalObservation observation = journalObservation(record.value());
            if (plan.exactDomains() && (!observation.instrument().underlyingId().toString().equals(record.key())
                    || observation.instrument().product() == Product.OPTION)) {
                throw new IllegalStateException("Wrong context partition key or instrument");
            }
            Coordinate version = coordinate();
            if (observation.body() instanceof Quote) {
                String key = observation.instrument().canonicalId().toString();
                var previous = hot.get(key);
                if (previous == null) {
                    previous = restoreLookup.record(() -> {
                        byte[] persisted = latest.get(key);
                        return persisted == null ? null : journalObservation(persisted);
                    });
                }
                if (previous == null || ShardHistory.ORDER.compare(observation, previous) > 0) {
                    latest.put(key, record.value());
                    previous = observation;
                }
                hot.put(key, previous);
                if (hot.size() > HOT_CONTEXTS) hot.pollFirstEntry();
            }
            route(contextTargets.getOrDefault(observation.instrument().underlyingId(), List.of()), observation, version,
                    record.timestamp());
            Coordinate source = origin(observation);
            progress(record.key(), source, source, observation.id(), Reason.ACCEPTED, record.timestamp());
        }
    }

    private record CalendarWatch(CandleEvidenceControl.Job job, Instant nextCheck) {}

    private final class ShardOwner extends Stage {
        // Adjacent context replicas in one task carry identical wire bytes. Never share a
        // mutable consumer buffer, an admission decision or a position across routes.
        private byte[] contextBytes;
        private Routed contextValue;
        private Routed decodeRoute(byte[] bytes) {
            if (contextBytes != null && java.util.Arrays.equals(contextBytes, bytes)) return contextValue;
            Routed decoded = routes.find(bytes);
            if (decoded == null) decoded = read(observationWire, bytes, Routed.class);
            else metrics.counter("qfae.shadow.wire.reused","stage","shard").increment();
            if (decoded.contextVersion() != null) {
                contextBytes = bytes.clone();
                contextValue = decoded;
            }
            return decoded;
        }

        private ShardQuoteStore quotes;
        private WindowStore<String, byte[]> candles;
        private WindowStore<String, byte[]> dailyCandles;
        private KeyValueStore<String, byte[]> calendarWatches;
        private String calendarCursor;
        private KeyValueStore<String, Long> prefixes;
        private KeyValueStore<String, Long> dirtyCuts;

        ShardOwner() {
            super("shard");
        }

        @Override
        public void init(ProcessorContext<String, byte[]> context) {
            super.init(context);
            contextBytes = null;
            contextValue = null;
            quotes = new ShardQuoteStore(context.getStateStore(TIMELINES), context.getStateStore(QUOTE_COUNTS),
                    history,Math.max(history,cutLimit),clock,protection,quoteIndexPages);
            if (protection != null) {
                context.schedule(Duration.ofSeconds(1), org.apache.kafka.streams.processor.PunctuationType.WALL_CLOCK_TIME,
                        ignored -> quotes.sweep(maintenanceBatch));
            }
            candles = context.getStateStore(CANDLES);
            if (dailyWindows) {
                dailyCandles = context.getStateStore(DAILY_CANDLES);
                calendarWatches = context.getStateStore(DAILY_CALENDAR);
                context.schedule(Duration.ofSeconds(30), org.apache.kafka.streams.processor.PunctuationType.WALL_CLOCK_TIME,
                        ignored -> refreshDailyCalendars());
            }
            prefixes = context.getStateStore(PROGRESS);
            if (!autoCuts.isEmpty()) {
                dirtyCuts = context.getStateStore(DIRTY_CUTS);
                context.schedule(Duration.ofMillis(250), org.apache.kafka.streams.processor.PunctuationType.WALL_CLOCK_TIME,
                        this::dispatchAutomatic);
            }
        }

        @Override
        void processRecord(Record<String, byte[]> record) {
            verifyEpoch();
            if (causalAutomatic && record.headers().lastHeader(AUTOMATIC_SLOT_HEADER) != null) {
                receiveAutomaticSlot(record);
                prefixes.put("shard-input", coordinate().offset() + 1);
                return;
            }
            if (candleEvidence && record.headers().lastHeader(EVIDENCE_HEADER) != null) {
                applyEvidence(record);
                prefixes.put("shard-input", coordinate().offset() + 1);
                return;
            }
            Routed routed = decodeRoute(record.value());
            if (routed.version() != 1 || !fingerprint.equals(routed.planFingerprint())
                    || partition(topics.shards(), record.key(), record.value(), plan.partitions()) != coordinate().partition()) {
                throw new IllegalStateException("Wrong shadow route epoch or partition");
            }
            var observation = routed.observation();
            var instrument = observation.instrument();
            requireObservation(observation);
            var shard = shardsByRoute.get(record.key());
            boolean matches = shard != null && (instrument.product() == Product.OPTION
                    ? routed.contextVersion() == null && shard.equals(plan.optionShard(instrument, observation.quality().effectiveExpiry()))
                    : routed.contextVersion() != null && topics.context().equals(routed.contextVersion().topic())
                            && shard.underlyingId().equals(instrument.underlyingId()));
            if (!matches || !observation.quality().eligible()) {
                throw new IllegalStateException("Observation cannot enter the selected shard");
            }
            String key = record.key() + "/" + instrument.canonicalId();
            Reason decision = apply(key, record.key(), observation, record.value());
            Coordinate position = coordinate();
            // This is the task's processed shard-topic position, not an upstream completeness watermark.
            prefixes.put("shard-input", position.offset() + 1);
            progress(record.key(), routed.routerVersion(), origin(observation), observation.id(),
                    decision, record.timestamp());
            if (dirtyCuts != null && observation.body() instanceof Quote
                    && (decision == Reason.ACCEPTED || decision == Reason.RETAINED_WITH_EVICTION)) {
                dirty(observation, shard);
            }
        }

        private void dirty(CanonicalObservation observation, RoutingPlan.Shard shard) {
            var instrument = observation.instrument();
            for (int index : autoByUnderlying.getOrDefault(instrument.underlyingId(), List.of())) {
                var schedule = autoCuts.get(index);
                if (!shard.matches(schedule.underlying(), schedule.exchange(), schedule.segment(), schedule.expiry())
                        || instrument.product() == Product.OPTION && !schedule.expiry().equals(observation.quality().effectiveExpiry())) continue;
                if (causalAutomatic && instrument.product() != Product.OPTION
                        && automaticOwners.get(index).filter(shard::equals).isEmpty()) continue;
                long epochSecond = observation.clocks().knownAt().getEpochSecond();
                long due = (Math.floorDiv(epochSecond, schedule.cadenceSeconds()) + 1) * schedule.cadenceSeconds();
                markSlot(Integer.toString(index), due, schedule.cadenceSeconds());
            }
        }

        // The key holds the newest observed boundary. Bit n represents demand n cadences
        // before it. A single boundary needs no mask. At >=2 s cadence even the oldest
        // live cut and the next boundary fit easily in one long (25 s deadline).
        private void markSlot(String key, long due, int cadence) {
            Long latest = dirtyCuts.get(key);
            if (latest == null) {
                dirtyCuts.put(key, due);
                return;
            }
            if (due == latest) return;
            String pending = key + "/pending";
            Long stored = dirtyCuts.get(pending);
            long mask = stored == null ? 1L : stored;
            long distance = Math.abs(due - latest) / cadence;
            if (due < latest) {
                if (distance >= Long.SIZE) {
                    expiredSlots(1);
                } else {
                    long updated = mask | (1L << distance);
                    if (mask != updated) dirtyCuts.put(pending, updated);
                }
                return;
            }
            long shifted = distance >= Long.SIZE ? 0 : mask << distance;
            int evicted = Long.bitCount(mask) - Long.bitCount(shifted);
            if (evicted > 0) expiredSlots(evicted);
            dirtyCuts.put(key, due);
            if (shifted != 0) dirtyCuts.put(pending, shifted | 1L);
            else if (stored != null) dirtyCuts.delete(pending);
        }

        private void expiredSlots(int count) {
            metrics.counter("qfae.shadow.cut.automatic", "result", "expired_optional_slot").increment(count);
        }

        private void dispatchAutomatic(long now) {
            verifyEpoch();
            for (int index = 0; index < autoCuts.size(); index++) {
                String key = Integer.toString(index);
                Long latest = dirtyCuts.get(key);
                if (latest == null) continue;
                var schedule = autoCuts.get(index);
                // A restored pre-R2 store may contain a second explicit boundary.
                // Recover only recorded demand, never fill the gap between endpoints.
                Long trailing = dirtyCuts.get(key + "/trailing");
                if (trailing != null) {
                    markSlot(key, trailing, schedule.cadenceSeconds());
                    dirtyCuts.delete(key + "/trailing");
                    latest = Math.max(latest, trailing);
                }
                String pending = key + "/pending";
                Long stored = dirtyCuts.get(pending);
                long mask = stored == null ? 1L : stored;
                Instant current = clock.instant();
                while (mask != 0) {
                    long oldest = Long.highestOneBit(mask);
                    long due = latest - (long) Long.numberOfTrailingZeros(oldest) * schedule.cadenceSeconds();
                    if (due > current.getEpochSecond()) break;
                    dispatchSlot(index, due, current, now);
                    mask ^= oldest;
                }
                if (mask == 0) dirtyCuts.delete(key);
                if (stored != null && mask != stored) {
                    if (mask <= 1) dirtyCuts.delete(pending);
                    else dirtyCuts.put(pending, mask);
                }
            }
        }

        private void dispatchSlot(int index, long due, Instant current, long now) {
            ChainCut cut;
            try {
                cut = autoCuts.get(index).at(plan.epoch(), references.generation(), Instant.ofEpochSecond(due));
            } catch (IllegalArgumentException expiredReference) {
                metrics.counter("qfae.shadow.cut.automatic", "result", "ineligible_reference").increment();
                return;
            }
            if (current.isAfter(cut.deadline())) expiredSlots(1);
            else if (causalAutomatic) routeAutomaticSlot(index, due, cut, now);
            else send("automatic-cut-v1", cut.scope(), cut, now);
        }

        private void routeAutomaticSlot(int index, long due, ChainCut cut, long timestamp) {
            automaticOwners.get(index).ifPresent(owner -> {
                if (plan.placements().get(owner) == context().taskId().partition()) {
                    admitAutomaticSlot(index, due, cut, timestamp);
                } else {
                    var headers = new RecordHeaders().add(AUTOMATIC_SLOT_HEADER, new byte[] {1});
                    context().forward(new Record<>(plan.route(owner), encode(new AutomaticSlot(index, due, fingerprint)),
                            timestamp, headers), "automatic-slot-owner-v1");
                }
            });
        }

        private void receiveAutomaticSlot(Record<String, byte[]> record) {
            if (record.value() == null || record.value().length > 1024) {
                throw new IllegalStateException("Invalid automatic slot size");
            }
            var slot = read(record.value(), AutomaticSlot.class);
            if (!fingerprint.equals(slot.fingerprint()) || slot.policy() < 0 || slot.policy() >= autoCuts.size()
                    || automaticOwners.get(slot.policy()).filter(owner -> plan.route(owner).equals(record.key())
                            && plan.placements().get(owner) == coordinate().partition()).isEmpty()) {
                throw new IllegalStateException("Wrong automatic slot owner");
            }
            var schedule = autoCuts.get(slot.policy());
            if (Math.floorMod(slot.second(), schedule.cadenceSeconds()) != 0
                    || slot.second() > clock.instant().getEpochSecond()) {
                throw new IllegalStateException("Invalid automatic slot boundary");
            }
            if (clock.instant().isAfter(Instant.ofEpochSecond(slot.second()).plusSeconds(25))) {
                metrics.counter("qfae.shadow.cut.automatic", "result", "expired_optional_slot").increment();
                return;
            }
            admitAutomaticSlot(slot.policy(), slot.second(),
                    schedule.at(plan.epoch(), references.generation(), Instant.ofEpochSecond(slot.second())), record.timestamp());
        }

        private void admitAutomaticSlot(int index, long second, ChainCut cut, long timestamp) {
            String key = index + "/admitted";
            Long last = dirtyCuts.get(key);
            if (last != null && second <= last) {
                metrics.counter("qfae.shadow.cut.automatic", "result",
                        second == last ? "duplicate_slot" : "superseded_slot").increment();
                return;
            }
            var headers = new RecordHeaders().add(AUTOMATIC_ADMISSION_HEADER, new byte[] {1});
            context().forward(new Record<>(cut.scope(), encode(cut), timestamp, headers), "automatic-cut-v1");
            dirtyCuts.put(key, second);
        }

        private Reason apply(String key, String route, CanonicalObservation observation, byte[] routed) {
            if (observation.body() instanceof Quote) {
                return quotes.put(key, observation, routed);
            }
            var correction = observation.body() instanceof Correction value ? value : null;
            var bar = correction == null ? (Candle) observation.body() : correction.correctedCandle();
            long bucket = bar.bucketStartTime().toEpochMilli();
            boolean daily = "ONE_DAY".equals(bar.timeFrame());
            if (daily && dailyCandles == null) return Reason.UNSUPPORTED;
            if (bar.bucketStartTime().isBefore(observation.clocks().knownAt().minus(daily ? DAILY_RETENTION : CANDLE_RETENTION))) {
                if (candleEvidence && correction != null) evidenceOutcome(observation, "OUTSIDE_RETENTION");
                return Reason.OUTSIDE_RETENTION;
            }
            String bucketKey = candleKey(key, observation.instrument(), bar.timeFrame());
            Reason decision = applyBar(bucketKey, bucket, route, observation, bar, correction);
            if (decision == Reason.DEFERRED_CORRECTION) {
                var deferred = deferCorrection(bucketKey, bucket, observation);
                if (candleEvidence && deferred == Reason.DEFERRED_CORRECTION) {
                    requestMissing(bucketKey, bucket, route, observation, correction);
                } else if (volatilityCertification && deferred == Reason.DEFERRED_CORRECTION
                        && volatilityPolicies.containsKey(observation.instrument().canonicalId())
                        && ownsVolatilityWindow(route, observation)) {
                    enqueueVolatility(bucketKey, null, observation, true);
                }
                return deferred;
            }
            if (decision == Reason.ACCEPTED || decision == Reason.CONFLICTING_CORRECTION) drainCorrections(bucketKey, bucket, route);
            return decision;
        }

        private record PendingCorrections(List<CanonicalObservation> observations) {}

        private WindowStore<String, byte[]> bars(String bucketKey) {
            return bucketKey.endsWith("/ONE_DAY") || bucketKey.endsWith("/ONE_DAY/pending") ? dailyCandles : candles;
        }

        private void requestMissing(String bucketKey, long bucket, String route, CanonicalObservation observation,
                                    Correction correction) {
            var raw = bars(bucketKey).fetch(bucketKey, bucket);
            var previous = raw == null ? null : read(raw, StoredBar.class);
            int first = previous == null ? 0 : previous.sequence() + 1;
            var candle = correction.correctedCandle();
            var identity = observation.instrument();
            if ((long) correction.correctionSequence() - first < 32) {
                var request = new CandleEvidenceControl.Request(identity.canonicalId(),
                        identity.provider().toUpperCase(java.util.Locale.ROOT), identity.providerToken(), candle.timeFrame(),
                        candle.bucketStartTime(), candle.bucketEndTime(), first, correction.correctionSequence(),
                        correction.correctionId(), observation.clocks().knownAt());
                send("candle-evidence-v1", route, new CandleEvidenceControl.Job(route, coordinate().partition(),
                        fingerprint, request), clock.millis());
            } else {
                evidenceOutcome(observation, "RECOVERY_RANGE_EXCEEDED");
            }
            if (volatilityPolicies.containsKey(identity.canonicalId()) && ownsVolatilityWindow(route, observation)) {
                enqueueVolatility(bucketKey, null, observation, true);
            }
        }

        private void applyEvidence(Record<String, byte[]> record) {
            if (record.value() == null || record.value().length > 160 * 1024) throw new IllegalStateException("Invalid evidence size");
            var result = read(record.value(), CandleEvidenceControl.Result.class);
            var job = result.job();
            if (job == null || !fingerprint.equals(job.fingerprint()) || !record.key().equals(job.route())
                    || !shardsByRoute.containsKey(job.route()) || coordinate().partition() != job.partition()) {
                throw new IllegalStateException("Candle evidence route mismatch");
            }
            if (job.daily() != null) {
                try {
                    applyDailyCalendar(result);
                } catch (IllegalArgumentException | java.time.DateTimeException invalid) {
                    dailyUnavailable(job.daily(), "DAILY_CALENDAR_INVALID_EVIDENCE");
                }
                return;
            }
            var q = job.request();
            var key = job.route() + "/" + q.canonicalInstrumentId() + "/" + q.provider().toLowerCase(java.util.Locale.ROOT)
                    + "/" + q.instrumentToken() + "/" + q.timeFrame();
            long bucket = q.bucketStart().toEpochMilli();
            var stored = bars(key).fetch(key + "/pending", bucket);
            if (stored == null) return;
            var pending = read(stored, PendingCorrections.class).observations();
            var anchor = pending.stream().filter(o -> ((Correction) o.body()).correctionId().equals(q.anchorCorrectionId()))
                    .findFirst().orElse(null);
            if (anchor == null) return;
            String outcome = result.status();
            if ("COMPLETE".equals(outcome)) {
                try {
                    reconcile(result, key, bucket, anchor);
                    outcome = "RECONCILED";
                } catch (IllegalArgumentException invalid) {
                    outcome = "CONFLICTING_EVIDENCE";
                }
            }
            evidenceOutcome(anchor, outcome);
        }

        private void evidenceOutcome(CanonicalObservation anchor, String outcome) {
            String id = ((Correction) anchor.body()).correctionId().toString();
            send("volatility-intent-lifecycle-v1", id,
                    new CutLifecycle(id, "candle-evidence", outcome, outcome, origin(anchor)), clock.millis());
            metrics.counter("qfae.shadow.candle.evidence", "status", outcome).increment();
        }

        private void reconcile(CandleEvidenceControl.Result result, String key, long bucket, CanonicalObservation anchor) {
            var recovered = decoder.recover(result);
            var original = (Correction) anchor.body();
            var certified = (Correction) recovered.getLast().body();
            if (!sameCorrection(original, certified)) throw new IllegalArgumentException("Correction anchor differs from outbox");
            var raw = bars(key).fetch(key, bucket);
            var prior = raw == null ? null : read(raw, StoredBar.class);
            int sequence = prior == null ? -1 : prior.sequence();
            Candle previous = prior == null ? null : prior.current();
            if (prior != null && prior.conflicting()) throw new IllegalArgumentException("Candle predecessor disputed");
            for (var observation : recovered) {
                if (!anchor.instrument().equals(observation.instrument())) throw new IllegalArgumentException("Candle binding changed");
                if (observation.body() instanceof Candle base) {
                    if (sequence == -1) { sequence = 0; previous = base; }
                    else if (sequence == 0 && !VolatilityCutWork.sameCandle(previous, base)) {
                        throw new IllegalArgumentException("Candle base mismatch");
                    }
                } else {
                    var correction = (Correction) observation.body();
                    if (correction.correctionSequence() < sequence) continue;
                    if (correction.correctionSequence() == sequence) {
                        if (prior == null || !correction.correctionId().equals(prior.correctionId())
                                || !VolatilityCutWork.sameCandle(previous, correction.correctedCandle())) {
                            throw new IllegalArgumentException("Candle retained revision differs from evidence");
                        }
                    } else if (correction.correctionSequence() == (long) sequence + 1 && previous != null
                            && VolatilityCutWork.sameCandle(previous, correction.originalCandle())) {
                        sequence = correction.correctionSequence();
                        previous = correction.correctedCandle();
                    } else throw new IllegalArgumentException("Candle before-image chain mismatch");
                }
            }
            for (var observation : recovered) {
                var correction = observation.body() instanceof Correction c ? c : null;
                applyBar(key, bucket, result.job().route(), observation,
                        correction == null ? (Candle) observation.body() : correction.correctedCandle(), correction);
            }
            drainCorrections(key, bucket, result.job().route());
        }

        private boolean sameCorrection(Correction a, Correction b) {
            return a.correctionId().equals(b.correctionId()) && a.correctionSequence() == b.correctionSequence()
                    && a.appliedAt().equals(b.appliedAt()) && a.reason().equals(b.reason())
                    && VolatilityCutWork.sameCandle(a.originalCandle(), b.originalCandle())
                    && VolatilityCutWork.sameCandle(a.correctedCandle(), b.correctedCandle());
        }

        private Reason deferCorrection(String bucketKey, long bucket, CanonicalObservation observation) {
            String key = bucketKey + "/pending";
            byte[] raw = bars(bucketKey).fetch(key, bucket);
            var pending = new java.util.ArrayList<CanonicalObservation>();
            if (raw != null) pending.addAll(read(raw, PendingCorrections.class).observations());
            if (pending.stream().anyMatch(existing -> existing.body().equals(observation.body()))) return Reason.DUPLICATE;
            if (pending.size() >= 32) return Reason.CORRECTION_BUFFER_FULL;
            pending.add(observation);
            bars(bucketKey).put(key, encode(new PendingCorrections(pending)), bucket);
            return Reason.DEFERRED_CORRECTION;
        }

        private void drainCorrections(String bucketKey, long bucket, String route) {
            String key = bucketKey + "/pending";
            byte[] raw = bars(bucketKey).fetch(key, bucket);
            if (raw == null) return;
            var deferred = read(raw, PendingCorrections.class).observations().stream()
                    .collect(java.util.stream.Collectors.groupingBy(o -> ((Correction) o.body()).correctionSequence(),
                            java.util.TreeMap::new, java.util.stream.Collectors.toList()));
            var pending = new java.util.ArrayList<CanonicalObservation>();
            for (var group : deferred.values()) {
                for (var observation : group) {
                    var correction = (Correction) observation.body();
                    var decision = applyBar(bucketKey, bucket, route, observation, correction.correctedCandle(), correction);
                    if (decision == Reason.DEFERRED_CORRECTION) pending.add(observation);
                    else {
                        var outcome = new Progress(1, "shard-correction", plan.epoch(), coordinate(), null,
                                origin(observation), observation.id(), route, decision);
                        send("shard-progress-v1", "shard-correction/" + route + "/" + observation.id(), outcome, clock.millis());
                        metrics.counter("qfae.shadow.outcomes", "stage", "shard-correction", "reason", decision.name()).increment();
                    }
                }
            }
            bars(bucketKey).put(key, pending.isEmpty() ? null : encode(new PendingCorrections(pending)), bucket);
            if ((candleEvidence || volatilityCertification) && pending.isEmpty()) {
                var latest = bars(bucketKey).fetch(bucketKey, bucket);
                var stored = latest == null ? null : read(latest, StoredBar.class);
                if (stored != null && stored.latest() != null && ownsVolatilityWindow(route, stored.latest())) {
                    enqueueVolatility(bucketKey, stored, stored.latest(), true);
                }
            }
        }

        private Reason applyBar(String bucketKey, long bucket, String route, CanonicalObservation observation, Candle bar, Correction correction) {
            byte[] raw = bars(bucketKey).fetch(bucketKey, bucket);
            StoredBar previous = raw == null ? null : read(raw, StoredBar.class);
            Coordinate source = origin(observation);
            var retained = volatilityPolicies.containsKey(observation.instrument().canonicalId()) ? observation : null;
            StoredBar next = correction == null ? new StoredBar(0, null, null, bar, null, null, source, observation.id(), retained, false)
                    : new StoredBar(correction.correctionSequence(), correction.correctionId(),
                            correction.originalCandle(), bar, correction.reason(), correction.appliedAt(), source, observation.id(), retained, false);
            if (previous != null) {
                if (next.sequence() < previous.sequence()) {
                    return Reason.STALE_CORRECTION;
                }
                if (next.sequence() == previous.sequence() || next.correctionId() != null
                        && next.correctionId().equals(previous.correctionId())) {
                    if (next.sameRevision(previous)) return Reason.DUPLICATE;
                    return dispute(bucketKey, bucket, route, observation, previous, retained != null);
                }
            }
            if (correction != null && previous != null && previous.conflicting()) {
                return Reason.UNVERIFIED_CORRECTION_PREDECESSOR;
            }
            if (correction != null && (previous == null || next.sequence() > (long) previous.sequence() + 1)) {
                return Reason.DEFERRED_CORRECTION;
            }
            if (correction != null && !VolatilityCutWork.sameCandle(previous.current(), next.original())) {
                if (consistentLateTick(correction) || committedTickReconstruction(correction)
                        || volatilityCertification && retained != null) {
                    return dispute(bucketKey, bucket, route, observation, previous, retained != null);
                }
                return Reason.UNVERIFIED_CORRECTION_PREDECESSOR;
            }
            bars(bucketKey).put(bucketKey, encode(next), bucket);
            if (retained != null && ownsVolatilityWindow(route, observation)
                    && (!(candleEvidence || volatilityCertification) || bars(bucketKey).fetch(bucketKey + "/pending", bucket) == null)) {
                enqueueVolatility(bucketKey, next, observation, correction != null);
            }
            return Reason.ACCEPTED;
        }

        private Reason dispute(String bucketKey, long bucket, String route, CanonicalObservation observation,
                               StoredBar previous, boolean hasVolatilityPolicy) {
            if (!previous.conflicting()) {
                var disputed = new StoredBar(previous.sequence(), previous.correctionId(), previous.original(), previous.current(),
                        previous.reason(), previous.appliedAt(), previous.source(), previous.observationId(), previous.latest(), true);
                bars(bucketKey).put(bucketKey, encode(disputed), bucket);
                if (hasVolatilityPolicy && ownsVolatilityWindow(route, observation)) enqueueVolatility(bucketKey, disputed, observation, true);
            }
            return Reason.CONFLICTING_CORRECTION;
        }

        private boolean consistentLateTick(Correction correction) {
            var original = correction.originalCandle();
            var revised = correction.correctedCandle();
            return "LATE_EXCHANGE_TICK_INSERTION".equals(correction.reason())
                    && original.open().compareTo(revised.open()) == 0 && original.close().compareTo(revised.close()) == 0
                    && original.volume() == revised.volume() && revised.tickCount() == (long) original.tickCount() + 1
                    && revised.high().compareTo(original.high()) >= 0 && revised.low().compareTo(original.low()) <= 0;
        }

        private boolean committedTickReconstruction(Correction correction) {
            var original = correction.originalCandle();
            var revised = correction.correctedCandle();
            return "COMMITTED_TICK_RECONSTRUCTION".equals(correction.reason())
                    && original.isClosed() && revised.isClosed() && !original.isSynthetic() && !revised.isSynthetic()
                    && revised.tickCount() >= original.tickCount();
        }

        private boolean ownsVolatilityWindow(String route, CanonicalObservation observation) {
            if (observation.instrument().product() == Product.OPTION) return true;
            var targets = contextTargets.getOrDefault(observation.instrument().underlyingId(), List.of());
            return !targets.isEmpty() && route.equals(plan.route(targets.getFirst()));
        }

        private void enqueueVolatility(String bucketKey, StoredBar revised, CanonicalObservation observation,
                                       boolean correction) {
            var bar = revised != null ? revised.current() : ((Correction) observation.body()).correctedCandle();
            for (var policy : volatilityPolicies.get(observation.instrument().canonicalId())) {
                if (!policy.timeFrame().equals(bar.timeFrame())) continue;
                if ("ONE_DAY".equals(policy.timeFrame())) {
                    enqueueDaily(bucketKey, observation, policy, bar, correction);
                    continue;
                }
                long seconds = Candle.nominalSeconds(bar.timeFrame());
                var start = bar.bucketStartTime();
                var ends = new java.util.ArrayList<StoredBar>();
                if (correction) {
                    try (var rows = bars(bucketKey).fetch(bucketKey, start, start.plusSeconds(seconds * (policy.bars() - 1)))) {
                        while (rows.hasNext()) ends.add(read(rows.next().value, StoredBar.class));
                    }
                } else {
                    ends.add(revised);
                }
                for (var last : ends) enqueueWindow(bucketKey, observation, policy, last.current(), seconds);
            }
        }

        private void enqueueDaily(String key, CanonicalObservation observation, VolatilityCutWork.Policy policy,
                                  Candle end, boolean correction) {
            var binding = observation.instrument();
            String segment = ExchangeSessionCalendar.forDailyWindow(binding);
            if (segment == null) return;
            var suffix = candleKey("/" + binding.canonicalId(), binding, "ONE_DAY");
            var route = key.substring(0, key.length() - suffix.length());
            var ends = new java.util.ArrayList<Candle>();
            if (correction) {
                try (var rows = bars(key).fetch(key, end.bucketStartTime(), end.bucketStartTime().plus(DAILY_RETENTION))) {
                    while (rows.hasNext() && ends.size() < 32) ends.add(read(rows.next().value, StoredBar.class).current());
                }
            } else ends.add(end);
            for (var last : ends) {
                Instant known = clock.instant();
                var date = last.bucketStartTime().atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate();
                var daily = new CandleEvidenceControl.DailyRequest(binding.canonicalId(), binding.provider(), segment, date,
                        last.bucketEndTime(), policy.bars(), known);
                var job = new CandleEvidenceControl.Job(route, coordinate().partition(), fingerprint, null, daily);
                String watchKey = route + "/" + daily.instrument() + "/" + daily.provider() + "/" + daily.count()
                        + "/" + daily.marketCut();
                if (daily.marketCut().isAfter(known.minus(VolatilityCutWork.revisionRetention()))) {
                    if (calendarWatches.get(watchKey) != null || calendarWatchHasRoom()) {
                        calendarWatches.put(watchKey, encode(new CalendarWatch(job, known.plus(CALENDAR_RECHECK))));
                    } else dailyUnavailable(daily, "DAILY_CALENDAR_WATCH_CAPACITY");
                }
                send("candle-evidence-v1", route, job, known.toEpochMilli());
            }
        }

        private boolean calendarWatchHasRoom() {
            try (var entries = calendarWatches.all()) {
                for (int count = 0; count < MAX_CALENDAR_WATCHES; count++) {
                    if (!entries.hasNext()) return true;
                    entries.next();
                }
                return false;
            }
        }

        private void refreshDailyCalendars() {
            verifyEpoch();
            Instant now = clock.instant();
            var batch = new java.util.ArrayList<org.apache.kafka.streams.KeyValue<String, byte[]>>();
            try (var entries = calendarWatches.range(calendarCursor, null)) {
                while (entries.hasNext() && batch.size() < 16) {
                    var entry = entries.next();
                    if (!entry.key.equals(calendarCursor)) batch.add(entry);
                }
                calendarCursor = entries.hasNext() ? batch.getLast().key : null;
            }
            for (var entry : batch) {
                var watch = read(entry.value, CalendarWatch.class);
                var job = watch.job();
                var daily = job.daily();
                if (!daily.marketCut().isAfter(now.minus(VolatilityCutWork.revisionRetention()))) {
                    calendarWatches.delete(entry.key);
                } else if (!watch.nextCheck().isAfter(now)) {
                    var refreshed = new CandleEvidenceControl.DailyRequest(daily.instrument(), daily.provider(), daily.segment(),
                            daily.endDate(), daily.marketCut(), daily.count(), now);
                    var request = new CandleEvidenceControl.Job(job.route(), job.partition(), fingerprint, null, refreshed);
                    send("candle-evidence-v1", job.route(), request, now.toEpochMilli());
                    calendarWatches.put(entry.key, encode(new CalendarWatch(request, now.plus(CALENDAR_RECHECK))));
                }
            }
        }

        private void applyDailyCalendar(CandleEvidenceControl.Result result) {
            var job = result.job();
            var q = job.daily();
            var now = clock.instant();
            if (result.acquiredAt() == null || result.acquiredAt().isBefore(q.knownBy())) {
                throw new IllegalArgumentException("Calendar evidence predates request");
            }
            boolean complete = "COMPLETE".equals(result.status());
            if (result.evidence() == null || !complete && !"UNAVAILABLE".equals(result.status())) {
                dailyUnavailable(q, "DAILY_CALENDAR_" + result.status());
                return;
            }
            var document = result.evidence();
            var covered = document.path("coveredDays");
            var sessionDays = document.path("sessions");
            if (!result.status().equals(document.path("status").asText())
                    || !q.segment().equals(document.path("segment").asText()) || !q.endDate().toString().equals(document.path("endDate").asText())
                    || !q.knownBy().equals(Instant.parse(document.path("knownBy").asText()))
                    || !covered.isArray() || covered.size() > 64 || complete && covered.isEmpty()
                    || !sessionDays.isArray() || sessionDays.size() != (complete ? q.count() : 0)) {
                throw new IllegalArgumentException("Invalid verified session response");
            }
            if (covered.isEmpty()) {
                dailyUnavailable(q, "DAILY_CALENDAR_UNAVAILABLE");
                return;
            }
            var expectedDate = q.endDate().minusDays(covered.size() - 1L);
            var zone = VolatilityCutWork.MARKET_ZONE;
            Instant latestEvidence = Instant.EPOCH;
            var slots = new java.util.ArrayList<com.qfae.volatility.realized.PointInTimeVolatility.Slot>();
            var evidence = new java.util.ArrayList<UUID>();
            var days = new java.util.LinkedHashMap<java.time.LocalDate, VolatilityCutWork.CalendarDay>();
            boolean unsupportedDay = false;
            for (var day : covered) {
                var recorded = Instant.parse(day.path("recordedAt").asText());
                var id = UUID.fromString(day.path("evidenceId").asText());
                if (!expectedDate.toString().equals(day.path("date").asText()) || recorded.isAfter(q.knownBy())) {
                    throw new IllegalArgumentException("Calendar gap or future evidence");
                }
                evidence.add(id);
                if (recorded.isAfter(latestEvidence)) latestEvidence = recorded;
                if (!"CLOSED".equals(day.path("type").asText())) {
                    if (slots.size() >= q.count() || complete && !day.equals(sessionDays.get(slots.size()))
                            || !java.util.Set.of("REGULAR", "SPECIAL").contains(day.path("type").asText())) {
                        throw new IllegalArgumentException("Unattested trading session");
                    }
                    var start = Instant.parse(day.path("start").asText());
                    var end = Instant.parse(day.path("end").asText());
                    if (!expectedDate.equals(start.atZone(zone).toLocalDate()) || !expectedDate.equals(end.minusNanos(1).atZone(zone).toLocalDate())) {
                        throw new IllegalArgumentException("Trading session outside attested date");
                    }
                    var binding = references.bindingAt(q.instrument(),q.provider(),start,q.knownBy());
                    if (binding == null) unsupportedDay = true;
                    else {
                        if (references.expiresWithIndex(binding,start,q.knownBy())) {
                            if (!day.path("expiringIndexContractsEnd").isTextual()) unsupportedDay = true;
                            else {
                                var limit = Instant.parse(day.path("expiringIndexContractsEnd").textValue());
                                if (!limit.isAfter(start) || limit.isAfter(end)) unsupportedDay = true;
                                else end=limit;
                            }
                        }
                        if (!references.closesSession(binding,start,end,q.knownBy())) unsupportedDay = true;
                    }
                    slots.add(new com.qfae.volatility.realized.PointInTimeVolatility.Slot(start, end, id.toString()));
                    days.put(expectedDate, new VolatilityCutWork.CalendarDay(start, end, recorded));
                } else days.put(expectedDate, new VolatilityCutWork.CalendarDay(null, null, recorded));
                expectedDate = expectedDate.plusDays(1);
            }
            boolean contradicted = unsupportedDay || slots.isEmpty()
                    || !q.marketCut().equals(slots.getLast().end());
            boolean incomplete = contradicted || !complete;
            if (incomplete) dailyUnavailable(q, "DAILY_CALENDAR_UNAVAILABLE");
            var policies = volatilityPolicies.getOrDefault(q.instrument(), List.of());
            var known = result.acquiredAt();
            var candles = new java.util.ArrayList<CanonicalObservation>();
            var disputes = new java.util.TreeMap<Instant, Integer>();
            if (incomplete) slots.clear();
            else {
                if (slots.size() != q.count()) throw new IllegalArgumentException("Calendar session count differs");
                var anchor = references.bindingAt(q.instrument(), q.provider(), slots.getLast().start(), q.knownBy());
                if (anchor == null) return;
                String bucketKey = candleKey(job.route() + "/" + q.instrument(), anchor, "ONE_DAY");
                collectCandles(bucketKey, slots, known, candles, disputes);
            }
            for (var policy : policies) {
                if (policy.bars() != q.count() || !"ONE_DAY".equals(policy.timeFrame())) continue;
                var request = new com.qfae.volatility.realized.PointInTimeVolatility.Request(q.instrument(), q.provider(),
                        references.generation(), "live-journal/" + plan.epoch(), "ONE_DAY/" + policy.bars(), "ONE_DAY",
                        com.qfae.volatility.realized.PointInTimeVolatility.Basis.SUCCESSIVE_TRADING_SESSIONS,
                        q.marketCut(), known, policy.periodsPerYear(), slots);
                var work = new VolatilityCutWork.Intent(plan.epoch(), request, candles, disputes, evidence, latestEvidence,
                        q.knownBy(), days, incomplete);
                send("volatility-work-v1", work.key(), work, now.toEpochMilli());
            }
        }

        private void dailyUnavailable(CandleEvidenceControl.DailyRequest request, String reason) {
            var id = CutIdentity.id("daily-calendar-unavailable", request.instrument(), request.marketCut(),
                    request.count(), reason).toString();
            send("volatility-intent-lifecycle-v1", id, new CutLifecycle(id, "volatility", "UNAVAILABLE", reason,
                    coordinate()), clock.millis());
        }

        private void collectCandles(String bucketKey, List<com.qfae.volatility.realized.PointInTimeVolatility.Slot> slots,
                                    Instant known, List<CanonicalObservation> inputs, Map<Instant, Integer> disputes) {
            for (var slot : slots) {
                long bucket = slot.start().toEpochMilli();
                var raw = bars(bucketKey).fetch(bucketKey, bucket);
                var row = raw == null ? null : read(raw, StoredBar.class);
                boolean pending = (candleEvidence || volatilityCertification)
                        && bars(bucketKey).fetch(bucketKey + "/pending", bucket) != null;
                if (pending || row != null && row.conflicting()) disputes.put(slot.start(), row == null ? -1 : row.sequence());
                else if (row != null && row.latest() != null && row.current().bucketEndTime().equals(slot.end())
                        && !row.latest().clocks().knownAt().isAfter(known)) inputs.add(row.latest());
            }
        }

        private void enqueueWindow(String bucketKey, CanonicalObservation trigger, VolatilityCutWork.Policy policy,
                                   Candle last, long seconds) {
            var known = clock.instant();
            var first = last.bucketStartTime().minusSeconds(seconds * (policy.bars() - 1));
            var binding = trigger.instrument();
            var slots = new java.util.ArrayList<com.qfae.volatility.realized.PointInTimeVolatility.Slot>();
            if (!known.isBefore(last.bucketEndTime()) && references.sameSession(binding, first,
                    last.bucketEndTime().minusNanos(1), known)) {
                for (int i = 0; i < policy.bars(); i++) {
                    var start = first.plusSeconds(i * seconds);
                    var end = i == policy.bars() - 1 ? last.bucketEndTime() : start.plusSeconds(seconds);
                    slots.add(new com.qfae.volatility.realized.PointInTimeVolatility.Slot(start, end, "manifest-session"));
                }
            }
            if (slots.isEmpty()) {
                String id = CutIdentity.id("volatility-calendar-rejection", trigger.id(), policy, last.bucketEndTime()).toString();
                send("volatility-intent-lifecycle-v1", id,
                        new CutLifecycle(id, "volatility", "UNAVAILABLE", "WINDOW_OUTSIDE_ATTESTED_SESSION", origin(trigger)),
                        known.toEpochMilli());
                return;
            }
            var inputs = new java.util.ArrayList<CanonicalObservation>();
            var disputes = new java.util.TreeMap<Instant, Integer>();
            collectCandles(bucketKey, slots, known, inputs, disputes);
            var request = new com.qfae.volatility.realized.PointInTimeVolatility.Request(binding.canonicalId(),
                    binding.provider(), references.generation(), "live-journal/" + plan.epoch(),
                    policy.timeFrame() + "/" + policy.bars(), policy.timeFrame(),
                    com.qfae.volatility.realized.PointInTimeVolatility.Basis.ADJACENT_INTRADAY,
                    last.bucketEndTime(), known, policy.periodsPerYear(), slots);
            var work = new VolatilityCutWork.Intent(plan.epoch(), request, inputs, disputes);
            send("volatility-work-v1", work.key(), work, known.toEpochMilli());
        }
    }

    private final class CutCapture extends ContextualProcessor<String, byte[], String, byte[]> {
        private final ChainCutAnalytics.Policy policy;
        private CutCapture(ChainCutAnalytics.Policy policy) { this.policy = policy; }

        private final io.micrometer.core.instrument.Timer service = diagnosticTiming
                ? metrics.timer("qfae.shadow.stage.service", "stage", "capture") : null;

        @Override
        public void process(Record<String, byte[]> record) {
            if (service == null) capture(record);
            else service.record(() -> capture(record));
        }

        private void capture(Record<String, byte[]> record) {
            ChainCut cut;
            try {
                if (record.value() == null || record.value().length > 128 * 1024) {
                    lifecycle(null, "REJECTED", "COMMAND_SIZE", record.timestamp());
                    return;
                }
                cut = read(record.value(), ChainCut.class);
            } catch (IllegalStateException | IllegalArgumentException invalid) {
                lifecycle(null, "REJECTED", "COMMAND_ENCODING", record.timestamp());
                return;
            }
            var shard = shardsByRoute.get(record.key());
            var now = clock.instant();
            var partition = context().recordMetadata().orElseThrow().partition();
            boolean certified = cutTopics.certified().equals(context().recordMetadata().orElseThrow().topic());
            if (certified != (cut.prefix() != null) || !certified && (cut.revisionAuthority() != null || record.value().length > 4096)) {
                lifecycle(cut, "REJECTED", "UNTRUSTED_PREFIX", record.timestamp());
                return;
            }
            boolean dispatch = cut.scope().equals(record.key());
            boolean expired = now.isAfter(cut.deadline());
            if ((!dispatch && (shard == null || plan.placements().get(shard) != partition
                    || !cut.underlying().equals(shard.underlyingId()))) || !cut.epoch().equals(plan.epoch())
                    || !cut.generation().equals(references.generation()) || expired && !(dispatch && cut.revisionAuthority() != null)
                    || now.isBefore(cut.knowledgeCut())) {
                lifecycle(cut, now.isAfter(cut.deadline()) ? "EXPIRED" : "REJECTED", "COMMAND_SCOPE_OR_TIME", record.timestamp());
                return;
            }
            if (!authorizedPricing(cut, certified)) {
                lifecycle(cut, "REJECTED", "UNAUTHORIZED_PRICING_POLICY", record.timestamp());
                return;
            }
            if (dispatch && cut.revisionAuthority() != null
                    && (expired || cut.revisionAuthority().action() == ChainCut.RevisionAction.WITHDRAW)) {
                forwardWithdrawal(cut, record.timestamp());
                return;
            }
            var options = references.cohort(cut, Product.OPTION);
            if (options.isEmpty() || options.size() > 256
                    || options.stream().map(Binding::canonicalId).distinct().count() != options.size()) {
                if (dispatch && cut.revisionAuthority() != null) {
                    forwardWithdrawal(cut, record.timestamp());
                    return;
                }
                lifecycle(cut, "REJECTED", "COHORT_UNAVAILABLE", record.timestamp());
                return;
            }
            if (certified && plan.exactDomains() && !hasDomainFences(cut)) {
                if (dispatch && cut.revisionAuthority() != null) {
                    forwardWithdrawal(cut, record.timestamp());
                } else {
                    lifecycle(cut, "UNAVAILABLE", "DOMAIN_SHARD_FENCES_MISSING", record.timestamp());
                }
                return;
            }
            var byRoute = options.stream().collect(Collectors.groupingBy(binding -> plan.route(plan.optionShard(binding, cut.expiry()))));
            int expectedCalls = (int) options.stream().filter(binding -> binding.side() == Side.CE).count();
            if (byRoute.size() > 64 || byRoute.values().stream().anyMatch(values -> values.size() > 32)) {
                if (dispatch && cut.revisionAuthority() != null) {
                    forwardWithdrawal(cut, record.timestamp());
                    return;
                }
                lifecycle(cut, "REJECTED", "COHORT_SIZE", record.timestamp());
                return;
            }
            if (dispatch) {
                var registration = new ChainCut.Capture(cut, null, byRoute.keySet().stream().sorted().toList(),
                        options.stream().map(Binding::canonicalId).toList(), List.of(), null, List.of(), List.of(), 0, expectedCalls);
                context().forward(new Record<>(cut.scope(), encode(registration), record.timestamp()), "cut-work-v1");
                for (String route : byRoute.keySet().stream().sorted().toList()) {
                    context().forward(new Record<>(route, record.value(), record.timestamp()),
                            certified ? "certified-cut-fanout-v1" : "cut-fanout-v1");
                }
                lifecycle(cut, "DISPATCHED", "CAPTURE_REQUESTED", record.timestamp());
                return;
            }
            var local = byRoute.get(record.key());
            var spot = references.cohort(cut, Product.SPOT);
            var futures = references.cohort(cut, Product.FUTURE);
            if (local == null || spot.size() != 1 || futures.size() > 8
                    || futures.stream().map(Binding::canonicalId).distinct().count() != futures.size()) {
                lifecycle(cut, "REJECTED", "CONTEXT_REFERENCE_UNAVAILABLE", record.timestamp());
                return;
            }
            KeyValueStore<String, byte[]> quotes = context().getStateStore(TIMELINES);
            KeyValueStore<String, Long> progress = context().getStateStore(PROGRESS);
            var selected = new java.util.ArrayList<CanonicalObservation>();
            var baselines = new java.util.ArrayList<CanonicalObservation>();
            var outside = new java.util.ArrayList<java.util.UUID>();
            for (Binding binding : local) {
                var selection = ShardQuoteStore.select(quotes, record.key() + "/" + binding.canonicalId(), observationWire, binding,
                        cut.marketCut(), cut.knowledgeCut(), policy.pricing().maxOptionAge(), policy.baselineAge());
                var current = selection.current();
                if (current == null) continue;
                if (!references.sameSession(binding, current.clocks().marketAt(), cut.marketCut(), cut.knowledgeCut())) {
                    outside.add(binding.canonicalId());
                    continue;
                }
                selected.add(current);
                var prior = selection.previous();
                if (prior != null && references.sameSession(binding, prior.clocks().marketAt(),
                        current.clocks().marketAt(), cut.knowledgeCut())) {
                    baselines.add(prior);
                }
            }
            var contextSpot = select(cut, record.key(), spot.getFirst(), quotes);
            var contextFutures = futures.stream().map(binding -> select(cut, record.key(), binding, quotes))
                    .filter(java.util.Objects::nonNull).toList();
            var prefix = progress.get("shard-input");
            if (certified && !cut.prefix().shardApplied(topics.shards(), partition, prefix == null ? 0 : prefix)) {
                lifecycle(cut, "UNAVAILABLE", "SHARD_FENCE_NOT_APPLIED", record.timestamp());
                return;
            }
            var capture = new ChainCut.Capture(cut, record.key(), byRoute.keySet().stream().sorted().toList(),
                    options.stream().map(Binding::canonicalId).toList(), selected, contextSpot, contextFutures, baselines,
                    prefix == null ? 0 : prefix, expectedCalls, outside);
            context().forward(new Record<>(cut.scope(), encode(capture), record.timestamp()), "cut-work-v1");
        }

        private boolean authorizedPricing(ChainCut cut, boolean certified) {
            // The installed schedule pins ordinary admissions. Only the certified predecessor
            // path may replace those inputs for a specific historical cut.
            if (certified && cut.revisionAuthority() != null
                    && cut.revisionAuthority().action() == ChainCut.RevisionAction.WITHDRAW) return true;
            for (var schedule : autoCuts) {
                if (schedule.carry().pricing() == null || !schedule.underlying().equals(cut.underlying())
                        || !schedule.expiry().equals(cut.expiry()) || !schedule.exchange().equals(cut.exchange())
                        || !schedule.segment().equals(cut.segment())) continue;
                return certified && cut.carry().pricing() != null
                        && (cut.revisionAuthority() != null || schedule.carry().equals(cut.carry()));
            }
            return cut.carry().pricing() == null;
        }

        private void forwardWithdrawal(ChainCut cut, long timestamp) {
            var work = new ChainCut.Capture(cut, null, List.of(), List.of(), List.of(), null, List.of(), List.of(), 0, 0);
            context().forward(new Record<>(cut.scope(), encode(work), timestamp), "cut-work-v1");
        }

        private boolean hasDomainFences(ChainCut cut) {
            var required = plan.requiredPartitions(cut);
            return !required.isEmpty() && required.stream()
                    .allMatch(partition -> cut.prefix().shardApplied(topics.shards(), partition, Long.MAX_VALUE));
        }

        private CanonicalObservation select(ChainCut cut, String route, Binding binding, KeyValueStore<String, byte[]> quotes) {
            var current = ShardQuoteStore.select(quotes, route + "/" + binding.canonicalId(), observationWire, binding,
                    cut.marketCut(), cut.knowledgeCut(), policy.pricing().maxContextAge(), Duration.ZERO).current();
            return current != null && references.sameSession(binding, current.clocks().marketAt(), cut.marketCut(),
                    cut.knowledgeCut()) ? current : null;
        }

        private void lifecycle(ChainCut cut, String disposition, String reason, long timestamp) {
            var meta = context().recordMetadata().orElseThrow();
            var position = new Coordinate(meta.topic(), meta.partition(), meta.offset());
            String id = cut == null ? CutIdentity.id("malformed-cut", position).toString() : cut.id().toString();
            var status = new CutLifecycle(id, "capture", disposition, reason, position);
            context().forward(new Record<>(id, encode(status), timestamp), "cut-capture-lifecycle-v1");
            metrics.counter("qfae.shadow.cut.capture.lifecycle", "disposition", disposition).increment();
        }
    }

    static String candleKey(String shardInstrument, Binding instrument, String timeFrame) {
        return shardInstrument + "/" + instrument.provider() + "/" + instrument.providerToken() + "/" + timeFrame;
    }

    private static Coordinate origin(CanonicalObservation observation) {
        var source = observation.source();
        return new Coordinate(source.topic(), source.partition(), source.offset());
    }

    private CanonicalObservation journalObservation(byte[] bytes) {
        JournalEntry entry = journals.find(bytes);
        if (entry == null) entry = read(observationWire, bytes, JournalEntry.class);
        else metrics.counter("qfae.shadow.wire.reused","stage","journal").increment();
        if (entry.version() != 1 || !fingerprint.equals(entry.planFingerprint())) {
            throw new IllegalStateException("Wrong shadow journal epoch");
        }
        requireObservation(entry.observation());
        return entry.observation();
    }

    private static void requireObservation(CanonicalObservation observation) {
        if (observation.version() != 1) {
            throw new IllegalStateException("Unsupported internal canonical observation version");
        }
    }

    private byte[] encode(Object value) {
        return encode(json, value);
    }

    private static byte[] encode(ObjectMapper mapper, Object value) {
        try {
            return mapper.writeValueAsBytes(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot encode shadow data", e);
        }
    }

    private <T> T read(byte[] data, Class<T> type) {
        return read(json, data, type);
    }

    private static <T> T read(ObjectMapper mapper, byte[] data, Class<T> type) {
        try {
            return mapper.readValue(data, type);
        } catch (java.io.IOException e) {
            throw new IllegalStateException("Cannot restore or decode shadow data", e);
        }
    }
}
