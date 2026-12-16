package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.AlignedOptionValuation;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyDescription.Processor;
import org.apache.kafka.streams.TopologyDescription.Source;
import org.springframework.boot.actuate.health.Status;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

/** Standalone synthetic benchmark roles. Run only against a fresh private loopback broker. */
public final class ShadowPerformance {
    private static final List<String> INPUTS = List.of(TICKS, CANDLES, CORRECTED);

    record Run(Path dir, String namespace, int partitions, int threads, int expiries, int strikes, int cadence,
               String jdbc, boolean hotShard, int workers, boolean prepareReplicas, int bucketWidth,
               boolean exactDomains) {
        Run(Path dir, String namespace) {
            this(dir, namespace, option("partitions", 2, 1, 8), option("threads", 2, 1, 4),
                    option("expiries", 2, 2, 3), option("strikes", 3, 3, 12),
                    option("cadence", 3, 2, 30), System.getProperty("bench.jdbc", ""),
                    Boolean.getBoolean("bench.hot-shard"), option("workers", 1, 1, 4),
                    Boolean.getBoolean("bench.prepare-replicas"), option("bucket-width", 100, 100, 1600),
                    Boolean.getBoolean("bench.exact-domains"));
            if (!namespace.matches("qfae-shadow-b1-[a-f0-9]{12}")
                    || (!jdbc.isEmpty() && !jdbc.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/qfae_chain_test"))
                    || (workers > 1 && (!prepareReplicas || workers > partitions))) {
                throw new IllegalArgumentException("Require a fresh benchmark namespace and disposable loopback database");
            }
        }

        ShadowTopology.Topics topics() { return ShadowTopology.Topics.from(namespace, PerformanceMarket.EPOCH); }
        ShadowTopology.CutTopics cuts() { return ShadowTopology.CutTopics.from(namespace, PerformanceMarket.EPOCH); }
        boolean certifyVolatility() { return Boolean.getBoolean("bench.volatility-certification"); }
        List<String> ownedCutTopics() {
            var owned = new ArrayList<>(cuts().all());
            if (certifyVolatility()) owned.add(owned.size() - 1, cuts().volatilityCertified());
            return List.copyOf(owned);
        }
        String group() { return namespace + "-v1-" + PerformanceMarket.EPOCH; }
        String schema() { return namespace.replace('-', '_'); }
        String broker() throws Exception {
            var value = Files.readString(dir.resolve("broker.ready")).strip();
            if (!value.matches("(127\\.0\\.0\\.1|localhost):[0-9]+")) {
                throw new IllegalStateException("Require the child broker loopback address");
            }
            return value;
        }
        PerformanceMarket market() throws Exception {
            return new PerformanceMarket(Instant.parse(Files.readString(dir.resolve("market.start")).strip()),
                    partitions, expiries, strikes, cadence, hotShard, bucketWidth, exactDomains,
                    option("underlyings", 2, 1, 2));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) throw new IllegalArgumentException("Expected role, run directory and namespace");
        var run = new Run(Path.of(args[1]), args[2]);
        if (args[0].matches("worker(-[2-4])?|restore")) {
            worker(run, args[0]);
            return;
        }
        switch (args[0]) {
            case "broker" -> broker(run);
            case "setup" -> setup(run);
            case "projector" -> projector(run);
            case "driver" -> {
                if (run.prepareReplicas()) verifyAssignments(run, "offer-start", 45);
                new PerformanceDriver(run).execute();
            }
            default -> throw new IllegalArgumentException("Unknown benchmark role");
        }
    }

    static int option(String name, int fallback, int min, int max) {
        int value = Integer.getInteger("bench." + name, fallback);
        if (value < min || value > max) throw new IllegalArgumentException("Out of range: " + name);
        return value;
    }

    private static void broker(Run run) throws Exception {
        var broker = new EmbeddedKafkaKraftBroker(1, run.partitions()).brokerProperties(Map.of(
                "transaction.state.log.replication.factor", "1", "transaction.state.log.min.isr", "1",
                "transaction.state.log.num.partitions", "2", "offsets.topic.replication.factor", "1",
                "offsets.topic.num.partitions", "2", "group.initial.rebalance.delay.ms", "0",
                "auto.create.topics.enable", "false"));
        try {
            startIsolatedBroker(broker);
            Files.writeString(run.dir().resolve("broker.ready"), broker.getBrokersAsString());
            hold(run, "broker");
        } finally {
            broker.destroy();
        }
    }

    private static void setup(Run run) throws Exception {
        Files.writeString(run.dir().resolve("market.start"), Instant.now().toString());
        try (var broker = admin(run)) {
            if (broker.listTopics().names().get(10, TimeUnit.SECONDS).stream().anyMatch(INPUTS::contains)) {
                throw new IllegalStateException("Source topics already exist. Use a fresh benchmark broker");
            }
            broker.createTopics(topicNames(run).stream().map(topic -> new NewTopic(topic, run.partitions(), (short) 1)
                    .configs(Map.of("retention.ms", "3600000", "retention.bytes", "33554432",
                            "cleanup.policy", "delete"))).toList()).all().get(15, TimeUnit.SECONDS);
            if (run.prepareReplicas()) prepareGroup(run, broker);
        }
        if (!run.jdbc().isEmpty()) {
            try (var root = dataSource(run.jdbc(), 1)) {
                new JdbcTemplate(root).execute("CREATE SCHEMA " + run.schema());
            }
            try (var source = dataSource(run.jdbc() + "?currentSchema=" + run.schema(), 1);
                 var migrations = Files.list(Path.of("src/main/resources/db/migration"))) {
                var jdbc = new JdbcTemplate(source);
                for (var migration : migrations.filter(p -> p.getFileName().toString().matches("V(7|8|9|1[0-8]|20)__.*\\.sql"))
                        .sorted(java.util.Comparator.comparingInt(p -> Integer.parseInt(
                                p.getFileName().toString().split("__")[0].substring(1)))).toList()) {
                    jdbc.execute(Files.readString(migration));
                }
                for (var cut : run.market().cuts) {
                    String scope = cut.at(PerformanceMarket.EPOCH, "benchmark-v1", Instant.now()).scope();
                    jdbc.update("""
                            INSERT INTO shadow_scope_authority(namespace, logical_scope, projected_scope, reference_mode)
                            VALUES (?, ?, ?, 'UNMANAGED')
                            """, run.namespace(), scope, run.cuts().observations() + "|" + scope);
                }
            }
        }
    }

    static HikariDataSource dataSource(String jdbc, int connections) {
        return dataSource(jdbc, connections, null);
    }

    private static HikariDataSource dataSource(String jdbc, int connections, SimpleMeterRegistry registry) {
        var config = new HikariConfig();
        config.setJdbcUrl(jdbc);
        config.setUsername("postgres");
        config.setMaximumPoolSize(connections);
        config.setMinimumIdle(0);
        config.setConnectionTimeout(3000);
        if (registry != null) {
            config.setMetricsTrackerFactory(new com.zaxxer.hikari.metrics.micrometer.MicrometerMetricsTrackerFactory(registry));
        }
        return new HikariDataSource(config);
    }

    static Admin admin(Run run) throws Exception {
        return Admin.create(Map.of("bootstrap.servers", run.broker(), "request.timeout.ms", 3000,
                "default.api.timeout.ms", 5000));
    }

    static List<String> topicNames(Run run) {
        var names = new ArrayList<>(INPUTS);
        names.addAll(run.topics().all());
        names.addAll(run.ownedCutTopics());
        return List.copyOf(names);
    }

    private static Map<String, String> topicPins(Admin admin, List<String> names) throws Exception {
        return admin.describeTopics(names).allTopicNames().get(10, TimeUnit.SECONDS).entrySet()
                .stream().collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, e -> e.getValue().topicId().toString()));
    }

    private static ShadowConfiguration.Settings workerSettings(Run run, String role) throws Exception {
        return new ShadowConfiguration.Settings(run.broker(), run.namespace(), run.dir().resolve("unused.json"),
                run.dir().resolve(role + "-state"), true, run.threads(), 64, Duration.ofHours(1),
                8_589_934_592L, INPUTS);
    }

    private static Topology topology(Run run, PerformanceMarket market, ShadowConfiguration.Settings settings,
                                     SimpleMeterRegistry metrics, boolean audit) {
        String codec = System.getProperty("bench.observation-codec", "json");
        String fingerprint = CutIdentity.hash("performance-benchmark-v1", market.manifest, market.plan.epoch(), run.partitions());
        if (!"json".equals(codec)) fingerprint = CutIdentity.hash(fingerprint, codec);
        return new ShadowTopology(JSON, market.reference, market.plan, run.topics(), Clock.systemUTC(), metrics,
                fingerprint, settings.quoteHistory(), settings.dedupRetention(), audit, observationWire(codec)).buildCuts(run.cuts(),
                        new ChainCutCoordinator(new AlignedOptionValuation(
                                new BrentImpliedVolatilitySolver(100, 1e-6, .0001, 5))),
                        market.cuts, market.volatility, true, false, run.certifyVolatility(), INPUTS.toArray(String[]::new));
    }

    static ObjectMapper observationWire(String codec) {
        if ("json".equals(codec)) return JSON;
        if (!"smile".equals(codec)) throw new IllegalArgumentException("Unknown private observation codec");
        try {
            // Keep the codec dependency off the default test and serving classpaths.
            var factory = (JsonFactory) Class.forName("com.fasterxml.jackson.dataformat.smile.SmileFactory")
                    .getConstructor().newInstance();
            return ShadowConfiguration.codec(new ObjectMapper(factory).findAndRegisterModules());
        } catch (ReflectiveOperationException unavailable) {
            throw new IllegalStateException("Build the test classpath with -Pequivalent-work-codecs", unavailable);
        }
    }

    private static void prepareGroup(Run run, Admin admin) throws Exception {
        var market = run.market();
        var settings = workerSettings(run, "primer");
        var metrics = new SimpleMeterRegistry();
        try {
            var topology = topology(run, market, settings, metrics, false);
            var names = new ArrayList<>(topicNames(run));
            var primer = new ShadowRuntime(settings, market.plan, run.topics(), topology, metrics, run.ownedCutTopics(),
                    topicPins(admin, names));
            // Let Streams provision its own changelog policies with empty workload inputs.
            primer.start();
            try {
                waitFor(() -> Status.UP.equals(primer.health().getStatus()), "Empty-group primer did not reach UP", 35);
            } finally {
                primer.stop();
            }
            // An empty Streams owner can remain registered until its Kafka session expires.
            waitForPreviousOwner(admin, run.group(), 60);
            var nodes = topology.describe().subtopologies().stream().flatMap(sub -> sub.nodes().stream()).toList();
            var inputs = nodes.stream().filter(Source.class::isInstance).map(Source.class::cast)
                    .flatMap(source -> source.topicSet().stream()).distinct().sorted().toList();
            names.addAll(nodes.stream().filter(Processor.class::isInstance).map(Processor.class::cast)
                    .flatMap(node -> node.stores().stream()).distinct()
                    .map(store -> run.group() + "-" + store + "-changelog").toList());
            var pins = topicPins(admin, names);
            var partitions = inputPartitions(run, inputs);
            ShadowRuntime.prepareFreshInputOffsets(admin, run.group(), partitions, pins);
            Files.write(run.dir().resolve("prepared.inputs"), inputs);
            JSON.writeValue(run.dir().resolve("prepared.pins").toFile(), pins);
            System.out.printf("B2B_PREPARED inputs=%d partitions=%d pinned_topics=%d%n",
                    inputs.size(), partitions.size(), pins.size());
        } finally {
            metrics.close();
        }
    }

    private static Set<TopicPartition> inputPartitions(Run run, List<String> inputs) {
        return inputs.stream().flatMap(topic -> java.util.stream.IntStream.range(0, run.partitions())
                .mapToObj(partition -> new TopicPartition(topic, partition))).collect(Collectors.toUnmodifiableSet());
    }

    private static void verifyAssignments(Run run, String phase, int timeoutSeconds) throws Exception {
        var expected = inputPartitions(run, Files.readAllLines(run.dir().resolve("prepared.inputs")));
        long deadline = System.nanoTime() + Duration.ofSeconds(timeoutSeconds).toNanos();
        try (var broker = admin(run)) {
            while (System.nanoTime() < deadline) {
                var group = broker.describeConsumerGroups(List.of(run.group())).describedGroups().get(run.group())
                        .get(5, TimeUnit.SECONDS);
                var assigned = new HashSet<TopicPartition>();
                boolean disjoint = true;
                int shardOwners = 0;
                var shardAssignments = new ArrayList<String>();
                for (var member : group.members()) {
                    var partitions = member.assignment().topicPartitions();
                    int shards = 0;
                    var indices = new ArrayList<Integer>();
                    for (var partition : partitions) {
                        disjoint &= assigned.add(partition);
                        if (partition.topic().equals(run.topics().shards())) {
                            shards++;
                            indices.add(partition.partition());
                        }
                    }
                    if (shards > 0) shardOwners++;
                    if (!indices.isEmpty()) {
                        indices.sort(Integer::compare);
                        shardAssignments.add(indices.toString().replace(" ", ""));
                    }
                }
                if (group.state() == ConsumerGroupState.STABLE && group.members().size() == run.workers() * run.threads()
                        && disjoint && assigned.equals(expected)) {
                    shardAssignments.sort(String::compareTo);
                    System.out.printf("B2B_ASSIGNMENT phase=%s workers=%d stream_members=%d covered=%d "
                                    + "shard_members=%d shard_partitions=%s%n", phase, run.workers(), group.members().size(),
                            assigned.size(), shardOwners, String.join(";", shardAssignments));
                    return;
                }
                Thread.sleep(250);
            }
        }
        throw new IllegalStateException("Benchmark consumer group failed to acquire exact disjoint input partitions");
    }

    private static void worker(Run run, String role) throws Exception {
        var market = run.market();
        var metrics = new SimpleMeterRegistry();
        boolean audit = Boolean.getBoolean("bench.audit-state");
        if (audit) {
            metrics.config().meterFilter(new io.micrometer.core.instrument.config.MeterFilter() {
                @Override
                public io.micrometer.core.instrument.distribution.DistributionStatisticConfig configure(
                        io.micrometer.core.instrument.Meter.Id id,
                        io.micrometer.core.instrument.distribution.DistributionStatisticConfig config) {
                    if (!id.getName().startsWith("qfae.shadow.")) return config;
                    return io.micrometer.core.instrument.distribution.DistributionStatisticConfig.builder()
                            .percentiles(.5, .95, .99, .999).build().merge(config);
                }
            });
        }
        try (var admin = admin(run)) {
            var ids = run.prepareReplicas()
                    ? JSON.readValue(run.dir().resolve("prepared.pins").toFile(), new TypeReference<Map<String, String>>() {})
                    : topicPins(admin, topicNames(run));
            var settings = workerSettings(run, role);
            var topology = topology(run, market, settings, metrics, audit);
            var runtime = new ShadowRuntime(settings, market.plan, run.topics(), topology, metrics, run.ownedCutTopics(), ids);
            int startupLimit = role.equals("restore") ? option("restore-timeout", 95, 5, 360) : 45;
            if (role.equals("restore") && run.workers() == 1 && !Boolean.getBoolean("bench.runtime-recovery")) {
                waitForPreviousOwner(admin, run.namespace() + "-v1-" + market.plan.epoch(), startupLimit);
            }
            try (var admission = new CausalCutControl.Admission(runtime, JSON, metrics);
                 var database = run.certifyVolatility() ? dataSource(run.jdbc() + "?currentSchema=" + run.schema(), 1, metrics) : null;
                 var certifier = database == null ? null : benchmarkCertifier(run, market, ids, metrics, new JdbcTemplate(database))) {
                var listener = new CausalCutControl().causalCutListener(admission);
                var volatilityListener = certifier == null ? null
                        : new VolatilityCertificationControl().volatilityCertificationListener(certifier);
                runtime.start();
                try {
                    var health = runtime.health();
                    if (Status.DOWN.equals(health.getStatus())) {
                        throw new IllegalStateException("Streams startup was rejected: " + health);
                    }
                    try {
                        waitFor(() -> Status.UP.equals(runtime.health().getStatus()), "Streams never reached UP", startupLimit);
                    } catch (IllegalStateException timeout) {
                        throw new IllegalStateException("Streams health at startup deadline: " + runtime.health(), timeout);
                    }
                    listener.start();
                    if (volatilityListener != null) volatilityListener.start();
                    if (role.equals("restore") && run.prepareReplicas()) verifyAssignments(run, "restored", startupLimit);
                    Files.writeString(run.dir().resolve(role + ".ready"), Instant.now().toString());
                    hold(run, role);
                    snapshot(metrics, role);
                } finally {
                    if (volatilityListener != null) volatilityListener.stop();
                    listener.stop();
                    runtime.stop();
                }
            }
        } finally {
            metrics.close();
        }
    }

    private static VolatilityCertificationControl.Worker benchmarkCertifier(Run run, PerformanceMarket market,
            Map<String, String> ids, SimpleMeterRegistry metrics, JdbcTemplate jdbc) throws Exception {
        var manifest = new ShadowConfiguration.Deployment(market.plan.epoch(), run.partitions(),
                market.plan.strikeBucketWidth(), List.of(), market.manifest, ids, market.cuts, market.volatility, null, null);
        // The deterministic key belongs to this synthetic benchmark only and allows its replacement worker to resume.
        byte[] key = java.security.MessageDigest.getInstance("SHA-256")
                .digest(run.namespace().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var checkpoint = new VolatilityPrefixCheckpoint(jdbc, JSON, key, run.namespace(),
                CutIdentity.hash("benchmark-volatility-checkpoint-v1", manifest));
        return new VolatilityCertificationControl.Worker(run.broker(), run.namespace(), market.plan.epoch(), manifest,
                INPUTS, JSON, Clock.systemUTC(), metrics, checkpoint, Duration.ofSeconds(5));
    }

    private static void waitForPreviousOwner(Admin admin, String group, int timeoutSeconds) throws Exception {
        long started = System.nanoTime();
        long deadline = started + Duration.ofSeconds(timeoutSeconds).toNanos();
        while (System.nanoTime() < deadline) {
            try {
                var description = admin.describeConsumerGroups(List.of(group)).describedGroups().get(group)
                        .get(6, TimeUnit.SECONDS);
                if (description.members().isEmpty()) {
                    System.out.printf(Locale.ROOT, "B1_OWNER_RELEASED wait_ms=%.3f%n",
                            (System.nanoTime() - started) / 1e6);
                    return;
                }
            } catch (java.util.concurrent.ExecutionException failure) {
                if (failure.getCause() instanceof org.apache.kafka.common.errors.GroupIdNotFoundException) return;
                throw failure;
            }
            Thread.sleep(500);
        }
        throw new IllegalStateException("Prior benchmark worker retained membership past the recovery deadline");
    }

    private static void projector(Run run) throws Exception {
        String url = run.jdbc() + "?currentSchema=" + run.schema();
        var registry = new SimpleMeterRegistry();
        try (var source = dataSource(url, 4, registry)) {
            var jdbc = new JdbcTemplate(source);
            var factory = new ShadowChainProjection();
            var tx = new DataSourceTransactionManager(source);
            var chains = factory.shadowChainProjectionListener(run.cuts().observations(), run.broker(), jdbc, tx, JSON, registry);
            var contracts = factory.shadowContractProjectionListener(run.cuts().observations(), run.broker(), jdbc, tx, JSON, registry);
            var walBefore = jdbc.queryForObject("SELECT pg_current_wal_insert_lsn()::text", String.class);
            chains.start();
            contracts.start();
            try {
                waitFor(() -> chains.getAssignedPartitions() != null && !chains.getAssignedPartitions().isEmpty()
                        && contracts.getAssignedPartitions() != null && !contracts.getAssignedPartitions().isEmpty(),
                        "SQL listeners never received partitions");
                Files.writeString(run.dir().resolve("projector.ready"), Instant.now().toString());
                hold(run, "projector");
                snapshot(registry, "projector");
                System.out.printf("B1_SQL_WAL bytes=%d%n", jdbc.queryForObject(
                        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), CAST(? AS pg_lsn))", Long.class, walBefore));
            } finally {
                contracts.stop();
                chains.stop();
            }
        } finally {
            registry.close();
        }
    }

    private static void hold(Run run, String role) throws InterruptedException {
        // Child-run lifetime is bounded even if the launcher exits unexpectedly.
        long limit = System.nanoTime() + Duration.ofMinutes(45).toNanos();
        while (System.nanoTime() < limit && !Files.exists(run.dir().resolve(role + ".stop"))) Thread.sleep(200);
    }

    private static void waitFor(BooleanSupplier done, String failure) throws InterruptedException {
        waitFor(done, failure, 45);
    }

    private static void waitFor(BooleanSupplier done, String failure, int timeoutSeconds) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(timeoutSeconds).toNanos();
        while (System.nanoTime() < deadline) {
            if (done.getAsBoolean()) return;
            Thread.sleep(100);
        }
        throw new IllegalStateException(failure);
    }

    private static void snapshot(SimpleMeterRegistry metrics, String role) {
        for (var meter : metrics.getMeters()) {
            String name = meter.getId().getName();
            if ((name.startsWith("qfae.shadow.") || name.startsWith("hikaricp.")) && meter instanceof Timer t && t.count() > 0) {
                System.out.printf(Locale.ROOT, "B1_TIMER role=%s name=%s tags=%s count=%d total_ms=%.3f max_ms=%.3f%n",
                        role, name, meter.getId().getTags(), t.count(), t.totalTime(TimeUnit.MILLISECONDS),
                        t.max(TimeUnit.MILLISECONDS));
                for (var percentile : t.takeSnapshot().percentileValues()) {
                    System.out.printf(Locale.ROOT, "B2R_SERVICE name=%s tags=%s n=%d q=%.3f estimate_ms=%.3f%n",
                            name, meter.getId().getTags(), t.count(), percentile.percentile(),
                            percentile.value(TimeUnit.MILLISECONDS));
                }
            } else if (name.startsWith("qfae.shadow.") && meter instanceof Counter c && c.count() > 0) {
                System.out.printf(Locale.ROOT, "B1_COUNTER role=%s name=%s tags=%s count=%.0f%n",
                        role, name, meter.getId().getTags(), c.count());
            } else if (name.startsWith("kafka.") && name.matches(".*(commit\\.total|bytes\\.(produced|consumed)\\.total)$")) {
                for (var value : meter.measure()) {
                    if (Double.isFinite(value.getValue()) && value.getValue() != 0) {
                        System.out.printf(Locale.ROOT, "B1_KAFKA name=%s tags=%s value=%.3f%n",
                                name, meter.getId().getTags(), value.getValue());
                    }
                }
            }
        }
        var memory = java.lang.management.ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        var gc = java.lang.management.ManagementFactory.getGarbageCollectorMXBeans();
        System.out.printf("B1_JVM role=%s heap_bytes=%d heap_max=%d gc_ms=%d gc_count=%d%n", role,
                memory.getUsed(), memory.getMax(), gc.stream().mapToLong(b -> Math.max(0, b.getCollectionTime())).sum(),
                gc.stream().mapToLong(b -> Math.max(0, b.getCollectionCount())).sum());
    }
}
