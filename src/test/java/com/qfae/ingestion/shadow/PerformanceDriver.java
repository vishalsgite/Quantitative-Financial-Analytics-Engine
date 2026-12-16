package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static com.qfae.ingestion.shadow.ShadowPerformance.option;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.model.PricingModelType;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.springframework.jdbc.core.JdbcTemplate;

/** Paced source writer and separate read-committed observer. Only the observer mutates the receipt ledger. */
final class PerformanceDriver {
    private static final long SECOND = 1_000_000_000L;
    private record Sent(PerformanceMarket.Input input, Instant marketAt, long due, long submitted, long acknowledged,
                        boolean measured) {}
    private record Seen<T>(T event, long at, int partition, long offset, String key) {}
    private record Window(long begin, long end) {}
    private record Analytical(ChainCutAnalytics.Input selected, Instant expiry, CausalPrefix prefix,
                              long kafkaAt, Long sqlAt) {}

    private final ShadowPerformance.Run run;
    private final PerformanceMarket market;
    private final int offered = option("rate", 1000, 1, 10_000);
    private final int warm = option("warm", 4, 0, 300);
    private final int steady = option("steady", 10, 2, 1800);
    private final int drain = option("drain", 28, 3, 360);
    private final int seed = option("seed", 102, 1, Integer.MAX_VALUE);
    private final int skew = option("skew", 65, 50, 100);
    private final int duplicateEvery = option("duplicate-every", 0, 0, 100_000);
    private final int correctionEvery = option("correction-every", 0, 0, 100_000);
    private final int vixEvery = option("vix-every", 0, 0, 100_000);
    private final String mode = System.getProperty("bench.workload", "W01");
    private final int[] mix = Arrays.stream(System.getProperty("bench.mix", "75,10,10,5").split(","))
            .mapToInt(Integer::parseInt).toArray();
    private final Map<UUID, Set<String>> expected = new HashMap<>();
    private final Map<ShadowTopology.Coordinate, Sent> acks = new ConcurrentHashMap<>();
    private final Map<ShadowTopology.Coordinate, PerformanceAccounting.Receipt> receipts = new HashMap<>();
    private final Map<UUID, Seen<ChainCutAnalytics.Envelope>> chains = new HashMap<>();
    private final Map<UUID, Seen<ContractCutObservation>> contracts = new HashMap<>();
    private final Map<UUID, Seen<VolatilityCutWork.Envelope>> volatility = new HashMap<>();
    private final Set<UUID> admissions = new HashSet<>();
    private long admissionRetries;
    private final Map<String, Long> topicRecords = new HashMap<>();
    private final Map<String, Long> topicBytes = new HashMap<>();
    private final Map<String, Long> outcomes = new HashMap<>();
    private final Map<String, Long> partitionProgress = new HashMap<>();
    private final boolean auditState = Boolean.getBoolean("bench.audit-state");
    private final Map<UUID, Long> sqlChains = new HashMap<>();
    private final Map<UUID, Long> sqlContracts = new HashMap<>();
    private final AtomicInteger submitted = new AtomicInteger();
    private final AtomicInteger late = new AtomicInteger();
    private final AtomicInteger saturated = new AtomicInteger();
    private final AtomicInteger pastWindow = new AtomicInteger();
    private final AtomicInteger attempted = new AtomicInteger();
    private final AtomicInteger measuredFailures = new AtomicInteger();
    private final AtomicInteger failed = new AtomicInteger();
    private final AtomicInteger pending = new AtomicInteger();
    private final long[] slot = new long[2];

    PerformanceDriver(ShadowPerformance.Run run) throws Exception {
        this.run = run;
        market = run.market();
        market.all.forEach(instrument -> expected.put(instrument.binding().canonicalId(), market.expectedRoutes(instrument)));
        if (!Set.of("W01", "W03", "W04").contains(mode) || mix.length != 4 || Arrays.stream(mix).sum() != 100
                || Arrays.stream(mix).anyMatch(percent -> percent < 0) || (long) (warm + steady) * offered > 50_000) {
            throw new IllegalArgumentException("Unsupported workload, distribution or per-run source budget");
        }
    }

    void execute() throws Exception {
        if (Boolean.getBoolean("bench.source-only")) {
            var window = new CompletableFuture<Window>();
            generate(window);
            sourceAccounting(window.join().end());
            storage(null);
            return;
        }
        System.out.printf("B2B_MARKET instruments=%d underlyings=%d scopes=%d option_contracts=%d futures=%d "
                        + "shared_vix=1 shards=%d%n", market.all.size(), market.spots.size(), market.cuts.size(),
                market.options.size(), market.futures.size(), market.plan.placements().size());
        var topics = List.of(run.topics().progress(), run.topics().rejected(), run.topics().journal(),
                run.topics().context(), run.topics().shards(),
                run.cuts().admissions(), run.cuts().certified(), run.cuts().requests(), run.cuts().work(), run.cuts().lifecycle(),
                run.cuts().observations(), run.cuts().contracts(), run.cuts().volatility());
        var partitions = topics.stream().flatMap(topic -> java.util.stream.IntStream.range(0, run.partitions())
                .mapToObj(part -> new TopicPartition(topic, part))).toList();
        try (var sender = Executors.newSingleThreadExecutor();
             var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", run.broker(), "isolation.level", "read_committed",
                     "enable.auto.commit", false, "max.poll.records", 512, "fetch.max.wait.ms", 15),
                     Serdes.String().deserializer(), Serdes.ByteArray().deserializer());
             var pool = run.jdbc().isEmpty() ? null : ShadowPerformance.dataSource(
                     run.jdbc() + "?currentSchema=" + run.schema(), 1)) {
            var jdbc = pool == null ? null : new JdbcTemplate(pool);
            reader.assign(partitions);
            reader.seekToBeginning(partitions);
            var window = new CompletableFuture<Window>();
            var writer = sender.submit(() -> {
                try {
                    generate(window);
                } catch (Exception failure) {
                    window.completeExceptionally(failure);
                    throw failure;
                }
                return null;
            });
            Window measured = window.get(20, TimeUnit.SECONDS);
            long begin = measured.begin();
            long end = measured.end();
            long deadline = end + drain * SECOND;
            long nextSnapshot = begin + SECOND;
            long nextSql = begin;
            while (System.nanoTime() < deadline) {
                for (var record : reader.poll(Duration.ofMillis(15))) {
                    long observedAt = System.nanoTime();
                    if (observedAt >= deadline) break;
                    observe(record, observedAt);
                }
                long now = System.nanoTime();
                if (now >= nextSnapshot && nextSnapshot <= end) {
                    snapshot(begin, nextSnapshot);
                    nextSnapshot += SECOND;
                }
                if (jdbc != null && now >= nextSql && now < deadline) {
                    sqlObserve(jdbc, deadline);
                    nextSql = now + TimeUnit.MILLISECONDS.toNanos(250);
                }
                if (writer.isDone()) writer.get();
            }
            writer.get(15, TimeUnit.SECONDS);
            report(begin, end, deadline);
            reportQuoteObligations(begin, end);
            reportCorrections();
            verifyResults(jdbc);
            sourceAccounting(end);
            storage(jdbc);
            if (auditState) auditChangelogs(reader);
        }
    }

    private void generate(CompletableFuture<Window> window) throws Exception {
        var random = new SplittableRandom(seed);
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", run.broker(), "acks", "all",
                "enable.idempotence", true, "linger.ms", 2, "max.block.ms", 2000,
                "request.timeout.ms", 2500, "delivery.timeout.ms", 5000),
                Serdes.String().serializer(), Serdes.ByteArray().serializer())) {
            // Fetch metadata before the paced run. Bootstrapping has no place in a steady throughput denominator.
            for (String topic : List.of(TICKS, CANDLES, CORRECTED)) producer.partitionsFor(topic);
            long id = 1;
            for (var instrument : market.all) {
                var at = Instant.now();
                send(producer, market.quote(instrument, at, id++), at, System.nanoTime(), false);
            }
            for (var instrument : market.spots) {
                for (int minute = 0; minute < 3; minute++) {
                    var at = Instant.now();
                    send(producer, market.candle(instrument, minute, at, id++), market.candleBase.plusSeconds(60L * (minute + 1)),
                            System.nanoTime(), false);
                }
            }
            producer.flush();
            long start = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(250);
            long begin = start + warm * SECOND;
            long end = begin + steady * SECOND;
            Files.writeString(run.dir().resolve("load.start"), Instant.now().toString());
            window.complete(new Window(begin, end));
            PerformanceMarket.Input previous = null;
            Instant previousMarket = null;
            int correction = 0;
            int count = (warm + steady) * offered;
            for (int i = 0; i < count; i++) {
                long due = start + i * SECOND / offered;
                boolean measured = due >= begin;
                var scheduledInstrument = choose(random, i);
                pace(due);
                if (pending.get() >= 4096) {
                    if (measured) saturated.incrementAndGet();
                    continue;
                }
                if (System.nanoTime() - due > TimeUnit.MILLISECONDS.toNanos(125)) {
                    if (measured) late.incrementAndGet();
                    continue;
                }
                Instant at = Instant.now();
                PerformanceMarket.Input message;
                if (measured && duplicateEvery > 0 && i % duplicateEvery == 0 && previous != null) {
                    message = new PerformanceMarket.Input(previous.topic(), previous.instrument(), previous.body(), true);
                    at = previousMarket;
                } else if (measured && correctionEvery > 0 && i % correctionEvery == 0 && correction < 2) {
                    // Queue a successor before its predecessor to exercise bounded reconciliation.
                    message = market.correction(market.spots.getFirst(), 1, 2 - correction++, at, id++);
                    at = market.candleBase.plusSeconds(120);
                } else {
                    var instrument = vixEvery > 0 && i % vixEvery == 0 ? market.vix : scheduledInstrument;
                    if (instrument == null) {
                        message = market.candle(market.spots.get(i % market.spots.size()), 2, at, id++);
                        at = market.candleBase.plusSeconds(180);
                    } else {
                        message = market.quote(instrument, at, id++);
                    }
                }
                if (System.nanoTime() >= end) {
                    if (measured) pastWindow.incrementAndGet();
                    continue;
                }
                if (System.nanoTime() - due > TimeUnit.MILLISECONDS.toNanos(125)) {
                    if (measured) late.incrementAndGet();
                    continue;
                }
                if (send(producer, message, at, due, measured) && !message.duplicate()) {
                    previous = message;
                    previousMarket = at;
                }
            }
            producer.flush();
        }
    }

    private PerformanceMarket.Instrument choose(SplittableRandom random, int index) {
        if (mode.equals("W01")) return market.all.get(index % market.all.size());
        int roll = random.nextInt(100);
        if (roll >= mix[0] + mix[1] + mix[2]) return null;
        int underlying = random.nextInt(100) < skew || market.spots.size() == 1 ? 0 : 1;
        if (roll < mix[0]) {
            int per = market.options.size() / market.spots.size();
            int next = (int) (slot[underlying]++ % per);
            return market.options.get(underlying * per + next);
        }
        if (roll < mix[0] + mix[1]) return market.spots.get(underlying);
        int per = market.futures.size() / market.spots.size();
        return market.futures.get(underlying * per + random.nextInt(per));
    }

    private boolean send(KafkaProducer<String, byte[]> producer, PerformanceMarket.Input message,
                         Instant at, long due, boolean measured) {
        var binding = message.instrument().binding();
        int partition = Math.floorMod(binding.providerToken(), run.partitions());
        long sent = System.nanoTime();
        if (measured) attempted.incrementAndGet();
        pending.incrementAndGet();
        try {
            producer.send(new ProducerRecord<>(message.topic(), partition, Instant.now().toEpochMilli(),
                    binding.canonicalId().toString(), message.body()), (meta, error) -> {
                pending.decrementAndGet();
                if (error != null) {
                    failed.incrementAndGet();
                    if (measured) measuredFailures.incrementAndGet();
                    return;
                }
                var coordinate = new ShadowTopology.Coordinate(meta.topic(), meta.partition(), meta.offset());
                acks.put(coordinate, new Sent(message, at, due, sent, System.nanoTime(), measured));
            });
            if (measured) submitted.incrementAndGet();
            return true;
        } catch (org.apache.kafka.common.KafkaException unavailable) {
            pending.decrementAndGet();
            failed.incrementAndGet();
            if (measured) measuredFailures.incrementAndGet();
            return false;
        }
    }

    private void sourceAccounting(long end) throws Exception {
        var measured = acks.entrySet().stream().filter(e -> e.getValue().measured()).toList();
        var outstanding = new HashSet<ShadowTopology.Coordinate>();
        measured.forEach(e -> outstanding.add(e.getKey()));
        var partitions = outstanding.stream().map(c -> new TopicPartition(c.topic(), c.partition())).distinct().toList();
        try (var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", run.broker(), "isolation.level", "read_committed",
                "enable.auto.commit", false, "max.poll.records", 512), Serdes.String().deserializer(), Serdes.ByteArray().deserializer())) {
            reader.assign(partitions);
            if (!partitions.isEmpty()) {
                var first = new HashMap<TopicPartition, Long>();
                for (var coordinate : outstanding) {
                    first.merge(new TopicPartition(coordinate.topic(), coordinate.partition()), coordinate.offset(), Math::min);
                }
                first.forEach(reader::seek);
                long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                while (!outstanding.isEmpty() && System.nanoTime() < deadline) {
                    for (var record : reader.poll(Duration.ofMillis(200))) {
                        outstanding.remove(new ShadowTopology.Coordinate(record.topic(), record.partition(), record.offset()));
                    }
                }
            }
        }
        int scheduled = steady * offered;
        System.out.printf("F3A_SOURCE scheduled=%d attempted=%d submitted=%d ack=%d ack_during_offer=%d committed=%d "
                        + "producer_failure=%d schedule_expired=%d in_flight_limit=%d after_window=%d%n", scheduled,
                attempted.get(), submitted.get(), measured.size(), measured.stream().filter(e -> e.getValue().acknowledged() < end).count(),
                measured.size() - outstanding.size(), measuredFailures.get(), late.get(), saturated.get(), pastWindow.get());
        if (!outstanding.isEmpty() || scheduled != attempted.get() + late.get() + saturated.get() + pastWindow.get()
                || attempted.get() != measured.size() + measuredFailures.get()) {
            throw new IllegalStateException("Scheduled and committed source populations diverged");
        }
        percentiles("source_accounted_submit_lateness", new ArrayList<>(measured.stream()
                .map(e -> e.getValue().submitted() - e.getValue().due()).toList()));
    }

    private void storage(JdbcTemplate jdbc) throws Exception {
        try (var admin = ShadowPerformance.admin(run)) {
            var brokers = admin.describeCluster().nodes().get(5, TimeUnit.SECONDS).stream()
                    .map(org.apache.kafka.common.Node::id).toList();
            var logs = admin.describeLogDirs(brokers).allDescriptions().get(5, TimeUnit.SECONDS);
            long bytes = logs.values().stream().flatMap(dirs -> dirs.values().stream())
                    .flatMap(dir -> dir.replicaInfos().values().stream()).mapToLong(info -> info.size()).sum();
            System.out.printf("F3A_KAFKA_STORAGE partition_replica_bytes=%d%n", bytes);
        }
        if (jdbc != null) {
            var bytes = jdbc.queryForObject("""
                    SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0)
                    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = current_schema() AND c.relkind IN ('r','m')
                    """, Long.class);
            System.out.printf("F3A_SQL_STORAGE relation_bytes=%d%n", bytes);
        }
    }

    private void observe(ConsumerRecord<String, byte[]> record, long now) throws Exception {
        var topic = record.topic();
        topicRecords.merge(topic, 1L, Long::sum);
        topicBytes.merge(topic, (long) Math.max(0, record.serializedValueSize()), Long::sum);
        if (topic.equals(run.topics().progress())) {
            var progress = JSON.readValue(record.value(), ShadowTopology.Progress.class);
            receipts.computeIfAbsent(progress.source(), ignored -> new PerformanceAccounting.Receipt()).record(progress, now);
            outcomes.merge(progress.stage() + "/" + progress.disposition(), 1L, Long::sum);
            if (auditState) {
                partitionProgress.merge(progress.stage() + "/" + progress.position().partition(), 1L, Long::sum);
            }
        } else if (topic.equals(run.topics().rejected())) {
            var rejected = JSON.readValue(record.value(), MbdcObservationDecoder.Disposition.class);
            var source = new ShadowTopology.Coordinate(rejected.topic(), rejected.partition(), rejected.offset());
            receipts.computeIfAbsent(source, ignored -> new PerformanceAccounting.Receipt()).reject(rejected.reason(), now);
        } else if (topic.equals(run.cuts().admissions())) {
            admissions.add(JSON.readValue(record.value(), ChainCut.class).id());
            if (record.headers().lastHeader(CausalCutControl.AUTOMATIC_RETRY_HEADER) != null) admissionRetries++;
        } else if (topic.equals(run.cuts().observations())) {
            var event = JSON.readValue(record.value(), ChainCutAnalytics.Envelope.class);
            unique(chains, event.eventId(), new Seen<>(event, now, record.partition(), record.offset(), record.key()));
        } else if (topic.equals(run.cuts().contracts())) {
            var event = JSON.readValue(record.value(), ContractCutObservation.class);
            unique(contracts, event.eventId(), new Seen<>(event, now, record.partition(), record.offset(), record.key()));
        } else if (topic.equals(run.cuts().volatility())) {
            var event = JSON.readValue(record.value(), VolatilityCutWork.Envelope.class);
            unique(volatility, event.eventId(), new Seen<>(event, now, record.partition(), record.offset(), record.key()));
        } else if (topic.equals(run.cuts().lifecycle())) {
            var event = JSON.readValue(record.value(), ShadowTopology.CutLifecycle.class);
            outcomes.merge("cut/" + event.stage() + "/" + event.disposition() + "/" + event.reason(), 1L, Long::sum);
        }
    }

    private static <T> void unique(Map<UUID, Seen<T>> events, UUID id, Seen<T> event) {
        if (events.putIfAbsent(id, event) != null) throw new IllegalStateException("Duplicate immutable output " + id);
    }

    private void sqlObserve(JdbcTemplate jdbc, long deadline) {
        readIds(jdbc, "shadow_chain_observation", sqlChains, deadline);
        readIds(jdbc, "shadow_contract_observation", sqlContracts, deadline);
    }

    private static void readIds(JdbcTemplate jdbc, String table, Map<UUID, Long> observed, long deadline) {
        jdbc.query("SELECT event_id FROM " + table, rows -> {
            long seen = System.nanoTime();
            if (seen < deadline) observed.putIfAbsent(rows.getObject(1, UUID.class), seen);
        });
    }

    private long completion(Sent sent, PerformanceAccounting.Receipt receipt) {
        if (receipt == null) return 0;
        var binding = sent.input().instrument().binding();
        return receipt.completion(sent.input().duplicate() ? Set.of() : expected.get(binding.canonicalId()),
                sent.input().duplicate(), binding.product() != Product.OPTION);
    }

    private void snapshot(long begin, long at) {
        long acknowledged = 0;
        long complete = 0;
        for (var entry : acks.entrySet()) {
            var sent = entry.getValue();
            if (!sent.measured() || sent.acknowledged() >= at) continue;
            acknowledged++;
            long done = completion(sent, receipts.get(entry.getKey()));
            if (done != 0 && done < at) complete++;
        }
        System.out.printf("B1_BACKLOG second=%d broker_acked=%d route_complete=%d backlog=%d%n",
                (at - begin) / SECOND, acknowledged, complete, acknowledged - complete);
    }

    private void report(long begin, long end, long deadline) {
        long requestedCuts = topicRecords.getOrDefault(run.cuts().admissions(), 0L);
        System.out.printf("B1_ADMISSIONS records=%d distinct=%d repeated_ids=%d%n",
                requestedCuts, admissions.size(), requestedCuts - admissions.size());
        System.out.printf("B2A_ADMISSIONS durable_retries=%d%n", admissionRetries);
        long acknowledged = 0, consumed = 0, complete = 0, useful = 0, completeByEnd = 0, bytes = 0, last = end;
        var ackTime = new ArrayList<Long>();
        var ingestTime = new ArrayList<Long>();
        var routerTime = new ArrayList<Long>();
        var contextTime = new ArrayList<Long>();
        var finishTime = new ArrayList<Long>();
        var scheduledTime = new ArrayList<Long>();
        for (var entry : acks.entrySet()) {
            var sent = entry.getValue();
            if (!sent.measured()) continue;
            acknowledged++;
            bytes += sent.input().body().length;
            ackTime.add(sent.acknowledged() - sent.submitted());
            scheduledTime.add(sent.submitted() - sent.due());
            var receipt = receipts.get(entry.getKey());
            if (receipt != null && receipt.stage("ingress") != null) {
                consumed++;
                ingestTime.add(receipt.stage("ingress").observedAt() - sent.submitted());
            }
            if (receipt != null && receipt.stage("router") != null) {
                routerTime.add(receipt.stage("router").observedAt() - sent.submitted());
            }
            if (receipt != null && receipt.stage("context") != null) {
                contextTime.add(receipt.stage("context").observedAt() - sent.submitted());
            }
            long done = completion(sent, receipt);
            if (done == 0) continue;
            complete++;
            if (receipt.useful()) useful++;
            if (done < end) completeByEnd++;
            last = Math.max(last, done);
            finishTime.add(done - sent.due());
        }
        System.out.printf(Locale.ROOT, "B1_SOURCE workload=%s seed=%d warm_s=%d steady_s=%d planned=%d submitted=%d "
                        + "broker_acked=%d consumed=%d route_complete=%d useful_ingress=%d complete_by_offer_end=%d "
                        + "deadline_miss=%d producer_failed=%d outstanding=%d input_bytes=%d submitted_per_s=%.2f "
                        + "route_by_end_per_s=%.2f route_including_drain_per_s=%.2f drain_ms=%.1f%n",
                mode, seed, warm, steady, offered * steady, submitted.get(), acknowledged, consumed, complete, useful,
                completeByEnd, late.get(), failed.get(), acknowledged - complete, bytes, submitted.get() / (double) steady,
                completeByEnd / (double) steady, complete * (double) SECOND / (last - begin), (last - end) / 1e6);
        System.out.printf("B1_ALL_PHASES broker_acked=%d source_value_bytes=%d%n", acks.size(),
                acks.values().stream().mapToLong(sent -> sent.input().body().length).sum());
        percentiles("producer_schedule_lateness", scheduledTime);
        percentiles("producer_to_ack", ackTime);
        percentiles("producer_to_ingress_progress", ingestTime);
        percentiles("producer_to_router_progress", routerTime);
        percentiles("producer_to_context_progress", contextTime);
        percentiles("scheduled_to_route_complete", finishTime);
        var chainLag = new ArrayList<Long>();
        var sqlLag = new ArrayList<Long>();
        long eligible = 0, fit = 0, greek = 0, legs = 0, parity = 0, basis = 0, attribution = 0, liquidity = 0;
        double absVolError = 0;
        for (var one : chains.values()) {
            if (one.at() < begin || one.at() > deadline) continue;
            var chain = one.event();
            if (!chain.eligibleForPointInTime() || chain.payload() == null) continue;
            eligible++;
            var payload = chain.payload();
            parity += payload.parity().size();
            basis += payload.futures().size();
            if (payload.attributions() != null) attribution += payload.attributions().size();
            chainLag.add(Duration.between(chain.cutoffAt(), chain.calculatedAt()).toNanos());
            for (var leg : payload.legs()) {
                legs++;
                if (leg.book() != null && leg.book().midInrPerUnit() != null) liquidity++;
                for (var premium : leg.premiums()) {
                    if (premium.impliedVolatilityDecimal() != null) {
                        fit++;
                        if (premium.source().equals("MID")) {
                            absVolError = Math.max(absVolError, Math.abs(premium.impliedVolatilityDecimal() - PerformanceMarket.SIGMA));
                        }
                    }
                    if (premium.rawGreeksPerUnit() != null) greek++;
                }
            }
        }
        for (var entry : sqlContracts.entrySet()) {
            var kafka = contracts.get(entry.getKey());
            if (kafka != null && kafka.at() >= begin) sqlLag.add(entry.getValue() - kafka.at());
        }
        long eligibleContracts = contracts.values().stream().filter(e -> e.event().eligibleForPointInTime()).count();
        long recovered = volatility.values().stream().filter(e -> e.event().supersedesEventId() != null).count();
        System.out.printf(Locale.ROOT, "B1_OUTPUT chain=%d eligible_chain=%d contract=%d eligible_contract=%d "
                        + "calibrated_premiums=%d greek_vectors=%d observed_legs=%d parity_bands=%d futures=%d "
                        + "liquidity_legs=%d attribution=%d realized=%d realized_successors=%d sql_chain=%d sql_contract=%d "
                        + "mid_iv_error_max=%.8f%n",
                chains.size(), eligible, contracts.size(), eligibleContracts, fit, greek, legs, parity, basis,
                liquidity, attribution, volatility.size(), recovered, sqlChains.size(), sqlContracts.size(), absVolError);
        System.out.printf("F3_VOLATILITY eligible=%d eligible_during_offer=%d%n",
                volatility.values().stream().filter(e -> e.event().eligibleForPointInTime()).count(),
                volatility.values().stream().filter(e -> e.event().eligibleForPointInTime()
                        && e.at() >= begin && e.at() < end).count());
        System.out.printf("F3_QUOTE_OUTPUT eligible_chain_during_offer=%d eligible_contract_during_offer=%d%n",
                chains.values().stream().filter(e -> e.event().eligibleForPointInTime()
                        && e.at() >= begin && e.at() < end).count(),
                contracts.values().stream().filter(e -> e.event().eligibleForPointInTime()
                        && e.at() >= begin && e.at() < end).count());
        percentiles("market_cut_to_calculated_for_eligible_output", chainLag);
        percentiles("contract_observer_to_sql_observer_signed", sqlLag);
        topicRecords.keySet().stream().sorted().forEach(topic -> System.out.printf("B1_TOPIC name=%s records=%d value_bytes=%d%n",
                topic.replace(run.namespace(), "benchmark"), topicRecords.get(topic), topicBytes.get(topic)));
        outcomes.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry ->
                System.out.printf("B1_OUTCOME reason=%s count=%d%n", entry.getKey(), entry.getValue()));
        partitionProgress.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry ->
                System.out.printf("B2R_PARTITION stage_partition=%s records=%d%n", entry.getKey(), entry.getValue()));
    }

    private void auditChangelogs(KafkaConsumer<String, byte[]> reader) {
        String application = run.namespace() + "-v1-" + market.plan.epoch();
        var partitions = reader.listTopics(Duration.ofSeconds(4)).entrySet().stream()
                .filter(e -> e.getKey().startsWith(application + "-") && e.getKey().endsWith("-changelog"))
                .flatMap(e -> e.getValue().stream().map(info -> new TopicPartition(info.topic(), info.partition())))
                .toList();
        if (partitions.isEmpty() || partitions.size() > 128) {
            System.out.printf("B2R_CHANGELOG unavailable_partitions=%d%n", partitions.size());
            return;
        }
        var ends = reader.endOffsets(partitions, Duration.ofSeconds(4));
        reader.assign(partitions);
        reader.seekToBeginning(partitions);
        var pending = new HashSet<>(partitions);
        Map<String, Long> records = new HashMap<>();
        Map<String, Long> bytes = new HashMap<>();
        long stop = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!pending.isEmpty() && System.nanoTime() < stop) {
            for (var record : reader.poll(Duration.ofMillis(50))) {
                if (record.offset() >= ends.get(new TopicPartition(record.topic(), record.partition()))) continue;
                records.merge(record.topic(), 1L, Long::sum);
                bytes.merge(record.topic(), (long) Math.max(0, record.serializedValueSize()), Long::sum);
            }
            for (var partition : List.copyOf(pending)) {
                if (reader.position(partition, Duration.ofMillis(250)) >= ends.get(partition)) {
                    reader.pause(List.of(partition));
                    pending.remove(partition);
                }
            }
        }
        for (String topic : partitions.stream().map(TopicPartition::topic).distinct().sorted().toList()) {
            boolean complete = pending.stream().noneMatch(partition -> partition.topic().equals(topic));
            System.out.printf("B2R_CHANGELOG store=%s records=%d value_bytes=%d complete=%b%n",
                    topic.substring(application.length() + 1), records.getOrDefault(topic, 0L),
                    bytes.getOrDefault(topic, 0L), complete);
        }
    }

    private void verifyResults(JdbcTemplate jdbc) {
        var ineligibleReasons = new java.util.TreeMap<String, Long>();
        if (!acks.keySet().containsAll(receipts.keySet())) throw new IllegalStateException("Progress has no acknowledged source");
        Map<UUID, Set<UUID>> children = new HashMap<>();
        for (var child : contracts.values()) {
            var event = child.event();
            var chain = chains.get(event.chainEventId());
            if (chain == null || !chain.event().revisionId().equals(event.chainRevisionId())
                    || chain.event().eligibleForPointInTime() != event.eligibleForPointInTime()
                            && event.eligibleForPointInTime()) {
                throw new IllegalStateException("Contract does not match committed parent revision");
            }
            if (!children.computeIfAbsent(event.chainEventId(), ignored -> new HashSet<>()).add(event.contractId())) {
                throw new IllegalStateException("Duplicate child in one chain revision");
            }
            if (event.eligibleForPointInTime()) checkOption(event, chain.event());
        }
        for (var event : chains.values()) {
            if (event.event().eligibleForPointInTime()
                    && !Set.copyOf(event.event().expectedContracts()).equals(children.get(event.event().eventId()))) {
                throw new IllegalStateException("Missing eligible child output");
            }
            if (event.event().eligibleForPointInTime()) verifyParity(event.event());
            else for (String reason : event.event().reasons()) ineligibleReasons.merge(reason, 1L, Long::sum);
        }
        ineligibleReasons.forEach((reason, count) -> System.out.printf("B2R_INELIGIBLE_CUT reason=%s count=%d%n", reason, count));
        if (jdbc != null) verifySql(jdbc);
    }

    private void reportQuoteObligations(long begin, long end) throws java.io.IOException {
        Map<UUID, List<Analytical>> byInstrument = new HashMap<>();
        Map<UUID, List<Seen<ContractCutObservation>>> children = new HashMap<>();
        for (var child : contracts.values()) {
            children.computeIfAbsent(child.event().chainEventId(), ignored -> new ArrayList<>()).add(child);
        }
        for (var observed : chains.values()) {
            var event = observed.event();
            if (!event.eligibleForPointInTime() || event.payload() == null) continue;
            var payload = event.payload();
            var legs = children.getOrDefault(event.eventId(), List.of());
            if (legs.size() != event.expectedContracts().size()) continue;
            long committed = observed.at();
            Long projected = sqlChains.get(event.eventId());
            for (var leg : legs) {
                committed = Math.max(committed, leg.at());
                Long sql = sqlContracts.get(leg.event().eventId());
                projected = projected == null || sql == null ? null : Math.max(projected, sql);
            }
            var inputs = new ArrayList<ChainCutAnalytics.Input>();
            inputs.add(payload.spotContext());
            payload.legs().forEach(leg -> inputs.add(leg.input()));
            payload.futures().forEach(future -> inputs.add(future.input()));
            for (var input : inputs) {
                if (input == null) continue;
                byInstrument.computeIfAbsent(input.instrumentId(), ignored -> new ArrayList<>()).add(
                        new Analytical(input, payload.expiry(), payload.causalPrefix(), committed, projected));
            }
        }
        var kafkaLatency = new ArrayList<Long>();
        var sqlLatency = new ArrayList<Long>();
        Map<String, Long> uncovered = new HashMap<>();
        int kafkaByEnd = 0, sqlByEnd = 0, required = 0;
        int requiredAfterRestore = 0, kafkaAfterRestore = 0, sqlAfterRestore = 0, kafkaAfterRestoreInOffer = 0;
        var restoreMarker = run.dir().resolve("restore.ready");
        Instant restoredAt = Files.isRegularFile(restoreMarker) ? Instant.parse(Files.readString(restoreMarker).strip()) : null;
        for (var entry : acks.entrySet()) {
            var sent = entry.getValue();
            var instrument = sent.input().instrument();
            if (!sent.measured() || sent.input().duplicate() || !TICKS.equals(sent.input().topic())
                    || expected.get(instrument.binding().canonicalId()).isEmpty()) continue;
            required++;
            boolean afterRestore = restoredAt != null && !sent.marketAt().isBefore(restoredAt);
            if (afterRestore) requiredAfterRestore++;
            var receipt = receipts.get(entry.getKey());
            long routeAt = completion(sent, receipt);
            if (routeAt == 0 || !receipt.useful()) {
                String reason = routeAt == 0 ? "ROUTE_INCOMPLETE_AT_DEADLINE" : "TERMINAL_ROUTE_DISPOSITION";
                reportUncovered(entry.getKey(), reason, afterRestore, uncovered);
                continue;
            }
            var expiries = instrument.binding().product() == Product.OPTION ? List.of(instrument.expiry())
                    : market.cuts.stream().filter(c -> c.underlying().equals(instrument.binding().underlyingId()))
                            .map(ChainCut.Automatic::expiry).toList();
            long kafka = routeAt;
            long sql = routeAt;
            String firstGap = null;
            for (Instant expiry : expiries) {
                long firstKafka = Long.MAX_VALUE;
                long firstSql = Long.MAX_VALUE;
                boolean hadSlice = false;
                boolean hadNewEnough = false;
                for (var candidate : byInstrument.getOrDefault(instrument.binding().canonicalId(), List.of())) {
                    // Newer observations represent coalescing only inside the same instrument and expiry obligation.
                    if (!candidate.expiry().equals(expiry)) continue;
                    hadSlice = true;
                    if (candidate.selected().eventAt().isBefore(sent.marketAt())) continue;
                    hadNewEnough = true;
                    if (!covered(candidate.prefix(), entry.getKey())) continue;
                    firstKafka = Math.min(firstKafka, candidate.kafkaAt());
                    if (candidate.sqlAt() != null) firstSql = Math.min(firstSql, candidate.sqlAt());
                }
                kafka = Math.max(kafka, firstKafka);
                sql = Math.max(sql, firstSql);
                if (firstGap == null && firstKafka == Long.MAX_VALUE) {
                    firstGap = !hadSlice ? "NO_ELIGIBLE_INSTRUMENT_SLICE_OBSERVED"
                            : !hadNewEnough ? "OLDER_SELECTED_QUOTE_ONLY" : "SOURCE_PREFIX_NOT_COVERED";
                }
            }
            if (firstGap != null) reportUncovered(entry.getKey(), firstGap, afterRestore, uncovered);
            else if (sql == Long.MAX_VALUE && !run.jdbc().isEmpty()) {
                reportUncovered(entry.getKey(), "SQL_PROJECTION_NOT_OBSERVED", afterRestore, uncovered);
            }
            if (kafka != Long.MAX_VALUE) kafkaLatency.add(kafka - sent.due());
            if (sql != Long.MAX_VALUE) sqlLatency.add(sql - sent.due());
            if (kafka < end) kafkaByEnd++;
            if (sql < end) sqlByEnd++;
            if (afterRestore) {
                if (kafka != Long.MAX_VALUE) kafkaAfterRestore++;
                if (sql != Long.MAX_VALUE) sqlAfterRestore++;
                if (kafka < end) kafkaAfterRestoreInOffer++;
            }
        }
        System.out.printf(Locale.ROOT, "B1_ANALYTICAL_QUOTES required=%d kafka_covered=%d sql_covered=%d "
                        + "kafka_before_end=%d sql_before_end=%d kafka_steady_per_s=%.2f sql_steady_per_s=%.2f%n",
                required, kafkaLatency.size(), sqlLatency.size(), kafkaByEnd, sqlByEnd,
                kafkaByEnd / (double) (end - begin) * SECOND, sqlByEnd / (double) (end - begin) * SECOND);
        if (restoredAt != null) {
            System.out.printf("B2A_POST_RESTORE required=%d kafka_covered=%d sql_covered=%d kafka_in_offer=%d%n",
                    requiredAfterRestore, kafkaAfterRestore, sqlAfterRestore, kafkaAfterRestoreInOffer);
        }
        uncovered.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry ->
                System.out.printf("B2R_UNCOVERED reason=%s count=%d%n", entry.getKey(), entry.getValue()));
        percentiles("scheduled_quote_to_eligible_kafka", kafkaLatency);
        percentiles("scheduled_quote_to_projected_sql", sqlLatency);
    }

    private static void reportUncovered(ShadowTopology.Coordinate source, String reason, boolean afterRestore,
                                        Map<String, Long> counts) {
        counts.merge(reason, 1L, Long::sum);
        System.out.printf("B2R_OBLIGATION source_partition=%d source_offset=%d reason=%s post_restore=%b%n",
                source.partition(), source.offset(), reason, afterRestore);
    }

    private void reportCorrections() {
        int acknowledged = 0;
        var successorLatency = new ArrayList<Long>();
        for (var entry : acks.entrySet()) {
            var source = entry.getKey();
            var sent = entry.getValue();
            if (!sent.measured() || !CORRECTED.equals(source.topic()) || sent.input().duplicate()) continue;
            acknowledged++;
            volatility.values().stream()
                    .filter(seen -> seen.event().supersedesEventId() != null)
                    .filter(seen -> seen.event().inputs().stream().anyMatch(input -> input.topic().equals(source.topic())
                            && input.partition() == source.partition() && input.offset().equals(Long.toString(source.offset()))))
                    .mapToLong(Seen::at).min().ifPresent(at -> successorLatency.add(at - sent.due()));
        }
        if (acknowledged > 0) {
            System.out.printf("B2A_CORRECTION acknowledged=%d successor_covered=%d outstanding=%d%n",
                    acknowledged, successorLatency.size(), acknowledged - successorLatency.size());
            percentiles("scheduled_correction_to_linked_successor", successorLatency);
        }
    }

    private static boolean covered(CausalPrefix prefix, ShadowTopology.Coordinate position) {
        return prefix != null && prefix.fences().stream().anyMatch(f -> f.stage() == CausalPrefix.Stage.SOURCE
                && f.topic().equals(position.topic()) && f.partition() == position.partition()
                && position.offset() >= f.retainedStart() && position.offset() < f.stableEndExclusive());
    }

    private void verifyParity(ChainCutAnalytics.Envelope chain) {
        var result = chain.payload();
        var spot = market.spots.stream().filter(i -> i.binding().canonicalId().equals(result.underlying()))
                .findFirst().orElseThrow();
        double forward = spot.mid() * Math.exp(PerformanceMarket.RATE
                * PerformanceMarket.years(chain.cutoffAt(), result.expiry()));
        for (var band : result.parity()) {
            if (forward < band.lower() - .02 || forward > band.upper() + .02) {
                throw new IllegalStateException("Benchmark put/call parity did not enclose the synthetic forward");
            }
        }
    }

    private void checkOption(ContractCutObservation option, ChainCutAnalytics.Envelope chain) {
        var leg = option.contract();
        var input = leg.input();
        var slice = chain.payload();
        if (slice.causalPrefix() == null || !slice.coverage().sourcePrefixVerified()
                || input.knownAt().isAfter(option.knowledgeCut()) || input.eventAt().isAfter(option.marketCut())) {
            throw new IllegalStateException("Ineligible contract incorrectly marked point-in-time eligible");
        }
        var instrument = market.options.stream().filter(i -> i.binding().canonicalId().equals(option.contractId())).findFirst().orElseThrow();
        var pricing = new BlackScholesFormula.Input(PricingModelType.BLACK_SCHOLES_MERTON, leg.side() == Side.CE,
                instrument.spot(), instrument.binding().strike().doubleValue(), PerformanceMarket.years(option.marketCut(), option.expiry()),
                PerformanceMarket.RATE, 0);
        var mid = leg.premiums().stream().filter(p -> p.source().equals("MID")).findFirst().orElseThrow();
        if (mid.impliedVolatilityDecimal() == null || mid.rawGreeksPerUnit() == null
                || Math.abs(BlackScholesFormula.prepare(pricing).price(mid.impliedVolatilityDecimal()) - instrument.mid()) > .003) {
            throw new IllegalStateException("Synthetic option price/IV/Greek check failed");
        }
    }

    private void verifySql(JdbcTemplate jdbc) {
        var pendingChain = new HashSet<>(chains.keySet());
        pendingChain.removeAll(sqlChains.keySet());
        var pendingChildren = new HashSet<>(contracts.keySet());
        pendingChildren.removeAll(sqlContracts.keySet());
        if (!chains.keySet().containsAll(sqlChains.keySet()) || !contracts.keySet().containsAll(sqlContracts.keySet())) {
            throw new IllegalStateException("Unexpected immutable SQL observation");
        }
        Map<UUID, List<Seen<ContractCutObservation>>> byContract = new HashMap<>();
        for (var seen : contracts.values()) {
            byContract.computeIfAbsent(seen.event().contractId(), ignored -> new ArrayList<>()).add(seen);
        }
        var cutOrder = Comparator.comparing(ContractCutObservation::marketCut)
                .thenComparing(ContractCutObservation::knowledgeCut);
        long prefixes = 0;
        long olderArrivals = 0;
        for (var seen : contracts.values()) {
            var contract = seen.event();
            var chain = chains.get(contract.chainEventId());
            if (!contract.eligibleForPointInTime() || pendingChildren.contains(contract.eventId())
                    || pendingChain.contains(contract.chainEventId())) continue;
            // The prefix query returns the latest cut within the prefix. A delayed older child may close it.
            var withinPrefix = byContract.get(contract.contractId()).stream()
                    .filter(child -> child.partition() == seen.partition() && child.offset() <= seen.offset()
                            && child.event().calculationConfigHash().equals(contract.calculationConfigHash())).toList();
            if (withinPrefix.stream().anyMatch(child -> pendingChildren.contains(child.event().eventId())
                    || pendingChain.contains(child.event().chainEventId()))) continue;
            var superseded = new HashSet<UUID>();
            for (var child : withinPrefix) {
                UUID predecessor = chains.get(child.event().chainEventId()).event().supersedesEventId();
                if (predecessor != null) superseded.add(predecessor);
            }
            var ordered = withinPrefix.stream().map(Seen::event)
                    .filter(child -> !superseded.contains(child.chainEventId())
                            && chains.get(child.chainEventId()).key().equals(chain.key()))
                    .sorted(cutOrder.reversed().thenComparing(child -> child.eventId().toString())).limit(2).toList();
            Set<UUID> expected = new HashSet<>();
            for (var head : ordered) {
                if (cutOrder.compare(head, ordered.getFirst()) == 0) expected.add(head.eventId());
            }
            var ids = jdbc.queryForList("SELECT event_id FROM shadow_contract_at_observed_prefix(?, ?, ?, ?, ?, ?)",
                    UUID.class, run.cuts().observations() + "|" + chain.key(), run.cuts().contracts(), seen.partition(),
                    seen.offset() + 1, contract.contractId(), contract.calculationConfigHash());
            if (!expected.equals(Set.copyOf(ids))) throw new IllegalStateException("Observed-prefix head differs from Kafka cut order");
            if (!expected.contains(contract.eventId())) olderArrivals++;
            prefixes++;
        }
        System.out.printf("B1_SQL_CHECK prefixes=%d child_not_head=%d remaining_chain=%d remaining_contract=%d%n",
                prefixes, olderArrivals, pendingChain.size(), pendingChildren.size());
    }

    private static void pace(long due) throws InterruptedException {
        long remaining;
        while ((remaining = due - System.nanoTime()) > 0) {
            if (remaining > 250_000) Thread.sleep(Duration.ofNanos(remaining - 200_000));
            else Thread.onSpinWait();
        }
    }

    private static void percentiles(String boundary, List<Long> values) {
        if (values.isEmpty()) return;
        values.sort(Comparator.naturalOrder());
        System.out.printf(Locale.ROOT, "B1_LATENCY boundary=%s n=%d p50_ms=%.3f p95_ms=%.3f p99_ms=%.3f "
                        + "p99_9_ms=%.3f max_ms=%.3f%n", boundary, values.size(), percentile(values, .5),
                percentile(values, .95), percentile(values, .99), percentile(values, .999), percentile(values, 1));
    }

    private static double percentile(List<Long> values, double p) {
        return values.get((int) Math.ceil(values.size() * p) - 1) / 1e6;
    }
}
