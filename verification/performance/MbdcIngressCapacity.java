import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.config.kafka.KafkaProducerConfig;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.ingestion.buffer.BoundedQueueIngestionBuffer;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.ingestion.parser.KiteBinaryPacketDecoder;
import com.marketdata.ingestion.pipeline.IngestionWorker;
import com.marketdata.ingestion.routing.InstrumentPartitionRouter;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.normalization.mapper.DefaultTickNormalizationMapper;
import com.marketdata.normalization.mapper.DepthNormalizationMapper;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.SegmentPriceUnitConverter;
import com.marketdata.normalization.unit.VolumeAndOiNormalizer;
import com.marketdata.publishing.circuitbreaker.PublisherCircuitBreaker;
import com.marketdata.publishing.kafka.KafkaTickEventPublisher;
import com.marketdata.publishing.metrics.PublishedEventType;
import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;

/**
 * Synthetic queue-to-Kafka diagnostic using pinned MBDC production classes.
 * A loopback KRaft broker is created by this process. No endpoints are accepted.
 */
public final class MbdcIngressCapacity {
    private static final int PARTITIONS = 6;
    private static final int LANES = 4;
    private static final long SECOND = 1_000_000_000L;
    private static final Instant MARKET_TIME = Instant.parse("2026-12-10T04:15:00Z");
    private static final int INDEX_PRICE = 2_200_000;
    private static final ObjectMapper JSON = new JacksonConfig().objectMapper();

    private record Fixture(Instrument instrument, String canonicalId) {
        boolean index() {
            return instrument.instrumentType() == InstrumentType.INDEX;
        }
    }

    private record Slot(int instrument, long offset) {}

    private static final class Metrics implements IngestionMetricsRecorder, PublishingMetricsRecorder {
        final AtomicInteger rejectedFrames = new AtomicInteger();
        final AtomicInteger rejectedLanes = new AtomicInteger();
        final AtomicInteger errors = new AtomicInteger();
        final AtomicInteger publications = new AtomicInteger();

        public void recordQueueOverflowRejection() { rejectedFrames.incrementAndGet(); }
        public void recordLaneSaturationRejection(long token) { rejectedLanes.incrementAndGet(); }
        public void recordEnvelopeProcessingFailure(String reason) { errors.incrementAndGet(); }
        public void recordPublishFailed(PublishedEventType type) { errors.incrementAndGet(); }
        public void recordDroppedDueToCircuitBreaker() { errors.incrementAndGet(); }
        public void recordCanonicalIdFallback() { errors.incrementAndGet(); }
        public void recordSpoolWriteFailure() { errors.incrementAndGet(); }
        public void recordPacketCorrupt(String reason) { errors.incrementAndGet(); }
        public void recordPublishSuccess(PublishedEventType type) { publications.incrementAndGet(); }
        public void recordFrameReceived(int bytes) {}
        public void recordPacketIngested(RawTickType type) {}
        public void recordPipelineLatency(long micros) {}
        public void recordPublishLatency(long micros) {}
    }

    private static List<Fixture> universe(boolean adaptive, boolean rolled) {
        var fixtures = new ArrayList<Fixture>();
        for (int index = 0; index < 3; index++) {
            fixtures.add(fixture(index + 1, 9, InstrumentType.INDEX,
                    List.of("NIFTY", "BANKNIFTY", "INDIA-VIX").get(index)));
        }
        int pairCount = adaptive ? 24 : 21;
        for (int underlying = 0; underlying < 2; underlying++) {
            String name = underlying == 0 ? "NIFTY" : "BANKNIFTY";
            int base = 100 + underlying * 500;
            if (adaptive) {
                for (int maturity = 0; maturity < 2; maturity++) {
                    fixtures.add(fixture(base + maturity, 2, InstrumentType.FUT, name + "-FUT-" + maturity));
                }
            }
            for (int pair = 0; pair < pairCount; pair++) {
                int expiry = adaptive ? pair / 8 : 0;
                int cohort = rolled && expiry == 0 ? 100 : 0;
                String descriptor = name + "-EXP-" + (expiry + cohort) + "-STRIKE-" + pair;
                fixtures.add(fixture(base + 10 + 2 * pair + cohort, 2, InstrumentType.CE, descriptor + "-CE"));
                fixtures.add(fixture(base + 11 + 2 * pair + cohort, 2, InstrumentType.PE, descriptor + "-PE"));
            }
        }
        return List.copyOf(fixtures);
    }

    private static Fixture fixture(int ordinal, int segment, InstrumentType type, String symbol) {
        int token = ordinal * 256 + segment;
        UUID canonical = new UUID(1, token);
        var instrument = new Instrument(token, canonical, ordinal, symbol, symbol, BigDecimal.valueOf(100),
                new BigDecimal("0.05"), type == InstrumentType.INDEX ? 0 : 50, type,
                type == InstrumentType.INDEX ? "INDICES" : "NFO-" + (type == InstrumentType.FUT ? "FUT" : "OPT"),
                "NSE", true);
        return new Fixture(instrument, canonical.toString());
    }

    private static List<Slot> schedule(List<Fixture> fixtures, int hz, int seconds, boolean burst) {
        var second = new ArrayList<Slot>();
        for (int instrument = 0; instrument < fixtures.size(); instrument++) {
            int rate = hz > 0 ? hz : instrument < 7 ? 10 : instrument < 55 ? 2 : 1;
            for (int tick = 0; tick < rate; tick++) {
                long offset = (tick * SECOND + (long) instrument * SECOND / fixtures.size()) / rate;
                // Compress each second into a 200 ms arrival cluster while preserving the offered count.
                second.add(new Slot(instrument, burst ? offset / 5 : offset));
            }
        }
        second.sort(java.util.Comparator.comparingLong(Slot::offset));
        var run = new ArrayList<Slot>(second.size() * seconds);
        for (int elapsed = 0; elapsed < seconds; elapsed++) {
            for (Slot slot : second) {
                run.add(new Slot(slot.instrument(), elapsed * SECOND + slot.offset()));
            }
        }
        return run;
    }

    private static byte[] frame(List<Fixture> fixtures, List<Slot> slots, int first, int end) {
        int bytes = 2;
        for (int index = first; index < end; index++) {
            bytes += 2 + (fixtures.get(slots.get(index).instrument()).index() ? 32 : 184);
        }
        ByteBuffer frame = ByteBuffer.allocate(bytes).putShort((short) (end - first));
        for (int index = first; index < end; index++) {
            Fixture fixture = fixtures.get(slots.get(index).instrument());
            int id = index + 1;
            int marketSeconds = (int) (MARKET_TIME.getEpochSecond() + slots.get(index).offset() / SECOND);
            frame.putShort((short) (fixture.index() ? 32 : 184));
            frame.putInt((int) fixture.instrument().instrumentToken());
            if (fixture.index()) {
                int price = INDEX_PRICE + 5 * id;
                frame.putInt(price).putInt(price + 100).putInt(price - 100).putInt(price).putInt(price);
                frame.putInt(0).putInt(marketSeconds);
            } else {
                frame.putInt(12_350).putInt(50).putInt(12_300).putInt(id).putInt(400).putInt(350);
                frame.putInt(12_000).putInt(14_000).putInt(10_000).putInt(11_000);
                frame.putInt(marketSeconds - 1).putInt(900).putInt(1000).putInt(800).putInt(marketSeconds);
                for (int level = 0; level < 10; level++) {
                    int price = level < 5 ? 12_345 - 5 * level : 12_355 + 5 * (level - 5);
                    frame.putInt(100 + level * 50).putInt(price).putShort((short) 2).putShort((short) 0);
                }
            }
        }
        return frame.array();
    }

    private static void waitUntil(long due) {
        long remaining;
        while ((remaining = due - System.nanoTime()) > 0) {
            if (remaining > 800_000) {
                LockSupport.parkNanos(remaining - 400_000);
            } else {
                Thread.onSpinWait();
            }
        }
    }

    private static void run(String bootstrap, KafkaProducerConfig producerConfig, String label,
                            List<Fixture> fixtures, int hz, int seconds, boolean burst, boolean stall)
            throws Exception {
        var slots = schedule(fixtures, hz, seconds, burst);
        var byToken = new HashMap<Long, Fixture>();
        fixtures.forEach(fixture -> byToken.put(fixture.instrument().instrumentToken(), fixture));
        var metrics = new Metrics();
        var completion = new AtomicLongArray(slots.size());
        var offeredAt = new long[slots.size()];
        var submittedAt = new long[slots.size()];
        var byLane = new AtomicIntegerArray(LANES);
        var produced = new CountDownLatch(slots.size());
        var stallOnce = new AtomicBoolean(stall);
        var properties = new ApplicationProperties(null, new ApplicationProperties.Ingestion(
                LANES, stall ? 1024 : 65_536, Duration.ofSeconds(30), Duration.ofSeconds(10),
                stall ? 128 : 4096, Duration.ofMillis(stall ? 2 : 50)), null, null, null);
        var ring = new BoundedQueueIngestionBuffer(properties, metrics);
        var factory = producerConfig.tickProducerFactory();
        var publisher = new KafkaTickEventPublisher(new org.springframework.kafka.core.KafkaTemplate<>(factory),
                new KafkaTopicProperties(label, "unused-candle", "unused-dlq", "unused-events"),
                new PublisherCircuitBreaker(3, 1000, Clock.systemUTC()), metrics, null);
        // The failure injector pauses an adapter lane. Sending to the isolated broker must succeed.
        // Kafka failure spooling needs the real DLQ stack and is outside this diagnostic.
        var prices = new SegmentPriceUnitConverter();
        var mapper = new DefaultTickNormalizationMapper(prices, new VolumeAndOiNormalizer(),
                new ExchangeTimestampNormalizer(), new DepthNormalizationMapper(prices));
        var router = new InstrumentPartitionRouter(LANES, properties.ingestion().laneQueueCapacity(),
                properties.ingestion().laneSubmitTimeout().toMillis(), raw -> {
                    Fixture fixture = byToken.get(raw.instrumentToken());
                    if (!fixture.index() && stallOnce.compareAndSet(true, false)) {
                        waitUntil(System.nanoTime() + 2 * SECOND);
                    }
                    int id = fixture.index() ? (int) ((raw.lastPricePaise() - INDEX_PRICE) / 5)
                            : (int) raw.volumeTraded();
                    var bound = mapper.mapToNormalizedEvent(raw, fixture.instrument(), MARKET_TIME);
                    var metadata = EventMetadata.create(EventType.TICK_NORMALIZED, raw.instrumentToken(),
                            Long.toString(1_000_000_000L + id), "synthetic-capacity", fixture.canonicalId());
                    publisher.publish(new MarketEventEnvelope<>(metadata, bound.tick()))
                            .whenComplete((receipt, error) -> {
                                if (error == null) {
                                    completion.set(id - 1, System.nanoTime());
                                } else {
                                    metrics.errors.incrementAndGet();
                                }
                                produced.countDown();
                            });
                }, metrics);
        var decoder = new KiteBinaryPacketDecoder();
        var worker = new IngestionWorker(ring, envelope -> {
            List<RawQuotePacket> packets = decoder.decode(envelope);
            for (RawQuotePacket raw : packets) {
                byLane.incrementAndGet(router.laneIndexFor(raw.instrumentToken()));
            }
            return packets;
        }, router, metrics);
        Thread dispatcher = new Thread(worker, "capacity-ingress");
        dispatcher.setPriority(Thread.MAX_PRIORITY);
        router.start();
        dispatcher.start();
        long start = System.nanoTime() + 100_000_000L;
        long end = start + seconds * SECOND;
        int droppedObservations = 0;
        int frames = 0;
        int peakRing = 0;
        long wireBytes = 0;
        try {
            for (int first = 0; first < slots.size();) {
                int next = first + 1;
                if (burst && !stall) {
                    while (next < slots.size() && next - first < 16 &&
                            slots.get(next).offset() - slots.get(first).offset() <= 500_000) {
                        next++;
                    }
                }
                long due = start + slots.get(first).offset();
                waitUntil(due);
                byte[] bytes = frame(fixtures, slots, first, next);
                var envelope = RawPacketEnvelope.wrap(bytes, "synthetic-loopback");
                for (int index = first; index < next; index++) {
                    offeredAt[index] = start + slots.get(index).offset();
                    submittedAt[index] = envelope.ingressNanos();
                }
                if (!ring.offer(envelope)) {
                    droppedObservations += next - first;
                }
                frames++;
                wireBytes += bytes.length;
                peakRing = Math.max(peakRing, ring.size());
                first = next;
            }
            waitUntil(end);
            worker.stop();
            dispatcher.join(15_000);
            if (dispatcher.isAlive()) {
                throw new IllegalStateException("Dispatcher failed to drain");
            }
            router.stop(15_000);
            for (int index = 0; index < droppedObservations + metrics.rejectedLanes.get(); index++) {
                produced.countDown();
            }
            if (!produced.await(35, TimeUnit.SECONDS) || metrics.errors.get() != 0) {
                throw new IllegalStateException("Unreconciled or failed publication: " + produced.getCount()
                        + " pending, " + metrics.errors + " errors");
            }
            readBack(bootstrap, label, fixtures, slots, completion);
            report(label, slots, seconds, start, offeredAt, submittedAt, completion, frames, wireBytes,
                    peakRing, droppedObservations, metrics, byLane);
            if (stall != (droppedObservations + metrics.rejectedLanes.get() > 0)) {
                throw new IllegalStateException("Unexpected overload outcome for " + label);
            }
        } finally {
            worker.stop();
            if (dispatcher.isAlive()) {
                dispatcher.interrupt();
            }
            router.stop(15_000);
            factory.reset();
        }
    }

    private static void readBack(String bootstrap, String label, List<Fixture> fixtures, List<Slot> slots,
                                 AtomicLongArray completion) throws Exception {
        var config = Map.<String, Object>of("bootstrap.servers", bootstrap, "isolation.level", "read_committed",
                "key.deserializer", StringDeserializer.class, "value.deserializer", StringDeserializer.class);
        try (var consumer = new KafkaConsumer<String, String>(config)) {
            var partitions = consumer.partitionsFor(label).stream()
                    .map(partition -> new TopicPartition(label, partition.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var ends = consumer.endOffsets(partitions);
            var seen = new HashSet<Integer>();
            var previous = new HashMap<String, Integer>();
            var eventIds = new HashSet<String>();
            var partitionCounts = new int[partitions.size()];
            long timeout = System.nanoTime() + 15 * SECOND;
            while (partitions.stream().anyMatch(partition -> consumer.position(partition) < ends.get(partition))) {
                if (System.nanoTime() > timeout) {
                    throw new IllegalStateException("Readback timed out for " + label);
                }
                for (var record : consumer.poll(Duration.ofMillis(100))) {
                    var metadata = JSON.readTree(record.value()).path("metadata");
                    int id = (int) (metadata.path("traceId").asLong() - 1_000_000_000L);
                    if (id < 1 || id > slots.size() || !seen.add(id) || completion.get(id - 1) == 0 ||
                            !eventIds.add(metadata.path("eventId").asText())) {
                        throw new IllegalStateException("Missing, unexpected or duplicate committed identity");
                    }
                    Fixture fixture = fixtures.get(slots.get(id - 1).instrument());
                    if (!fixture.canonicalId().equals(record.key()) ||
                            metadata.path("instrumentToken").asLong() != fixture.instrument().instrumentToken() ||
                            previous.getOrDefault(record.key(), 0) >= id) {
                        throw new IllegalStateException("Incorrect Kafka key or per-token ordering");
                    }
                    previous.put(record.key(), id);
                    partitionCounts[record.partition()]++;
                }
            }
            long acked = 0;
            for (int index = 0; index < completion.length(); index++) {
                if (completion.get(index) != 0) {
                    acked++;
                }
            }
            if (acked != seen.size()) {
                throw new IllegalStateException("Acknowledged records do not reconcile with committed readback");
            }
            System.out.println("READBACK " + label + " verified=" + seen.size()
                    + " byKafkaPartition=" + Arrays.toString(partitionCounts));
        }
    }

    private static void report(String label, List<Slot> slots, int seconds, long start, long[] offeredAt,
                               long[] submittedAt, AtomicLongArray completion, int frames, long wireBytes,
                               int peakRing, int droppedObservations, Metrics metrics, AtomicIntegerArray byLane) {
        var latencies = new long[metrics.publications.get()];
        var offerLag = new long[slots.size()];
        var offeredBuckets = new int[seconds];
        var ackBuckets = new int[seconds];
        int acked = 0;
        int inOffer = 0;
        int submittedInOffer = 0;
        long lastAck = 0;
        long end = start + seconds * SECOND;
        for (int index = 0; index < slots.size(); index++) {
            long ack = completion.get(index);
            offeredBuckets[(int) (slots.get(index).offset() / SECOND)]++;
            offerLag[index] = Math.max(0, submittedAt[index] - offeredAt[index]);
            if (submittedAt[index] < end) {
                submittedInOffer++;
            }
            if (ack > 0) {
                lastAck = Math.max(lastAck, ack);
                latencies[acked++] = ack - offeredAt[index];
                if (ack < end) {
                    ackBuckets[(int) ((ack - start) / SECOND)]++;
                    inOffer++;
                }
            }
        }
        if (acked != latencies.length || slots.size() - acked != droppedObservations + metrics.rejectedLanes.get()) {
            throw new IllegalStateException("Unclassified observations");
        }
        Arrays.sort(latencies);
        Arrays.sort(offerLag);
        System.out.printf(Locale.ROOT,
                "CAPACITY %s seconds=%d frames=%d wireBytes=%d scheduled=%d submittedInOffer=%d ackedInOffer=%d "
                        + "ackedByDrain=%d droppedFrames=%d droppedObservations=%d laneRejects=%d peakRing=%d "
                        + "drainMs=%.3f generatorP99Ms=%.3f ackP50Ms=%.3f ackP95Ms=%.3f ackP99Ms=%.3f "
                        + "ackP999Ms=%.3f ackMaxMs=%.3f decodedByLane=%s%n",
                label, seconds, frames, wireBytes, slots.size(), submittedInOffer, inOffer, acked,
                metrics.rejectedFrames.get(), droppedObservations, metrics.rejectedLanes.get(), peakRing,
                Math.max(0, lastAck - end) / 1e6, percentile(offerLag, 0.99), percentile(latencies, 0.50),
                percentile(latencies, 0.95), percentile(latencies, 0.99), percentile(latencies, 0.999),
                percentile(latencies, 1), byLane);
        System.out.println("WINDOW " + label + " scheduled=" + Arrays.toString(offeredBuckets)
                + " acked=" + Arrays.toString(ackBuckets));
    }

    private static double percentile(long[] sorted, double quantile) {
        return sorted[Math.max(0, (int) Math.ceil(quantile * sorted.length) - 1)] / 1e6;
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 0) {
            throw new IllegalArgumentException("This diagnostic accepts no endpoints or configuration");
        }
        var cases = List.of("warmup", "legacy-1hz", "legacy-2hz", "legacy-5hz", "legacy-10hz",
                "adaptive-1hz", "adaptive-2hz", "adaptive-5hz", "adaptive-10hz", "adaptive-mixed",
                "adaptive-burst", "adaptive-pressure", "adaptive-post-rollover");
        var broker = new EmbeddedKafkaKraftBroker(1, PARTITIONS, cases.toArray(String[]::new))
                .brokerProperties(Map.of("auto.create.topics.enable", "false"));
        try {
            broker.brokerListProperty("mbdc.capacity.broker").afterPropertiesSet();
            String bootstrap = broker.getBrokersAsString();
            var kafka = new KafkaProperties();
            kafka.setBootstrapServers(List.of(bootstrap));
            var configuration = new KafkaProducerConfig(JSON, kafka);
            run(bootstrap, configuration, "warmup", universe(true, false), 10, 5, false, false);
            for (boolean adaptive : List.of(false, true)) {
                for (int hz : List.of(1, 2, 5, 10)) {
                    String name = (adaptive ? "adaptive-" : "legacy-") + hz + "hz";
                    run(bootstrap, configuration, name, universe(adaptive, false), hz,
                            adaptive && hz == 10 ? 60 : 8, false, false);
                }
            }
            run(bootstrap, configuration, "adaptive-mixed", universe(true, false), 0, 30, false, false);
            run(bootstrap, configuration, "adaptive-burst", universe(true, false), 10, 8, true, false);
            run(bootstrap, configuration, "adaptive-pressure", universe(true, false), 10, 6, true, true);
            run(bootstrap, configuration, "adaptive-post-rollover", universe(true, true), 10, 12, false, false);
        } finally {
            broker.destroy();
        }
    }
}
