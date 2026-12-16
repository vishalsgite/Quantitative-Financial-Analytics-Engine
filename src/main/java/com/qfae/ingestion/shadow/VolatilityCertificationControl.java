package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.BatchConsumerAwareMessageListener;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.jdbc.core.JdbcTemplate;

/** Uses a separate read-committed group and the same transactional poll contract as cut admission. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "qfae.shadow", name = {"enabled", "chain-cuts-enabled", "volatility-certification-enabled"},
        havingValue = "true")
class VolatilityCertificationControl {
    static final int BATCH_SIZE = 8;
    static final Duration WORK_AGE = Duration.ofSeconds(30);
    private static final Duration ATTEMPT = Duration.ofSeconds(3);

    @Bean
    Worker volatilityCertificationWorker(ShadowRuntime runtime, ObjectMapper mapper, MeterRegistry metrics,
            JdbcTemplate jdbc, @Value("${qfae.shadow.volatility-checkpoint-key:}") String signingKey,
            @Value("${qfae.shadow.volatility-checkpoint-interval:PT30S}") Duration interval) {
        if (interval.compareTo(Duration.ofSeconds(5)) < 0 || interval.compareTo(Duration.ofMinutes(5)) > 0) {
            throw new IllegalArgumentException("Volatility checkpoint interval must be between five seconds and five minutes");
        }
        var json = ShadowConfiguration.codec(mapper);
        var deployment = runtime.deployment();
        var sources = runtime.settings().sourceTopics();
        var checkpoint = new VolatilityPrefixCheckpoint(jdbc, json, VolatilityPrefixCheckpoint.signingKey(signingKey),
                runtime.settings().namespace() + "/" + runtime.plan().epoch(),
                CutIdentity.hash("volatility-prefix-scope-v1", deployment, sources.stream().sorted().toList()));
        return new Worker(runtime.settings().bootstrapServers(), runtime.settings().namespace(), runtime.plan().epoch(),
                deployment, sources, json, Clock.systemUTC(), metrics, checkpoint, interval);
    }

    @Bean
    KafkaMessageListenerContainer<String, byte[]> volatilityCertificationListener(Worker worker) {
        var config = Map.<String, Object>of("bootstrap.servers", worker.bootstrap,
                "group.id", worker.topics.volatilityWork() + ".attestor-v1", "enable.auto.commit", false,
                "auto.offset.reset", "earliest", "isolation.level", "read_committed", "max.poll.records", BATCH_SIZE);
        var factory = new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), new ByteArrayDeserializer());
        var properties = new ContainerProperties(worker.topics.volatilityWork());
        properties.setAckMode(ContainerProperties.AckMode.MANUAL);
        properties.setMessageListener((BatchConsumerAwareMessageListener<String, byte[]>) worker::handle);
        var listener = new KafkaMessageListenerContainer<>(factory, properties);
        listener.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
        return listener;
    }

    @Bean
    HealthIndicator volatilityCertificationHealthIndicator(
            @Qualifier("volatilityCertificationListener") KafkaMessageListenerContainer<String, byte[]> listener) {
        return () -> listener.isRunning() ? Health.up().build() : Health.outOfService().build();
    }

    static final class Worker implements AutoCloseable {
        private final String bootstrap;
        private final String epoch;
        private final ObjectMapper json;
        private final Clock clock;
        private final MeterRegistry metrics;
        private final ShadowTopology.CutTopics topics;
        private final Admin admin;
        private final KafkaConsumer<String, byte[]> source;
        private final KafkaProducer<String, byte[]> producer;
        private final VolatilitySourceAttestor attestor;
        private boolean transactionsInitialized;
        private record Request(ConsumerRecord<String, byte[]> record, VolatilityCutWork.Intent work) {}
        private record SampleResult(VolatilitySourceAttestor.Sample sample, String reason) {}

        Worker(String bootstrap, String namespace, String epoch, ShadowConfiguration.Deployment deployment,
               List<String> sourceTopics, ObjectMapper json, Clock clock, MeterRegistry metrics) {
            this(bootstrap, namespace, epoch, deployment, sourceTopics, json, clock, metrics, null, Duration.ZERO);
        }

        Worker(String bootstrap, String namespace, String epoch, ShadowConfiguration.Deployment deployment,
               List<String> sourceTopics, ObjectMapper json, Clock clock, MeterRegistry metrics,
               VolatilityPrefixCheckpoint checkpoint, Duration checkpointInterval) {
            this.bootstrap = bootstrap;
            this.epoch = epoch;
            this.json = json;
            this.clock = clock;
            this.metrics = metrics;
            topics = ShadowTopology.CutTopics.from(namespace, epoch);
            admin = Admin.create(Map.of("bootstrap.servers", bootstrap, "request.timeout.ms", 2_000,
                    "default.api.timeout.ms", 2_000));
            source = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap, "enable.auto.commit", false,
                    "auto.offset.reset", "none", "isolation.level", "read_committed", "max.poll.records", 128,
                    "fetch.max.bytes", 524_288, "max.partition.fetch.bytes", 131_072),
                    new StringDeserializer(), new ByteArrayDeserializer());
            producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap, "acks", "all",
                    "transactional.id", namespace + "-volatility-certification-" + UUID.randomUUID(),
                    "transaction.timeout.ms", 15_000, "max.block.ms", 5_000, "request.timeout.ms", 3_000,
                    "delivery.timeout.ms", 5_000), new StringSerializer(), new ByteArraySerializer());
            attestor = new VolatilitySourceAttestor(json, deployment.references(), deployment.volatilityWindows(),
                    sourceTopics, deployment.topicIds(), clock, metrics, admin, source, checkpoint, checkpointInterval);
        }

        void handle(List<ConsumerRecord<String, byte[]>> batch, Consumer<?, ?> owner) {
            if (batch.isEmpty()) return;
            if (batch.size() > BATCH_SIZE) throw new IllegalStateException("Volatility certification poll exceeds bound");
            metrics.summary("qfae.shadow.volatility.prefix.poll.size").record(batch.size());
            var requests = new ArrayList<Request>();
            var outcomes = new ArrayList<ProducerRecord<String, byte[]>>();
            var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
            try {
                for (var record : batch) {
                    offsets.merge(new TopicPartition(record.topic(), record.partition()), new OffsetAndMetadata(record.offset() + 1),
                            (previous, next) -> previous.offset() >= next.offset() ? previous : next);
                    var work = decode(record);
                    String rejection = work == null ? "INVALID_WORK"
                            : work.request().knowledgeCut().plus(WORK_AGE).isBefore(clock.instant()) ? "STALE_WORK"
                            : !attestor.canCertify(work) ? "INCOMPLETE_OR_UNSUPPORTED_WINDOW" : null;
                    if (rejection == null) requests.add(new Request(record, work));
                    else disposition(outcomes, record, "UNAVAILABLE", rejection);
                }
                if (!requests.isEmpty()) certify(requests, outcomes);
                if (!transactionsInitialized) {
                    producer.initTransactions();
                    transactionsInitialized = true;
                }
                CausalCutControl.commitPoll(producer, outcomes, offsets, owner.groupMetadata());
                metrics.counter("qfae.shadow.volatility.prefix.committed.polls").increment();
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
                throw new IllegalStateException("Cannot commit volatility certification disposition", failure);
            }
        }

        private VolatilityCutWork.Intent decode(ConsumerRecord<String, byte[]> record) {
            try {
                var work = record.value() == null || record.value().length > VolatilityCutWork.WORK_LIMIT ? null
                        : json.readValue(record.value(), VolatilityCutWork.Intent.class);
                return work != null && work.request() != null && epoch.equals(work.epoch())
                        && work.key().equals(record.key()) && VolatilityCutWork.evidence(work) != null ? work : null;
            } catch (IOException | RuntimeException malformed) {
                return null;
            }
        }

        private void certify(List<Request> requests, List<ProducerRecord<String, byte[]>> outcomes) throws Exception {
            SampleResult result = sample();
            for (var request : requests) {
                var reason = result.reason();
                if (result.sample() != null) {
                    try {
                        var prefix = attestor.attest(request.work(), result.sample());
                        if (prefix.certifiedAt().isAfter(request.work().request().knowledgeCut().plus(WORK_AGE))) {
                            disposition(outcomes, request.record(), "UNAVAILABLE", "STALE_WORK");
                            continue;
                        }
                        var certified = new VolatilitySourceAttestor.CertifiedWork(request.work(), prefix);
                        outcomes.add(new ProducerRecord<>(topics.volatilityCertified(), request.record().key(),
                                json.writeValueAsBytes(certified)));
                        disposition(outcomes, request.record(), "CERTIFIED", "SOURCE_PREFIX_VERIFIED");
                        metrics.timer("qfae.shadow.volatility.prefix.eligibility.delay").record(
                                Duration.between(request.work().request().knowledgeCut(), prefix.certifiedAt()));
                        continue;
                    } catch (VolatilitySourceAttestor.Unavailable rejected) {
                        reason = rejected.getMessage();
                    }
                }
                disposition(outcomes, request.record(), "UNAVAILABLE", reason);
            }
        }

        private SampleResult sample() throws InterruptedException {
            for (int attempt = 1; attempt <= 2; attempt++) {
                metrics.counter("qfae.shadow.volatility.prefix.attempts").increment();
                long start = System.nanoTime();
                try {
                    return new SampleResult(attestor.sample(clock.instant().plus(ATTEMPT)), null);
                } catch (VolatilitySourceAttestor.Unavailable rejected) {
                    boolean retryable = "UNSTABLE_SOURCE_PREFIX".equals(rejected.getMessage())
                            || "SOURCE_PREFIX_CATCHING_UP".equals(rejected.getMessage())
                            || "CHECKPOINT_CHANGED".equals(rejected.getMessage());
                    if (!retryable || attempt == 2) {
                        return new SampleResult(null, rejected.getMessage());
                    }
                } catch (BrokerCutAttestor.TopicEvidenceUnavailable metadata) {
                    return new SampleResult(null, metadata.disposition);
                } catch (BrokerCutAttestor.PrefixPending | org.apache.kafka.common.errors.TimeoutException pending) {
                    if (attempt == 2) return new SampleResult(null, "SOURCE_PREFIX_DEADLINE");
                } catch (InterruptedException interrupted) {
                    throw interrupted;
                } catch (Exception unavailable) {
                    return new SampleResult(null, "SOURCE_PREFIX_UNAVAILABLE");
                } finally {
                    metrics.timer("qfae.shadow.volatility.prefix.sample").record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                }
                metrics.counter("qfae.shadow.volatility.prefix.retries").increment();
                Thread.sleep(Duration.ofMillis(125));
            }
            throw new IllegalStateException("Certification attempt limit was not enforced");
        }

        private void disposition(List<ProducerRecord<String, byte[]>> outcomes, ConsumerRecord<String, byte[]> input,
                                 String disposition, String reason) throws IOException {
            var origin = new ShadowTopology.Coordinate(input.topic(), input.partition(), input.offset());
            String id = CutIdentity.id("volatility-certification-v1", origin).toString();
            outcomes.add(new ProducerRecord<>(topics.lifecycle(), id, json.writeValueAsBytes(
                    new ShadowTopology.CutLifecycle(id, "volatility-certification", disposition, reason, origin))));
        }

        @Override
        public void close() {
            producer.close(Duration.ofSeconds(3));
            source.close(Duration.ofSeconds(3));
            admin.close(Duration.ofSeconds(3));
        }
    }
}
