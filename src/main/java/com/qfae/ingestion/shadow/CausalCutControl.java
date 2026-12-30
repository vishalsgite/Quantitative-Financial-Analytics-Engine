package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.BatchConsumerAwareMessageListener;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;

/** Broker attestation executes on its own bounded control listener, outside Streams owner threads. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "qfae.shadow", name = {"enabled", "chain-cuts-enabled", "chain-causal-enabled"},
        havingValue = "true")
class CausalCutControl {
    private static final int BATCH_SIZE = 4;
    private static final int MAX_AUTOMATIC_ATTEMPTS = 4;
    private static final Duration AUTOMATIC_ATTEMPT = Duration.ofSeconds(3);

    static Instant automaticAttempt(Instant now, Instant earliest, boolean retryOnly) {
        var remaining = Duration.between(now, earliest);
        if (remaining.isNegative()) return earliest;
        var budget = AUTOMATIC_ATTEMPT;
        if (retryOnly && remaining.compareTo(budget.multipliedBy(2)) > 0) {
            var share = remaining.dividedBy(2);
            budget = share.compareTo(budget.multipliedBy(2)) < 0 ? share : budget.multipliedBy(2);
        }
        return budget.compareTo(remaining) < 0 ? now.plus(budget) : earliest;
    }
    static final String AUTOMATIC_RETRY_HEADER = "qfae-automatic-admission-retry-v1";
    private static final String PROGRESS_HINT_HEADER = "qfae-automatic-progress-hint-v1";
    @Bean
    Admission causalCutAdmission(ShadowRuntime runtime, ObjectMapper mapper, MeterRegistry metrics,
                                 ObjectProvider<ShadowReferenceRefresh> referenceRefresh,
                                 @Value("${qfae.shadow.proof-fetch-wait-ms:75}") int fetchWaitMs) {
        return new Admission(runtime, ShadowConfiguration.codec(mapper), metrics, referenceRefresh.getIfAvailable(), fetchWaitMs);
    }

    @Bean
    KafkaMessageListenerContainer<String, byte[]> causalCutListener(Admission admission) {
        var config = Map.<String, Object>of("bootstrap.servers", admission.runtime.settings().bootstrapServers(),
                "group.id", admission.topics.admissions() + ".attestor-v1", "enable.auto.commit", false,
                "auto.offset.reset", "none", "isolation.level", "read_committed", "max.poll.records", BATCH_SIZE,
                "max.poll.interval.ms", 600_000);
        var factory = new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), new ByteArrayDeserializer());
        var properties = new ContainerProperties(admission.topics.admissions());
        properties.setAckMode(ContainerProperties.AckMode.MANUAL);
        properties.setMessageListener((BatchConsumerAwareMessageListener<String, byte[]>) admission::handle);
        properties.setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                admission.assign(consumer, partitions);
            }
        });
        var listener = new KafkaMessageListenerContainer<>(factory, properties);
        listener.setCommonErrorHandler(new ShadowDatabaseErrorHandler());
        return listener;
    }

    @Bean
    HealthIndicator causalCutHealthIndicator(Admission admission,
            @Qualifier("causalCutListener") KafkaMessageListenerContainer<String, byte[]> listener) {
        return () -> (listener.isRunning() ? Health.up() : Health.outOfService())
                .withDetail("admissionsInPoll", admission.inPoll.get())
                .withDetail("activeProofs", admission.activeProofs.get()).build();
    }

    static final class Admission implements AutoCloseable {
        private final ShadowRuntime runtime;
        private final ShadowTopology.CutTopics topics;
        private final ObjectMapper json;
        private final MeterRegistry metrics;
        private final Admin admin;
        private final KafkaConsumer<byte[], byte[]> reader;
        private final Map<String, Object> producerConfig;
        private KafkaProducer<String, byte[]> producer;
        private final BrokerCutAttestor attestor;
        private final ShadowReferenceRefresh referenceRefresh;
        private final Clock clock = Clock.systemUTC();
        private final AtomicInteger inPoll = new AtomicInteger();
        private final AtomicInteger activeProofs = new AtomicInteger();
        private boolean transactionsInitialized;

        private record Request(ConsumerRecord<String, byte[]> record, ChainCut original, ChainCut bound) {}

        Admission(ShadowRuntime runtime, ObjectMapper json, MeterRegistry metrics) {
            this(runtime, json, metrics, null, BrokerCutAttestor.PROOF_POLL_MS);
        }

        // After a seek, an outstanding empty fetch can delay the next proof even when its
        // partition already has data. Bound that wait to the existing tail/gap poll interval.
        static Map<String, Object> proofReaderConfig(String brokers, int fetchWaitMs) {
            if (fetchWaitMs <= 0 || fetchWaitMs > BrokerCutAttestor.PROOF_POLL_MS) {
                throw new IllegalArgumentException("proof-fetch-wait-ms must be positive and within the proof poll interval");
            }
            return Map.of("bootstrap.servers", brokers, "isolation.level", "read_committed",
                    "enable.auto.commit", false, "auto.offset.reset", "none", "max.poll.records", 64,
                    "fetch.max.wait.ms", fetchWaitMs, "fetch.max.bytes", 262144, "max.partition.fetch.bytes", 131072);
        }

        Admission(ShadowRuntime runtime, ObjectMapper json, MeterRegistry metrics,
                  ShadowReferenceRefresh referenceRefresh, int fetchWaitMs) {
            this.runtime = runtime;
            this.json = json;
            this.metrics = metrics;
            this.referenceRefresh = referenceRefresh;
            metrics.gauge("qfae.shadow.cut.admission.in.poll", inPoll);
            metrics.gauge("qfae.shadow.cut.proof.active", activeProofs);
            var settings = runtime.settings();
            String epoch = runtime.plan().epoch();
            topics = ShadowTopology.CutTopics.from(settings.namespace(), epoch);
            String brokers = settings.bootstrapServers();
            var readerConfig = proofReaderConfig(brokers, fetchWaitMs);
            admin = Admin.create(Map.of("bootstrap.servers", brokers,
                    "request.timeout.ms", 2000, "default.api.timeout.ms", 2000));
            reader = new KafkaConsumer<>(readerConfig,
                    new ByteArrayDeserializer(), new ByteArrayDeserializer());
            producerConfig = Map.of("bootstrap.servers", brokers, "acks", "all", "enable.idempotence", true,
                    "transactional.id", settings.namespace() + "-cut-admission-" + UUID.randomUUID(),
                    "transaction.timeout.ms", 15_000, "max.block.ms", 5000, "request.timeout.ms", 3000,
                    "delivery.timeout.ms", 5000);
            producer = newProducer();
            attestor = new BrokerCutAttestor(settings.namespace() + "-v1-" + epoch, runtime.topicIds(), clock, metrics);
        }

        void assign(Consumer<?, ?> owner, Collection<TopicPartition> assigned) {
            if (assigned.isEmpty()) return;
            try {
                var names = List.of(topics.admissions(), topics.certified(), topics.requests(), topics.lifecycle());
                var described = admin.describeTopics(names).allTopicNames().get(2, TimeUnit.SECONDS);
                for (String name : names) {
                    var actual = described.get(name);
                    if (actual == null || !actual.topicId().toString().equals(runtime.topicIds().get(name))
                            || actual.partitions().size() != runtime.plan().partitions()) {
                        throw new IllegalStateException("Admission topic identity or partition set changed");
                    }
                }
                var positions = owner.committed(java.util.Set.copyOf(assigned), Duration.ofSeconds(2));
                var starts = owner.beginningOffsets(assigned, Duration.ofSeconds(2));
                var ends = owner.endOffsets(assigned, Duration.ofSeconds(2));
                for (var partition : assigned) {
                    var position = positions.get(partition);
                    long previous = position == null ? 0 : position.offset();
                    if (previous < starts.get(partition) || previous > ends.get(partition)) {
                        throw new IllegalStateException("Admission input is outside its retained prefix");
                    }
                    owner.seek(partition, previous);
                }
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
                throw new IllegalStateException("Could not restore cut admission ownership", failure);
            }
        }

        void handle(List<ConsumerRecord<String, byte[]>> batch, Consumer<?, ?> consumer) {
            inPoll.set(batch.size());
            try {
                if (batch.size() > BATCH_SIZE) throw new IllegalStateException("Admission batch exceeds its configured bound");
                var outcomes = new ArrayList<ProducerRecord<String, byte[]>>();
                var explicit = new ArrayList<Request>();
                var optional = new ArrayList<Request>();
                var exactDuplicates = new HashSet<ChainCut>();
                var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
                for (var record : batch) {
                    offsets.merge(new TopicPartition(record.topic(), record.partition()), new OffsetAndMetadata(record.offset() + 1),
                            (first, next) -> first.offset() >= next.offset() ? first : next);
                    var request = prepare(record, outcomes);
                    if (request == null) continue;
                    var marker = record.headers().lastHeader(ShadowTopology.AUTOMATIC_ADMISSION_HEADER);
                    boolean automatic = marker != null && java.util.Arrays.equals(marker.value(), new byte[] {1});
                    if (!automatic) explicit.add(request);
                    else if (exactDuplicates.add(request.bound())) optional.add(request);
                    else lifecycle(request, outcomes, "SUPERSEDED", "DUPLICATE_AUTOMATIC_ADMISSION");
                }
                certifyExplicit(explicit, outcomes);
                certifyAutomatic(optional, outcomes);
                if (!offsets.isEmpty()) publish(outcomes, offsets, consumer);
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
                throw new IllegalStateException("Cannot publish cut admission disposition", failure);
            } finally {
                inPoll.set(0);
            }
        }

        private Request prepare(ConsumerRecord<String, byte[]> record,
                                List<ProducerRecord<String, byte[]>> outcomes) throws Exception {
            long age = clock.millis() - record.timestamp();
            if (record.timestamp() >= 0 && age >= 0) {
                metrics.timer("qfae.shadow.cut.admission.age").record(age, TimeUnit.MILLISECONDS);
            }
            ChainCut cut;
            try {
                cut = record.value() != null && record.value().length <= ChainCut.MAX_ADMISSION_BYTES
                        ? json.readValue(record.value(), ChainCut.class) : null;
            } catch (java.io.IOException | IllegalArgumentException malformed) {
                cut = null;
            }
            if (cut == null || cut.carry().pricing() == null && record.value().length > 4096
                    || cut.prefix() != null || cut.revisionAuthority() != null || !cut.scope().equals(record.key())
                    || !cut.epoch().equals(runtime.plan().epoch())) {
                outcomes.add(new ProducerRecord<>(topics.requests(), record.key(), new byte[0]));
                return null;
            }
            if (!clock.instant().isBefore(cut.deadline())) {
                lifecycle(new Request(record, cut, cut), outcomes, "EXPIRED", "ADMISSION_DEADLINE");
                return null;
            }
            var bound = referenceRefresh == null ? cut : referenceRefresh.bind(cut);
            if (bound == null) {
                lifecycle(new Request(record, cut, cut), outcomes, "UNAVAILABLE", "REFERENCE_EVIDENCE_UNAVAILABLE");
                return null;
            }
            return new Request(record, cut, bound);
        }

        // An explicit request keeps its own binding, deadline, certificate and offset. Only
        // adjacent requests in this poll may sample the same committed broker positions.
        // Never carry evidence across transactions, retries, rebalances or proof failures.
        private void certifyExplicit(List<Request> batch, List<ProducerRecord<String, byte[]>> outcomes) throws Exception {
            for (int first = 0; first < batch.size();) {
                var head = batch.get(first);
                var partitions = runtime.plan().requiredPartitions(head.bound());
                int end = first + 1;
                while (end < batch.size()) {
                    var next = batch.get(end);
                    if (batch.get(end - 1).record().offset() + 1 != next.record().offset()
                            || head.record().partition() != next.record().partition()
                            || !sameProofScope(head.bound(), partitions, next.bound(),
                                    runtime.plan().requiredPartitions(next.bound()))) {
                        break;
                    }
                    end++;
                }
                certifyCohort(batch.subList(first, end), outcomes, false, partitions);
                first = end;
            }
        }

        static boolean sameProofScope(ChainCut left, Set<Integer> leftShards, ChainCut right, Set<Integer> rightShards) {
            return leftShards.equals(rightShards) && left.epoch().equals(right.epoch())
                    && left.underlying().equals(right.underlying()) && left.generation().equals(right.generation())
                    && left.exchange().equals(right.exchange()) && left.segment().equals(right.segment())
                    && left.marketCut().equals(right.marketCut()) && left.knowledgeCut().equals(right.knowledgeCut())
                    && left.deadline().equals(right.deadline());
        }

        private void certifyAutomatic(List<Request> batch, List<ProducerRecord<String, byte[]>> outcomes) throws Exception {
            var cohorts = new java.util.LinkedHashMap<java.util.Set<Integer>, List<Request>>();
            for (var request : batch) {
                var shards = runtime.plan().requiredPartitions(request.bound());
                cohorts.computeIfAbsent(shards, ignored -> new ArrayList<>()).add(request);
            }
            for (var cohort : cohorts.entrySet()) {
                certifyCohort(cohort.getValue(), outcomes, true, cohort.getKey());
            }
        }

        private void certifyCohort(List<Request> batch, List<ProducerRecord<String, byte[]>> outcomes,
                                   boolean automatic, java.util.Set<Integer> requiredShards) throws Exception {
            var ready = new ArrayList<Request>();
            for (var request : batch) {
                if (clock.instant().isBefore(request.bound().deadline())) ready.add(request);
                else lifecycle(request, outcomes, "EXPIRED", "ADMISSION_DEADLINE");
            }
            if (ready.isEmpty()) return;
            // A retained broker sample can serve cuts from the same poll. Each cut keeps its own
            // knowledge-time predicate, bound reference and deadline. No proof crosses polls or owners.
            var representative = ready.stream().max(Comparator.comparing(request -> request.bound().knowledgeCut())).orElseThrow();
            CausalPrefix proof = null;
            boolean pending = false;
            BrokerCutAttestor.ProgressHint stalledAt = null;
            long start = System.nanoTime();
            activeProofs.set(1);
            try {
                var deadline = representative.bound().deadline();
                boolean retryOnly = automatic && ready.stream()
                        .allMatch(request -> request.record().headers().lastHeader(AUTOMATIC_RETRY_HEADER) != null);
                if (automatic) {
                    // A fresh attempt samples a later broker end. Under backlog, repeatedly discarding
                    // an almost complete prefix can make every attempt chase the next three seconds.
                    // Amortize one additional quantum only across already queued retries. Keep a
                    // downstream share of the earliest remaining budget. No fence survives this poll.
                    var first = ready.stream().map(r -> r.bound().deadline()).min(Instant::compareTo).orElseThrow();
                    deadline = automaticAttempt(clock.instant(), first, retryOnly);
                }
                proof = attestor.attest(admin, reader, representative.bound(), runtime.settings().sourceTopics(),
                        runtime.topics(), deadline, retryOnly ? progressHint(representative.record()) : null,
                        requiredShards.isEmpty() ? null : requiredShards, runtime.plan().partitions());
            } catch (InterruptedException interrupted) {
                throw interrupted;
            } catch (BrokerCutAttestor.PrefixPending waiting) {
                pending = true;
                stalledAt = waiting.hint;
            } catch (Exception unavailable) {
                // Transport and incomplete evidence withhold certification.
            } finally {
                activeProofs.set(0);
                metrics.timer("qfae.shadow.cut.proof", "result", proof == null ? "unavailable" : "certified")
                        .record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            }
            for (var request : ready) {
                var cut = request.bound();
                if (proof == null || !clock.instant().isBefore(cut.deadline())) {
                    var now = clock.instant();
                    var expired = !now.isBefore(cut.deadline());
                    if (automatic && pending && retry(request, outcomes, now, stalledAt)) continue;
                    lifecycle(request, outcomes, expired ? "EXPIRED" : "UNAVAILABLE", "PREFIX_EVIDENCE_UNAVAILABLE");
                    if (!expired || !automatic) outcomes.add(new ProducerRecord<>(topics.requests(), cut.scope(),
                            json.writeValueAsBytes(cut)));
                    metrics.counter("qfae.shadow.cut.attestation", "result", "unavailable").increment();
                    continue;
                }
                if (referenceRefresh != null && !cut.retainsBindingAfter(referenceRefresh.bind(request.original()))) {
                    lifecycle(request, outcomes, "UNAVAILABLE", "REFERENCE_CHANGED_DURING_ATTESTATION");
                    metrics.counter("qfae.shadow.cut.attestation", "result", "unavailable").increment();
                    continue;
                }
                var exactKnowledge = new CausalPrefix(cut.knowledgeCut(), proof.fences());
                outcomes.add(new ProducerRecord<>(topics.certified(), cut.scope(),
                        json.writeValueAsBytes(cut.withPrefix(exactKnowledge))));
                metrics.counter("qfae.shadow.cut.attestation", "result", "certified").increment();
            }
        }

        private BrokerCutAttestor.ProgressHint progressHint(ConsumerRecord<String, byte[]> record) {
            var header = record.headers().lastHeader(PROGRESS_HINT_HEADER);
            if (header == null || header.value() == null || header.value().length > 512) return null;
            try {
                return json.readValue(header.value(), BrokerCutAttestor.ProgressHint.class);
            } catch (java.io.IOException | IllegalArgumentException malformed) {
                return null;
            }
        }

        private boolean retry(Request request, List<ProducerRecord<String, byte[]>> outcomes, Instant now,
                              BrokerCutAttestor.ProgressHint hint) throws Exception {
            var record = request.record();
            var marker = record.headers().lastHeader(AUTOMATIC_RETRY_HEADER);
            if (marker != null && (marker.value() == null || marker.value().length != 1
                    || marker.value()[0] < 1)) return false;
            int previous = marker == null ? 0 : marker.value()[0];
            if (previous + 1 >= MAX_AUTOMATIC_ATTEMPTS
                    || !now.plusMillis(250).isBefore(request.bound().deadline())) return false;
            var headers = new RecordHeaders()
                    .add(ShadowTopology.AUTOMATIC_ADMISSION_HEADER, new byte[] {1})
                    .add(AUTOMATIC_RETRY_HEADER, new byte[] {(byte) (previous + 1)});
            if (hint != null) {
                byte[] serialized = json.writeValueAsBytes(hint);
                if (serialized.length <= 512) headers.add(PROGRESS_HINT_HEADER, serialized);
            }
            // Retry behind queued work on the same partition. The request bytes and its cut ID stay immutable.
            outcomes.add(new ProducerRecord<>(topics.admissions(), record.partition(), now.toEpochMilli(),
                    record.key(), record.value(), headers));
            lifecycle(request, outcomes, "WAITING", "PREFIX_RETRY_QUEUED");
            return true;
        }

        private void lifecycle(Request request, List<ProducerRecord<String, byte[]>> outcomes,
                               String disposition, String reason) throws Exception {
            var record = request.record();
            var position = new ShadowTopology.Coordinate(record.topic(), record.partition(), record.offset());
            String id = request.bound().id().toString();
            String stage = reason.startsWith("REFERENCE_") ? "reference" : "attestation";
            outcomes.add(new ProducerRecord<>(topics.lifecycle(), id, json.writeValueAsBytes(
                    new ShadowTopology.CutLifecycle(id, stage, disposition, reason, position))));
            metrics.counter("qfae.shadow.cut.admission", "result", reason).increment();
        }

        private void publish(List<ProducerRecord<String, byte[]>> outcomes, Map<TopicPartition, OffsetAndMetadata> offsets,
                             Consumer<?, ?> consumer) throws Exception {
            var counts = new HashMap<String, Integer>();
            for (var output : outcomes) {
                if (output.topic().equals(topics.certified())) counts.merge("certificate", 1, Integer::sum);
                else if (output.topic().equals(topics.admissions())) counts.merge("retry", 1, Integer::sum);
                else if (output.topic().equals(topics.lifecycle())) {
                    var disposition = json.readValue(output.value(), ShadowTopology.CutLifecycle.class).disposition();
                    counts.merge(disposition.toLowerCase(java.util.Locale.ROOT), 1, Integer::sum);
                }
            }
            long start = System.nanoTime();
            try {
                if (!transactionsInitialized) {
                    producer.initTransactions();
                    transactionsInitialized = true;
                }
                commitPoll(producer, outcomes, offsets, consumer.groupMetadata());
            } catch (Exception failure) {
                // Commit response can be ambiguous. This counts failed calls, never assumes the broker aborted.
                metrics.counter("qfae.shadow.cut.publication.unconfirmed").increment();
                if (recoverBrokerPoll(failure, consumer)) return;
                throw failure;
            } finally {
                metrics.timer("qfae.shadow.cut.publication.transaction")
                        .record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            }
            counts.forEach((result, count) -> metrics.counter("qfae.shadow.cut.publication.committed", "result", result)
                    .increment(count));
        }

        private KafkaProducer<String, byte[]> newProducer() {
            return new KafkaProducer<>(producerConfig, new StringSerializer(), new ByteArraySerializer());
        }

        private boolean recoverBrokerPoll(Exception failure, Consumer<?, ?> consumer) throws Exception {
            if (!retryableBrokerFailure(failure)) return false;
            producer.close(Duration.ZERO);
            producer = newProducer();
            transactionsInitialized = false;
            long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
            while (true) {
                try {
                    // Reusing the transactional ID fences the old producer and resolves its in-flight transaction.
                    if (!transactionsInitialized) {
                        producer.initTransactions();
                        transactionsInitialized = true;
                    }
                    // A lost commit response can hide a committed input offset. Re-read it under the same pins.
                    assign(consumer, consumer.assignment());
                    metrics.counter("qfae.shadow.cut.publication.recovered").increment();
                    return true;
                } catch (RuntimeException retry) {
                    if (!retryableBrokerFailure(retry) || System.nanoTime() >= deadline) {
                        throw new IllegalStateException("Cannot recover the cut admission broker position", retry);
                    }
                    Thread.sleep(Duration.ofMillis(500));
                }
            }
        }

        @Override
        public void close() {
            producer.close(Duration.ofSeconds(3));
            reader.close(Duration.ofSeconds(3));
            admin.close(Duration.ofSeconds(3));
        }
    }

    static boolean retryableBrokerFailure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof org.apache.kafka.common.errors.RetriableException
                    || cause instanceof java.util.concurrent.TimeoutException) return true;
        }
        return false;
    }

    static void commitPoll(Producer<String, byte[]> producer, List<ProducerRecord<String, byte[]>> outcomes,
                           Map<TopicPartition, OffsetAndMetadata> offsets, ConsumerGroupMetadata owner) throws Exception {
        producer.beginTransaction();
        try {
            var sends = outcomes.stream().map(producer::send).toList();
            producer.flush();
            for (var send : sends) send.get();
            producer.sendOffsetsToTransaction(offsets, owner);
            producer.commitTransaction();
        } catch (Exception failure) {
            try {
                producer.abortTransaction();
            } catch (Exception abortFailure) {
                failure.addSuppressed(abortFailure);
            }
            throw failure;
        }
    }
}
