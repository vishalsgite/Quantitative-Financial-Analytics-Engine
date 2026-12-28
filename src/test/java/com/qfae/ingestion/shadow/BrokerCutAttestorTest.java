package com.qfae.ingestion.shadow;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.Serdes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.SPOT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class BrokerCutAttestorTest {
    @Test
    void quietTailFetchCannotOutliveProofPollOrBypassCommittedIsolation() {
        for (int wait : List.of(1, 25, BrokerCutAttestor.PROOF_POLL_MS)) {
            var config = CausalCutControl.Admission.proofReaderConfig("localhost", wait);
            assertThat(config).containsEntry("fetch.max.wait.ms", wait)
                    .containsEntry("isolation.level", "read_committed")
                    .containsEntry("enable.auto.commit", false)
                    .containsEntry("auto.offset.reset", "none");
        }
        for (int wait : List.of(-1, 0, BrokerCutAttestor.PROOF_POLL_MS + 1, 500)) {
            assertThatThrownBy(() -> CausalCutControl.Admission.proofReaderConfig("localhost", wait))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static final Instant CUT = Instant.parse("2026-06-01T06:30:00Z");
    private static final ChainCut REQUEST = new ChainCut("test", SPOT, "NSE", "TEST", CUT.plusSeconds(3600),
            CUT, CUT, CUT.plusSeconds(25), "pinned", new ChainCut.Carry(0, 0,
                    "rate", "yield", CUT.minusSeconds(1), CUT.plusSeconds(3600), CUT.minusSeconds(1)));
    @Test
    void explicitProofIsOnlySharedAtAnIdenticalBoundaryAndShardSet() {
        var shards = Set.of(0, 1);
        var nextExpiry = cut("test", "pinned", CUT, CUT, CUT.plusSeconds(25));
        assertThat(nextExpiry.id()).isNotEqualTo(REQUEST.id());
        assertThat(CausalCutControl.Admission.sameProofScope(REQUEST, shards, nextExpiry, shards)).isTrue();
        assertThat(CausalCutControl.Admission.sameProofScope(REQUEST, shards, nextExpiry, Set.of(1))).isFalse();
        assertThat(CausalCutControl.Admission.sameProofScope(REQUEST, shards, nextExpiry, Set.of())).isFalse();
        for (var other : List.of(
                cut("other", "pinned", CUT, CUT, CUT.plusSeconds(25)),
                cut("test", "replacement", CUT, CUT, CUT.plusSeconds(25)),
                cut("test", "pinned", CUT.minusNanos(1), CUT, CUT.plusSeconds(25)),
                cut("test", "pinned", CUT, CUT.plusNanos(1), CUT.plusSeconds(25)),
                cut("test", "pinned", CUT, CUT, CUT.plusSeconds(25).minusNanos(1)))) {
            assertThat(CausalCutControl.Admission.sameProofScope(REQUEST, shards, other, shards)).isFalse();
        }
    }

    private static ChainCut cut(String epoch, String generation, Instant market, Instant knowledge, Instant deadline) {
        return new ChainCut(epoch, SPOT, "NSE", "TEST", CUT.plusSeconds(7200),
                market, knowledge, deadline, generation, new ChainCut.Carry(0, 0,
                        "rate", "yield", CUT.minusSeconds(1), CUT.plusSeconds(7200), CUT.minusSeconds(1)));
    }

    private final ShadowTopology.Topics topics = ShadowTopology.Topics.from("prefix-test", "test");
    private final Admin admin = mock(Admin.class);
    @SuppressWarnings("unchecked")
    private final KafkaConsumer<byte[], byte[]> reader = mock(KafkaConsumer.class);

    @Test
    @EnabledIfSystemProperty(named = "qfae.shadow.kafka-test", matches = "true")
    void realBrokerIgnoresUnrelatedShardLagButKeepsAllUpstreamBarriers() throws Exception {
        String source = "source";
        var names = List.of(source, topics.journal(), topics.context(), topics.shards());
        var broker = new EmbeddedKafkaKraftBroker(1, 2, names.toArray(String[]::new))
                .brokerProperties(Map.of("offsets.topic.replication.factor", "1", "auto.create.topics.enable", "false"));
        try {
            ShadowFoundationTest.startIsolatedBroker(broker);
            String servers = broker.getBrokersAsString();
            var bytes = Serdes.ByteArray();
            try (var brokerAdmin = Admin.create(Map.of("bootstrap.servers", servers));
                 var brokerReader = new KafkaConsumer<>(Map.of("bootstrap.servers", servers,
                         "isolation.level", "read_committed"), bytes.deserializer(), bytes.deserializer());
                 var writer = new KafkaProducer<>(Map.of("bootstrap.servers", servers), bytes.serializer(), bytes.serializer())) {
                var descriptions = brokerAdmin.describeTopics(names).allTopicNames().get(6, TimeUnit.SECONDS);
                var pins = new java.util.HashMap<String, String>();
                descriptions.forEach((name, description) -> pins.put(name, description.topicId().toString()));
                var attestor = new BrokerCutAttestor("test-no-progress", pins, Clock.fixed(CUT, ZoneOffset.UTC));
                writer.send(new ProducerRecord<>(topics.shards(), 1, new byte[0], new byte[]{1})).get(6, TimeUnit.SECONDS);
                var proof = attestor.attest(brokerAdmin, brokerReader, REQUEST, List.of(source), topics,
                        CUT.plusSeconds(5), null, Set.of(0), 2);
                assertThat(proof.fences()).extracting(CausalPrefix.Fence::coordinate)
                        .containsExactly(new TopicPartition(source, 0), new TopicPartition(source, 1),
                                new TopicPartition(topics.journal(), 0), new TopicPartition(topics.journal(), 1),
                                new TopicPartition(topics.context(), 0), new TopicPartition(topics.context(), 1),
                                new TopicPartition(topics.shards(), 0));
                assertThatThrownBy(() -> attestor.attest(brokerAdmin, brokerReader, REQUEST, List.of(source), topics,
                        CUT.plus(Duration.ofMillis(800)))).isInstanceOf(BrokerCutAttestor.PrefixPending.class);
                writer.send(new ProducerRecord<>(source, 1, new byte[0], new byte[]{2})).get(6, TimeUnit.SECONDS);
                assertThatThrownBy(() -> attestor.attest(brokerAdmin, brokerReader, REQUEST, List.of(source), topics,
                        CUT.plus(Duration.ofMillis(800)), null, Set.of(0), 2))
                        .isInstanceOf(BrokerCutAttestor.PrefixPending.class);
            }
        } finally {
            broker.destroy();
        }
    }

    @Test
    void missingSourceMetadataCannotReachOffsetSampling() {
        var result = mock(DescribeTopicsResult.class);
        when(admin.describeTopics(anyList())).thenReturn(result);
        when(result.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of()));
        var attestor = new BrokerCutAttestor("test", Map.of(), Clock.fixed(CUT, ZoneOffset.UTC));
        assertThatThrownBy(() -> attestor.attest(admin, reader, REQUEST, List.of("source"), topics))
                .hasMessageContaining("Incomplete topic metadata");
        verifyNoInteractions(reader);
    }

    @Test
    void recreatedTopicCannotReuseThePreviousIdentity() {
        var result = mock(DescribeTopicsResult.class);
        when(admin.describeTopics(anyList())).thenReturn(result);
        var names = List.of("source", topics.journal(), topics.context(), topics.shards());
        Uuid oldId = Uuid.randomUuid();
        var descriptions = new java.util.LinkedHashMap<String, TopicDescription>();
        for (String name : names) descriptions.put(name, new TopicDescription(name, false, List.of(), java.util.Set.of(),
                name.equals("source") ? Uuid.randomUuid() : oldId));
        when(result.allTopicNames()).thenReturn(KafkaFuture.completedFuture(descriptions));
        var pins = names.stream().collect(java.util.stream.Collectors.toMap(name -> name, name -> oldId.toString()));
        var attestor = new BrokerCutAttestor("test", pins, Clock.fixed(CUT, ZoneOffset.UTC));
        assertThatThrownBy(() -> attestor.attest(admin, reader, REQUEST, List.of("source"), topics))
                .hasMessageContaining("Topic identity changed");
        verifyNoInteractions(reader);
    }

    @Test
    void expiredAttemptDoesNotContactTheBroker() {
        var attestor = new BrokerCutAttestor("test", Map.of(), Clock.fixed(REQUEST.deadline(), ZoneOffset.UTC));
        assertThatThrownBy(() -> attestor.attest(admin, reader, REQUEST, List.of("source"), topics))
                .isInstanceOf(BrokerCutAttestor.PrefixPending.class);
        verifyNoInteractions(admin, reader);
    }

    @Test
    void metadataResponseIsBoundedByTheRemainingBudget() throws Exception {
        var result = mock(DescribeTopicsResult.class);
        @SuppressWarnings("unchecked")
        KafkaFuture<Map<String, TopicDescription>> delayed = mock(KafkaFuture.class);
        when(admin.describeTopics(anyList())).thenReturn(result);
        when(result.allTopicNames()).thenReturn(delayed);
        when(delayed.get(org.mockito.ArgumentMatchers.longThat(nanos -> nanos > 0 && nanos <= 100_000_000),
                org.mockito.ArgumentMatchers.eq(java.util.concurrent.TimeUnit.NANOSECONDS)))
                .thenThrow(new java.util.concurrent.TimeoutException());
        var attestor = new BrokerCutAttestor("test", Map.of(), Clock.fixed(CUT, ZoneOffset.UTC));
        assertThatThrownBy(() -> attestor.attest(admin, reader, REQUEST, List.of("source"), topics, CUT.plusMillis(100)))
                .isInstanceOf(BrokerCutAttestor.PrefixPending.class);
        verifyNoInteractions(reader);
    }

    @Test
    void interruptionStopsProofBeforeReadingPositions() throws Exception {
        var result = mock(DescribeTopicsResult.class);
        @SuppressWarnings("unchecked")
        KafkaFuture<Map<String, TopicDescription>> delayed = mock(KafkaFuture.class);
        when(admin.describeTopics(anyList())).thenReturn(result);
        when(result.allTopicNames()).thenReturn(delayed);
        when(delayed.get(org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.eq(java.util.concurrent.TimeUnit.NANOSECONDS)))
                .thenThrow(new InterruptedException());
        var attestor = new BrokerCutAttestor("test", Map.of(), Clock.fixed(CUT, ZoneOffset.UTC));
        assertThatThrownBy(() -> attestor.attest(admin, reader, REQUEST, List.of("source"), topics))
                .isInstanceOf(InterruptedException.class);
        verifyNoInteractions(reader);
    }

    @Test
    void advancedRetryPositionStillRequiresFreshPinnedMetadata() throws Exception {
        String topic = "source";
        String pinned = Uuid.randomUuid().toString();
        var progress = mock(org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult.class);
        when(admin.listConsumerGroupOffsets("test")).thenReturn(progress);
        when(progress.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(Map.of(
                new org.apache.kafka.common.TopicPartition(topic, 0),
                new org.apache.kafka.clients.consumer.OffsetAndMetadata(11))));
        var unavailable = mock(DescribeTopicsResult.class);
        when(admin.describeTopics(anyList())).thenReturn(unavailable);
        when(unavailable.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of()));
        var attestor = new BrokerCutAttestor("test", Map.of(topic, pinned), Clock.fixed(CUT, ZoneOffset.UTC));
        assertThatThrownBy(() -> attestor.attest(admin, reader, REQUEST, List.of(topic), topics, REQUEST.deadline(),
                new BrokerCutAttestor.ProgressHint(topic, 0, pinned, 10))).hasMessageContaining("Incomplete topic metadata");
        var order = org.mockito.Mockito.inOrder(admin);
        order.verify(admin).listConsumerGroupOffsets("test");
        order.verify(admin).describeTopics(anyList());
        verifyNoInteractions(reader);
    }

    @Test
    void unchangedRetryPositionRevalidatesAfterBoundedFallback() throws Exception {
        String topic = "source";
        String pinned = Uuid.randomUuid().toString();
        var progress = mock(org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult.class);
        when(admin.listConsumerGroupOffsets("test")).thenReturn(progress);
        when(progress.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(Map.of(
                new org.apache.kafka.common.TopicPartition(topic, 0),
                new org.apache.kafka.clients.consumer.OffsetAndMetadata(10))));
        var unavailable = mock(DescribeTopicsResult.class);
        when(admin.describeTopics(anyList())).thenReturn(unavailable);
        when(unavailable.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of()));
        var metrics = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        try {
            var attestor = new BrokerCutAttestor("test", Map.of(topic, pinned), Clock.fixed(CUT, ZoneOffset.UTC), metrics);
            assertThatThrownBy(() -> attestor.attest(admin, reader, REQUEST, List.of(topic), topics, CUT.plusSeconds(1),
                    new BrokerCutAttestor.ProgressHint(topic, 0, pinned, 10))).hasMessageContaining("Incomplete topic metadata");
            org.assertj.core.api.Assertions.assertThat(metrics.timer("qfae.shadow.cut.retry.wait", "result", "fallback").count())
                    .isEqualTo(1);
            verifyNoInteractions(reader);
        } finally {
            metrics.close();
        }
    }
}
