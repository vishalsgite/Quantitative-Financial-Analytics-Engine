package com.qfae.ingestion.shadow;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.SPOT;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class BrokerCutAttestorTest {
    private static final Instant CUT = Instant.parse("2026-06-01T06:30:00Z");
    private static final ChainCut REQUEST = new ChainCut("test", SPOT, "NSE", "TEST", CUT.plusSeconds(3600),
            CUT, CUT, CUT.plusSeconds(25), "pinned", new ChainCut.Carry(0, 0,
                    "rate", "yield", CUT.minusSeconds(1), CUT.plusSeconds(3600), CUT.minusSeconds(1)));
    private final ShadowTopology.Topics topics = ShadowTopology.Topics.from("prefix-test", "test");
    private final Admin admin = mock(Admin.class);
    @SuppressWarnings("unchecked")
    private final KafkaConsumer<byte[], byte[]> reader = mock(KafkaConsumer.class);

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
}
