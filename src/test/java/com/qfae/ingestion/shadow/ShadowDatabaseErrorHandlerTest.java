package com.qfae.ingestion.shadow;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.transaction.TransactionSystemException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class ShadowDatabaseErrorHandlerTest {
    @Test
    void rewindsTheFailedBatchWithoutConfirmingTheOffsets() {
        var handler = new ShadowDatabaseErrorHandler();
        var consumer = mock(Consumer.class);
        var container = mock(MessageListenerContainer.class);
        var first = new TopicPartition("admissions", 0);
        var second = new TopicPartition("admissions", 1);
        var records = new ConsumerRecords<>(Map.of(first, List.of(
                new ConsumerRecord<>("admissions", 0, 12, "key", "first"),
                new ConsumerRecord<>("admissions", 0, 16, "key", "second")), second,
                List.of(new ConsumerRecord<>("admissions", 1, 6, "key", "other"))));
        handler.handleBatch(new IllegalStateException(new SQLException("connection terminated", "57P01")),
                records, consumer, container, () -> { throw new AssertionError("Retry must use Kafka offsets"); });
        verify(consumer).seek(first, 12L);
        verify(consumer).seek(second, 6L);
        verifyNoInteractions(container);
        assertThat(handler.isAckAfterHandle()).isFalse();
    }

    @Test
    void validatesTheProjectionPositionAgainAfterATransientAssignmentFailure() {
        var attempts = new AtomicInteger();
        assertThat(ShadowDatabaseErrorHandler.restorePosition(() -> {
            if (attempts.getAndIncrement() == 0) throw new IllegalStateException(new SQLTransientConnectionException());
            return 27L;
        })).isEqualTo(27L);
        assertThat(attempts.get()).isEqualTo(2);
        var invariant = new IllegalStateException("Divergent SQL prefix");
        assertThatThrownBy(() -> ShadowDatabaseErrorHandler.restorePosition(() -> { throw invariant; }))
                .isSameAs(invariant);
        assertThat(ShadowDatabaseErrorHandler.retryable(new SQLException("Invalid row", "23514"))).isFalse();
    }

    @Test
    void aRollbackFailureDoesNotHideTheOriginalSqlOrIntegrityFailure() {
        var closed = new TransactionSystemException("Rollback failed", new SQLException("Connection is closed"));
        closed.initApplicationException(new IllegalStateException(new SQLException("Shutdown", "57P01")));
        assertThat(ShadowDatabaseErrorHandler.retryable(closed)).isTrue();

        var invariant = new TransactionSystemException("Rollback failed", new SQLException("Disconnected", "08006"));
        invariant.initApplicationException(new IllegalArgumentException("Invalid immutable event"));
        assertThat(ShadowDatabaseErrorHandler.retryable(invariant)).isFalse();
    }

    @Test
    void aBrokerTimeoutCanRestoreThePollButFencingAndIntegrityErrorsCannot() {
        assertThat(CausalCutControl.retryableBrokerFailure(new org.apache.kafka.common.KafkaException("error state",
                new org.apache.kafka.common.errors.TimeoutException("broker unavailable")))).isTrue();
        assertThat(CausalCutControl.retryableBrokerFailure(
                new org.apache.kafka.common.errors.ProducerFencedException("fenced"))).isFalse();
        assertThat(CausalCutControl.retryableBrokerFailure(new IllegalStateException("Topic identity changed"))).isFalse();
    }
}
