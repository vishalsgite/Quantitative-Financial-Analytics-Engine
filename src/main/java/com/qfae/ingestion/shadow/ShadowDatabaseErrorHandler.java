package com.qfae.ingestion.shadow;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.transaction.TransactionSystemException;

/** Replays a failed poll on a transient PostgreSQL failure. Integrity errors keep the fail-stop contract. */
final class ShadowDatabaseErrorHandler extends CommonContainerStoppingErrorHandler {
    private static final Duration BACKOFF = Duration.ofMillis(500);
    private static final Duration ASSIGNMENT_BUDGET = Duration.ofSeconds(30);
    private static final Set<String> RETRYABLE = Set.of("57P01", "57P02", "57P03", "40001", "40P01");

    @Override
    public boolean isAckAfterHandle() {
        return false;
    }

    @Override
    public void handleRemaining(Exception failure, List<ConsumerRecord<?, ?>> pending, Consumer<?, ?> consumer,
                                MessageListenerContainer container) {
        if (retryable(failure) && backOff()) {
            var next = new java.util.HashMap<TopicPartition, Long>();
            for (var record : pending) {
                next.merge(new TopicPartition(record.topic(), record.partition()), record.offset(), Math::min);
            }
            next.forEach(consumer::seek);
            return;
        }
        super.handleRemaining(failure, pending, consumer, container);
    }

    @Override
    public void handleBatch(Exception failure, ConsumerRecords<?, ?> pending, Consumer<?, ?> consumer,
                            MessageListenerContainer container, Runnable invokeListener) {
        if (retryable(failure) && backOff()) {
            for (var partition : pending.partitions()) {
                consumer.seek(partition, pending.records(partition).getFirst().offset());
            }
            return;
        }
        super.handleBatch(failure, pending, consumer, container, invokeListener);
    }

    static <T> T restorePosition(Supplier<T> read) {
        long deadline = System.nanoTime() + ASSIGNMENT_BUDGET.toNanos();
        while (true) {
            try {
                return read.get();
            } catch (RuntimeException failure) {
                if (!retryable(failure) || System.nanoTime() >= deadline || !backOff()) throw failure;
            }
        }
    }

    static boolean retryable(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof TransactionSystemException transaction && transaction.getApplicationException() != null) {
                return retryable(transaction.getApplicationException());
            }
            if (cause instanceof SQLException sql) {
                String state = sql.getSQLState();
                if (state == null ? sql instanceof SQLTransientConnectionException
                        : state.startsWith("08") || RETRYABLE.contains(state)) return true;
            }
        }
        return false;
    }

    private static boolean backOff() {
        try {
            Thread.sleep(BACKOFF);
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
