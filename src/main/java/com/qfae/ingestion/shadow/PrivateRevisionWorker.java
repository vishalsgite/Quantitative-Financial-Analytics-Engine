package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Isolated private revision role. No default grant, topic or broker. */
@Component
@DependsOnDatabaseInitialization
@ConditionalOnProperty(name="qfae.revisions.enabled",havingValue="true")
final class PrivateRevisionWorker implements DisposableBean {
    private final RevisionQueue queue;
    private final KafkaProducer<String,String> producer;
    private final String topic;
    private final Duration budget;
    private final int batch;

    PrivateRevisionWorker(JdbcTemplate db, PlatformTransactionManager tx, ObjectMapper mapper,
            @Value("${qfae.revisions.servers}") String servers,
            @Value("${qfae.revisions.topic}") String topic,
            @Value("${qfae.revisions.batch:16}") int batch,
            @Value("${qfae.revisions.budget:PT15S}") Duration budget) {
        if (!topic.matches("qfae-shadow[a-zA-Z0-9_.-]{0,210}\\.v1-revisions") || servers.isBlank()
                || batch<1 || budget.toMillis()<1)
            throw new IllegalArgumentException("Invalid private delivery configuration");
        this.topic=topic;
        this.budget=budget;
        this.batch=batch;
        queue=new RevisionQueue(db,new TransactionTemplate(tx),mapper);
        producer=new KafkaProducer<>(Map.of("bootstrap.servers",servers,"acks","all","enable.idempotence",true,
                "max.block.ms",budget.toMillis()),new StringSerializer(),new StringSerializer());
    }

    @Scheduled(fixedDelayString="${qfae.revisions.poll:PT1S}")
    void tick() {
        for (int i=0;i<batch;i++) {
            boolean calculated=queue.calculate();
            boolean sealed=queue.seal(topic);
            if (!queue.deliver(this::send) && !sealed && !calculated) return;
        }
    }

    private RevisionQueue.Receipt send(String saved,String key,String wire) {
        if (!topic.equals(saved)) throw new IllegalStateException("Revision destination changed");
        try {
            var ack=producer.send(new ProducerRecord<>(topic,key,wire)).get(budget.toMillis(),TimeUnit.MILLISECONDS);
            return new RevisionQueue.Receipt(ack.partition(),ack.offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted revision delivery",e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Unconfirmed revision delivery",e);
        }
    }

    @Override public void destroy() { producer.close(budget); }
}
