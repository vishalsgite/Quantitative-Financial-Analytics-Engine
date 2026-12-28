package com.qfae.ingestion.shadow;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * One SQL-fenced writer per projection partition. On assignment require the actual
 * committed prefix, including original coordinates and bytes. A surviving SQL row
 * cannot establish the existence of any Kafka position.
 */
final class ProjectionProof {
    private static final String LOCK = """
            SELECT topic_id, owner_id, next_offset, prefix_hash FROM shadow_projection_prefix
             WHERE topic=? AND partition_id=? FOR UPDATE
            """;
    private final String brokers;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final Duration budget;
    private final ProjectionArchive archive;
    private final Map<TopicPartition, UUID> owned = new HashMap<>();

    record Prefix(String topicId, UUID owner, long next, String hash) {}

    ProjectionProof(String brokers, JdbcTemplate jdbc, TransactionTemplate tx, Duration budget) {
        this(brokers,jdbc,tx,budget,ProjectionArchive.NONE);
    }

    ProjectionProof(String brokers, JdbcTemplate jdbc, TransactionTemplate tx, Duration budget, ProjectionArchive archive) {
        this.archive=archive;
        if (budget.isNegative() || budget.isZero() || budget.compareTo(Duration.ofMinutes(4)) > 0)
            throw new IllegalArgumentException("Invalid verification budget");
        this.brokers = brokers;
        this.jdbc = jdbc;
        this.tx = tx;
        this.budget = budget;
    }

    long restore(TopicPartition tp, Long committed) {
        var source = identity(tp.topic());
        String id=source.id;
        UUID claim = UUID.randomUUID();
        Prefix previous = tx.execute(status -> {
            int created = jdbc.update("""
                    INSERT INTO shadow_projection_prefix(topic,partition_id,topic_id,owner_id)
                    VALUES(?,?,?,?) ON CONFLICT DO NOTHING
                    """, tp.topic(), tp.partition(), id, claim);
            if (created == 1 && hasPreexistingRows(tp)) {
                throw new IllegalStateException("Unverified populated projection requires independent replay");
            }
            var prior = lock(tp);
            jdbc.update("""
                    UPDATE shadow_projection_prefix SET owner_id=?,last_verified_at=NULL
                     WHERE topic=? AND partition_id=?
                    """, claim, tp.topic(), tp.partition());
            return prior;
        });
        if (previous == null || !id.equals(previous.topicId)) throw new IllegalStateException("Replaced projection topic");

        try (var kafka = new KafkaConsumer<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false, ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none",
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed"),
                new StringDeserializer(), new StringDeserializer())) {
            verify(kafka, tp, previous, committed, budget,archive,source.cluster);
        }
        if (!source.equals(identity(tp.topic()))) throw new IllegalStateException("Topic changed during verification");
        tx.executeWithoutResult(status -> {
            var current = lock(tp);
            if (!current.owner.equals(claim) || !current.hash.equals(previous.hash) || current.next != previous.next)
                throw new IllegalStateException("Superseded projection assignment");
            if (tp.topic().endsWith(".v2-contract")) {
                Long progress = jdbc.query("""
                        SELECT projected_next_offset FROM shadow_contract_projection_progress WHERE topic=? AND partition_id=?
                        """, rows -> rows.next() ? Long.valueOf(rows.getLong(1)) : null, tp.topic(), tp.partition());
                if ((progress == null ? 0 : progress) != current.next) throw new IllegalStateException("Divergent contract SQL");
            }
            jdbc.update("""
                    UPDATE shadow_projection_prefix SET last_verified_at=clock_timestamp()
                     WHERE topic=? AND partition_id=?
                    """, tp.topic(), tp.partition());
        });
        owned.put(tp, claim);
        return previous.next;
    }

    private boolean hasPreexistingRows(TopicPartition tp) {
        if (tp.topic().endsWith(".v2-realized")) return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS(SELECT FROM shadow_realized_position WHERE topic=? AND partition_id=?)
                """, Boolean.class,tp.topic(),tp.partition()));
        if (!tp.topic().endsWith(".v2-contract") && !tp.topic().endsWith(".v2-chain")) {
            return Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT EXISTS(SELECT FROM shadow_input_position WHERE topic=? AND partition_id=?)
                    """, Boolean.class, tp.topic(), tp.partition()));
        }
        if (tp.topic().endsWith(".v2-contract")) return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS(SELECT FROM shadow_contract_observation WHERE topic=? AND partition_id=?)
                """, Boolean.class, tp.topic(), tp.partition()));
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS(SELECT FROM shadow_chain_observation WHERE split_part(scope,'|',1)=?)
                   AND NOT EXISTS(SELECT FROM shadow_projection_prefix WHERE topic=? AND partition_id<>?)
                """, Boolean.class, tp.topic(), tp.topic(), tp.partition()));
    }

    private record Source(String id,String cluster) {}
    private Source identity(String topic) {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", brokers))) {
            var id = admin.describeTopics(List.of(topic)).allTopicNames().get(budget.toMillis(), TimeUnit.MILLISECONDS)
                    .get(topic).topicId();
            if (Uuid.ZERO_UUID.equals(id)) throw new IllegalStateException("No projection topic identity");
            var cluster=admin.describeCluster().clusterId().get(budget.toMillis(),TimeUnit.MILLISECONDS);
            if (cluster==null || cluster.isBlank()) throw new IllegalStateException("Missing cluster identity");
            return new Source(id.toString(),cluster);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted assignment", e);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("Unverified projection topic", e);
        }
    }

    static void verify(Consumer<String, String> kafka, TopicPartition tp, Prefix sql, Long committed, Duration budget) {
        verify(kafka,tp,sql,committed,budget,ProjectionArchive.NONE,"");
    }

    private static void verify(Consumer<String,String> kafka,TopicPartition tp,Prefix sql,Long committed,Duration budget,
                               ProjectionArchive archive,String cluster) {
        long start = System.nanoTime();
        kafka.assign(List.of(tp));
        long end = kafka.endOffsets(List.of(tp), budget).get(tp);
        long stop = Math.max(sql.next, committed == null ? 0 : committed);
        long floor=kafka.beginningOffsets(List.of(tp), budget).get(tp);
        if (floor > sql.next || stop > end
                || committed != null && committed < 0) throw new IllegalStateException("Projection prefix unavailable");
        var prefix=archive.verify(cluster,tp,sql.topicId,floor);
        kafka.seek(tp,prefix.next());
        String hash = prefix.hash();
        long seen = prefix.next();
        while (kafka.position(tp, budget) < stop) {
            if (System.nanoTime() - start >= budget.toNanos())
                throw new IllegalStateException("Projection prefix verification timed out");
            for (var r : kafka.poll(Duration.ofMillis(200))) {
                if (r.offset() >= stop) break;
                if (r.offset() >= sql.next) throw new IllegalStateException("Kafka acknowledged beyond SQL");
                hash = digest(hash, r);
                seen = r.offset() + 1;
            }
        }
        if (sql.next != seen || !sql.hash.equals(hash))
            throw new IllegalStateException("Committed projection prefix changed");
    }

    private Prefix lock(TopicPartition tp) {
        return jdbc.queryForObject(LOCK, (rs,n) -> new Prefix(rs.getString(1), rs.getObject(2, UUID.class),
                rs.getLong(3), rs.getString(4)), tp.topic(), tp.partition());
    }

    void project(ConsumerRecord<String, String> r, Runnable write) {
        var tp = new TopicPartition(r.topic(), r.partition());
        tx.executeWithoutResult(status -> {
            var prior = lock(tp);
            if (!prior.owner.equals(owned.get(tp)) || prior.next > r.offset())
                throw new IllegalStateException("Stale or regressive projection owner");
            write.run();
            jdbc.update("""
                    UPDATE shadow_projection_prefix SET next_offset=?, prefix_hash=?
                    WHERE topic=? AND partition_id=?
                    """, Math.addExact(r.offset(), 1), digest(prior.hash, r), tp.topic(), tp.partition());
        });
    }

    static String digest(String prior, ConsumerRecord<String, String> r) {
        return digest(prior,new TopicPartition(r.topic(),r.partition()),r.offset(),r.timestamp(),r.key(),r.value());
    }

    static String digest(String prior,TopicPartition partition,long offset,long timestamp,String key,String value) {
        return CutIdentity.hash("shadow-projection-v1",prior,partition.topic(),partition.partition(),offset,timestamp,key,value);
    }
}
