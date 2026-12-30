package com.qfae.ingestion.shadow;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.transaction.support.TransactionTemplate;

import static com.qfae.ingestion.shadow.QuotedChainTest.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.JSON;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named="qfae.chain.projection-test", matches="true")
class ProjectionProofTest {
    static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    static final Duration BUDGET = Duration.ofSeconds(20);

    @Test void readCommittedPrefixFencesRetriesCrashAndReplacement(@TempDir Path dir) throws Exception {
        String url = System.getProperty("qfae.chain.jdbc-url","");
        assertTrue(url.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/qfae_chain_test"));
        String schema = "qfae_proof_" + UUID.randomUUID().toString().replace("-","");
        var admin = new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        var broker = new EmbeddedKafkaKraftBroker(1,1,TOPIC,"pinned-capture","epoch-check")
                .brokerProperties(Map.of("transaction.state.log.replication.factor","1","transaction.state.log.min.isr","1",
                        "offsets.topic.replication.factor","1","group.initial.rebalance.delay.ms","0"));
        admin.execute("CREATE SCHEMA " + schema);
        try {
            broker.afterPropertiesSet();
            String servers = broker.getBrokersAsString();
            String test = url + "?currentSchema=" + schema;
            var db = new JdbcTemplate(new DriverManagerDataSource(test,"postgres",""));
            try (var files = Files.list(Path.of("src/main/resources/db/migration"))) {
                for (Path file : files.filter(p -> p.getFileName().toString().matches("V(7|8|9|10|12|13|14|16|17|18|21|22|23|24|25|30)__.*"))
                        .sorted(java.util.Comparator.comparingInt(p -> Integer.parseInt(
                                p.getFileName().toString().split("__")[0].substring(1)))).toList()) {
                    db.execute(Files.readString(file));
                }
            }
            String[] row = grids().getFirst().split(",");
            var pending = fixture(row,Case.TICK_SPREAD,true);
            var event = WORKER.calculate(pending,T,null,TOPIC).event();
            String value = JSON.writeValueAsString(event);
            try (var writer = new KafkaProducer<>(Map.of("bootstrap.servers",servers,"transactional.id","fit-test"),
                    new StringSerializer(),new StringSerializer())) {
                writer.initTransactions();
                // Replay from a committed capture using the original market and knowledge cut.
                writer.beginTransaction();
                writer.send(new ProducerRecord<>("pinned-capture",pending.cut().scope(),
                        JSON.writeValueAsString(pending))).get();
                writer.commitTransaction();
                ChainCutAnalytics.Envelope replay;
                try (var archive = reader(servers)) {
                    var input = record(archive,new TopicPartition("pinned-capture",0),0);
                    var restored = JSON.readValue(input.value(),ChainCutCoordinator.Pending.class);
                    assertEquals(input.key(),restored.cut().scope());
                    replay = WORKER.calculate(restored,T.plusSeconds(86400),null,TOPIC).event();
                    assertEquals(event.eventId(),replay.eventId());
                    assertEquals(event.revisionId(),replay.revisionId());
                    assertEquals(event.calculationConfigHash(),replay.calculationConfigHash());
                    assertEquals(event.knowledgeCut(),replay.knowledgeCut());
                    assertEquals(event.eligibleForPointInTime(),replay.eligibleForPointInTime());
                    assertEquals(JSON.valueToTree(event.payload()),JSON.valueToTree(replay.payload()));
                }
                writer.beginTransaction();
                writer.send(new ProducerRecord<>(TOPIC,"aborted","untrusted")).get();
                writer.abortTransaction();
                writer.beginTransaction();
                writer.send(new ProducerRecord<>(TOPIC,pending.cut().scope(),value)).get();
                writer.commitTransaction();
                writer.beginTransaction();
                writer.send(new ProducerRecord<>(TOPIC,pending.cut().scope(),JSON.writeValueAsString(replay))).get();
                writer.commitTransaction();
            }
            var old = writer(servers,db);
            assertEquals(0,old.restore(PARTITION,null));
            crash(dir,servers,test,71);
            assertEquals(0,db.queryForObject("SELECT count(*) FROM shadow_chain_observation",Integer.class));
            crash(dir,servers,test,72);
            assertEquals(1,db.queryForObject("SELECT count(*) FROM shadow_chain_observation",Integer.class));
            var next = writer(servers,db);
            long position = next.restore(PARTITION,null); // SQL committed before first Kafka group offset
            assertTrue(position > 1);
            try (var reader = reader(servers)) {
                var copy = record(reader,position);
                var revised = JSON.readValue(copy.value(),ChainCutAnalytics.Envelope.class);
                assertEquals(event.eventId(),revised.eventId());
                assertEquals(JSON.valueToTree(event.payload()),JSON.valueToTree(revised.payload()));
                assertEquals(T.plusSeconds(86400),revised.calculatedAt());
                assertThrows(IllegalStateException.class,() -> old.project(copy,() -> fail("stale owner")));
                write(next,db,copy,0);
                assertEquals(1,db.queryForObject("SELECT count(*) FROM shadow_chain_observation",Integer.class));
                assertEquals(Double.parseDouble(row[13]),db.queryForObject("""
                        SELECT (payload #>> '{payload,estimatedSurface,atmIv}')::double precision
                        FROM shadow_chain_observation WHERE event_id=?
                        """,Double.class,event.eventId()),1e-8);
                assertEquals(copy.offset()+1,writer(servers,db).restore(PARTITION,position));
            }
            String scope = TOPIC+"|"+pending.cut().scope();
            var before = java.time.Instant.now().plusSeconds(1);
            int priorCount = asOf(db,scope,event.calculationConfigHash(),before);
            assertEquals(1,priorCount);
            var ledger = new SourceLedger(db,JSON,"fixture");
            var tx = new TransactionTemplate(new DataSourceTransactionManager(db.getDataSource()));
            var after = before.plusSeconds(120);
            var gap = JSON.createObjectNode().put("schemaVersion",1).put("id",UUID.randomUUID().toString())
                    .put("kind","COVERAGE_UNCONFIRMED").put("generation",41).put("scope","GATEWAY")
                    .put("continuity","UNPROVEN").put("from",T.minusSeconds(2).toString())
                    .put("until",T.plusSeconds(2).toString()).putNull("missingCount");
            // Both original and retry are durably witnessed. Only one invalidation may take effect.
            var first = new ConsumerRecord<>("fixture",0,1L,"gateway/41",gap.toString());
            tx.executeWithoutResult(s -> ledger.accept(0,first));
            tx.executeWithoutResult(s -> ledger.accept(0,new ConsumerRecord<>("fixture",0,2L,"gateway/41",gap.toString())));
            var at = db.queryForObject("SELECT captured_at FROM shadow_source_invalidations",
                    java.sql.Timestamp.class).toInstant();
            assertTrue(ledger.noticeReceipt(gap.path("id").asText(),at.minusNanos(1)).isEmpty());
            var receipt=ledger.noticeReceipt(gap.path("id").asText(),at).orElseThrow();
            var retry=ledger.noticeReceipt(receipt.id(),at).orElseThrow();
            assertEquals(receipt.id(),retry.id());
            assertEquals(receipt.content(),retry.content());
            assertFalse(receipt.superseded());
            assertTrue(ledger.noticeReceipt("other",at).isEmpty());
            var visible=db.queryForObject("select max(visible_at) from shadow_notice_delivery",java.sql.Timestamp.class);
            assertEquals(2,db.queryForObject("""
                    select count(*) from shadow_notice_delivery where event_key=? and visible_at<=?
                    and disposition='RECEIPT_ONLY' and not restores_coverage and source_instance is null
                    """,Integer.class,receipt.id(),visible));
            assertEquals(0,db.queryForObject("select count(*) from shadow_notice_delivery where visible_at<?",
                    Integer.class,java.sql.Timestamp.from(at)));
            assertEquals(1,asOf(db,scope,event.calculationConfigHash(),at.minusNanos(1)));
            assertEquals(0,asOf(db,scope,event.calculationConfigHash(),at));
            assertEquals(0,asOf(db,scope,event.calculationConfigHash(),after));
            assertEquals(1,db.queryForObject("SELECT count(*) FROM shadow_chain_observation",Integer.class));
            db.update("UPDATE shadow_projection_prefix SET prefix_hash=repeat('0',64)");
            assertThrows(IllegalStateException.class, () -> writer(servers,db).restore(PARTITION,position));
            db.update("UPDATE shadow_projection_prefix SET next_offset=999999");
            assertThrows(IllegalStateException.class, () -> writer(servers,db).restore(PARTITION,position));
            db.update("UPDATE shadow_projection_prefix SET topic_id='different'");
            assertThrows(IllegalStateException.class, () -> writer(servers,db).restore(PARTITION,position));
            truncatedPrefixRequiresAnIndependentRange(servers,db,dir);
        } finally {
            broker.destroy();
            admin.execute("DROP SCHEMA " + schema + " CASCADE");
        }
    }

    private static String pin(Path file) throws Exception {
        return java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
                .digest(Files.readAllBytes(file)));
    }

    private static void truncatedPrefixRequiresAnIndependentRange(String servers,JdbcTemplate db,Path dir) throws Exception {
        var tp=new TopicPartition("epoch-check",0);
        var tx=new TransactionTemplate(new DataSourceTransactionManager(db.getDataSource()));
        var file=dir.resolve("head.ndjson");
        var manifest=dir.resolve("proof.json");
        try(var admin=org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers",servers));
            var producer=new KafkaProducer<String,String>(Map.of("bootstrap.servers",servers),
                    new StringSerializer(),new StringSerializer());
            var consumer=reader(servers)) {
            var sql=writer(servers,db);
            assertEquals(0,sql.restore(tp,null));
            String terminal="";
            for(int i=0;i<3;i++) {
                producer.send(new ProducerRecord<>(tp.topic(),0,"key","value"+i)).get();
                var row=record(consumer,tp,i);
                assertEquals(i,row.offset());
                sql.project(row,()->{});
                if (i<2) {
                    var entry=new ProjectionArchive.Entry(i,row.timestamp(),row.key(),row.value());
                    Files.writeString(file,JSON.writeValueAsString(entry)+"\n",
                            java.nio.file.StandardOpenOption.CREATE,java.nio.file.StandardOpenOption.APPEND);
                    terminal=ProjectionProof.digest(terminal,row);
                }
            }
            var cluster=admin.describeCluster().clusterId().get();
            var topic=admin.describeTopics(Set.of(tp.topic())).allTopicNames().get().get(tp.topic()).topicId();
            var head=new ProjectionArchive.Segment(tp.topic(),topic.toString(),0,0,2,file.getFileName().toString(),
                    pin(file),"",terminal,2);
            Files.writeString(manifest,JSON.writeValueAsString(new ProjectionArchive.Manifest(1,"test",cluster,List.of(head))));
            var archive=new ProjectionArchive(manifest.toString(),pin(manifest),"test");
            var wrong=new ProjectionArchive(manifest.toString(),pin(manifest),"other");
            admin.deleteRecords(Map.of(tp,org.apache.kafka.clients.admin.RecordsToDelete.beforeOffset(2)))
                    .all().get(20,TimeUnit.SECONDS);
            assertThrows(IllegalStateException.class,()->writer(servers,db).restore(tp,3L));
            assertThrows(IllegalStateException.class,()->new ProjectionProof(servers,db,tx,BUDGET,wrong).restore(tp,3L));
            assertEquals(3,new ProjectionProof(servers,db,tx,BUDGET,archive).restore(tp,3L));
            Files.writeString(file,Files.readString(file).replace("value0","valueX"));
            assertThrows(IllegalStateException.class,()->new ProjectionProof(servers,db,tx,BUDGET,archive).restore(tp,3L));
            Files.delete(file);
            assertThrows(IllegalStateException.class,()->new ProjectionProof(servers,db,tx,BUDGET,archive).restore(tp,3L));
        }
    }

    private static int asOf(JdbcTemplate db, String scope, String policy, java.time.Instant known) {
        return db.queryForObject("SELECT count(*) FROM shadow_chain_as_of(?,?,?,?,?,?)",Integer.class,
                scope,policy,T.getEpochSecond(),T.getNano(),known.getEpochSecond(),known.getNano());
    }

    private static ProjectionProof writer(String brokers, JdbcTemplate db) {
        var tx = new TransactionTemplate(new DataSourceTransactionManager(db.getDataSource()));
        return new ProjectionProof(brokers,db,tx,BUDGET);
    }

    private static KafkaConsumer<String,String> reader(String brokers) {
        return new KafkaConsumer<>(Map.of("bootstrap.servers",brokers,"enable.auto.commit",false,
                "auto.offset.reset","none","isolation.level","read_committed"),new StringDeserializer(),new StringDeserializer());
    }

    private static ConsumerRecord<String,String> record(KafkaConsumer<String,String> reader,long from) {
        return record(reader,PARTITION,from);
    }

    private static ConsumerRecord<String,String> record(KafkaConsumer<String,String> reader,TopicPartition partition,long from) {
        reader.assign(List.of(partition));
        reader.seek(partition,from);
        long deadline = System.nanoTime() + BUDGET.toNanos();
        do {
            var records = reader.poll(Duration.ofMillis(200));
            if (!records.isEmpty()) return records.iterator().next();
        } while (System.nanoTime() < deadline);
        throw new IllegalStateException("No committed record");
    }

    private static void write(ProjectionProof writer, JdbcTemplate db, ConsumerRecord<String,String> record, int kill) {
        writer.project(record, () -> {
            ShadowChainProjection.materialize(db, JSON, TOPIC, record.key(), record.value());
            if (kill == 71) Runtime.getRuntime().halt(kill);
        });
        if (kill == 72) Runtime.getRuntime().halt(kill);
    }

    private static void crash(Path dir,String brokers,String url,int exit) throws Exception {
        var cp = dir.resolve("java-" + exit);
        var out = dir.resolve("proof-" + exit + ".log");
        Files.writeString(cp, "-cp \"" + System.getProperty("surefire.test.class.path",System.getProperty("java.class.path"))
                .replace('\\','/') + "\"");
        var cmd = new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Xmx150m","-XX:ActiveProcessorCount=2","@"+cp,ProjectionProofTest.class.getName(),brokers,url,""+exit)
                .redirectErrorStream(true).redirectOutput(out.toFile());
        var child = cmd.start();
        try {
            assertTrue(child.waitFor(80,TimeUnit.SECONDS));
            assertEquals(exit,child.exitValue(),() -> "child failure in " + out);
        } finally {
            if (child.isAlive()) child.destroyForcibly();
        }
    }

    public static void main(String[] args) {
        if (!Set.of("71","72").contains(args[2]) || !args[1].matches(
                "jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/qfae_chain_test\\?currentSchema=qfae_proof_[a-f0-9]+"))
            throw new IllegalArgumentException("Requires a disposable proof schema");
        var db = new JdbcTemplate(new DriverManagerDataSource(args[1],"postgres",""));
        var proof = writer(args[0],db);
        try (var consumer = reader(args[0])) {
            long position = proof.restore(PARTITION,null);
            write(proof,db,record(consumer,position),Integer.parseInt(args[2]));
        }
    }
}
