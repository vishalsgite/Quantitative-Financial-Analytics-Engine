package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.QuotedChainTest.T;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static com.qfae.ingestion.shadow.SyntheticQualificationTest.*;
import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.transaction.support.TransactionTemplate;

/** Positive issuer exists in test classes only. Broker proof for the real private topology is exercised separately. */
@EnabledIfSystemProperty(named="qfae.chain.projection-test",matches="true")
@EnabledIfSystemProperty(named="qfae.shadow.kafka-test",matches="true")
class SyntheticProviderProjectionTest {
    private static final String INPUT = NS + ".isolated-input";
    private static byte[] bytes(Object obj) {
        try { return JSON.writeValueAsBytes(obj); }
        catch (Exception e) { throw new IllegalStateException(e); }
    }

    private static List<ConsumerRecord<String,byte[]>> read(String servers,String... topics) {
        try (var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers",servers,
                "enable.auto.commit",false,"isolation.level","read_committed"),
                new StringDeserializer(),new ByteArrayDeserializer())) {
            var partitions = Arrays.stream(topics).map(t -> new TopicPartition(t,0)).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var ends = consumer.endOffsets(partitions);
            long end = System.nanoTime()+Duration.ofSeconds(20).toNanos();
            var rows = new ArrayList<ConsumerRecord<String,byte[]>>();
            while (partitions.stream().anyMatch(t -> consumer.position(t)<ends.get(t))) {
                assertTrue(System.nanoTime() < end);
                consumer.poll(Duration.ofMillis(150)).forEach(rows::add);
            }
            return rows;
        }
    }

    private static List<ChainCutCoordinator.Publication> evaluate(byte[] input) throws Exception {
        var fixture = JSON.readValue(input,Certified.class);
        var p = fixture.pending();
        assertTrue(fixture.frames().stream().allMatch(f -> f.unavailable() == null && f.decisions().values().stream()
                .allMatch(d -> d.qualified() && d.selected().fact().source().origin()==ProviderFields.Origin.SYNTHETIC_QUALIFICATION)));
        var result = QuotedChainTest.WORKER.calculate(p,T,null,CHAIN).event();
        assertTrue(result.eligibleForPointInTime(),result.reasons().toString());
        return ChainCutCoordinator.prepare(p.cut().scope(),result,p.cut(),CONTRACT,null,Map.of(),
                SyntheticProviderProjectionTest::bytes);
    }

    @Test void isolatedDhanQualificationSurvivesCommittedReaderJdbcAndColdRedelivery() throws Exception {
        var url = System.getProperty("qfae.chain.jdbc-url","");
        assertTrue(url.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test"));
        var broker = new EmbeddedKafkaKraftBroker(1,1,INPUT,CHAIN,CONTRACT)
                .brokerProperties(Map.of("transaction.state.log.replication.factor","1",
                        "transaction.state.log.min.isr","1","offsets.topic.replication.factor","1"));
        var db = new SingleConnectionDataSource(url,"postgres","",true);
        try {
            var jdbc = new JdbcTemplate(db);
            var tx = new TransactionTemplate(new DataSourceTransactionManager(db));
            var schema = "provider_" + UUID.randomUUID().toString().replace("-","");
            jdbc.execute("CREATE SCHEMA "+schema);
            jdbc.execute("SET search_path TO "+schema);
            var root = Path.of("src/main/resources/db/migration");
            for (int i=7;i<=15;i++) try (var files = Files.newDirectoryStream(root,"V"+i+"__*.sql")) {
                jdbc.execute(Files.readString(files.iterator().next()));
            }
            startIsolatedBroker(broker);
            var servers = broker.getBrokersAsString();
            try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers",servers,"transactional.id",schema,
                    "acks","all"),new StringSerializer(),new ByteArraySerializer())) {
                producer.initTransactions();
                var fixture = qualify(PricingInputs.Selection.CARRY_FORWARD,false);
                producer.beginTransaction();
                producer.send(new ProducerRecord<>(INPUT,LABEL,bytes(fixture))).get();
                producer.commitTransaction();
                var inputs = read(servers,INPUT);
                assertEquals(1,inputs.size());
                var pubs = evaluate(inputs.getFirst().value());
                assertEquals(7,pubs.size());
                producer.beginTransaction();
                for (var pub : pubs) producer.send(new ProducerRecord<>(
                        pub.contractEvent()==null ? CHAIN : CONTRACT,pub.key(),pub.value())).get();
                producer.commitTransaction();
            }
            for (int iteration=0;iteration<2;iteration++) {
                var computed = evaluate(read(servers,INPUT).getFirst().value());
                var output = read(servers,CHAIN,CONTRACT);
                assertEquals(7,output.size());
                for (var row : output) {
                    var value = new String(row.value(),java.nio.charset.StandardCharsets.UTF_8);
                    boolean chain = CHAIN.equals(row.topic());
                    var expected = computed.stream().filter(o -> o.key().equals(row.key())).toList();
                    assertEquals(1,expected.size());
                    assertArrayEquals(expected.getFirst().value(),row.value());
                    tx.executeWithoutResult(status -> {
                        if (chain) ShadowChainProjection.materialize(jdbc,JSON,CHAIN,row.key(),value);
                        else ShadowChainProjection.materializeContract(jdbc,JSON,CONTRACT,row.partition(),
                                row.offset(),row.key(),value);
                    });
                    String table = chain ? "shadow_chain_observation" : "shadow_contract_observation";
                    assertEquals(1,jdbc.queryForObject("SELECT count(*) FROM "+table+" WHERE payload=?::jsonb",
                            Integer.class,value));
                    assertTrue(value.contains(LABEL));
                }
                assertEquals(6,jdbc.queryForObject("SELECT count(*) FROM shadow_contract_observation",Integer.class));
                assertEquals(1,jdbc.queryForObject("SELECT count(*) FROM shadow_chain_observation",Integer.class));
            }
        } finally {
            broker.destroy();
            db.destroy();
        }
    }
}
