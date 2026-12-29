package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.support.TransactionTemplate;

/** Opt-in packaged batch entry point. No live Spring schedulers, source ledger writes or broker clients. */
public final class HistoryApplication {
    private HistoryApplication() {}
    private static final org.slf4j.Logger LOG=org.slf4j.LoggerFactory.getLogger(HistoryApplication.class);

    record Settings(String servers,String prefix,Path approved,HistoryWorker.Limits limits,int timeoutMs,int maxCommands) {
        Settings {
            if(!prefix.matches("qfae[.]private[.]history[.][a-z0-9-]+") || servers.isBlank()
                    || timeoutMs<=0 || maxCommands<=0 || !Files.isDirectory(approved)) throw new IllegalArgumentException();
        }
        String input() { return prefix+".request"; }
        String output() { return prefix+".result"; }
    }
    public static void run(String file) throws Exception {
        var settings=HistoryWorker.JSON.readValue(Path.of(file).toFile(),Settings.class);
        var db=new SingleConnectionDataSource(Objects.requireNonNull(System.getenv("QFAE_HISTORY_JDBC_URL")),
                System.getenv("QFAE_HISTORY_USER"),System.getenv("QFAE_HISTORY_PASSWORD"),true);
        try { execute(settings,db); } finally { db.destroy(); }
    }

    private static <V> KafkaConsumer<String,V> reader(Settings s,String topic,Deserializer<V> decoder) {
        var c=new KafkaConsumer<>(Map.of("bootstrap.servers",s.servers,"group.id",topic+".v1",
                "enable.auto.commit",false,"auto.offset.reset","earliest","isolation.level","read_committed",
                "max.poll.interval.ms",s.timeoutMs,"max.poll.records",1),
                new StringDeserializer(),decoder);
        c.subscribe(List.of(topic));
        return c;
    }

    static void execute(Settings s,javax.sql.DataSource db) throws Exception {
        var jdbc=new JdbcTemplate(db);
        var worker=new HistoryWorker(jdbc,new TransactionTemplate(new DataSourceTransactionManager(db)),s.approved,s.limits);
        try(var requests=reader(s,s.input(),new StringDeserializer());
            var projection=reader(s,s.output(),new ByteArrayDeserializer());
            var sender=new KafkaProducer<>(Map.of("bootstrap.servers",s.servers,"transactional.id",s.prefix+".writer",
                    "max.request.size",s.limits.maxBytes(),"acks","all"),new StringSerializer(),new ByteArraySerializer())) {
            sender.initTransactions();
            var wait=Duration.ofMillis(Math.min(500,s.timeoutMs));
            long deadline=System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(s.timeoutMs);
            int complete=0;
            var pending=new HashSet<String>();
            while((complete<s.maxCommands || !pending.isEmpty()) && System.nanoTime()<deadline) {
                if(complete<s.maxCommands) for(var rec:requests.poll(wait)) {
                    long started=System.nanoTime();
                    byte[] result;
                    try { result=worker.process(rec,s.limits.maxRows()); }
                    catch(IllegalArgumentException invalid) {
                        if(!"HISTORY_QUARANTINED".equals(invalid.getMessage())) throw invalid;
                        requests.commitSync();
                        complete++;
                        continue;
                    }
                    if(jdbc.queryForObject("select sent_at is not null from history_result where digest=?",
                            Boolean.class,rec.value())) {
                        requests.commitSync();
                        complete++;
                        continue;
                    }
                    var tp=new TopicPartition(rec.topic(),rec.partition());
                    long persisted=System.nanoTime();
                    sender.beginTransaction();
                    sender.send(new ProducerRecord<>(s.output(),rec.value(),result)).get();
                    sender.sendOffsetsToTransaction(Map.of(tp,new OffsetAndMetadata(rec.offset()+1)),requests.groupMetadata());
                    sender.commitTransaction();
                    LOG.info("history computedAndStoredUs={} kafkaCommitUs={} bytes={}",
                            (persisted-started)/1000,(System.nanoTime()-persisted)/1000,result.length);
                    pending.add(rec.value());
                    complete++;
                }
                // A cold start also drains committed output left behind by a previous writer.
                for(var rec:projection.poll(wait)) {
                    long started=System.nanoTime();
                    worker.project(rec);
                    jdbc.update("update history_result set sent_at=coalesce(sent_at,clock_timestamp()) where digest=?",rec.key());
                    LOG.info("history sqlProjectionUs={}",(System.nanoTime()-started)/1000);
                    projection.commitSync();
                    pending.remove(rec.key());
                }
            }
            if(!pending.isEmpty()) throw new IllegalStateException("Projection recovery required");
        }
    }
}
