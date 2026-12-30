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

    record Settings(String servers,String prefix,Path approved,HistoryWorker.Limits limits,int timeoutMs,int maxCommands,
                    MbdcImport.Trust upstream,Integer sessionMs) {
        Settings(String servers,String prefix,Path approved,HistoryWorker.Limits limits,int timeoutMs,int maxCommands,
                 MbdcImport.Trust upstream) {
            this(servers,prefix,approved,limits,timeoutMs,maxCommands,upstream,null);
        }
        Settings(String servers,String prefix,Path approved,HistoryWorker.Limits limits,int timeoutMs,int maxCommands) {
            this(servers,prefix,approved,limits,timeoutMs,maxCommands,null);
        }
        Settings {
            if(sessionMs==null) sessionMs=10000;
            if(sessionMs<=3000) throw new IllegalArgumentException("Session must exceed Kafka heartbeat");
            if(!prefix.matches("qfae[.]private[.]history[.][a-z0-9-]+") || servers.isBlank()
                    || limits.maxBytes()>Integer.MAX_VALUE-1024 || timeoutMs<=0 || maxCommands<=0 || !Files.isDirectory(approved)) throw new IllegalArgumentException();
        }
        String input() { return prefix+".request"; }
        String output() { return prefix+".result"; }
    }
    public static void run(String file) throws Exception { start(file,false); }
    public static void stream(String file) throws Exception { start(file,true); }

    private static void start(String file,boolean continuous) throws Exception {
        var settings=HistoryWorker.JSON.readValue(Path.of(file).toFile(),Settings.class);
        var db=new SingleConnectionDataSource(Objects.requireNonNull(System.getenv("QFAE_HISTORY_JDBC_URL")),
                System.getenv("QFAE_HISTORY_USER"),System.getenv("QFAE_HISTORY_PASSWORD"),true);
        try { execute(settings,db,continuous); } finally { db.destroy(); }
    }

    private static <V> KafkaConsumer<String,V> reader(Settings s,String topic,Deserializer<V> decoder) {
        var c=new KafkaConsumer<>(Map.of("bootstrap.servers",s.servers,"group.id",topic+".v1",
                "enable.auto.commit",false,"auto.offset.reset","earliest","isolation.level","read_committed",
                "max.poll.interval.ms",s.timeoutMs,"max.poll.records",1,"session.timeout.ms",s.sessionMs,
                "max.partition.fetch.bytes",transport(s),"fetch.max.bytes",transport(s)),
                new StringDeserializer(),decoder);
        c.subscribe(List.of(topic));
        return c;
    }

    // The application budget is a value length. Kafka limits include keys and batch framing.
    static int transport(Settings s) { return Math.addExact(s.limits.maxBytes(),1024); }

    static void execute(Settings s,javax.sql.DataSource db) throws Exception {
        execute(s,db,false);
    }

    // The private stream leases an idle interval per completed projection. Each advancing
    // market cut has its own series. Same-series commands remain strictly ordered revisions.
    static void execute(Settings s,javax.sql.DataSource db,boolean continuous) throws Exception {
        if(continuous && s.upstream==null) throw new IllegalArgumentException("MBDC_AUTHORITY_REQUIRED");
        var jdbc=new JdbcTemplate(db);
        var worker=new HistoryWorker(jdbc,new TransactionTemplate(new DataSourceTransactionManager(db)),s.approved,s.limits,s.upstream);
        try(var requests=reader(s,s.input(),new StringDeserializer());
            var projection=reader(s,s.output(),new ByteArrayDeserializer());
            var sender=new KafkaProducer<>(Map.of("bootstrap.servers",s.servers,"transactional.id",s.prefix+".writer",
                    "max.request.size",transport(s),"acks","all"),new StringSerializer(),new ByteArraySerializer())) {
            sender.initTransactions();
            var wait=Duration.ofMillis(Math.min(500,s.timeoutMs));
            long deadline=System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(s.timeoutMs);
            int complete=0;
            // Fence the previous writer before sampling the read-committed end. A restarted
            // process can have no commands left and still owe projection of an entire prefix.
            recover(projection,worker,s,wait,deadline);
            var pending=new HashSet<String>();
            while((complete<s.maxCommands || !pending.isEmpty()) && System.nanoTime()<deadline) {
                if(complete<s.maxCommands && pending.isEmpty()) for(var rec:requests.poll(wait)) {
                    long started=System.nanoTime();
                    if(worker.projected(rec)) {
                        requests.commitSync();
                        complete++;
                        continue;
                    }
                    byte[] result;
                    try { result=worker.process(rec,s.limits.maxRows()); }
                    catch(IllegalArgumentException invalid) {
                        if(!"HISTORY_QUARANTINED".equals(invalid.getMessage())) throw invalid;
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
                    LOG.info("history sqlProjectionUs={}",(System.nanoTime()-started)/1000);
                    projection.commitSync();
                    if(pending.remove(rec.key()) && continuous)
                        deadline=System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(s.timeoutMs);
                }
            }
            if(!pending.isEmpty() || worker.outstanding(s.input()))
                throw new IllegalStateException("HISTORY_RECOVERY_INCOMPLETE pending SQL, retry the same namespace");
        }
    }

    private static void recover(KafkaConsumer<String,byte[]> reader,HistoryWorker worker,Settings s,
                                Duration wait,long deadline) {
        var partitions=reader.partitionsFor(s.output(),Duration.ofMillis(s.timeoutMs)).stream()
                .map(p->new TopicPartition(p.topic(),p.partition())).collect(java.util.stream.Collectors.toSet());
        if(partitions.isEmpty()) throw new IllegalStateException("HISTORY_RECOVERY_INCOMPLETE no output partitions");
        var end=reader.endOffsets(partitions,Duration.ofMillis(s.timeoutMs));
        var begin=reader.beginningOffsets(partitions,Duration.ofMillis(s.timeoutMs));
        var committed=reader.committed(partitions,Duration.ofMillis(s.timeoutMs));
        var remaining=new HashSet<>(partitions);
        for(var tp:partitions) {
            var offset=committed.get(tp);
            long next=offset==null?0:offset.offset();
            if(next<begin.get(tp) || next>end.get(tp))
                throw new IllegalStateException("HISTORY_RECOVERY_INCOMPLETE output retention or offset gap "+tp);
            if(next==end.get(tp)) remaining.remove(tp);
        }
        while(!remaining.isEmpty() && System.nanoTime()<deadline) {
            for(var rec:reader.poll(wait)) worker.project(rec);
            // Commit only positions returned to this consumer, including transaction markers.
            // Losing ownership here leaves an idempotent SQL projection for the successor.
            var reached=new HashSet<TopicPartition>();
            for(var tp:reader.assignment()) {
                if(remaining.contains(tp) && reader.position(tp)>=end.get(tp)) reached.add(tp);
            }
            if(!reader.assignment().isEmpty()) reader.commitSync();
            remaining.removeAll(reached);
        }
        if(!remaining.isEmpty()) {
            throw new IllegalStateException("HISTORY_RECOVERY_INCOMPLETE waiting for assignment or projection "
                    +remaining+" through "+end);
        }
    }
}
