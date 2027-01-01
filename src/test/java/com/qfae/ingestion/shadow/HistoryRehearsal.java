package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static org.junit.jupiter.api.Assertions.*;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.transaction.support.TransactionTemplate;

/** Runs against the packaged application. Requires a disposable loopback database. */
public class HistoryRehearsal {
    static final String PREFIX="qfae.private.history.synthetic";
    static final String INPUT=PREFIX+".request", OUTPUT=PREFIX+".result";
    static final Limits LIMITS=new Limits(id(0),HistoryBatch.View.SYNTHETIC_REPLAY,8_000_000,10000,4,10);

    public static void main(String[] argv) throws Exception {
        Path root=Files.createDirectory(Path.of(argv[0]));
        var jar=Path.of(argv[1]).toAbsolutePath();
        String url=argv[2];
        assertTrue(url.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test"));
        boolean adaptive=argv.length==4 && "adaptive".equals(argv[3]);
        boolean research=argv.length==4 && "research".equals(argv[3]);
        boolean portfolio=argv.length==4 && "portfolio".equals(argv[3]);
        boolean analytics=argv.length==4 && "analytics".equals(argv[3]);
        boolean exchange=argv.length==4 && "exchange".equals(argv[3]);
        boolean risk=argv.length==4 && "exposure".equals(argv[3]);
        boolean advanced=argv.length==4 && "advanced".equals(argv[3]);
        boolean micro=argv.length==4 && "micro".equals(argv[3]);
        boolean enabled=micro || argv.length==4 && "positioning".equals(argv[3]);
        var job=enabled ? PositioningTest.matched() : example(4,3,2,0,null,0);
        if(adaptive) job=AdaptiveStudyTest.task(0,null);
        if(research) job=ResearchTest.job(0,null);
        if(portfolio) job=PortfolioTest.job(0,null);
        if(analytics) job=StudyTest.job(0,null);
        if(exchange) job=ExchangeTest.job(0,null);
        if(risk) job=ExposureTest.job(0,null);
        if(advanced) job=AdvancedTest.combined(0,null);
        if(micro) job=MicroTest.attach(job,false);
        var initial=save(job,root);
        var second=example(4,3,2,1,initial,0);
        var next=enabled ? PositioningTest.enable(second,"ONE_DAY") : second;
        if(adaptive) next=AdaptiveStudyTest.task(1,initial);
        if(research) next=ResearchTest.job(1,initial);
        if(portfolio) next=PortfolioTest.job(1,initial);
        if(analytics) next=StudyTest.job(1,initial);
        if(exchange) next=ExchangeTest.job(1,initial);
        if(risk) next=ExposureTest.job(1,initial);
        if(advanced) next=AdvancedTest.combined(1,initial);
        if(micro) next=MicroTest.attach(next,true);
        var corrected=save(next,root);
        var captures=new ArrayList<>(List.of(job,next));
        var unique=new ArrayList<>(List.of(initial,corrected));
        if(research) {
            var update=ResearchTest.job(2,corrected);
            captures.add(update);
            unique.add(save(update,root));
        }
        if(portfolio) for(int revision=2;revision<=4;revision++) {
            var current=PortfolioTest.job(revision,unique.getLast());
            captures.add(current);
            unique.add(save(current,root));
        }
        var revoked=change(example(adaptive?12:4,3,adaptive?1:2,captures.size(),unique.getLast(),0),x->{
            x.put("withdraw",true);
            x.putArray("slices");
        });
        captures.add(revoked);
        unique.add(save(revoked,root));
        measure(root,job);
        var broker=new EmbeddedKafkaKraftBroker(1,1,INPUT,OUTPUT).brokerProperties(Map.of(
                "transaction.state.log.replication.factor","1","transaction.state.log.min.isr","1",
                "offsets.topic.replication.factor","1","message.max.bytes","8000000","group.initial.rebalance.delay.ms","0"));
        var db=new SingleConnectionDataSource(url,"postgres","",true);
        try {
            var sql=new JdbcTemplate(db);
            String schema="history_"+UUID.randomUUID().toString().replace("-","");
            sql.execute("create schema "+schema);
            sql.execute("set search_path to "+schema);
            try(var in=HistoryWorker.class.getResourceAsStream("/db/migration/V28__private_history.sql")) {
                sql.execute(new String(Objects.requireNonNull(in).readAllBytes(),java.nio.charset.StandardCharsets.UTF_8));
            }
            if(adaptive) try(var in=HistoryWorker.class.getResourceAsStream("/db/migration/V31__history_superseded_captures.sql")) {
                sql.execute(new String(Objects.requireNonNull(in).readAllBytes(),java.nio.charset.StandardCharsets.UTF_8));
            }
            var local=new HistoryWorker(sql,new TransactionTemplate(new DataSourceTransactionManager(db)),root,LIMITS);
            assertNull(local.process(new ConsumerRecord<>("checkpoint",0,0,job.series().toString(),initial),7));
            assertEquals(7,sql.queryForObject("select count(*) from history_checkpoint",Integer.class));
            var seriesId=job.series();
            var bad=save(change(next,x->x.put("predecessor","wrong")),root);
            assertThrows(IllegalArgumentException.class,()->local.process(new ConsumerRecord<>("bad",0,0,seriesId.toString(),bad),7));
            ShadowFoundationTest.startIsolatedBroker(broker);
            var servers=broker.getBrokersAsString();
            var config=root.resolve("settings.json");
            Files.write(config,bytes(new HistoryApplication.Settings(servers,PREFIX,root,LIMITS,30000,1)));
            var attempts=new ArrayList<>(unique);
            attempts.addFirst(initial);
            try(var producer=new KafkaProducer<>(Map.of("bootstrap.servers",servers,"acks","all"),
                    new StringSerializer(),new StringSerializer())) {
                int roll=0;
                for(var hash:attempts) {
                    var pb=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                            "-Xmx400m","-XX:ActiveProcessorCount=2","-jar",jar.toString(),"--private-history="+config);
                    pb.environment().put("QFAE_HISTORY_JDBC_URL",url+"?currentSchema="+schema);
                    pb.environment().put("QFAE_HISTORY_USER","postgres");
                    pb.environment().put("QFAE_HISTORY_PASSWORD","");
                    pb.redirectErrorStream(true).redirectOutput(root.resolve("worker"+roll+".log").toFile());
                    long start=System.nanoTime();
                    producer.send(new ProducerRecord<>(INPUT,job.series().toString(),hash)).get();
                    var child=pb.start();
                    assertTrue(child.waitFor(65,java.util.concurrent.TimeUnit.SECONDS));
                    assertEquals(0,child.exitValue());
                    var elapsed=(System.nanoTime()-start)/1e6;
                    var data=sql.queryForObject("select payload from history_projection where digest=?",byte[].class,hash);
                    System.out.println("HISTORY cold_ms="+elapsed+" bytes="+data.length+" "+sql.queryForMap("""
                        select extract(epoch from (projected_at-persisted_at))*1000 projection_ms,
                        extract(epoch from (persisted_at-created_at))*1000 staged_to_result_ms
                        from history_result join history_projection using(digest) join history_capture using(digest)
                        where digest=?
                        """,hash));
                    Files.write(root.resolve("committed"+roll+".json"),data);
                    if(roll<attempts.size()-1) assertEquals(JSON.readTree(bytes(replay(captures.get(Math.max(0,roll-1))))),
                            JSON.readTree(data).path("reconstruction"));
                    else assertEquals("WITHDRAWN",JSON.readTree(data).path("disposition").asText());
                    roll++;
                }
            }
            var topic=new TopicPartition(OUTPUT,0);
            try(var reader=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"enable.auto.commit",false,
                    "isolation.level","read_committed"),new StringDeserializer(),new ByteArrayDeserializer())) {
                reader.assign(List.of(topic));
                reader.seekToBeginning(List.of(topic));
                long last=reader.endOffsets(List.of(topic)).get(topic);
                var actual=new LinkedHashSet<String>();
                while(reader.position(topic)<last) for(var r:reader.poll(Duration.ofSeconds(2))) {
                    assertArrayEquals(sql.queryForObject("select payload from history_projection where digest=?",byte[].class,
                            r.key()),r.value());
                    actual.add(r.key());
                }
                assertEquals(unique,List.copyOf(actual));
            }
            assertTrue(local.asOf(job.series(),job.knowledge().minusNanos(1)).isEmpty());
            for(var cut:captures) {
                byte[] projected=local.asOf(job.series(),cut.knowledge()).orElseThrow();
                assertEquals(cut.cause().toString(),JSON.readTree(projected).path("cause").asText());
            }
            assertEquals(unique.size(),sql.queryForObject("select count(*) from history_result",Integer.class));
            assertArrayEquals(Files.readAllBytes(root.resolve("committed0.json")),Files.readAllBytes(root.resolve("committed1.json")));
            assertNotEquals(JSON.readTree(Files.readAllBytes(root.resolve("committed0.json"))).path("reconstruction"),
                    JSON.readTree(Files.readAllBytes(root.resolve("committed2.json"))).path("reconstruction"));
            System.out.println("HISTORY schema="+schema+" bytes="+sql.queryForObject("""
                select sum(pg_total_relation_size(relid)) from pg_stat_user_tables where schemaname=?
                """,Long.class,schema));
        } finally {
            db.destroy();
            broker.destroy();
        }
    }

    static String save(HistoryBatch job,Path root) throws Exception {
        byte[] data=bytes(job);
        var hash=digest(data);
        Files.write(root.resolve(hash+".json"),data);
        return hash;
    }

    static void measure(Path root,HistoryBatch job) throws Exception {
        var os=(com.sun.management.OperatingSystemMXBean)ManagementFactory.getOperatingSystemMXBean();
        var bean=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        for(int i=0;i<10;i++) replay(job);
        var gc=ManagementFactory.getGarbageCollectorMXBeans();
        long beforeGc=gc.stream().mapToLong(java.lang.management.GarbageCollectorMXBean::getCollectionCount).sum();
        long[] times=new long[100];
        long heap=0, allocated=bean.getCurrentThreadAllocatedBytes(),cpu=os.getProcessCpuTime(),start=System.nanoTime();
        for(int i=0;i<times.length;i++) {
            long before=System.nanoTime();
            var answer=replay(job);
            times[i]=System.nanoTime()-before;
            assertTrue(answer.withheld().isEmpty());
            heap=Math.max(heap,ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
        }
        long wall=System.nanoTime()-start;
        cpu=os.getProcessCpuTime()-cpu;
        allocated=bean.getCurrentThreadAllocatedBytes()-allocated;
        Arrays.sort(times);
        System.out.println("HISTORY gc="+(gc.stream().mapToLong(java.lang.management.GarbageCollectorMXBean::getCollectionCount).sum()-beforeGc));
        System.out.printf(Locale.ROOT,"HISTORY wall_ms=%.2f cpu_ms=%.2f allocated=%d heap=%d ms=%.4f/%.4f/%.4f/%.4f%n",
                wall/1e6,cpu/1e6,allocated,heap,times[49]/1e6,times[94]/1e6,times[98]/1e6,times[99]/1e6);
        Files.write(root.resolve("times.json"),bytes(times));
        try(var out=Files.newBufferedWriter(root.resolve("oracle.jsonl"))) {
            for(int seed=-1;seed<=64;seed++) {
                var j=example(3+Math.floorMod(seed,18),0,0,0,null,seed);
                var r=replay(j);
                out.write(JSON.writeValueAsString(Map.of("prices",j.slices().stream().map(slice->slice.pages().stream()
                        .flatMap(page->java.util.stream.StreamSupport.stream(page.response().at("/page/items").spliterator(),false))
                        .toList()).toList(),"result",r.windows().getLast())));
                out.newLine();
            }
        }
    }
}
