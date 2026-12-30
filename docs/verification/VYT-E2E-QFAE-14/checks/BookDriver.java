package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.HistoryTest.id;
import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.Product;
import static com.qfae.ingestion.shadow.HistoryRehearsal.*;
import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

public class BookDriver {
    static byte[] command(Map<String,String> pins,String label,int key,Mode mode,String journal,int delay,String prior) {
        var packet=label.startsWith("oi")||label.startsWith("price")||label.endsWith("ONLY")?"L5":label;
        var original=parse(Bridge.submit(new String[]{pins.get("manifest"),pins.get(journal),pins.get(packet),""},
                0,null,mode),MbdcImport.Submission.class);
        var calc=original.calculation();
        if(label.equals("L20")) ((com.fasterxml.jackson.databind.node.ObjectNode)calc.get("policy")).put("model","BLACK_76");
        var knowledge=Instant.parse(calc.get("knowledge").asText()).plusSeconds(delay);
        calc.put("series",id(key).toString()).put("cause",id(key*10+delay).toString()).put("predecessor",prior)
                .put("knowledge",knowledge.toString()).put("received",knowledge.toString()).put("approved",knowledge.minusSeconds(1).toString());
        var rules=new ArrayList<Rule>();
        var lanes=new ArrayList<MbdcFields.Lane>();
        for(int n:List.of(0,8,11)) for(var group:List.of(Group.PRICE,Group.OI,Group.VOLUME,Group.BOOK)) {
            if(n!=11 && group!=Group.PRICE || group==Group.BOOK && mode==Mode.KITE_ONLY) continue;
            var choices=new ArrayList<Choice>();
            int depth=packet.equals("L20")?20:packet.equals("L200")?200:5;
            if(mode!=Mode.KITE_ONLY) choices.add(new Choice(Provider.DHAN,"standard",Duration.ofSeconds(3),group==Group.BOOK?depth:0));
            if(mode!=Mode.DHAN_ONLY && group!=Group.BOOK) choices.add(new Choice(Provider.KITE,"standard",Duration.ofSeconds(3),0));
            rules.add(new Rule(n==0?Product.SPOT:n==8?Product.FUTURE:Product.OPTION,id(n),group,choices));
            lanes.add(new MbdcFields.Lane(id(n),group,group==Group.PRICE?"INR":"CONTRACTS","INTERVAL"));
        }
        var policy=new ProviderPolicy("offline",mode,"references",LocalDate.parse("2026-12-01"),64,rules);
        return bytes(new MbdcImport.Submission(original.manifest(),original.journal(),new MbdcFields.Request(pins.get(packet),policy,lanes),calc));
    }

    public static void main(String[] argv) throws Exception {
        Path root=Files.createDirectory(Path.of(argv[0]));
        String url=argv[2];
        assertEquals("jdbc:postgresql://127.0.0.1:57282/qfae_chain_test",url);
        var trust=Bridge.trust(Path.of(argv[3]));
        var pins=new HashMap<String,String>();
        for(String line:Files.readAllLines(Path.of(argv[4]))) {
            var parts=line.split(" ");
            if(parts.length==2) pins.put(parts[0],parts[1]);
        }
        pins.put("manifest",argv[5]);
        var jobs=new LinkedHashMap<String,byte[]>();
        for(var mode:List.of(Mode.KITE_ONLY,Mode.DHAN_ONLY,Mode.HYBRID)) {
            for(String label:List.of("L5","L20","L200","WITHDRAWAL","SINGLE","ABSENT_BY_MODE","PROVIDER_UNAVAILABLE","INVALID",
                    "ONE_SIDE","CORRECTION","RESTORE","DELAYED","UNRELATED","ISOLATED","STALE","DISJOINT")) {
                if(mode!=Mode.HYBRID && !label.equals("L5")) continue;
                var data=command(pins,label,990+jobs.size(),mode,"HEAD",0,null);
                jobs.put(mode+"-"+label,data);
            }
        }
        String prev=null;
        int delay=0;
        for(String key:List.of("HEAD","PRICE_REVOKE","PRICE_RESTORE","OI_REVOKE","OI_RESTORE")) {
            var data=command(pins,"DELAYED",810,Mode.HYBRID,key,delay==0?0:delay+1,prev);
            jobs.put("authority-"+key,data);
            prev=digest(data);
            delay++;
        }
        var broker=new EmbeddedKafkaKraftBroker(1,1,INPUT,OUTPUT).brokerProperties(Map.of(
                "transaction.state.log.replication.factor","1","transaction.state.log.min.isr","1",
                "offsets.topic.replication.factor","1","message.max.bytes","8001024","group.initial.rebalance.delay.ms","0"));
        var db=new SingleConnectionDataSource(url,"postgres","",true);
        try {
            var sql=new JdbcTemplate(db);
            String schema="books_"+UUID.randomUUID().toString().replace("-","");
            sql.execute("create schema "+schema);
            sql.execute("set search_path to "+schema);
            try(var in=HistoryWorker.class.getResourceAsStream("/db/migration/V28__private_history.sql")) {
                sql.execute(new String(Objects.requireNonNull(in).readAllBytes(),java.nio.charset.StandardCharsets.UTF_8));
            }
            ShadowFoundationTest.startIsolatedBroker(broker);
            var servers=broker.getBrokersAsString();
            var config=root.resolve("settings.json");
            Files.write(config,bytes(new HistoryApplication.Settings(servers,PREFIX,root,LIMITS,90000,jobs.size(),trust)));
            try(var producer=new KafkaProducer<>(Map.of("bootstrap.servers",servers,"acks","all"),new StringSerializer(),new StringSerializer())) {
                for(var cmd:jobs.values()) {
                    String hash=digest(cmd);
                    Files.write(root.resolve(hash+".json"),cmd);
                    producer.send(new ProducerRecord<>(INPUT,JSON.readTree(cmd).at("/calculation/series").textValue(),hash)).get();
                }
            }
            var pb=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Xmx460m","-XX:ActiveProcessorCount=2","-jar",argv[1],"--private-history="+config);
            pb.environment().put("QFAE_HISTORY_JDBC_URL",url+"?currentSchema="+schema);
            pb.environment().put("QFAE_HISTORY_USER","postgres");
            pb.environment().put("QFAE_HISTORY_PASSWORD","");
            var child=pb.redirectErrorStream(true).redirectOutput(root.resolve("worker.log").toFile()).start();
            assertTrue(child.waitFor(110,java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(0,child.exitValue());
            var seen=new HashSet<String>();
            var topic=new TopicPartition(OUTPUT,0);
            try(var reader=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"enable.auto.commit",false,
                    "isolation.level","read_committed"),new StringDeserializer(),new ByteArrayDeserializer())) {
                reader.assign(List.of(topic)); reader.seekToBeginning(List.of(topic));
                long last=reader.endOffsets(List.of(topic)).get(topic);
                while(reader.position(topic)<last) for(var r:reader.poll(Duration.ofSeconds(2))) {
                    assertArrayEquals(sql.queryForObject("select payload from history_projection where digest=?",byte[].class,r.key()),r.value());
                    assertTrue(seen.add(r.key()));
                }
            }
            for(var entry:jobs.entrySet()) {
                String hash=digest(entry.getValue());
                var status=sql.queryForObject("select disposition from history_attempt where digest=?",String.class,hash);
                System.out.println("BOOK "+entry.getKey()+" "+status);
                if(seen.contains(hash)) Files.write(root.resolve(entry.getKey()+".json"),
                        sql.queryForObject("select payload from history_projection where digest=?",byte[].class,hash));
            }
            assertEquals(jobs.size(),seen.size());
            var settings=parse(Files.readAllBytes(config),HistoryApplication.Settings.class);
            for(String label:List.of("HYBRID-L5","HYBRID-L20","authority-HEAD","authority-PRICE_REVOKE","authority-OI_RESTORE")) {
                var command=JSON.readTree(jobs.get(label)).required("calculation");
                var query=new AnalyticalRead.Query(settings,UUID.fromString(command.required("series").asText()),
                        Instant.parse(command.required("knowledge").asText()),root.resolve("read-"+label+".json"));
                var witness=AnalyticalRead.read(sql,query);
                assertEquals(digest(jobs.get(label)),JSON.readTree(witness).required("digest").asText());
                if(!label.equals("HYBRID-L5")) Files.write(query.output(),witness);
                else {
                    var file=root.resolve("query.json");
                    Files.write(file,bytes(query));
                    var args=new ArrayList<>(pb.command());
                    args.set(args.size()-1,"--private-analytical-read="+file);
                    var report=pb.command(args).redirectOutput(root.resolve("boundary.log").toFile()).start();
                    assertTrue(report.waitFor(60,java.util.concurrent.TimeUnit.SECONDS));
                    assertEquals(0,report.exitValue());
                    assertArrayEquals(witness,Files.readAllBytes(query.output()));
                }
                System.out.println("READBACK "+label+" bytes="+witness.length);
            }
            var first=JSON.readTree(jobs.get("HYBRID-L5")).required("calculation");
            var future=new AnalyticalRead.Query(settings,UUID.fromString(first.required("series").asText()),
                    Instant.parse(first.required("knowledge").asText()).plusSeconds(3),root.resolve("stale.json"));
            assertThrows(IllegalArgumentException.class,()->AnalyticalRead.read(sql,future));
            sql.execute("drop schema "+schema+" cascade");
        } finally { db.destroy();broker.destroy(); }
    }
}
