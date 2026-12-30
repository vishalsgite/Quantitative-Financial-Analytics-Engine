package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static com.qfae.ingestion.shadow.RevisionQueueTest.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.JSON;
import static org.junit.jupiter.api.Assertions.*;

/** Two isolated identities and PostgreSQL sessions. No source mutations. */
public class ReviewUpgrade {
    static void migrate(JdbcTemplate db,int n) throws Exception {
        String name=Files.readAllLines(Path.of("migrations")).stream().filter(x->x.startsWith("V"+n+"__")).findFirst().orElseThrow();
        try(var in=ReviewUpgrade.class.getResourceAsStream("/db/migration/"+name)) {
            var ddl=new String(Objects.requireNonNull(in).readAllBytes(),StandardCharsets.UTF_8);
            transactions(db).executeWithoutResult(s->db.execute(ddl));
        }
    }
    static int count(JdbcTemplate db,String name) {
        return db.queryForObject("select count(*) from "+name,Integer.class);
    }
    static void pending(JdbcTemplate db) {
        assertEquals(2,count(db,"shadow_pending_revision"));
        assertEquals(0,count(db,"shadow_research_review"));
        assertEquals(1,count(db,"shadow_input_evidence"));
        assertEquals(2,count(db,"shadow_input_position"));
        assertEquals(3,count(db,"shadow_private_revision"));
    }
    static void restart(String phase,String args,String url,int expected) throws Exception {
        long started=System.nanoTime();
        var path=Path.of("review-"+phase+".log");
        var launch=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Xmx210m","-XX:ActiveProcessorCount=2","@"+args,ReviewUpgrade.class.getName(),"worker",phase,url);
        var child=launch.redirectErrorStream(true).redirectOutput(path.toFile()).start();
        if(!child.waitFor(50,TimeUnit.SECONDS)){child.destroyForcibly();fail("timeout");}
        assertEquals(expected,child.exitValue(),path.toString());
        System.out.println("RESTART phase="+phase+" code="+expected+" elapsedMs="+(System.nanoTime()-started)/1000000);
    }
    static Map<String,List<String>> fingerprint(JdbcTemplate db) {
        var witness=new TreeMap<String,List<String>>();
        for(String t:List.of("shadow_pending_revision","shadow_input_evidence","shadow_input_position","shadow_research_plan",
                "shadow_private_revision","shadow_private_delivery","shadow_research_review")) {
            witness.put(t,db.queryForList("select encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') from "+t+" r order by 1",String.class));
        }
        return witness;
    }
    static void interrupted(String phase,String url) throws Exception {
        assertTrue(url.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test[?]currentSchema=review_[0-9a-f]{32}"));
        var db=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        pending(db);
        if(phase.equals("migrate")) {
            migrate(db,31);
            transactions(db).executeWithoutResult(s->{
                assertTrue(queue(db).calculate());
                assertEquals(1,count(db,"shadow_pending_revision"));
                Runtime.getRuntime().halt(86);
            });
        } else if(phase.equals("cold")) materialize(db,2);
        else assertNotNull(db.queryForObject("select to_regclass('history_visible_cut')::text",String.class));
        assertEquals(0,count(db,"shadow_research_review"));
    }
    static void drain(JdbcTemplate db,String servers) {
        try(var producer=producer(servers)) {
            while(queue(db).deliver((topic,key,value)->send(producer,key,value))) {}
        }
    }
    static void verify(JdbcTemplate db,String servers,Set<String> impacted,String unrelated) throws Exception {
        var tp=new TopicPartition(TOPIC,0);
        try(var reader=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"enable.auto.commit",false,"isolation.level","read_committed"),
                new StringDeserializer(),new StringDeserializer())) {
            reader.assign(List.of(tp));
            reader.seek(tp,0);
            long end=reader.endOffsets(Set.of(tp)).get(tp);
            var effects=new LinkedHashMap<String,List<String>>();
            var ids=new HashSet<String>();
            long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(25);
            int live=0;
            while(reader.position(tp)<end && System.nanoTime()<until) {
                for(var record:reader.poll(Duration.ofMillis(300))) {
                    var doc=JSON.readTree(record.value());
                    var id=doc.required("revisionId").asText();
                    assertTrue(ids.add(id));
                    assertEquals(record.key(),doc.required("target").asText());
                    assertEquals(record.value(),db.queryForObject("select wire from shadow_private_delivery where revision_id=?::uuid and record_offset=?",
                        String.class,id,record.offset()));
                    if(doc.required("liveEligible").asBoolean())live++;
                    effects.computeIfAbsent(record.key(),r->new ArrayList<>()).add(doc.required("status").asText());
                    System.out.println("WIRE offset="+record.offset()+" id="+id+" target="+record.key()+" status="+doc.get("status")
                        +" known="+doc.get("knowledgeCut")+" available="+doc.get("durableAvailability"));
                }
            }
            assertEquals(9,ids.size());
            assertEquals(0,live);
            assertEquals(9,end);
            assertEquals(List.of("RECALCULATED"),effects.get(unrelated));
            for(String key:impacted)assertEquals(List.of("RECALCULATED","WITHHELD","RECALCULATED","WITHDRAWN"),effects.get(key));
        }
    }
    static void run(JdbcTemplate db,String server,String url,String args,String role) throws Exception {
        for(int v:List.of(7,8,9,10,12,13,14,16,17,18,21,22,23,24,25,26,27,28,29,30)) migrate(db,v);
        db.execute("grant usage on schema "+url.split("=")[1]+" to "+role);
        db.execute("grant select on all tables in schema "+url.split("=")[1]+" to "+role);
        db.execute("grant insert on shadow_research_review to "+role);
        db.execute("insert into shadow_review_authority values('postgres','research','PLAN'),('"+role+"','research','REVIEW')");
        var fixture=sample("history");
        var msg=JSON.readTree(fixture.getFirst());
        String root=msg.get("root").asText(),event=msg.get("id").asText();
        UUID a=schedule(db,root,1),b=schedule(db,root,-1),c=schedule(db,root,0);
        materialize(db,3);
        drain(db,server);
        var old=Instant.now();
        var before=read(db,b,old);
        assertEquals(rv(102),before.at("/run/result/intradayRealizedVariance").asDouble(),1e-14);
        var ledger=new SourceLedger(db,JSON,POLICY);
        for(int i=0;i<2;i++) {
            var r=new ConsumerRecord<>("source",0,i,"review/"+root,fixture.getFirst());
            transactions(db).executeWithoutResult(s->ledger.accept(0,r));
        }
        pending(db);
        assertNull(read(db,b,Instant.now()));
        var intact=fingerprint(db);
        restart("migrate",args,url,86);
        restart("retained",args,url,0);
        pending(db);
        assertEquals(intact,fingerprint(db));
        var age=db.queryForObject("select round(extract(epoch from clock_timestamp())*1000-min(known_ns)/1000000) from shadow_pending_revision",Long.class);
        System.out.println("PENDING originals=3 notices=1 sourceOffsets=0,1 impacted=2 independentReviews=0 unchangedRows=true oldestMs="+age);
        restart("cold",args,url,0);
        assertEquals(0,count(db,"shadow_research_review"));
        assertNull(read(db,b,Instant.now()));
        assertNull(read(db,c,Instant.now()));
        assertNotNull(read(db,a,Instant.now()));
        assertEquals("WITHHELD",state(db,b));
        assertEquals("WITHHELD",state(db,c));
        assertThrows(org.springframework.dao.DataAccessException.class,()->approve(db,"postgres",b,event));
        approve(db,role,b,event);
        materialize(db,1);
        drain(db,server);
        var accepted=Instant.now();
        var revised=read(db,b,accepted);
        assertEquals(rv(105),revised.at("/run/result/intradayRealizedVariance").asDouble(),1e-14);
        assertEquals(5015,revised.at("/run/versions/2/bar/volume").asInt());
        assertEquals(7,revised.at("/run/versions/2/oi").asInt());
        approve(db,role,c,event);
        assertTrue(queue(db).calculate());
        assertEquals(7,count(db,"shadow_private_revision"));
        assertEquals(6,count(db,"shadow_private_delivery"));
        var withdrawn=new ConsumerRecord<>("source",0,2L,"review/"+root,fixture.get(1));
        transactions(db).executeWithoutResult(s->ledger.accept(0,withdrawn));
        var boundary=Instant.now();
        assertEquals(2,count(db,"shadow_pending_revision"));
        assertNull(read(db,b,boundary));assertNull(read(db,c,boundary));
        assertNotNull(read(db,a,boundary));
        assertTrue(queue(db).seal(TOPIC));
        drain(db,server);
        assertNull(read(db,b,Instant.now()));assertNull(read(db,c,Instant.now()));
        assertNotNull(read(db,a,Instant.now()));
        materialize(db,2);
        drain(db,server);
        assertNull(read(db,b,Instant.now()));assertNull(read(db,c,Instant.now()));
        assertNotNull(read(db,a,Instant.now()));
        assertEquals(before,read(db,b,old));
        assertEquals(revised,read(db,b,accepted));
        assertEquals(0,count(db,"shadow_pending_revision"));
        verify(db,server,Set.of(b.toString(),c.toString()),a.toString());
        System.out.println("FINAL boundary="+boundary+" A="+a+" B="+b+" C="+c+" sources=3 notices=2 reviews=2 wires=9 pending=0 live=0 B2.close=105 B2.volume=5015 B2.oi=7");
    }
    public static void main(String[] args)throws Exception {
        if(args[0].equals("worker")) {interrupted(args[1],args[2]);return;}
        assertTrue(args[0].matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test"));
        String schema="review_"+UUID.randomUUID().toString().replace("-","");
        String role=schema+"_reader";
        var url=args[0]+"?currentSchema="+schema;
        var db=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        var broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC).brokerProperties(Map.of(
                "offsets.topic.replication.factor","1","group.initial.rebalance.delay.ms","0"));
        db.execute("create role "+role+" nologin");
        try {
            db.execute("create schema "+schema);
            ShadowFoundationTest.startIsolatedBroker(broker);
            run(db,broker.getBrokersAsString(),url,args[1],role);
        } finally {
            db.execute("drop schema if exists "+schema+" cascade");
            db.execute("drop role "+role);
            broker.destroy();
        }
    }
}
