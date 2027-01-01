package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.qfae.volatility.realized.PointInTimeVolatility;
import java.math.BigDecimal;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.transaction.support.TransactionTemplate;

import static com.qfae.ingestion.shadow.HistoricalReplay.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.junit.jupiter.api.Assertions.*;

class RevisionQueueTest {
    static final String POLICY="KITE-FIRST/fixture-1";
    static final String TOPIC="qfae-shadow-fixture.v1-revisions";
    static final Instant BUCKET=Instant.parse("2026-11-11T04:30:00Z");
    static final Instant OPEN=BUCKET.minusSeconds(45*60);
    static final Instant KNOWN=BUCKET.plusSeconds(3600);
    static final UUID ID=UUID.fromString("67711a02-a470-32a7-a6af-0abea6e1f2e7");
    static final String VERSION="NSE-CAS-1/2026-11-11/2026-11-11T03:45:00Z/2026-11-11T10:10:00Z";

    static List<String> sample(String name) throws Exception {
        return Files.readAllLines(Path.of("src/test/resources/revisions/"+name+".ndjson"));
    }

    static RevisionQueue.Plan plan(String root,int first) {
        var b=new CanonicalObservation.Binding(ID,SPOT,"kite",50001L,"NFO","NFO-OPT","NIFTY2027010525000CE",
                CanonicalObservation.Product.OPTION,LocalDate.parse("2027-01-05"),new BigDecimal("25000"),
                CanonicalObservation.Side.CE,new BigDecimal(".05"),1,"dated");
        var start=OPEN.minusSeconds(60);
        var generation=new ReferenceSnapshot.Manifest("dated",List.of(
                new ReferenceSnapshot.Entry(ContractDayTest.contract(SPOT,CanonicalObservation.Product.SPOT,null),
                        start,null,start,null),
                new ReferenceSnapshot.Entry(b,start,null,start,Instant.parse("2027-01-05T10:00:00Z"))),
                List.of(),List.of(new ContractDay(start,start,new ContractDay.Schedule(ID,50001L,b.expiry(),
                "OPTION",VERSION,new ContractDay.Hours(LocalDate.parse("2026-11-11"),true),OPEN,
                Instant.parse("2026-11-11T10:10:00Z"),null,null,"NOT_APPLICABLE",null,null,null,List.of()))));
        var rows=new ArrayList<Row>();
        var slots=new ArrayList<PointInTimeVolatility.Slot>();
        for (int i=first;i<first+3;i++) {
            var t=BUCKET.plusSeconds(60L*i);
            var bar=new OhlcBarObservation(50001L,"ONE_MINUTE",t,t.plusSeconds(60),BigDecimal.valueOf(100),
                    BigDecimal.valueOf(110),BigDecimal.valueOf(90),BigDecimal.valueOf(i==0?102:i<0?100:104),
                    5000,true,false);
            rows.add(new Row(new UUID(11,i),null,Action.ORIGINAL,new UUID(1,2),"set-1",b,t,t.plusSeconds(60),
                    VERSION,"ONE_MINUTE",KNOWN.minusSeconds(10),KNOWN.minusSeconds(5),bar,0L));
            slots.add(new PointInTimeVolatility.Slot(t,t.plusSeconds(60),"day"));
        }
        var request=new PointInTimeVolatility.Request(ID,"kite","dated","set-1","window"+first,"ONE_MINUTE",
                PointInTimeVolatility.Basis.ADJACENT_INTRADAY,BUCKET.plusSeconds(600),KNOWN,250*375,slots);
        return new RevisionQueue.Plan(generation,request,rows,rows.stream().map(HistoricalReplayTest::grant).toList(),
                "NSE_FNO",first>0 ? Map.of() : Map.of(BUCKET,UUID.fromString(root)));
    }

    @Test void exactAuthorityAndContent() throws Exception {
        var doc=(ObjectNode)JSON.readTree(sample("quarantine").getFirst());
        String stream="review/"+doc.get("root").textValue();
        assertNotNull(SourceLedger.notice(doc,stream,POLICY));
        for (var name: List.of("analyticsEligible","currentQuoteEligible","continuity")) {
            for (var value: List.of("null","true","1","{}","\"false\"","[]")) {
                var changed=doc.deepCopy();
                changed.set(name,JSON.readTree(value));
                assertThrows(IllegalArgumentException.class,()->SourceLedger.notice(changed,stream,POLICY));
            }
            var missing=doc.deepCopy();
            missing.remove(name);
            assertThrows(IllegalArgumentException.class,()->SourceLedger.notice(missing,stream,POLICY));
        }
        var changed=doc.deepCopy();
        changed.withObject("/request").put("cumulative",146);
        assertThrows(IllegalArgumentException.class,()->SourceLedger.notice(changed,stream,POLICY));
        doc.withObject("/review").put("id",UUID.randomUUID().toString());
        assertThrows(IllegalArgumentException.class,()->SourceLedger.notice(doc,stream,POLICY));
        var gap=(ObjectNode)JSON.readTree(sample("interruption").getFirst());
        assertNotNull(SourceLedger.notice(gap,"gateway/1",POLICY));
        assertThrows(IllegalArgumentException.class,()->SourceLedger.notice(
                gap.put("currentQuoteEligible","false"),"gateway/1",POLICY));
        var resume=(ObjectNode)JSON.readTree(sample("status").getFirst());
        resume.withObject("/status").put("action","RESUME");
        assertThrows(IllegalArgumentException.class,()->SourceLedger.notice(resume,
                "status/"+resume.at("/status/incident").asText(),POLICY));
    }

    static String encode(RevisionQueue.Plan plan) throws Exception {
        return JSON.copy().disable(MapperFeature.AUTO_DETECT_IS_GETTERS).writeValueAsString(plan);
    }

    @Test void historicalPinsSurviveThePlanWire() throws Exception {
        var p=JSON.readValue(encode(plan(UUID.randomUUID().toString(),-1)),RevisionQueue.Plan.class);
        var run=new HistoricalReplay(p.reference(),p.approvals(),p.originals()).calculate(Mode.AS_KNOWN,p.request());
        assertTrue(run.availableForResearch(),run::toString);
        assertEquals(rv(102),run.result().intradayRealizedVariance(),1e-14);
    }

    static double rv(double close) {
        return Math.pow(Math.log(close/100),2)+Math.pow(Math.log(104/close),2);
    }

    static TransactionTemplate transactions(JdbcTemplate db) {
        return new TransactionTemplate(new DataSourceTransactionManager(db.getDataSource()));
    }

    static RevisionQueue queue(JdbcTemplate db) { return new RevisionQueue(db,transactions(db),JSON); }

    static UUID schedule(JdbcTemplate db,String root,int first) throws Exception {
        UUID id=UUID.randomUUID();
        db.update("insert into shadow_research_plan(id,policy,evidence,plan) values (?,'research','qualified fixture',?)",
                id,encode(plan(root,first)));
        return id;
    }

    static void approve(JdbcTemplate db,String reviewer,UUID id,String event) {
        transactions(db).executeWithoutResult(tx->{
            db.execute("SET LOCAL SESSION AUTHORIZATION "+reviewer);
            db.update("""
                    insert into shadow_research_review(grant_id,plan_id,event_key,plan_digest,wire_digest,evidence,verdict)
                    select ?,id,event_key,plan_digest,encode(sha256(convert_to(wire,'UTF8')),'hex'),'independent','APPROVE'
                    from shadow_research_plan,shadow_input_evidence where id=? and event_key=?
                    """,UUID.randomUUID(),id,event);
        });
    }

    static String state(JdbcTemplate db,UUID id) {
        return db.queryForObject("select status from shadow_private_revision where target=? order by seq desc limit 1",
                String.class,id);
    }

    static JsonNode read(JdbcTemplate db,UUID id,Instant at) throws Exception {
        var values=db.queryForList("select payload::text from shadow_research_as_of(?,?,?)",String.class,
                id,at.getEpochSecond(),at.getNano());
        return values.isEmpty() ? null : JSON.readTree(values.getFirst());
    }

    static void materialize(JdbcTemplate db,int count) {
        var queue=queue(db);
        for (int i=0;i<count;i++) assertTrue(queue.calculate(),"missing "+i);
        assertFalse(queue.calculate());
        for (int i=0;i<count;i++) assertTrue(queue.seal(TOPIC));
        assertFalse(queue.seal(TOPIC));
    }

    @Test @EnabledIfSystemProperty(named="qfae.chain.projection-test", matches="true")
    void committedReviewsAndCrashBoundaries(@TempDir Path dir) throws Exception {
        String url=System.getProperty("qfae.chain.jdbc-url","");
        assertTrue(url.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/qfae_chain_test"));
        String schema="qfae_windows_"+UUID.randomUUID().toString().replace("-","");
        var admin=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        var broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC)
                .brokerProperties(Map.of("transaction.state.log.replication.factor","1","transaction.state.log.min.isr","1",
                        "offsets.topic.replication.factor","1","group.initial.rebalance.delay.ms","0"));
        var reader=schema+"_reader";
        admin.execute("CREATE ROLE "+reader+" NOLOGIN");
        try {
            admin.execute("CREATE SCHEMA "+schema);
            String test=url+"?currentSchema="+schema;
            var db=new JdbcTemplate(new DriverManagerDataSource(test,"postgres",""));
            try (var files=Files.list(Path.of("src/main/resources/db/migration"))) {
                for (var file:files.filter(p->p.getFileName().toString().matches(
                        "V(7|8|9|10|12|13|14|16|17|18|21|22|23|24|25|26|27|30|32)__.*"))
                        .sorted(Comparator.comparingInt(p->Integer.parseInt(p.getFileName().toString().split("__")[0].substring(1)))).toList())
                    db.execute(Files.readString(file));
            }
            db.execute("grant usage on schema "+schema+" to "+reader);
            db.execute("grant select on all tables in schema "+schema+" to "+reader);
            db.execute("grant insert on shadow_research_review to "+reader);
            db.execute("insert into shadow_review_authority values('postgres','research','PLAN'),('"+reader+"','research','REVIEW')");
            broker.afterPropertiesSet();
            String servers=broker.getBrokersAsString();
            execute(db,servers,test,dir,reader);
            transitiveCalendar(db,servers);
            statusTimeline(db);
            Instant gapEnd=realized(db);
            // The independent process gap still brackets the pre-halt market time.
            assertTrue(db.queryForObject("select shadow_source_impacted(?::jsonb,?,0)",Boolean.class,
                    "{\"eventAt\":\"2026-12-08T03:47:59.999999999Z\",\"payload\":{\"segment\":\"NFO-OPT\"}}",
                    gapEnd.getEpochSecond()+2));
        } finally {
            broker.destroy();
            admin.execute("DROP SCHEMA IF EXISTS "+schema+" CASCADE");
            admin.execute("DROP ROLE "+reader);
        }
    }

    static void statusTimeline(JdbcTemplate db) throws Exception {
        var ledger=new SourceLedger(db,JSON,POLICY);
        var tx=transactions(db);
        var status=sample("status");
        var first=(ObjectNode)JSON.readTree(status.getFirst());
        var stream="status/"+first.at("/status/incident").textValue();
        var rows=new ArrayList<ConsumerRecord<String,String>>();
        for (var s:status) {
            var doc=(ObjectNode)JSON.readTree(s);
            doc.withObject("/status").putNull("canonical").put("segment","NSE_FNO");
            rows.add(new ConsumerRecord<>("incident",0,rows.size(),stream,doc.toString()));
        }
        assertThrows(IllegalArgumentException.class,()->tx.executeWithoutResult(s->ledger.accept(0,rows.get(1))));
        var derivative=JSON.createObjectNode();
        derivative.putObject("payload").put("segment","NFO-OPT");
        java.util.function.Predicate<String> blocked=at->db.queryForObject(
                "select shadow_source_impacted(?::jsonb,?,0)",Boolean.class,
                derivative.put("eventAt","2026-12-08T03:"+at+"Z").toString(),Instant.now().getEpochSecond()+2);
        tx.executeWithoutResult(s->ledger.accept(0,rows.get(0)));
        assertFalse(blocked.test("47:59.999999999"));
        assertTrue(blocked.test("48:00"));
        assertTrue(blocked.test("50:30"));
        derivative.withObject("/payload").put("segment","NSE_EQ");
        assertFalse(blocked.test("50:30"));
        derivative.withObject("/payload").put("segment","NFO-OPT");
        assertThrows(IllegalArgumentException.class,()->tx.executeWithoutResult(s->ledger.accept(0,rows.get(2))));
        tx.executeWithoutResult(s->ledger.accept(0,rows.get(1)));
        assertFalse(blocked.test("50:00"));
        tx.executeWithoutResult(s->ledger.accept(0,rows.get(2)));
        assertTrue(blocked.test("50:59.999999999"));
        assertFalse(blocked.test("51:00"));
        tx.executeWithoutResult(s->ledger.accept(0,rows.get(3)));
        assertTrue(blocked.test("50:00"));
    }

    static Instant realized(JdbcTemplate db) throws Exception {
        var p=plan(UUID.randomUUID().toString(),2);
        var result=new HistoricalReplay(p.reference(),p.approvals(),p.originals())
                .calculate(Mode.AS_KNOWN,p.request()).result();
        String epoch="epoch-1",topic="qfae-shadow.v1.epoch-1.v2-realized",key="r1/fixture";
        var revision=UUID.randomUUID();
        var event=CutIdentity.id("realized-shadow-v1",epoch,revision);
        var inputs=p.originals().stream().map(r->new ChainCutAnalytics.Input(r.id(),ID,"kite","input",0,
                Long.toString(r.start().getEpochSecond()),r.start(),KNOWN)).toList();
        var prefix=new VolatilitySourceAttestor.Prefix(KNOWN,KNOWN,List.of(
                new VolatilitySourceAttestor.Fence("input",0,"fixture",0,3)),CutIdentity.hash(inputs),null);
        var value=new VolatilityCutWork.Envelope(2,"REALIZED_VOLATILITY","SHADOW",key,event,revision,null,
                p.request().marketCut(),KNOWN,KNOWN,null,true,"dated",result.formulaVersion(),"test",epoch,
                inputs,result,result.coverage(),null,prefix);
        var text=JSON.writeValueAsString(value);
        var tx=transactions(db);
        var refs=new ReferenceSnapshot(p.reference());
        for (long pos:List.of(0L,1L)) tx.executeWithoutResult(s->RealizedProjection.apply(
                new ConsumerRecord<>(topic,0,pos,key,text),db,JSON,refs,epoch));
        String query="select count(*) from shadow_realized_as_of(?,?,?,?)";
        var prior=Instant.now();
        assertEquals(1,db.queryForObject(query,Integer.class,topic,key,prior.getEpochSecond(),prior.getNano()));
        var gap=(ObjectNode)JSON.readTree(sample("interruption").getFirst());
        // The knowledge fence is max(local capture, original notice time).
        // Leave time for the insert even if this test starts at the last instant of a second.
        var dbSecond=db.queryForObject("select floor(extract(epoch from clock_timestamp()))::bigint",Long.class);
        var cut=Instant.ofEpochSecond(dbSecond+60,101);
        gap.put("from",BUCKET.plusSeconds(121).toString()).put("until",cut.toString());
        var ledger=new SourceLedger(db,JSON,POLICY);
        tx.executeWithoutResult(s->ledger.accept(0,new ConsumerRecord<>("notice",0,0L,"gateway/1",gap.toString())));
        assertTrue(db.queryForObject("select captured_at < to_timestamp(?) from shadow_input_evidence "
                +"where body->>'until'=?",Boolean.class,cut.getEpochSecond(),cut.toString()));
        for (int n=-1;n<=1;n++) assertEquals(n<0?1:0,
                db.queryForObject(query,Integer.class,topic,key,cut.getEpochSecond(),cut.getNano()+n));
        assertEquals(1,db.queryForObject("select count(*) from shadow_pending_revision where target=?",Integer.class,event));
        assertEquals(2,db.queryForObject("select count(*) from shadow_realized_position",Integer.class));
        return cut;
    }

    static void execute(JdbcTemplate db,String servers,String test,Path dir,String reviewer) throws Exception {
        var ledger=new SourceLedger(db,JSON,POLICY);
        var tx=transactions(db);
        long offset=0;
        for (String family:List.of("history","quarantine")) {
            String raw=sample(family).getFirst();
            var msg=JSON.readTree(raw);
            String event=msg.get("id").asText();
            String root=msg.get("root").asText();
            UUID id=schedule(db,root,-1);
            UUID overlap=schedule(db,root,0);
            UUID unrelated=schedule(db,root,family.equals("history") ? 1 : 2);
            materialize(db,3);
            Instant original=Instant.now();
            var before=read(db,id,original);
            assertNotNull(before,()->state(db,id));
            assertEquals(rv(102),before.at("/run/result/intradayRealizedVariance").asDouble(),1e-14);
            for (int i=0;i<2;i++) {
                var input=new ConsumerRecord<>("source",0,++offset,"review/"+root,raw);
                if (family.equals("history")) {
                    input.headers().add("mbdc.publisher.v1", "fixture".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                    if (i==0) {
                        assertThrows(IllegalArgumentException.class,
                                ()->tx.executeWithoutResult(s->ledger.authorizedNotice(input,"another")));
                        assertThrows(org.springframework.dao.DataAccessException.class,
                                ()->tx.executeWithoutResult(s->ledger.authorizedNotice(input,"fixture")));
                        assertNotNull(read(db,id,Instant.now()));
                        db.update("insert into shadow_notice_issuer values('source','fixture','HISTORY',?,?,?,?,"+
                                "'independent_reader',?::timestamptz,now()+interval '1 day')",
                                msg.at("/request/source").asText(),msg.at("/review/actor").asText(),POLICY,
                                input.key(),"2000-01-01T00:00Z");
                    }
                    tx.executeWithoutResult(s->ledger.authorizedNotice(input,"fixture"));
                    assertEquals(i+1,db.queryForObject(
                            "select count(*) from shadow_notice_origin where event_key=?",Integer.class,event));
                } else tx.executeWithoutResult(s->ledger.accept(0,input));
            }
            assertNull(read(db,id,Instant.now()));
            assertNotNull(read(db,unrelated,Instant.now()));
            assertThrows(IllegalArgumentException.class,()->tx.executeWithoutResult(s->ledger.accept(0,
                    new ConsumerRecord<>("source",0,30,"review/"+root,raw+" "))));
            materialize(db,2);
            assertEquals("WITHHELD",state(db,id));
            assertNull(read(db,id,Instant.now()));
            assertThrows(org.springframework.dao.DataAccessException.class,()->approve(db,"postgres",id,event));
            approve(db,reviewer,id,event);
            assertThrows(org.springframework.dao.DataAccessException.class,()->approve(db,reviewer,id,event));
            if (family.equals("history")) {
                crash(dir,servers,test,73);
                assertEquals("WITHHELD",state(db,id));
                crash(dir,servers,test,74);
                assertNull(read(db,id,Instant.now()));
                assertTrue(queue(db).seal(TOPIC));
            } else materialize(db,1);
            var revised=read(db,id,Instant.now());
            assertNotNull(revised,()->state(db,id));
            boolean fixed=family.equals("history");
            assertEquals(rv(fixed?105:105.05),revised.at("/run/result/intradayRealizedVariance").asDouble(),1e-14);
            var row=revised.at("/run/versions/2");
            assertEquals(fixed?105:105.05,row.at("/bar/close").asDouble());
            assertEquals(fixed?5015:45,row.at("/bar/volume").asInt());
            assertEquals(fixed?7:0,row.required("oi").intValue());
            assertEquals(event,row.required("id").textValue());
            assertEquals(before,read(db,id,original));
            assertEquals("WITHHELD",state(db,overlap));
            if (fixed) {
                var withdraw=new ConsumerRecord<>("source",0,++offset,"review/"+root,sample(family).get(1));
                tx.executeWithoutResult(s->ledger.accept(0,withdraw));
                materialize(db,2);
                assertNull(read(db,id,Instant.now()));
                assertEquals("WITHDRAWN",state(db,id));
                assertThrows(org.springframework.dao.DataAccessException.class,()->approve(db,reviewer,overlap,event));
                var successor=(ObjectNode)msg.deepCopy();
                String next=UUID.randomUUID().toString();
                String parent=JSON.readTree(withdraw.value()).get("id").textValue();
                successor.put("id",next).put("predecessor",parent).put("revision",3)
                        .put("availableAt",Instant.now().minusSeconds(1).toString());
                successor.withObject("/request").put("id",next).put("predecessor",parent).put("amendment",next);
                successor.withObject("/review").put("id",next);
                var follow=new ConsumerRecord<>("source",0,++offset,"review/"+root,successor.toString());
                tx.executeWithoutResult(s->ledger.accept(0,follow));
                materialize(db,2);
                assertNull(read(db,id,Instant.now()));
                assertEquals("WITHHELD",state(db,id));
                approve(db,reviewer,id,next);
                materialize(db,1);
                var update=read(db,id,Instant.now());
                assertEquals(next,update.at("/run/versions/2/id").textValue());
                assertEquals(rv(105),update.at("/run/result/intradayRealizedVariance").asDouble(),1e-14);
                assertEquals(before,read(db,id,original));
            }
        }
        crash(dir,servers,test,75);
        var queue=queue(db);
        int count=0;
        try (var producer=producer(servers)) {
            while (queue.deliver((topic,key,body)->send(producer,key,body))) count++;
        }
        assertEquals(17,count);
        var distinct=new HashMap<String,String>();
        int total=0;
        try (var reader=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"isolation.level","read_committed",
                "enable.auto.commit",false),new StringDeserializer(),new StringDeserializer())) {
            var tp=new TopicPartition(TOPIC,0);
            reader.assign(List.of(tp));
            reader.seek(tp,0);
            long end=reader.endOffsets(Set.of(tp)).get(tp);
            long stop=System.nanoTime()+Duration.ofSeconds(20).toNanos();
            while (reader.position(tp)<end && System.nanoTime()<stop) {
                for (var record:reader.poll(Duration.ofMillis(300))) {
                    total++;
                    var doc=JSON.readTree(record.value());
                    assertEquals(doc.get("target").asText(),record.key());
                    String key=doc.get("revisionId").asText();
                    String prior=distinct.put(key,record.value());
                    if (prior!=null) assertEquals(prior,record.value());
                    assertEquals(db.queryForObject("select wire from shadow_private_delivery where revision_id=?::uuid",
                            String.class,key),record.value());
                }
            }
        }
        assertEquals(18,total);
        assertEquals(17,distinct.size());
    }

    private static void transitiveCalendar(JdbcTemplate db, String servers) throws Exception {
        db.execute("""
            INSERT INTO shadow_result_target(target,family,original)
            SELECT md5('node-'||i)::uuid, CASE WHEN i IN (4,5) THEN 'CONTRACT' ELSE 'CHAIN' END, '{}'::jsonb
            FROM generate_series(1,6) i;
            INSERT INTO shadow_result_parent(target,parent)
            SELECT md5('node-'||child)::uuid, md5('node-'||parent)::uuid
            FROM (VALUES (2,1),(3,2),(4,3),(4,1),(5,3)) edges(child,parent);
            INSERT INTO shadow_dependency(target,canonical,segment,first_ns,last_ns)
            SELECT md5('node-'||i)::uuid,md5('contract-'||i)::uuid,'NSE_FNO',
                   shadow_ns('2026-12-08T04:00:00Z'), shadow_ns('2026-12-08T04:00:00Z')
            FROM (VALUES (1),(6)) parents(i);
            INSERT INTO shadow_input_evidence(event_key,stream_key,kind,available_at,captured_at,wire,evidence,canonical,body)
            VALUES('cause','calendar/one','CALENDAR_REVISION','2026-12-08 05:00Z','2026-12-08 05:00Z','fixture','{}',
                md5('contract-1')::uuid,
                jsonb_build_object('kind','CALENDAR_REVISION','schedule',jsonb_build_object(
                    'day','2026-12-08','canonical',md5('contract-1')::uuid,'known_at','2026-12-08T05:00:00.000000001Z')));
            """);
        long boundary = Instant.parse("2026-12-08T05:00:00Z").getEpochSecond();
        assertEquals(List.of(1,2,3,4,5), db.queryForList("""
                SELECT i FROM generate_series(1,6) i JOIN shadow_pending_revision p
                  ON p.target=md5('node-'||i)::uuid WHERE p.notice_key='cause' ORDER BY i
                """,Integer.class));
        for (int n : List.of(0,1,2)) {
            assertEquals(n>0, db.queryForObject("""
                    SELECT shadow_dependency_withheld(md5('node-5')::uuid,?,?)
                    """,Boolean.class,boundary,n));
            assertEquals(n>0, db.queryForObject("""
                    SELECT shadow_source_impacted(jsonb_build_object('eventId',md5('node-3')::uuid,
                        'eventAt','2026-12-09T04:00:00Z'),?,?)
                    """,Boolean.class,boundary,n));
        }
        var tp = new TopicPartition(TOPIC,0);
        var expected = new HashSet<>(db.queryForList(
                "SELECT md5('node-'||i)::uuid::text FROM generate_series(1,5) i",String.class));
        try (var reader=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"isolation.level","read_committed",
                     "enable.auto.commit",false),new StringDeserializer(),new StringDeserializer());
             var writer=producer(servers)) {
            reader.assign(List.of(tp));
            reader.seek(tp,reader.endOffsets(Set.of(tp)).get(tp));
            for (int i=0;i<5;i++) assertTrue(queue(db).calculate());
            assertFalse(queue(db).calculate());
            for (int i=0;i<5;i++) assertTrue(queue(db).seal(TOPIC));
            for (int i=0;i<5;i++) assertTrue(queue(db).deliver((topic,k,v)->send(writer,k,v)));
            assertFalse(queue(db).deliver((topic,k,v)->send(writer,k,v)));
            var end=reader.endOffsets(Set.of(tp)).get(tp);
            long limit=System.nanoTime()+Duration.ofSeconds(15).toNanos();
            while (reader.position(tp)<end && System.nanoTime()<limit) {
                for (var rec : reader.poll(Duration.ofMillis(250))) {
                    var doc=JSON.readTree(rec.value());
                    assertTrue(expected.remove(rec.key()));
                    assertEquals(rec.key(),doc.path("predecessor").asText());
                    assertEquals("WITHDRAWN",doc.path("status").asText());
                    assertFalse(doc.path("liveEligible").asBoolean(true));
                    assertEquals(rec.value(),db.queryForObject(
                            "select wire from shadow_private_delivery where revision_id=?::uuid",
                            String.class,doc.path("revisionId").asText()));
                }
            }
        }
        assertTrue(expected.isEmpty());
        assertFalse(db.queryForObject(
                "select shadow_dependency_withheld(md5('node-6')::uuid,?,2)",Boolean.class,boundary));
    }

    static KafkaProducer<String,String> producer(String servers) {
        return new KafkaProducer<>(Map.of("bootstrap.servers",servers,"acks","all"),
                new StringSerializer(),new StringSerializer());
    }

    static RevisionQueue.Receipt send(KafkaProducer<String,String> producer,String key,String value) {
        try {
            var meta=producer.send(new ProducerRecord<>(TOPIC,key,value)).get(15,TimeUnit.SECONDS);
            return new RevisionQueue.Receipt(meta.partition(),meta.offset());
        } catch (Exception e) { throw new IllegalStateException(e); }
    }
    private static void crash(Path dir,String brokers,String url,int exit) throws Exception {
        var cp = dir.resolve("java-" + exit);
        var out = dir.resolve("proof-" + exit + ".log");
        Files.writeString(cp, "-cp \"" + System.getProperty("surefire.test.class.path",System.getProperty("java.class.path"))
                .replace('\\','/') + "\"");
        var cmd = new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Xmx150m","-XX:ActiveProcessorCount=2","@"+cp,RevisionQueueTest.class.getName(),brokers,url,""+exit)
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
        if (!Set.of("73","74","75").contains(args[2]) || !args[1].matches(
                "jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/qfae_chain_test\\?currentSchema=qfae_windows_[a-f0-9]+"))
            throw new IllegalArgumentException("Requires a disposable proof schema");
        var db = new JdbcTemplate(new DriverManagerDataSource(args[1],"postgres",""));

        var queue=queue(db);
        int code=Integer.parseInt(args[2]);
        if (code==73) transactions(db).executeWithoutResult(s->{
            assertTrue(queue.calculate());
            Runtime.getRuntime().halt(code);
        });
        if (code==74) {
            assertTrue(queue.calculate());
            Runtime.getRuntime().halt(code);
        }
        try (var producer=producer(args[0])) {
            queue.deliver((topic,key,value)->{
                send(producer,key,value);
                Runtime.getRuntime().halt(code);
                throw new AssertionError();
            });
        }
    }
}
