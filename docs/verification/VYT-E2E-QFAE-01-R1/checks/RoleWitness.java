package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import static com.qfae.ingestion.shadow.RevisionQueueTest.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.JSON;
import static org.junit.jupiter.api.Assertions.*;

/** Test-only session identities. No application credentials and no live roles. */
public class RoleWitness {
    static JdbcTemplate as(String url,String role) {
        var db=new JdbcTemplate(new DriverManagerDataSource(url,"postgres","") {
            @Override public Connection getConnection() throws SQLException {
                Connection connection=super.getConnection();
                try(var stmt=connection.createStatement()) {
                    stmt.execute("SET SESSION AUTHORIZATION "+role);
                } catch(SQLException ex) {
                    connection.close();
                    throw ex;
                }
                return connection;
            }
        });
        assertEquals(role,db.queryForObject("select session_user::text",String.class));
        assertEquals("off",db.queryForObject("show is_superuser",String.class));
        return db;
    }

    static void denied(String expected,Runnable attempt) {
        var ex=assertThrows(DataAccessException.class,attempt::run);
        var sql=assertInstanceOf(SQLException.class,ex.getMostSpecificCause());
        assertEquals(expected,sql.getSQLState());
    }

    static void race(Runnable a,Runnable b) throws Exception {
        try(var executor=Executors.newFixedThreadPool(2)) {
            var ready=new CyclicBarrier(2);
            var work=new ArrayList<Future<?>>();
            for(var job:List.of(a,b)) work.add(executor.submit(()->{
                ready.await(10,TimeUnit.SECONDS);
                job.run();
                return null;
            }));
            for(var f:work) f.get(60,TimeUnit.SECONDS);
        }
    }

    static void drain(PrivateRevisionWorker a,PrivateRevisionWorker b,JdbcTemplate db,int total) throws Exception {
        race(a::tick,b::tick);
        assertEquals(0,db.queryForObject("select count(*) from shadow_pending_revision",Integer.class));
        assertEquals(total,db.queryForObject("select count(*) from shadow_private_delivery where sent_at is not null",Integer.class));
    }

    public static void main(String[] args) throws Exception {
        String url=args[0];
        assertTrue(url.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test"));
        String schema="rvrole_"+UUID.randomUUID().toString().replace("-","").substring(0,12);
        String target=url+"?currentSchema="+schema;
        var root=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        var db=new JdbcTemplate(new DriverManagerDataSource(target,"postgres",""));
        String plan=schema+"_plan", review=schema+"_review", source=schema+"_source";
        String a=schema+"_a",b=schema+"_b";
        var roles=List.of(plan,review,source,a,b);
        root.execute("create schema "+schema);
        try(var files=Files.list(Path.of("src/main/resources/db/migration"))) {
            for(var f:files.filter(p->p.getFileName().toString().matches("V(7|8|9|10|12|13|14|16|17|18|21|22|23|24|25|26)__.*"))
                    .sorted(Comparator.comparingInt(p->Integer.parseInt(p.getFileName().toString().split("__")[0].substring(1)))).toList())
                db.execute(Files.readString(f));
        }
        db.execute("insert into shadow_review_authority values('"+plan+"','research','PLAN'),('"+review+"','research','REVIEW')");
        var kafka=new EmbeddedKafkaKraftBroker(1,1,TOPIC).brokerProperties(Map.of(
                "offsets.topic.replication.factor","1","group.initial.rebalance.delay.ms","0"));
        try {
            for(var r:roles) {
                root.execute("create role "+r+" nologin");
                db.execute("grant usage on schema "+schema+" to "+r);
            }
            db.execute("grant select on shadow_review_authority to "+plan+","+review);
            db.execute("grant insert on shadow_research_plan,shadow_result_target,shadow_dependency to "+plan);
            db.execute("grant insert on shadow_research_review to "+review);
            db.execute("grant select on shadow_research_plan,shadow_input_evidence,shadow_dependency to "+review);
            db.execute("grant insert on shadow_input_evidence,shadow_input_position to "+source);
            db.execute("grant select on shadow_input_evidence to "+source);
            for(var r:List.of(a,b)) {
                db.execute("grant select on shadow_pending_revision,shadow_result_target,shadow_research_plan,"+
                        "shadow_input_position,shadow_input_evidence,shadow_research_review,shadow_private_revision,"+
                        "shadow_private_delivery to "+r);
                db.execute("grant insert on shadow_private_revision,shadow_private_delivery to "+r);
                // PostgreSQL requires an update privilege for a FOR UPDATE lock.
                db.execute("grant update(target) on shadow_result_target,shadow_private_revision to "+r);
                db.execute("grant update(sent_at,record_offset,partition_id) on shadow_private_delivery to "+r);
            }
            var planner=as(target,plan);
            var reviewer=as(target,review);
            var ingress=as(target,source);
            var left=as(target,a);
            var right=as(target,b);
            denied("42501",()->left.execute("insert into shadow_research_review default values"));
            denied("42501",()->planner.execute("insert into shadow_research_review default values"));
            denied("42501",()->reviewer.execute("insert into shadow_research_plan default values"));
            denied("42501",()->ingress.execute("insert into shadow_review_authority default values"));
            ShadowFoundationTest.startIsolatedBroker(kafka);
            var servers=kafka.getBrokersAsString();
            var x=new PrivateRevisionWorker(left,transactions(left).getTransactionManager(),JSON,servers,TOPIC,16,Duration.ofSeconds(20));
            var y=new PrivateRevisionWorker(right,transactions(right).getTransactionManager(),JSON,servers,TOPIC,16,Duration.ofSeconds(20));
            try {
                var ledger=new SourceLedger(ingress,JSON,POLICY);
                String raw=sample("history").getFirst();
                var doc=JSON.readTree(raw);
                String event=doc.get("id").textValue();
                String original=doc.get("root").textValue();
                UUID id=schedule(planner,original,-1);
                UUID adjacent=schedule(planner,original,0);
                drain(x,y,db,2);
                var before=Instant.now();
                var old=read(db,id,before);
                assertNotNull(old);
                transactions(ingress).executeWithoutResult(s->ledger.accept(0,
                        new ConsumerRecord<>("notice",0,0,"review/"+original,raw)));
                assertNull(read(db,id,Instant.now()));
                drain(x,y,db,4);
                var denied=new java.util.concurrent.atomic.AtomicInteger();
                Runnable grant=()->{
                    try { approve(reviewer,review,id,event); }
                    catch(org.springframework.dao.DuplicateKeyException conflict) {denied.incrementAndGet();}
                };
                race(grant,grant);
                assertEquals(1,denied.get());
                drain(x,y,db,5);
                assertEquals(105,read(db,id,Instant.now()).at("/run/versions/2/bar/close").intValue());
                assertNull(read(db,adjacent,Instant.now()));
                var last=sample("history").getLast();
                transactions(ingress).executeWithoutResult(s->ledger.accept(0,
                        new ConsumerRecord<>("notice",0,1,"review/"+original,last)));
                drain(x,y,db,7);
                assertNull(read(db,id,Instant.now()));
                assertEquals(old,read(db,id,before));
                denied("P0001",()->left.update(
                        "update shadow_result_target set target=target where target=?",id));
                var seen=new HashSet<String>();
                var heads=new HashMap<String,String>();
                var states=new HashMap<String,List<String>>();
                for(var row:BrokerWitness.scan(servers,TOPIC,7)) {
                    var value=JSON.readTree(row.value());
                    String revision=value.required("revisionId").textValue();
                    assertTrue(seen.add(revision));
                    assertEquals(row.key(),value.required("target").textValue());
                    states.computeIfAbsent(row.key(),k->new ArrayList<>()).add(value.required("status").textValue());
                    assertEquals(heads.put(row.key(),revision),value.required("predecessor").textValue());
                    assertEquals(row.value(),db.queryForObject("select wire from shadow_private_delivery where "+
                            "revision_id=?::uuid and record_offset=? and sent_at is not null",String.class,revision,row.offset()));
                }
                assertEquals(2,heads.size());
                assertEquals(List.of("RECALCULATED","WITHHELD","RECALCULATED","WITHDRAWN"),states.get(id.toString()));
                assertEquals(List.of("RECALCULATED","WITHHELD","WITHDRAWN"),states.get(adjacent.toString()));
                System.out.println("ROLES 5 isolated session users, concurrent private workers, duplicate grant refused, 7 SQL and Kafka revisions, 2 windows");
            } finally {x.destroy(); y.destroy();}
        } finally {
            kafka.destroy();
            for(var r:roles) if (Boolean.TRUE.equals(root.queryForObject("select exists(select from pg_roles where rolname=?)",Boolean.class,r))) {
                db.execute("revoke all privileges on all tables in schema "+schema+" from "+r);
                db.execute("revoke usage on schema "+schema+" from "+r);
                root.execute("drop role "+r);
            }
        }
    }
}
