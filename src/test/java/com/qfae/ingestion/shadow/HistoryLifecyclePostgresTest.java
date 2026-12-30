package com.qfae.ingestion.shadow;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.support.TransactionTemplate;
import static com.qfae.ingestion.shadow.HistoryRehearsal.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static org.junit.jupiter.api.Assertions.*;

/** Independent connections and a disposable namespace for each race. */
@EnabledIfSystemProperty(named="qfae.chain.projection-test",matches="true")
class HistoryLifecyclePostgresTest {
    @TempDir Path approved;
    private final String schema="history_"+UUID.randomUUID().toString().replace("-","");
    private JdbcTemplate db;
    private TransactionTemplate tx;
    private long offset;

    @BeforeEach void create() throws Exception {
        String url=System.getProperty("qfae.chain.jdbc-url","");
        assertTrue(url.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test"));
        var source=new DriverManagerDataSource(url+"?currentSchema="+schema,"postgres","");
        db=new JdbcTemplate(source);
        db.execute("create schema "+schema);
        tx=new TransactionTemplate(new DataSourceTransactionManager(source));
        migrate("V28__private_history.sql");
    }

    private void migrate(String resource) throws Exception {
        try(var stream=HistoryWorker.class.getResourceAsStream("/db/migration/"+resource)) {
            db.execute(new String(Objects.requireNonNull(stream).readAllBytes(),StandardCharsets.UTF_8));
        }
    }
    @AfterEach void remove() {
        if(db!=null) db.execute("drop schema if exists "+schema+" cascade");
    }
    private HistoryWorker worker() { return new HistoryWorker(db,tx,approved,LIMITS); }
    private ConsumerRecord<String,String> command(HistoryBatch job) throws Exception {
        byte[] input=bytes(job);
        String key=digest(input);
        Files.write(approved.resolve(key+".json"),input);
        return new ConsumerRecord<>(INPUT,0,offset++,job.series().toString(),key);
    }
    private void project(ConsumerRecord<String,String> rec,byte[] result) {
        worker().project(new ConsumerRecord<>(OUTPUT,0,rec.offset(),rec.value(),result));
    }
    private String state(String hash) {
        return db.queryForObject("select state from history_capture where digest=?",String.class,hash);
    }
    private void checkHead(UUID series,Instant cut,String expected) {
        var settings=new HistoryApplication.Settings("isolated",PREFIX,approved,LIMITS,30000,1);
        var query=new AnalyticalRead.Query(settings,series,cut,approved.resolve("unused"));
        var current=worker().asOf(series,cut);
        if(expected==null) {
            assertTrue(current.isEmpty());
            assertEquals("NO_VERIFIED_PROJECTION",assertThrows(IllegalStateException.class,
                    ()->AnalyticalRead.head(db,query)).getMessage());
        } else {
            var head=AnalyticalRead.head(db,query);
            assertEquals(expected,head.digest());
            assertArrayEquals(head.result(),current.orElseThrow());
            assertEquals(expected,parse(head.result(),Result.class).digest());
        }
    }

    @Test void tiedSiblingCannotHideWinnerOrBypassPendingWithdrawal() throws Exception {
        migrate("V31__history_superseded_captures.sql");
        var initial=batch();
        var root=command(initial);
        project(root,worker().process(root,LIMITS.maxRows()));
        var correction=example(4,1,1,1,root.value(),0);
        var series=initial.series();
        var cut=correction.knowledge();
        var winner=command(correction);
        var sibling=command(change(correction,x->x.put("cause",id(770).toString())));
        assertNull(worker().process(winner,2));
        assertNull(worker().process(sibling,1));
        checkHead(series,cut.minusNanos(1),root.value());
        checkHead(series,cut,null);
        byte[] payload=worker().process(winner,LIMITS.maxRows());
        assertEquals("SUPERSEDED",state(sibling.value()));
        checkHead(series,cut,null);
        project(winner,payload);
        project(winner,payload);
        checkHead(series,cut,winner.value());
        // Retained checkpoint is auditable, but never resumable, even after export retention ends.
        Files.delete(approved.resolve(sibling.value()+".json"));
        var failure=assertThrows(IllegalArgumentException.class,()->worker().process(sibling,LIMITS.maxRows()));
        assertEquals("SUPERSEDED",failure.getCause().getMessage());
        assertEquals(1,db.queryForObject("select count(*) from history_checkpoint where digest=?",Integer.class,sibling.value()));
        assertEquals("QUARANTINE_SUPERSEDED",db.queryForObject(
                "select disposition from history_attempt where position_id=?",String.class,sibling.offset()));
        var withdrawal=change(example(4,1,1,2,winner.value(),0),x->{
            x.put("withdraw",true);
            x.putArray("slices");
        });
        var last=command(withdrawal);
        var withdrawn=worker().process(last,LIMITS.maxRows());
        checkHead(series,withdrawal.knowledge(),null);
        checkHead(series,cut,winner.value());
        assertEquals("WITHDRAWN",parse(withdrawn,Result.class).disposition());
        project(last,withdrawn);
        assertArrayEquals(payload,worker().process(winner,LIMITS.maxRows()));
        checkHead(series,withdrawal.knowledge(),last.value());
        checkHead(series,initial.knowledge(),root.value());
    }

    @Test void parallelRootWritersChooseOneAndQuarantineTheOther() throws Exception {
        migrate("V31__history_superseded_captures.sql");
        var initial=batch();
        var left=command(initial);
        var right=command(change(initial,x->x.put("cause",id(800).toString())));
        assertNull(worker().process(right,2));
        assertNull(worker().process(left,1));
        var gate=new CyclicBarrier(2);
        try(var writers=Executors.newFixedThreadPool(2)) {
            var calls=List.of(left,right).stream().map(rec->writers.submit(()->{
                gate.await(20,TimeUnit.SECONDS);
                try { return worker().process(rec,LIMITS.maxRows()); }
                catch(IllegalArgumentException e) {
                    assertEquals("SUPERSEDED",e.getCause().getMessage());
                    return null;
                }
            })).toList();
            var one=calls.getFirst().get(30,TimeUnit.SECONDS);
            var two=calls.getLast().get(30,TimeUnit.SECONDS);
            assertNotEquals(one==null,two==null);
            var winner=one!=null?left:right;
            assertEquals("SUPERSEDED",state(one==null?left.value():right.value()));
            assertEquals(1,db.queryForObject("select count(*) from history_result",Integer.class));
            project(winner,one!=null?one:two);
            checkHead(initial.series(),initial.knowledge(),winner.value());
        }
    }

    @Test void migrationRepairsProvenBranchesAndPreservesGenuinePendingWork() throws Exception {
        var initial=batch();
        var root=command(initial);
        var abandoned=command(change(initial,x->x.put("cause",id(801).toString())
                .put("knowledge",initial.knowledge().plusNanos(1000).toString())));
        assertNull(worker().process(abandoned,1));
        project(root,worker().process(root,LIMITS.maxRows()));
        var next=example(4,1,1,1,root.value(),0);
        var correction=command(next);
        assertNull(worker().process(correction,1));
        // V28 retained the first sibling in STAGING even when the winner was already durable.
        db.update("update history_capture set state='STAGING' where digest=?",abandoned.value());
        var tie=initial.knowledge().plusNanos(1000);
        checkHead(initial.series(),tie,null);
        migrate("V31__history_superseded_captures.sql");
        assertEquals("SUPERSEDED",state(abandoned.value()));
        assertEquals("STAGING",state(correction.value()));
        checkHead(initial.series(),tie,root.value());
        checkHead(initial.series(),next.knowledge(),null);
        project(correction,worker().process(correction,LIMITS.maxRows()));
        checkHead(initial.series(),next.knowledge(),correction.value());
    }
}
