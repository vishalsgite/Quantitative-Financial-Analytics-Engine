package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.support.TransactionTemplate;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static org.junit.jupiter.api.Assertions.*;

/** Synthetic isolated witness. Run with the independent PRE-LIVE Overnight adapter's inputs. */
public class ReplayAudit {
    static final String TOPIC="qfae.private.history.r1";
    static final com.sun.management.ThreadMXBean M=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
    static volatile Object sink;
    static void sample(String name, int n,Supplier<Object> operation) {
        for(int i=0;i<5;i++) sink=operation.get();
        long[] nanos=new long[n];
        long tid=Thread.currentThread().threadId();
        long allocated=M.getThreadAllocatedBytes(tid),cpu=M.getCurrentThreadCpuTime();
        for(int i=0;i<n;i++) {
            long at=System.nanoTime();
            sink=operation.get();
            nanos[i]=System.nanoTime()-at;
        }
        cpu=M.getCurrentThreadCpuTime()-cpu;
        allocated=M.getThreadAllocatedBytes(tid)-allocated;
        Arrays.sort(nanos);
        System.out.printf(Locale.ROOT,"R1 %s n=%d ops_s=%.2f p50_ms=%.4f p95_ms=%.4f max_ms=%.4f cpu_ms_op=%.4f bytes_op=%d%n",
            name,n,1.e9*n/Arrays.stream(nanos).sum(),nanos[(n-1)/2]/1e6,nanos[(int)Math.ceil(.95*n)-1]/1e6,
            nanos[n-1]/1e6,cpu/1e6/n,allocated/n);
    }
    public static void main(String[] a)throws Exception {
        Path dir=Path.of(a[0]);
        var raw=Files.readAllBytes(dir.resolve("job-PUBLISHED.json"));
        var j=parse(raw,HistoryBatch.class);
        var reconstruction=HistoryTest.replay(j);
        var result=new Result("private-history-v1",digest(raw),j.series(),j.view(),j.revisionId(),j.cause(),
                j.predecessor(),j.market(),j.knowledge(),"RECONSTRUCTED",reconstruction,null);
        var payload=bytes(result);
        if(a.length>1) {
            for(String name:List.of("PUBLISHED","CORRECTED")) {
                for(String id:List.of("open","again","warm","cool","india","jp","repeat")) {
                    assertArrayEquals(Files.readAllBytes(dir.resolve(name+"-close.full")),
                            Files.readAllBytes(dir.resolve(name+"-"+id+".full")));
                }
            }
            assertArrayEquals(Files.readAllBytes(dir.resolve("PUBLISHED-close.full")),payload);
        }
        sample("serialize",30,()->bytes(result));
        sample("reconstruct",16,()->HistoryTest.replay(j));
        var source=new SingleConnectionDataSource("jdbc:postgresql://127.0.0.1:57282/qfae_chain_test","postgres","",true);
        var db=new JdbcTemplate(source);
        var worker=new HistoryWorker(db,new TransactionTemplate(new DataSourceTransactionManager(source)),dir,
                new Limits(j.series(),j.view(),8000000,10000,64,10));
        String schema="r1audit_"+UUID.randomUUID().toString().replace("-","");
        try {
            db.execute("create schema "+schema);
            db.execute("set search_path to "+schema);
            for(var migration:List.of("V28__private_history.sql","V31__history_superseded_captures.sql")) {
                if(a.length<2 && migration.startsWith("V31"))continue;
                try(var in=HistoryWorker.class.getResourceAsStream("/db/migration/"+migration)){
                    db.execute(new String(Objects.requireNonNull(in).readAllBytes(),java.nio.charset.StandardCharsets.UTF_8));
                }
            }
            String h=result.digest();
            db.update("insert into history_capture(digest,series,view_name,cause,dataset,revision,approved_at,knowledge_at,original,state) values(?,?,?,?,?,?,now(),?,?, 'COMPLETE')",
                    h,j.series(),j.view().name(),j.cause(),UUID.fromString(j.revision().path("researchDatasetId").asText()),j.revisionId(),java.sql.Timestamp.from(j.knowledge()),raw);
            db.update("insert into history_result(digest,payload) values(?,?)",h,payload);
            var expected=new ConsumerRecord<>(TOPIC,0,0,h,payload);
            assertTrue(worker.asOf(j.series(),j.knowledge()).isEmpty());
            var command=new ConsumerRecord<>(TOPIC,0,1,j.series().toString(),h);
            for(int step=0;step<=1;step++) {
                for(String mutation:List.of("value","revision","authority","provenance","knowledge")) {
                    var changed=(ObjectNode)JSON.readTree(payload);
                    switch(mutation){
                        case "value" -> ((ObjectNode)changed.at("/reconstruction/portfolio/results/0/positions/0")).put("realized",651);
                        case "revision" -> changed.put("revision",j.cause().toString());
                        case "authority" -> changed.putObject("authority").put("journal","different");
                        case "provenance" -> changed.put("cause",j.series().toString());
                        case "knowledge" -> changed.put("knowledge",j.knowledge().plusSeconds(1).toString());
                    }
                    var altered=new ConsumerRecord<>(TOPIC,0,0,h,bytes(changed));
                    var fault=assertThrows(IllegalArgumentException.class,()->worker.project(altered));
                    assertEquals("OUTPUT_CONFLICT",fault.getMessage());
                }
                assertEquals(step,db.queryForObject("select count(*) from history_projection",Integer.class));
                worker.project(expected);
            }
            assertArrayEquals(payload,worker.asOf(j.series(),j.knowledge()).orElseThrow());
            assertTrue(worker.asOf(j.series(),j.knowledge().minusNanos(1)).isEmpty());
            sample("retained_retry",25,()->worker.projected(command));
            sample("asOf",20,()->worker.asOf(j.series(),j.knowledge()).orElseThrow());
            assertEquals(30,db.queryForObject("select attempts from history_attempt",Integer.class));
            assertEquals(1,db.queryForObject("select count(*) from history_projection",Integer.class));
            assertEquals(1,db.queryForObject("select count(*) from history_result",Integer.class));
            System.out.println("R1 bytes="+payload.length+" hash="+digest(payload)+" conflicts=10 exact=2 projections=1 retryReceipts=30 results=1");
        } finally {try{db.execute("drop schema if exists "+schema+" cascade");}finally{source.destroy();}}
    }
}
