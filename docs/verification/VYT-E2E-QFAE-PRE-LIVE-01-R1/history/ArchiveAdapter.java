package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.util.*;
import java.nio.charset.StandardCharsets;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.support.TransactionTemplate;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.HistoryRehearsal.*;
import static com.qfae.ingestion.shadow.HistoryAdapter.*;
import static org.junit.jupiter.api.Assertions.*;

/** Interrupted pinned-page reads and corruption at the real private worker boundary. */
public class ArchiveAdapter {
    public static void main(String[] args) throws Exception {
        var root=Path.of(args[0]).toAbsolutePath();
        store=root.resolve("all");
        out=Files.createTempDirectory(root,"r1commands-");
        trust=new MbdcImport.Trust(store,Set.of("fixture"),4000000,"source");
        var pins=Files.readString(root.resolve("0/pins.txt")).split(" ");
        var plan=(ObjectNode)JSON.readTree(Files.readAllBytes(root.resolve("0/seed.json")));
        plan.remove(List.of("quality","revision","slices","constituents"));
        plan.put("series",series.toString()).put("cause",HistoryTest.id(820).toString()).put("approved",K.minusSeconds(1).toString())
                .put("knowledge",K.toString()).put("received",K.toString()).put("withdraw",false);
        req[0]=bytes(new MbdcImport.Submission(pins[0],pins[1],null,plan));
        Files.write(out.resolve(digest(req[0])+".json"),req[0]);
        var url=args[2];
        assertTrue(url.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test"));
        var schema="hist_"+UUID.randomUUID().toString().replace("-","");
        var ds=new SingleConnectionDataSource(url+"?currentSchema="+schema,"postgres","",true);
        var db=new JdbcTemplate(ds);
        try {
            db.execute("create schema "+schema);
            for(var file:List.of("V28__private_history.sql","V29__private_analytical_receipt.sql","V31__history_superseded_captures.sql")) {
                try(var in=HistoryWorker.class.getResourceAsStream("/db/migration/"+file)) {
                    db.execute(new String(in.readAllBytes(),StandardCharsets.UTF_8));
                }
            }
            var worker=new HistoryWorker(db,new TransactionTemplate(new DataSourceTransactionManager(ds)),out,LIMITS,trust);
            var reason=assertThrows(IllegalArgumentException.class,()->worker.process(rec(0,0),LIMITS.maxRows())).getCause();
            if(args[1].equals("missing")) {
                assertInstanceOf(NoSuchFileException.class,reason);
                var page=load(pins[0]).at("/parts/11/pages/1").asText()+".json";
                assertEquals(page,Path.of(((NoSuchFileException)reason).getFile()).getFileName().toString());
                System.out.println("MISSING "+page);
            } else assertEquals("EXPORT_CORRUPTION",reason.getMessage());
            for(String table:List.of("history_capture","history_result","history_projection","history_checkpoint"))
                assertEquals(0,db.queryForObject("select count(*) from "+table,Integer.class));
            assertTrue(worker.asOf(series,K).isEmpty());
            System.out.println("QUARANTINE "+digest(req[0])+" "+db.queryForObject("select disposition from history_attempt",String.class)
                    +" captures=0 results=0 projections=0 checkpoints=0");
        } finally {db.execute("drop schema if exists "+schema+" cascade");ds.destroy();}
    }
}
