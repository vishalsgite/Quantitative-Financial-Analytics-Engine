package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.support.TransactionTemplate;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;

/** Explicit isolated receipt rehearsal. No broker subscription, downstream writer or predictive authority. */
public final class AnalyticalDelivery {
    private AnalyticalDelivery() {}
    enum Action { EXPORT, ACKNOWLEDGE }
    record Command(AnalyticalRead.Query query,Action action,String consumer,Instant decision) {
        Command {
            check(query!=null && action!=null && consumer!=null && consumer.matches("[a-zA-Z0-9._-]{1,96}")
                    && decision!=null && !query.knowledge().isAfter(decision),"RECEIPT_SCOPE");
        }
    }

    public static void run(String file) throws Exception {
        var command=JSON.readValue(Path.of(file).toFile(),Command.class);
        var db=new SingleConnectionDataSource(Objects.requireNonNull(System.getenv("QFAE_HISTORY_JDBC_URL")),
                System.getenv("QFAE_HISTORY_USER"),System.getenv("QFAE_HISTORY_PASSWORD"),true);
        try { process(new JdbcTemplate(db),command); } finally { db.destroy(); }
    }

    static void process(JdbcTemplate db,Command command) throws Exception {
        var query=command.query();
        check(!command.decision().isAfter(Instant.now()),"FUTURE_DECISION");
        // Fetch the verified parent on both paths. Never trust a hash supplied by the candidate.
        byte[] expected=AnalyticalRead.read(db,query,true);
        var parent=JSON.readTree(expected).required("parent");
        check(!Instant.parse(parent.required("available").asText()).isAfter(command.decision()),"NOT_AVAILABLE");
        if(command.action()==Action.EXPORT) {
            Files.write(query.output(),expected,StandardOpenOption.CREATE_NEW);
            return;
        }
        try(var in=Files.newInputStream(query.output(),LinkOption.NOFOLLOW_LINKS)) {
            verify(expected,in.readNBytes(expected.length+1));
        }
        var key=parent.required("digest").asText();
        var view=parent.required("view").asText();
        var prior=parent.path("predecessor").asText(null);
        var hash=digest(expected);
        var consumer=command.consumer();
        var series=query.series();
        var tx=new TransactionTemplate(new DataSourceTransactionManager(Objects.requireNonNull(db.getDataSource())));
        tx.executeWithoutResult(status->{
            db.queryForList("select pg_advisory_xact_lock(?)",series.getMostSignificantBits());
            var head=AnalyticalRead.head(db,query);
            check(key.equals(head.digest()) && digest(head.result()).equals(parent.required("resultHash").asText()),
                    "RETRY_REVISED_HEAD");
            var seen=db.queryForList("""
                    select content_hash from history_analytical_receipt
                    where consumer=? and series=? and view_name=? and digest=?
                    """,String.class,consumer,series,view,key);
            if(!seen.isEmpty()) {
                check(seen.getFirst().equals(hash),"RECEIPT_CONFLICT");
                return;
            }
            var heads=db.queryForList("""
                    select r.digest from history_analytical_receipt r
                    where r.consumer=? and r.series=? and r.view_name=?
                    and not exists(select 1 from history_analytical_receipt n
                        where n.consumer=r.consumer and n.series=r.series and n.view_name=r.view_name
                          and n.predecessor=r.digest)
                    """,String.class,consumer,series,view);
            check(heads.equals(prior==null?List.of():List.of(prior)),"RECEIPT_PREDECESSOR");
            db.update("""
                    insert into history_analytical_receipt
                    (consumer,series,view_name,digest,predecessor,content_hash,as_of,decision_at)
                    values(?,?,?,?,?,?,?,?)
                    """,consumer,series,view,key,prior,hash,SourceLedger.ceiling(query.knowledge()),
                    SourceLedger.ceiling(command.decision()));
        });
    }

    static void verify(byte[] expected,byte[] candidate) {
        check(Arrays.equals(expected,candidate),"CHANGED_ANALYTICAL_CONTENT");
    }
}
