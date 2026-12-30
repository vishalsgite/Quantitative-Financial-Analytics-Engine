package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.*;
import java.nio.file.*;
import java.security.*;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import static com.qfae.ingestion.shadow.HistoryBatch.*;

/** One writer per isolated job namespace. Checkpoints are receipts for completed bounded slices. */
final class HistoryWorker {
    // Reflection does not guarantee the order of the last two computed properties.
    // Only the historical wire uses this order. CutIdentity retains its alphabetical determinants.
    @com.fasterxml.jackson.annotation.JsonPropertyOrder({
            "leg","bar","evidence","status","market","realized","openPnl","entryFees","terminalFees",
            "volatilitySource","sigma","model","intrinsic","timeValue","surface","lowK","highK","greeks",
            "pnlPerLongUnit","pnlPerSignedLot"})
    private interface MarkWireOrder {}

    static final JsonMapper JSON=JsonMapper.builder().addModule(new JavaTimeModule())
            .addMixIn(PortfolioStudy.Mark.class,MarkWireOrder.class)
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS,DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES,
                    DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .disable(com.fasterxml.jackson.databind.cfg.JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).build();
    record Limits(UUID root,View view,int maxBytes,int maxRows,int checkpointEvery,int retention) {
        Limits {
            check(root!=null && view!=null && maxBytes>0 && maxBytes<Integer.MAX_VALUE && maxRows>0
                    && checkpointEvery>0 && checkpointEvery<=maxRows && retention>0,"HISTORY_LIMITS");
        }
    }
    record Result(String formula,String digest,UUID series,View view,UUID revision,UUID cause,
                  String predecessor,Instant market,Instant knowledge,String disposition,
                  HistoryAnalytics.Reconstruction reconstruction,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                  MbdcImport.Evidence authority) {}
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final Path approved;
    private final Limits limits;
    private final MbdcImport.Trust trust;

    HistoryWorker(JdbcTemplate db,TransactionTemplate tx,Path approved,Limits limits) {
        this(db,tx,approved,limits,null);
    }
    HistoryWorker(JdbcTemplate db,TransactionTemplate tx,Path approved,Limits limits,MbdcImport.Trust trust) {
        this.trust=trust;
        this.db=db;
        this.tx=tx;
        this.approved=approved;
        this.limits=limits;
    }

    static String digest(byte[] bytes) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
        catch(NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
    static byte[] bytes(Object v) {
        try { return JSON.writeValueAsBytes(v); }
        catch(IOException e) { throw new IllegalArgumentException("SERIALIZATION",e); }
    }
    static <T> T parse(byte[] bytes,Class<T> type) {
        try { return JSON.readValue(bytes,type); }
        catch(IOException e) { throw new IllegalArgumentException("INVALID_CAPTURE",e); }
    }
    private void lock(UUID series) {
        db.queryForList("select pg_advisory_xact_lock(?)",series.getMostSignificantBits());
    }

    private void audit(ConsumerRecord<String,String> command,String state) {
        db.update("""
            insert into history_attempt(topic,partition_id,position_id,digest,disposition) values(?,?,?,?,?)
            on conflict(topic,partition_id,position_id) do update set attempts=history_attempt.attempts+1,
            disposition=excluded.disposition,observed_at=clock_timestamp()
            """,command.topic(),command.partition(),command.offset(),
                Objects.toString(command.value(),"").matches("[0-9a-f]{64}") ? command.value() : "INVALID",state);
    }

    /** A published retry needs neither the retained megabyte payload nor a second Kafka send. */
    boolean projected(ConsumerRecord<String,String> command) {
        if(command.key()==null || command.value()==null) return false;
        boolean done=Boolean.TRUE.equals(db.queryForObject("""
                select exists(select 1 from history_result r join history_capture c using(digest)
                where r.digest=? and c.series::text=? and c.view_name=? and r.sent_at is not null)
                """,Boolean.class,command.value(),command.key(),limits.view.name()));
        if(done) audit(command,"COMPLETE");
        return done;
    }
    byte[] process(ConsumerRecord<String,String> command,int sliceBudget) throws IOException {
        try {
            byte[] result=resume(command,sliceBudget);
            audit(command,result==null ? "CHECKPOINT" : "COMPLETE");
            return result;
        } catch(IllegalArgumentException | DateTimeException | ArithmeticException | ClassCastException | NullPointerException | IndexOutOfBoundsException e) {
            String reason=Objects.toString(e.getMessage(),"");
            audit(command,"QUARANTINE_"+(reason.matches("[A-Z_]{1,64}") ? reason : "INVALID_EVIDENCE"));
            throw new IllegalArgumentException("HISTORY_QUARANTINED",e);
        } catch(NoSuchFileException missing) {
            if(trust==null) {
                audit(command,"RETRY_EXPORT");
                throw missing;
            }
            audit(command,"QUARANTINE_MISSING_EXPORT");
            throw new IllegalArgumentException("HISTORY_QUARANTINED",missing);
        } catch(UncheckedIOException e) {
            audit(command,"RETRY_EXPORT");
            throw e.getCause();
        } catch(IOException e) {
            audit(command,"RETRY_EXPORT");
            throw e;
        }
    }

    // An interrupted losing writer can restart after the winner and its successors were
    // projected. Its terminal disposition must not depend on the export still being online.
    private byte[] replay(String hash,String key) {
        return db.query("""
            select c.state,r.payload from history_capture c left join history_result r using(digest)
            where c.digest=? and c.series::text=? and c.view_name=?
            """,rows->{
                if(!rows.next()) return null;
                check(!"SUPERSEDED".equals(rows.getString(1)),"SUPERSEDED");
                return rows.getBytes(2);
            },hash,key,limits.view.name());
    }

    private byte[] resume(ConsumerRecord<String,String> command,int budget) throws IOException {
        var hash=command.value();
        check(hash!=null && hash.matches("[0-9a-f]{64}") && budget>0,"INVALID_COMMAND");
        var ready=replay(hash,command.key());
        if(ready!=null) return ready;
        byte[] original;
        try(var in=Files.newInputStream(approved.resolve(hash+".json"),LinkOption.NOFOLLOW_LINKS)) {
            original=in.readNBytes(limits.maxBytes+1);
        }
        check(original.length<=limits.maxBytes && digest(original).equals(hash),"PIN_MISMATCH");
        var importer=trust==null?null:new MbdcImport(trust,limits.maxRows);
        var imported=importer==null?null:importer.read(original);
        var job=imported==null?parse(original,HistoryBatch.class):imported.job();
        if(imported==null) check(job.slices().stream().flatMap(s->s.pages().stream())
                .noneMatch(c->MbdcImport.SCOPE.equals(c.scope())),"PRIVATE_EXPORT_REQUIRED");
        check(job.series().toString().equals(command.key()) && job.view()==limits.view,"WRONG_STREAM");
        var index=job.validate(limits.root,limits.maxRows);
        var reference=job.withdraw() ? null : new ReferenceSnapshot(job.references());
        var concurrent=tx.execute(status->{
            lock(job.series());
            if(db.update("update history_capture set attempts=attempts+1 where digest=?",hash)>0)
                return replay(hash,command.key());
            check(db.queryForObject("select count(*) from history_capture where series=? and view_name=? and cause=?",
                    Long.class,job.series(),job.view().name(),job.cause())==0,"CONFLICTING_CAUSE");
            var heads=db.queryForList("""
                select digest,original from history_capture where series=? and view_name=? and state='COMPLETE'
                order by knowledge_at desc limit 1
                """,job.series(),job.view().name());
            check(heads.isEmpty() ? job.predecessor()==null : heads.getFirst().get("digest").equals(job.predecessor()),
                    "WRONG_PREDECESSOR");
            if(!heads.isEmpty()) {
                var previous=(byte[])heads.getFirst().get("original");
                var prior=imported==null?parse(previous,HistoryBatch.class):
                        new MbdcImport(trust,limits.maxRows).predecessor(previous,imported.evidence());
                check(job.knowledge().isAfter(prior.knowledge())
                        && job.revision().path("revisionNumber").asLong()>=prior.revision().path("revisionNumber").asLong()
                        && (job.revisionId().equals(prior.revisionId()) ? job.revision().equals(prior.revision())
                        : job.revision().path("revisionNumber").asLong()>prior.revision().path("revisionNumber").asLong()) && !job.approved().isBefore(prior.approved())
                        && job.market().equals(prior.market()) && job.revision().path("researchDatasetId")
                        .equals(prior.revision().path("researchDatasetId")),"REVISION_ORDER");
            }
            check(db.queryForObject("select count(*) from history_capture where series=? and view_name=?",Long.class,
                    job.series(),job.view().name())<limits.retention,"RETENTION_LIMIT");
            db.update("""
                insert into history_capture(digest,series,view_name,cause,predecessor,dataset,revision,
                    approved_at,knowledge_at,original,state) values(?,?,?,?,?,?::uuid,?,?,?,?, 'STAGING')
                """,hash,job.series(),job.view().name(),job.cause(),job.predecessor(),
                    job.revision().path("researchDatasetId").asText(),job.revisionId(),SourceLedger.ceiling(job.approved()),
                    SourceLedger.ceiling(job.knowledge()),original);
            return null;
        });
        if(concurrent!=null) return concurrent;
        var slices=new ArrayList<>(db.query("select body from history_checkpoint where digest=? order by ordinal",
                (rs,i)->parse(rs.getBytes(1),Checked.class),hash));
        int stop=slices.size()+Math.min(budget,job.slices().size()-slices.size());
        while(slices.size()<stop) {
            int pos=slices.size(), until=pos+Math.min(limits.checkpointEvery,stop-pos);
            for(var a:job.slices().subList(pos,until)) slices.add(job.readSlice(a,index.get(a.constituent()),reference));
            tx.executeWithoutResult(status->{
                // Serialize only this checkpoint with a terminal transition on the same row.
                check(!"SUPERSEDED".equals(db.queryForObject(
                        "select state from history_capture where digest=? for share",String.class,hash)),"SUPERSEDED");
                for(int i=pos;i<until;i++) db.update("""
                    insert into history_checkpoint(digest,ordinal,body) values(?,?,?) on conflict do nothing
                    """,hash,i,bytes(slices.get(i)));
            });
        }
        if(stop<job.slices().size()) return null;
        var value=job.withdraw() ? null : HistoryAnalytics.rebuild(job,slices);
        String state=job.withdraw() ? "WITHDRAWN" : value.bars().stream().noneMatch(HistoryAnalytics.Bucket::usable)
                ? "WITHHELD" : !value.withheld().isEmpty() || value.bars().stream().anyMatch(b->!b.usable())
                ? "PARTIAL" : "RECONSTRUCTED";
        byte[] payload=bytes(new Result("private-history-v1",hash,job.series(),job.view(),job.revisionId(),job.cause(),
                job.predecessor(),job.market(),job.knowledge(),state,value,imported==null?null:imported.evidence()));
        check(payload.length<=limits.maxBytes,"OUTPUT_BUDGET");
        if(imported!=null) importer.current(imported.evidence().journal(),job.knowledge());
        return tx.execute(status->{
            lock(job.series());
            var current=db.queryForList("""
                select digest from history_capture where series=? and view_name=? and state='COMPLETE'
                order by knowledge_at desc limit 1
                """,String.class,job.series(),job.view().name());
            if(!Objects.equals(job.predecessor(),current.isEmpty() ? null : current.getFirst())) {
                var persisted=replay(hash,command.key());
                check(persisted!=null,"SUPERSEDED");
                return persisted;
            }
            db.update("insert into history_result(digest,predecessor,payload) values(?,?,?)",hash,job.predecessor(),payload);
            check(db.update("update history_capture set state='COMPLETE' where digest=? and state='STAGING'",hash)==1,
                    "SUPERSEDED");
            // The winner closes every competing branch, including a writer that never
            // restarts. No scheduling gap between its commit and the losers' retirement.
            db.update("""
                update history_capture set state='SUPERSEDED'
                where series=? and view_name=? and state='STAGING' and predecessor is not distinct from ?
                """,job.series(),job.view().name(),job.predecessor());
            return payload;
        });
    }

    boolean outstanding(String input) {
        return Boolean.TRUE.equals(db.queryForObject("""
            select exists(select 1 from history_result r join history_attempt a using(digest)
            where a.topic=? and a.disposition='COMPLETE' and r.sent_at is null)
            """,Boolean.class,input));
    }

    void project(ConsumerRecord<String,byte[]> record) {
        tx.executeWithoutResult(status->{
            int n=db.update("""
            insert into history_projection(digest,topic,partition_id,position_id,payload)
            select digest,?,?,?,payload from history_result where digest=? and payload=?
            on conflict(digest) do update set digest=excluded.digest where history_projection.payload=excluded.payload
            """,record.topic(),record.partition(),record.offset(),record.key(),record.value());
            check(n==1,"OUTPUT_CONFLICT");
            db.update("update history_result set sent_at=coalesce(sent_at,clock_timestamp()) where digest=?",record.key());
        });
    }

    // Distinct accepted knowledge times strictly increase at database precision. Rank
    // before joining delivery, so pending work (including a withdrawal) still fences reads.
    static final String HEAD_AT="""
            with latest as (
                select digest,original,state from history_capture where series=? and view_name=?
                and knowledge_at<=? and state<>'SUPERSEDED'
                order by knowledge_at desc,created_at desc,digest desc limit 1
            )
            """;

    Optional<byte[]> asOf(UUID series,Instant knowledge) {
        Instant at=knowledge.truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        return db.queryForList(HEAD_AT+"""
            select p.payload from latest c join history_projection p using(digest) join history_result r using(digest)
            where c.state='COMPLETE' and p.payload=r.payload and r.sent_at is not null
            """,byte[].class,series,limits.view.name(),Timestamp.from(at)).stream().findFirst();
    }
}
