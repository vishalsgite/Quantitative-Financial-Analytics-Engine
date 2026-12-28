package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.qfae.volatility.realized.PointInTimeVolatility;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import static com.qfae.ingestion.shadow.HistoricalReplay.*;

/**
 * Process exactly one committed cause per locked target. Nothing in this path
 * can change a quote, move a market cut or issue a managed reference lease.
 */
final class RevisionQueue {
    record Plan(ReferenceSnapshot.Manifest reference, PointInTimeVolatility.Request request,
                List<Row> originals, List<Pin> approvals, String segment, Map<Instant,UUID> roots) {
        Plan {
            var expected = request.expected().stream().map(PointInTimeVolatility.Slot::start).toList();
            if (expected.size()!=originals.size() || approvals.size()!=originals.size()
                    || !expected.containsAll(roots.keySet()) || new HashSet<>(roots.values()).size()!=roots.size())
                throw new IllegalArgumentException("Invalid original population");
            for (Row row : originals) {
                boolean index = row.binding().product()==CanonicalObservation.Product.SPOT;
                if (row.action()!=Action.ORIGINAL || !row.binding().canonicalId().equals(request.instrument())
                        || !(index ? "NSE_EQUITY" : "NSE_FNO").equals(segment))
                    throw new IllegalArgumentException("Invalid replay binding");
            }
        }
    }
    private record Job(UUID target,String cause,String notice,String family,String original,
                       String input,Instant known,UUID previous) {}
    private record Head(JsonNode document, String decision, Instant captured, Instant approved, String proof) {}
    private record Outcome(String status,String reason,Run replay) {}

    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final ObjectMapper json;

    RevisionQueue(JdbcTemplate db, TransactionTemplate tx, ObjectMapper base) {
        this.db=db;
        this.tx=tx;
        json=ShadowConfiguration.codec(base).enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
                .configure(com.fasterxml.jackson.databind.cfg.JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES,false);
    }

    private static Instant instant(BigDecimal nanos) {
        return Instant.EPOCH.plusNanos(nanos.longValueExact());
    }

    private JsonNode read(String value) {
        try { return json.readTree(value); }
        catch (JsonProcessingException ex) { throw new IllegalArgumentException("Unreadable evidence"); }
    }

    boolean calculate() {
        return Boolean.TRUE.equals(tx.execute(transaction -> {
            List<Job> jobs=db.query("""
                SELECT t.target,p.cause,p.notice_key,t.family,t.original::text,w.plan,
                       greatest(p.known_ns,last.knowledge_ns),last.revision_id
                FROM shadow_pending_revision p JOIN shadow_result_target t ON t.target=p.target
                LEFT JOIN shadow_research_plan w ON w.id=t.target
                LEFT JOIN LATERAL (SELECT revision_id,knowledge_ns FROM shadow_private_revision
                        WHERE target=t.target ORDER BY seq DESC LIMIT 1) last ON true
                WHERE p.known_ns<=extract(epoch FROM statement_timestamp())*1000000000
                ORDER BY p.known_ns,p.ordinal,p.cause,t.target
                LIMIT 1 FOR UPDATE OF t SKIP LOCKED
                """, (rs,i) -> new Job(rs.getObject(1,UUID.class),rs.getString(2),rs.getString(3),
                        rs.getString(4),rs.getString(5),rs.getString(6),instant(rs.getBigDecimal(7)),
                        rs.getObject(8,UUID.class)));
            if (jobs.isEmpty()) return false;
            Job job=jobs.getFirst();
            // A concurrent commit can predate acquisition of the row lock.
            if (!db.queryForObject("""
                SELECT (SELECT revision_id FROM shadow_private_revision WHERE target=?
                         ORDER BY seq DESC LIMIT 1) IS NOT DISTINCT FROM ?::uuid
                """,Boolean.class,job.target,job.previous)) return false;
            apply(job);
            return true;
        }));
    }

    private void apply(Job job) {
        var id=CutIdentity.id("private-dependency-v1",job.target,job.previous,job.cause,job.known);
        var body=json.createObjectNode().put("schemaVersion",1).put("target",job.target.toString())
                .put("family",job.family).put("revisionId",id.toString()).put("cause",job.cause)
                .put("knowledgeCut",job.known.toString()).put("liveEligible",false);
        body.set("original",read(job.original));
        body.put("predecessor",job.previous!=null ? job.previous.toString() :
                job.family.equals("WINDOW") ? null : job.target.toString());
        if (job.notice!=null) evidence(job,body);
        Outcome result;
        try {
            result=job.input==null ? new Outcome("WITHDRAWN","FRESH_CERTIFIED_CUT_REQUIRED",null) :
                    rebuild(json.readValue(job.input,Plan.class),job);
        } catch (JsonProcessingException | IllegalArgumentException ex) {
            result=new Outcome("REJECTED","INVALID_ANALYTICAL_INVENTORY",null);
        }
        body.put("status",result.status).put("reason",result.reason)
                .put("effect",result.status.equals("RECALCULATED") ? "REPLACE" : "WITHDRAW");
        if (job.input!=null) body.put("formula",PointInTimeVolatility.VERSION);
        if (result.replay!=null) body.set("run",json.valueToTree(result.replay));
        db.update("""
                INSERT INTO shadow_private_revision(target,revision_id,previous_id,cause,notice_key,
                                                      status,knowledge_ns,payload)
                VALUES (?,?,?,?,?,?,?,?::jsonb)
                """,job.target,id,job.previous,job.cause,job.notice,result.status,
                BigDecimal.valueOf(job.known.getEpochSecond()).movePointRight(9).add(BigDecimal.valueOf(job.known.getNano())),
                body.toString());
    }

    private void evidence(Job job,ObjectNode body) {
        String notice=db.queryForObject("""
                SELECT jsonb_build_object('id',n.event_key,'kind',n.kind,'parent',n.predecessor,
                        'root',n.body->'root','policy',n.body->'policy','approval',n.body->'review',
                        'sourceDigest',encode(sha256(convert_to(n.wire,'UTF8')),'hex'),
                        'grant',to_jsonb(g),'position',(
                            SELECT to_jsonb(p) FROM shadow_input_position p WHERE p.event_key=n.event_key
                            ORDER BY topic,partition_id,physical_offset LIMIT 1))::text
                FROM shadow_input_evidence n LEFT JOIN shadow_research_review g
                  ON g.event_key=n.event_key AND g.plan_id=? AND 'decision/'||g.grant_id=?
                WHERE n.event_key=?
                """,String.class,job.target,job.cause,job.notice);
        body.set("notice",read(notice));
    }

    // Use only causes already materialized and this one. Cold replay must not
    // incorporate a later grant just because it was present during recovery.
    private List<Head> heads(Job job) {
        return db.query("""
                WITH applied AS (
                    SELECT cause FROM shadow_private_revision WHERE target=?
                    UNION ALL SELECT ?::text
                ), active AS (
                    SELECT n.* FROM shadow_input_evidence n JOIN applied a ON a.cause='notice/'||n.event_key
                )
                SELECT n.wire,g.verdict,n.captured_at,g.recorded_at,g.grant_id
                FROM active n LEFT JOIN (
                    SELECT r.* FROM shadow_research_review r JOIN applied a ON a.cause='decision/'||r.grant_id
                    WHERE plan_id=?
                ) g ON g.event_key=n.event_key
                WHERE NOT EXISTS (SELECT FROM active child WHERE child.predecessor=n.event_key)
                ORDER BY n.event_key
                """,(rs,i) -> {
                    Timestamp approved=rs.getTimestamp(4);
                    return new Head(read(rs.getString(1)),rs.getString(2),rs.getTimestamp(3).toInstant(),
                            approved==null ? null : approved.toInstant(),rs.getString(5));
                },job.target,job.cause,job.target);
    }

    private Outcome rebuild(Plan plan,Job job) {
        var rows=new ArrayList<>(plan.originals);
        var pins=new ArrayList<>(plan.approvals);
        var window=plan.request;
        var base=new HistoricalReplay(plan.reference,pins,rows).calculate(Mode.AS_KNOWN,window);
        if (!base.availableForResearch())
            return new Outcome("UNRESOLVED_DEPENDENCY","MISSING_OR_UNAUTHORIZED_BASE",null);
        var heads=heads(job);
        if (heads.isEmpty())
            return new Outcome("RECALCULATED","ORIGINAL_AS_KNOWN",base);
        for (Head head : heads) {
            var doc=head.document;
            if (!"REPLACE".equals(doc.path("action").textValue()))
                return new Outcome("WITHDRAWN",doc.get("kind").textValue(),null);
            if (head.approved==null)
                return new Outcome("WITHHELD","INDEPENDENT_GRANT_REQUIRED",null);
            if (!"APPROVE".equals(head.decision))
                return new Outcome("REJECTED","ANALYTICAL_REVIEW_DENIED",null);
            var request=doc.get("request");
            var start=Instant.parse(request.get("bucket").textValue());
            var row=plan.originals.stream().filter(x->x.start().equals(start)).findFirst().orElse(null);
            var bar=doc.get("bar");
            if (row==null || !UUID.fromString(doc.get("root").textValue()).equals(plan.roots.get(start))
                    || !row.calendarVersion().equals(doc.get("calendar").textValue())
                    || !"KITE".equals(request.get("source").textValue())
                    || row.binding().providerToken()!=request.get("token").longValue()
                    || !window.instrument().toString().equals(request.get("canonical").textValue())
                    || !row.end().equals(Instant.parse(bar.get("bucketEndTime").textValue())))
                return new Outcome("UNRESOLVED_DEPENDENCY","UNMATCHED_SOURCE_VERSION",null);
            var observation=new OhlcBarObservation(row.binding().providerToken(),row.bar().timeframeCode(),
                    start,row.end(),bar.get("open").decimalValue(),bar.get("high").decimalValue(),
                    bar.get("low").decimalValue(),bar.get("close").decimalValue(),bar.get("volume").longValue(),true,false);
            var source=Instant.parse(doc.get("availableAt").textValue());
            // Rebuild from the immutable original and the current reviewed head.
            // The complete ordered decision and review history is in the revision chain.
            var revised=new Row(UUID.fromString(doc.get("id").textValue()),row.id(),Action.REPLACE,row.master(),
                    row.dataset(),row.binding(),start,row.end(),row.calendarVersion(),row.frame(),source,
                    source.isAfter(head.captured) ? source : head.captured,observation,
                    bar.hasNonNull("openInterest") ? bar.get("openInterest").longValue() : null);
            rows.add(revised);
            pins.add(new Pin(revised.id(),revised.digest(),window.referenceGeneration(),head.proof,head.approved));
        }
        var run=new HistoricalReplay(plan.reference,pins,rows).corrected(window,job.known);
        return run.availableForResearch() ? new Outcome("RECALCULATED","APPROVED_RESEARCH_ONLY",run) :
                new Outcome("UNRESOLVED_DEPENDENCY","INCOMPLETE_RECONSTRUCTION",null);
    }

    boolean seal(String topic) {
        return Boolean.TRUE.equals(tx.execute(status -> db.update("""
                WITH next AS (
                    SELECT r.*,clock_timestamp() AS seen FROM shadow_private_revision r
                    WHERE NOT EXISTS(SELECT FROM shadow_private_delivery d WHERE d.revision_id=r.revision_id)
                    ORDER BY r.seq LIMIT 1 FOR UPDATE
                )
                INSERT INTO shadow_private_delivery(revision_id,available_at,topic,wire)
                SELECT revision_id,seen,?,(payload || jsonb_build_object(
                    'calculatedAt',computed_at,'durableAvailability',seen))::text FROM next
                ON CONFLICT DO NOTHING
                """,topic)==1));
    }

    @FunctionalInterface interface Sink { Receipt send(String topic, String key, String wire); }
    record Receipt(int partition,long offset) {}

    boolean deliver(Sink sink) {
        return Boolean.TRUE.equals(tx.execute(status -> {
            var pending=db.queryForList("""
                    SELECT r.target,d.revision_id,d.topic,d.wire FROM shadow_private_delivery d
                    JOIN shadow_private_revision r USING(revision_id)
                    WHERE d.sent_at IS NULL AND NOT EXISTS (
                        SELECT FROM shadow_private_revision p LEFT JOIN shadow_private_delivery old USING(revision_id)
                        WHERE p.target=r.target AND p.seq<r.seq AND old.sent_at IS NULL)
                    ORDER BY r.seq LIMIT 1 FOR UPDATE OF d SKIP LOCKED
                    """);
            if (pending.isEmpty()) return false;
            var row=pending.getFirst();
            var ack=sink.send((String)row.get("topic"),row.get("target").toString(),(String)row.get("wire"));
            db.update("""
                    UPDATE shadow_private_delivery SET sent_at=clock_timestamp(),partition_id=?,record_offset=?
                    WHERE revision_id=? AND sent_at IS NULL
                    """,ack.partition,ack.offset,row.get("revision_id"));
            return true;
        }));
    }
}
