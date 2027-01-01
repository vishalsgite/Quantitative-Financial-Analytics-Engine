package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;

import static com.qfae.ingestion.shadow.DhanReference.*;

/** Private input projection. Invoked in the same transaction as the physical position proof. */
final class SourceLedger {
    private final JdbcTemplate jdbc;
    private final ObjectMapper json;
    private final String policy;

    record Plan(ProviderPolicy policy, ChainCutAnalytics.Display display, java.util.List<ProviderFields.Link> links) {
        Plan {
            links = java.util.List.copyOf(links);
            require(policy != null && display != null && links.size() <= policy.maxInputs()
                    && policy.mode() != ProviderPolicy.Mode.KITE_ONLY
                    && policy.rules().stream().flatMap(r -> r.priority().stream())
                    .anyMatch(c -> c.provider() == ProviderFields.Provider.DHAN));
        }
    }
    private final Plan plan;

    SourceLedger(JdbcTemplate jdbc, ObjectMapper base, String policy) {
        this(jdbc,base,policy,null);
    }

    SourceLedger(JdbcTemplate jdbc, ObjectMapper base, String policy, Plan plan) {
        this.plan = plan;
        this.jdbc = jdbc;
        this.json = ShadowConfiguration.codec(base).configure(
                com.fasterxml.jackson.databind.cfg.JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES,false);
        this.policy = policy;
    }

    record Entry(String id, String stream, String parent, String kind, Instant available,
                 UUID canonical, JsonNode projection) {}

    // Receipt of the notice is separate from restoration or an upstream publisher grant.
    record NoticeReceipt(String id,String stream,String kind,
                         String predecessor,Instant available,Instant captured,String content,boolean superseded) {}

    Optional<NoticeReceipt> noticeReceipt(String id,Instant asOf) {
        var cut=Timestamp.from(asOf.truncatedTo(java.time.temporal.ChronoUnit.MICROS));
        return jdbc.query("""
                select n.event_key,n.stream_key,n.kind,n.predecessor,n.available_at,n.captured_at,e.wire,
                    exists(select 1 from shadow_source_invalidations s where s.predecessor=n.event_key
                           and s.captured_at<=? and s.available_at<=?)
                from shadow_source_invalidations n
                join shadow_input_evidence e using(event_key)
                where n.event_key=? and n.available_at<=? and n.captured_at<=?
                  and exists(select 1 from shadow_input_position p where p.event_key=n.event_key)
                """,(r,i)->new NoticeReceipt(r.getString(1),r.getString(2),r.getString(3),
                r.getString(4),r.getTimestamp(5).toInstant(),r.getTimestamp(6).toInstant(),
                HistoryWorker.digest(r.getString(7).getBytes(java.nio.charset.StandardCharsets.UTF_8)),r.getBoolean(8)),
                cut,cut,id,cut,cut).stream().findFirst();
    }

    /** Require a single configured publisher on the independently ACL-restricted source topic.
     * Body identity is checked against an explicit issuer grant. Neither creates analytical authority. */
    void authorizedNotice(ConsumerRecord<String,String> record, String publisher) {
        var headers = record.headers().headers("mbdc.publisher.v1").iterator();
        require(publisher.matches("[A-Za-z0-9_.-]{1,96}") && headers.hasNext()
                && java.util.Arrays.equals(headers.next().value(),
                        publisher.getBytes(java.nio.charset.StandardCharsets.US_ASCII)) && !headers.hasNext());
        accept(0,record);
        jdbc.update("""
                INSERT INTO shadow_notice_origin(topic,partition_id,physical_offset,publisher)
                VALUES(?,?,?,?)
                """,record.topic(),record.partition(),record.offset(),publisher);
    }

    void accept(int schema, ConsumerRecord<String,String> record) {
        try {
            JsonNode doc = json.readTree(record.value());
            Entry item;
            if (schema == 0) item = notice(doc, record.key(), policy);
            else {
                DhanReference d = DhanReference.decode(doc,schema,record.key());
                com.fasterxml.jackson.databind.node.ObjectNode evidence = json.valueToTree(d);
                if (plan != null) {
                    var tick = doc.at("/binding/instrument/tickSize");
                    var received = Instant.now();
                    evidence.put("consumerReceivedAt",received.toString());
                    evidence.put("providerPlan",CutIdentity.hash(plan));
                    evidence.put("providerMode",plan.policy().mode().name());
                    evidence.set("financial",json.valueToTree(ProviderFields.evidence(d,
                            tick.isNumber() ? tick.decimalValue() : null,plan.display())));
                    evidence.set("decisions",json.valueToTree(ProviderFields.referenceDecisions(
                            d,doc,received,plan)));
                }
                item = new Entry("dhan/" + d.delivery(), record.key(), null, "DHAN/" + d.product(),
                        d.known(), d.canonical(), evidence);
            }
            persist(record,item);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Unreadable input envelope");
        }
    }

    private void persist(ConsumerRecord<String,String> r, Entry e) {
        jdbc.queryForObject("SELECT pg_advisory_xact_lock(hashtextextended(?,11))::text",String.class,e.stream);
        var saved = jdbc.queryForList("SELECT wire FROM shadow_input_evidence WHERE event_key=?",String.class,e.id);
        if (saved.isEmpty()) {
            if (!e.kind.startsWith("DHAN/")) predecessor(e);
            jdbc.update("""
                    INSERT INTO shadow_input_evidence(event_key,stream_key,predecessor,kind,canonical,available_at,
                                                       wire,evidence,body) VALUES (?,?,?,?,?,?,?,?::jsonb,?::jsonb)
                    """, e.id,e.stream,e.parent,e.kind,e.canonical,ceiling(e.available),
                    r.value(),e.projection.toString(),r.value());
        } else require(saved.getFirst().equals(r.value()));
        jdbc.update("""
                INSERT INTO shadow_input_position(topic,partition_id,physical_offset,event_key,broker_time_ms)
                VALUES (?,?,?,?,?)
                """,r.topic(),r.partition(),r.offset(),e.id,r.timestamp() < 0 ? null : r.timestamp());
    }

    // PostgreSQL stores microseconds and JDBC rounds. A rounded-down timestamp can
    // expose a future observation. Keep exact nanos in wire and compare those on reads.
    static Timestamp ceiling(Instant instant) {
        return Timestamp.from(instant.plusNanos((1000-instant.getNano()%1000)%1000));
    }

    private void predecessor(Entry e) {
        var prior = jdbc.queryForList("""
                SELECT event_key,kind,body::text AS raw,canonical,body ->> 'revision' AS rev,
                       body #>> '{request,source}' AS origin, body #>> '{request,token}' AS token,
                       body #>> '{request,bucket}' AS bucket, body #>> '{review,original_hash}' AS original
                FROM shadow_input_evidence p WHERE stream_key=? AND NOT EXISTS
                    (SELECT FROM shadow_input_evidence n WHERE n.predecessor=p.event_key)
                """,e.stream);
        if (e.parent == null) {
            require(prior.isEmpty());
            return;
        }
        require(prior.size() == 1);
        var p = prior.getFirst();
        require(e.kind.equals(p.get("kind")) && e.parent.equals(p.get("event_key"))
                && java.util.Objects.equals(e.canonical,p.get("canonical")));
        JsonNode body;
        try { body = json.readTree((String)p.get("raw")); }
        catch (JsonProcessingException ex) { throw new IllegalStateException("Invalid retained notice",ex); }
        Instant previous = switch (e.kind) {
            case "SESSION_STATUS" -> NoticeContract.instant(body.get("status"),"known_at");
            case "CALENDAR_REVISION" -> NoticeContract.instant(body.get("schedule"),"known_at");
            default -> NoticeContract.instant(body,"availableAt");
        };
        require(e.available.isAfter(previous) || p.get("rev") != null && e.available.equals(previous));
        NoticeContract.successor(e.kind,body,e.projection);
        if (p.get("rev") != null) {
            var request = e.projection.path("request");
            require(Integer.parseInt((String)p.get("rev")) + 1L == integer(e.projection.path("revision"))
                    && text(request,"source").equals(p.get("origin")) && text(request,"bucket").equals(p.get("bucket"))
                    && request.path("token").asText().equals(p.get("token"))
                    && text(e.projection.path("review"),"original_hash").equals(p.get("original")));
        }
    }

    private static void validateBar(String kind, JsonNode request, JsonNode bar) {
        boolean fixed = kind.equals("HISTORY");
        Instant start = Instant.parse(text(request,"bucket"));
        Instant end = Instant.parse(text(bar,"bucketEndTime"));
        require(start.equals(Instant.parse(text(bar,"bucketStartTime"))) && start.isBefore(end)
                && integer(request.path("token")) == integer(bar.path(fixed?"providerInstrumentToken":"instrumentToken")));
        if (fixed) {
            require(uuid(request,"canonical").equals(uuid(bar,"canonicalInstrumentId"))
                    && text(request,"source").equals(text(bar,"provider"))
                    && !Instant.parse(text(request,"published")).isBefore(end));
        } else {
            require("KITE".equals(text(request,"source")) && "ONE_MINUTE".equals(text(bar,"timeFrame"))
                    && end.equals(start.plusSeconds(60)) && bar.path("isClosed").isBoolean()
                    && bar.get("isClosed").booleanValue() && bar.path("isSynthetic").isBoolean()
                    && !bar.get("isSynthetic").booleanValue() && integer(bar.path("tickCount"))>0);
        }
        for (var field : Set.of("low","open","close","high"))
            require(bar.path(field).isNumber() && bar.get(field).decimalValue().signum() > 0);
        var open = bar.get("open").decimalValue();
        var close = bar.get("close").decimalValue();
        require(bar.get("low").decimalValue().compareTo(open.min(close))<=0
                && bar.get("high").decimalValue().compareTo(open.max(close))>=0);
        integer(bar.path("volume"));
        if (bar.hasNonNull("openInterest")) integer(bar.get("openInterest"));
    }

    private static UUID uuid(JsonNode doc, String name) {
        String raw = text(doc,name);
        UUID id=UUID.fromString(raw);
        require(raw.equals(id.toString()));
        return id;
    }

    static Entry notice(JsonNode doc, String stream, String policy) {
        require(integer(doc.path("schemaVersion")) == 1 && text(doc,"continuity").equals("UNPROVEN"));
        String id = uuid(doc,"id").toString();
        String kind = text(doc,"kind");
        NoticeContract.authority(doc,kind.equals("HISTORY") || kind.equals("QUARANTINE"));
        UUID canonical = null;
        Instant available;
        String parent = null;
        switch (kind) {
            case "COVERAGE_UNCONFIRMED" -> {
                require("GATEWAY".equals(text(doc,"scope")) && stream.equals("gateway/" + integer(doc.path("generation"))) && doc.path("missingCount").isNull());
                available = Instant.parse(text(doc,"until"));
                require(!available.isBefore(Instant.parse(text(doc,"from"))));
            }
            case "SESSION_STATUS", "CALENDAR_REVISION" -> {
                boolean day = kind.equals("CALENDAR_REVISION");
                var n = doc.path(day ? "schedule" : "status");
                String previous = day ? "prior" : "predecessor";
                if (n.hasNonNull(previous)) parent = uuid(n,previous).toString();
                if (n.hasNonNull("canonical")) canonical = uuid(n,"canonical");
                available = Instant.parse(text(n,"known_at"));
                NoticeContract.status(n,day,parent==null);
                require(id.equals(text(n,day ? "id" : "event_id")) && !text(n,"evidence").isBlank()
                        && (day ? canonical != null && stream.equals("day/" + canonical + "/" + text(n,"day"))
                        : stream.equals("status/" + uuid(n,"incident"))));
            }
            case "HISTORY", "QUARANTINE" -> {
                var request = doc.path("request");
                var decision = doc.path("review");
                String root = uuid(doc,"root").toString();
                long revision = integer(doc.path("revision"));
                canonical = uuid(request,"canonical");
                available = Instant.parse(text(doc,"availableAt"));
                String action = text(doc,"action");
                boolean withdraw = action.equals("WITHDRAW");
                require(revision > 0 && (withdraw ? revision > 1 : action.equals("REPLACE") && doc.path("bar").isObject())
                        && policy.equals(text(doc,"policy")) && stream.equals("review/" + root)
                        && !text(decision,"actor").equals(text(decision,"submitter"))
                        && text(decision,"action").equals(withdraw ? "WITHDRAW" : "APPROVE")
                        && !available.isBefore(Instant.parse(text(decision,"decided_at")))
                        && !available.isBefore(Instant.parse(text(request,"received")))
                        && !text(decision,"evidence").isBlank() && !text(decision,"reason").isBlank()
                        && integer(request.path("token")) > 0 && kind.equals(text(request,"purpose")));
                for (String name : Set.of("id","root","predecessor")) require(text(doc,name).equals(text(request,name)));
                for (String name : Set.of("original_hash","replacement_hash"))
                    require(text(decision,name).matches("[0-9a-f]{64}"));
                NoticeContract.review(doc,kind,withdraw);
                if (withdraw) require(!doc.hasNonNull("bar"));
                else validateBar(kind,request,doc.path("bar"));
                String predecessor = uuid(doc,"predecessor").toString();
                if (revision == 1) require(root.equals(predecessor));
                else parent = predecessor;
            }
            default -> throw new IllegalArgumentException("Unsupported notice");
        }
        return new Entry(id,stream,parent,kind,available,canonical,doc);
    }
}
