package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Run independently on the parent and release jars with synthetic handoff files only. */
public final class LedgerWitness {
    static final ObjectMapper json=ShadowConfiguration.codec(new ObjectMapper().findAndRegisterModules());
    static void probe(String test,String key, ObjectNode node) {
        try {
            SourceLedger.notice(node,key,"KITE-FIRST/fixture-1");
            System.out.println(test+" ACCEPT");
        } catch (RuntimeException e) { System.out.println(test+" REJECT"); }
    }

    public static void main(String[] args) throws Exception {
        var dir=Path.of(args[0]);
        var gap=(ObjectNode)json.readTree(Files.readAllLines(dir.resolve("interruption.jsonl")).getFirst());
        var key="gateway/"+gap.path("generation").asText();
        probe("original gap",key,gap);
        for(String val:List.of("true","false","null","\"false\"","1","{}"))
            probe("operational "+val,key,gap.deepCopy().set("analyticsEligible",json.readTree(val)));
        var q=(ObjectNode)json.readTree(Files.readAllLines(dir.resolve("quarantine.jsonl")).getFirst());
        String stream="review/"+q.path("root").asText();
        probe("quarantine",stream,q);
        var copy=q.deepCopy();
        ((ObjectNode)copy.path("request")).put("cumulative",7777777);
        probe("mutated cumulative",stream,copy);
        var fixed=(ObjectNode)json.readTree(Files.readAllLines(dir.resolve("history.jsonl")).getFirst());
        stream="review/"+fixed.path("root").asText();
        var altered=fixed.deepCopy();
        ((ObjectNode)altered.path("review")).put("id",UUID.randomUUID().toString());
        probe("wrong approval",stream,altered);
        var invalid=fixed.deepCopy();
        invalid.remove("currentQuoteEligible");
        probe("missing review flag",stream,invalid);
        var halt=(ObjectNode)json.readTree(Files.readAllLines(dir.resolve("status.jsonl")).getFirst());
        ((ObjectNode)halt.path("status")).put("action","RESUME");
        probe("orphan resume","status/"+halt.at("/status/incident").asText(),halt);
        if(!args[1].matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test")) throw new AssertionError();
        var db=new JdbcTemplate(new DriverManagerDataSource(args[1]+"?currentSchema="+args[2],"postgres",""));
        var at=Instant.now().plusSeconds(100).truncatedTo(java.time.temporal.ChronoUnit.SECONDS).plusNanos(101);
        var start=at.minusSeconds(60);
        gap.put("from",start.toString()).put("until",at.toString());
        new SourceLedger(db,json,"test").accept(0,new ConsumerRecord<>("e",0,0,key,gap.toString()));
        for (int nanos:List.of(-1,0,1)) {
            var cut=at.plusNanos(nanos);
            boolean invalidated=db.queryForObject("SELECT shadow_source_impacted(?::jsonb,?::bigint,?::int)",
                    Boolean.class,json.createObjectNode().put("eventAt",start.plusSeconds(1).toString()).toString(),
                    cut.getEpochSecond(),cut.getNano());
            System.out.println("cut "+nanos+"ns impacted="+invalidated);
        }
        System.out.println("SQL receipt "+db.queryForObject("SELECT available_at FROM shadow_input_evidence",java.sql.Timestamp.class).toInstant()+" wire "+at);
    }
}
