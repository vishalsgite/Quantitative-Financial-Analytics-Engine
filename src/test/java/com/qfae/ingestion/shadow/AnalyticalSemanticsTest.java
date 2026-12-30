package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.nio.file.*;
import java.time.*;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static org.junit.jupiter.api.Assertions.*;

class AnalyticalSemanticsTest {
    private static ObjectNode sample() throws Exception {
        return (ObjectNode) JSON.readTree(Files.readAllBytes(Path.of(
                "docs/verification/VYT-E2E-QFAE-14/example-fields.json")));
    }
    private static void validate(ObjectNode sample) {
        AnalyticalSemantics.validate(parse(bytes(sample),AnalyticalContract.Report.class),JSON.createObjectNode());
    }
    private static ObjectNode model(ObjectNode d) { return (ObjectNode)d.at("/observations/6/evidence"); }
    private static ObjectNode option(ObjectNode d) { return (ObjectNode)d.at("/observations/2/evidence"); }
    private static ObjectNode params(ObjectNode d) { return (ObjectNode)model(d).get("parameters"); }
    private static ObjectNode iv(ObjectNode d) { return (ObjectNode)model(d).get("inversion"); }

    @Test void publishedReviewMutationsAreRejectedByProducerAndReceipt() throws Exception {
        var before=sample();
        validate(before);
        var mutations=List.<Consumer<ObjectNode>>of(
                d->model(d).put("option",d.at("/observations/3/identity").asText()),
                d->model(d).put("spot",model(d).get("option").asText()),
                d->model(d).put("option",d.at("/observations/6/identity").asText()),
                d->params(d).put("strike",26000),d->iv(d).put("impliedVolatility",.78),
                d->params(d).put("time",-1),d->iv(d).put("targetPremium",-150),
                d->params(d).put("call",false),d->d.put("disposition","WITHHELD"),
                d->{d.put("available",d.get("market").asText());
                    for(String key:List.of("projected","acknowledged","calculated"))
                        ((ObjectNode)d.get("delivery")).put(key,d.get("market").asText());},
                d->option(d).put("unit","CONTRACTS"),
                d->((ObjectNode)d.at("/observations/3/evidence/fields")).put("OI",-1),
                d->((ObjectNode)d.at("/observations/2/evidence/fields")).put("PRICE",149.999),
                d->((ObjectNode)d.at("/observations/6/evidence/greeks")).put("theta",0),
                d->((ObjectNode)d.at("/observations/2/evidence/target")).put("lotSize",0));
        for(var mutation:mutations) {
            var candidate=before.deepCopy();
            mutation.accept(candidate);
            assertThrows(IllegalArgumentException.class,()->validate(candidate));
            assertThrows(IllegalArgumentException.class,()->AnalyticalDelivery.verify(bytes(before),bytes(candidate)));
        }
        assertTrue(AnalyticalSemantics.validValue("OI",BigDecimal.ZERO,null));
        assertTrue(AnalyticalSemantics.validValue("VOLUME",BigDecimal.ZERO,null));
        assertFalse(AnalyticalSemantics.validValue("VOLUME",new BigDecimal("0.5"),null));
    }
    @Test void correctUnitsWithoutTheCorrectRevisionStillFail() throws Exception {
        var before=sample();
        var change=before.deepCopy();
        ((ObjectNode)option(change).get("target")).put("specVersion","replacement");
        assertThrows(IllegalArgumentException.class,()->AnalyticalDelivery.verify(bytes(before),bytes(change)));
        AnalyticalDelivery.verify(bytes(before),bytes(before.deepCopy()));
    }
    @Test void retryBudgetCannotExtendBusinessDeadline() {
        Instant t=Instant.EPOCH;
        assertEquals(t.plusSeconds(3),CausalCutControl.automaticAttempt(t,t.plusSeconds(25),false));
        assertEquals(t.plusSeconds(6),CausalCutControl.automaticAttempt(t,t.plusSeconds(25),true));
        assertEquals(t.plusSeconds(4),CausalCutControl.automaticAttempt(t,t.plusSeconds(8),true));
        assertEquals(t.plusNanos(1),CausalCutControl.automaticAttempt(t,t.plusNanos(1),true));
    }
    @Test void jointShapeRequiresItsOwnIdentificationAndAllMembers() throws Exception {
        var sample=sample();
        var rows=sample.withArray("observations");
        rows.removeAll();
        var report=JSON.createObjectNode().put("digest",sample.get("digest").asText());
        var data=report.putObject("reconstruction");
        var chain=data.putArray("chains").addObject().put("end",sample.get("market").asText());
        var leg=chain.putArray("options").addObject().put("bar","option");
        var cut=data.putObject("volatility").putArray("surfaces").addObject()
                .put("status","FITTED").put("at",sample.get("market").asText());
        var curve=cut.putObject("fit").putArray("curves").addObject();
        var at=Instant.parse(sample.get("market").asText());
        var expiry=at.plusSeconds(3600).toString();
        curve.putObject("data").put("expiry",expiry);
        curve.putObject("svi").put("identified",true);
        var joint=curve.putObject("ssvi").put("identified",false).put("status","FITTED");
        curve.putObject("shape").put("slope",-.10);
        var obs=rows.addObject().put("identity","option").put("usage","DERIVED")
                .put("financialEvidence",true).put("status","COMPLETE");
        obs.putObject("evidence").put("expiry",expiry).put("start",at.minusSeconds(60).toString())
                .put("end",at.toString()).putObject("contract").put("canonicalId","contract");
        var limits=new HistoryWorker.Limits(java.util.UUID.randomUUID(),HistoryBatch.View.AS_KNOWN,100000,20,1,1);
        var job=JSON.createObjectNode();
        job.putObject("advanced").put("premium","CLOSE");
        for(int trial=0;trial<3;trial++) {
            joint.put("identified",trial!=0);
            if(trial==2) leg.put("bar","missing");
            var committed=bytes(report);
            sample.put("resultHash",digest(committed));
            var response=JSON.readTree(AnalyticalValues.extract(parse(bytes(sample),AnalyticalContract.Report.class),
                    committed,job,limits));
            assertEquals(trial==1?1:0,response.get("values").size());
            if(trial==1) assertEquals(-.10,response.at("/values/0/value").doubleValue());
        }
    }
}
