package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;
import static com.qfae.pricing.research.Models.*;
import static com.qfae.pricing.research.Models.Family.*;
import static com.qfae.ingestion.shadow.ResearchPortfolio.shifted;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.PortfolioTest.*;

class ResearchIsolationTest {
    static HistoryBatch settled(int count) {
        return change(ResearchTest.job(0,null),x->{
            var p=nodeAt(x,"/portfolio");
            p.putArray("cuts").add(END.toString());
            p.putObject("hedges");
            p.putArray("portfolios").add(JSON.<JsonNode>valueToTree(
                    definition("expired",Portfolio.Template.CALL,order(1,2,1,150)))).add(JSON.<JsonNode>valueToTree(
                    definition("combo",Portfolio.Template.CALL_CALENDAR,order(1,2,-1,150),order(2,17,1,300))));
            var paths=p.putArray("scenarios");
            for(int i=0;i<count;i++) paths.add(JSON.<JsonNode>valueToTree(path("path"+i,60,i,0,GammaProfile.Motion.FIXED_IV,Map.of())));
            nodeAt(x,"/research").putArray("cuts").add(END.toString());
        });
    }
    static HistoryBatch law(boolean extra) {
        var research=ResearchTest.job(0,null).research();
        return change(SharedForwardTest.sample(24000,24240,0),x->{
            var p=nodeAt(x,"/portfolio");
            p.putArray("portfolios").add(JSON.<JsonNode>valueToTree(definition("single",Portfolio.Template.CALL,order(1,2,1,300))));
            p.putArray("scenarios").add(JSON.<JsonNode>valueToTree(path("down",0,0,-.08,GammaProfile.Motion.FIXED_IV,Map.of())));
            nodeAt(p,"/scenarios/0").put("rate",0);
            x.set("research",JSON.valueToTree(research));
            var r=nodeAt(x,"/research");
            r.putArray("cuts").add(p.at("/cuts/0"));
            r.putArray("families").add("MERTON");
            r.putArray("stress").add("MERTON");
            r.remove("validation");
            var q=nodeAt(r,"/law");
            q.remove("kou"); q.remove("sabr");
            if(extra) nodeAt(q,"/heston").put("v0",.0025);
            else q.remove("heston");
        });
    }

    @Test void cashSurvivesWithoutPhantomContracts() {
        for(int n:List.of(0,1,4)) {
            var input=settled(n);
            var r=replay(input);
            var ledger=r.portfolio().results().getFirst().ledger();
            assertEquals(-9750,ledger.realized().intValueExact());
            assertNotNull(ledger.incurred());
            var rows=r.research().cuts().getFirst().packages();
            assertEquals("SETTLED",rows.getFirst().status());
            assertEquals(r.portfolio().results().getFirst().revision(),rows.getFirst().source());
            assertTrue(rows.getFirst().stresses().isEmpty());
            assertTrue(rows.getFirst().jointOptionValues().isEmpty());
            assertEquals("PARTIALLY_SETTLED",rows.getLast().status());
            assertEquals((1+n)*2,rows.getLast().stresses().size());
            assertFalse(rows.getLast().jointOptionValues().isEmpty());
            var off=replay(change(input,x->x.remove("research")));
            assertEquals(off.portfolio(),r.portfolio());
            assertArrayEquals(bytes(rows),bytes(replay(parse(bytes(input),HistoryBatch.class)).research().cuts().getFirst().packages()));
        }
    }
    @Test void correctedFinalAndSurvivingCalendar() {
        var j=settled(1);
        var amended=change(j,x->nodeAt(x,"/exchange/frames/2/published/0").put("value",25050));
        var r=replay(amended);
        var settled=r.portfolio().results().getFirst();
        assertEquals(65*(25050-24850-150),settled.ledger().realized().intValueExact());
        assertNotEquals(settled.revision(),replay(j).portfolio().results().getFirst().revision());
        var withdrawn=change(j,x->nodeAt(x,"/exchange/frames/2/published/0/proof").put("withdrawn",true));
        assertNull(replay(withdrawn).portfolio().results().getFirst().ledger());
        var later=change(j,x->{
            x.put("market",FAR.plusSeconds(60).toString()).put("knowledge",FAR.plusSeconds(3600).toString());
            var exchange=nodeAt(x,"/exchange");
            for(var rule:exchange.path("rules"))
                ((com.fasterxml.jackson.databind.node.ObjectNode)rule.get("proof")).put("until",FAR.plusSeconds(86400).toString());
            String frame=x.at("/exchange/frames/2").toString().replace("2026-12-04","2026-12-25")
                    .replace("2026-12-05","2026-12-26").replace("SYN-2","SYN-17")
                    .replace(id(2).toString(),id(17).toString());
            var last=parse(frame.getBytes(java.nio.charset.StandardCharsets.UTF_8),com.fasterxml.jackson.databind.node.ObjectNode.class);
            last.put("id","subsequent-expiry");
            exchange.withArray("frames").add(last);
            for(var group:List.of("/portfolio","/research")) nodeAt(x,group).putArray("cuts")
                    .add(END.toString()).add(FAR.toString()).add(FAR.plusSeconds(60).toString());
        });
        var end=replay(later);
        for(var at:List.of(FAR,FAR.plusSeconds(60))) {
            var calendar=cut(end.portfolio(),"combo",at);
            assertEquals("SETTLED",calendar.status());
            assertEquals(0,calendar.ledger().unrealized().signum());
            assertTrue(end.research().cuts().stream().filter(c->c.at().equals(at))
                    .findFirst().orElseThrow().packages().getLast().stresses().isEmpty());
        }
    }
    @Test void publicationLossWithholdsInsteadOfSettling() {
        var missing=change(settled(1),x->nodeAt(x,"/exchange/frames/2").putArray("published"));
        var r=replay(missing);
        assertTrue(r.portfolio().results().stream().allMatch(c->c.ledger()==null));
        assertTrue(r.research().cuts().getFirst().packages().isEmpty());
        assertFalse(replay(settled(1)).research().cuts().getFirst().packages().isEmpty());
    }
    private static List<ResearchPortfolio.Path> rows(HistoryBatch input) {
        return replay(input).research().cuts().getFirst().packages().getFirst().stresses();
    }
    @Test void unrelatedVarianceDoesNotSuppressJumpDiffusion() {
        var only=rows(law(false));
        assertEquals(only,rows(law(true)));
        assertEquals(178.87237565049864,only.getLast().activeOptions().getFirst().modelPrice(),1e-8);
        var mixed=change(law(true),x->{
            var r=nodeAt(x,"/research");
            r.putArray("stress").add("MERTON").add("HESTON").add("BATES").add("ANALYTIC");
            r.set("families",r.get("stress"));
        });
        var paths=rows(mixed);
        assertEquals(only,paths.subList(0,2));
        assertEquals("INVALID_INITIAL_VARIANCE",paths.get(3).status());
        assertEquals("INVALID_INITIAL_VARIANCE",paths.get(5).status());
        assertEquals("REPRICED",paths.get(7).status());
        var replaced=change(mixed,x->nodeAt(x,"/research/overrides").set("down",JSON.valueToTree(
                new Parameters(.12,null,ResearchTest.LAW.jump(),null,null))));
        assertEquals(only.getLast().activeOptions().getFirst().modelPrice(),
                rows(replaced).get(1).activeOptions().getFirst().modelPrice(),1e-8);
        assertEquals("MISSING_HESTON",rows(replaced).get(3).status());
    }
    @Test void supportAndKeysAreLocalToLaw() {
        var p=ResearchTest.LAW;
        var incompatible=new Parameters(0,p.heston(),p.jump(),p.kou(),p.sabr());
        assertThrows(IllegalArgumentException.class,()->shifted(SABR,incompatible,-.03));
        assertEquals(shifted(HESTON,p,-.03),shifted(HESTON,incompatible,-.03));
        assertEquals(shifted(BATES,p,-.03),shifted(BATES,incompatible,-.03));
        assertEquals(0,shifted(CRR,p,-.2).sigma());
        assertEquals(0,shifted(ANALYTIC,p,-.2).sigma());
        assertEquals(0,shifted(KOU,p,-.2).sigma());
        assertNull(shifted(MERTON,p,0).sabr());
        assertThrows(IllegalArgumentException.class,()->shifted(SABR,p,-.2));
        assertThrows(IllegalArgumentException.class,()->shifted(BATES,new Parameters(.2,null,p.jump(),null,null),0));
    }
}
