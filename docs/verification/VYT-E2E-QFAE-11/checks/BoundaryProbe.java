package com.qfae.ingestion.shadow;

import java.math.*;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static com.qfae.ingestion.shadow.Portfolio.*;
import static com.qfae.ingestion.shadow.PortfolioTest.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.GammaProfile.Motion.*;

/** Additional tests against the extracted JAR using synthetic inputs only. */
public class BoundaryProbe {
    static HistoryAnalytics.Bucket shifted(HistoryAnalytics.Bucket b,Instant open) {
        var shift=Duration.between(b.session(),open);
        return new HistoryAnalytics.Bucket(b.contract(),b.expiry(),b.source(),b.frame(),open,b.start().plus(shift),
                b.end().plus(shift),b.expected(),b.present(),b.id(),b.records(),b.reason(),b.open(),b.high(),b.low(),b.close(),
                b.volume(),b.counter(),b.oi(),b.previousClose(),b.oiChange(),b.volumeStatus(),b.origin());
    }
    static void opening() {
        var r=replay(SessionRiskTest.holes(2));
        var series=r.bars().stream().filter(b->b.frame().equals("ONE_MINUTE") && b.session().equals(T)).toList();
        for(int delay:new int[]{0,600,9300}) {
            var start=T.plusSeconds(delay);
            var close=start.plusSeconds(300);
            var first=shifted(series.getFirst(),start);
            var opening=new Technicals.Opening(first,2);
            var engine=new Technicals(StudyTest.TA,null);
            var values=new Technicals.Bar(100,101,99,100,null);
            var provisional=engine.step(values);
            assertEquals("DEVELOPING",opening.apply(first,provisional,close).openingState());
            var confirmed=opening.apply(shifted(series.get(1),start),engine.step(values),close);
            assertEquals("COMPLETE",confirmed.openingState());
            var after=opening.apply(shifted(series.get(3),start),new Technicals(StudyTest.TA,null).step(values),close);
            assertEquals(confirmed.openingEvidence(),after.openingEvidence());
            assertEquals(confirmed.values().get("openingLow"),after.values().get("openingLow"));
            assertEquals("OPENING_EVIDENCE_MISSING",new Technicals.Opening(first,2)
                    .apply(first,provisional,start.plusSeconds(90)).openingState());
            assertEquals("OPENING_EVIDENCE_MISSING",new Technicals.Opening(first,2)
                    .apply(shifted(series.get(3),start),provisional,close).openingState());
        }
        System.out.println("approved offsets 0/600/9300s, initial halt, later gap and shortened schedule checked");
    }
    static void liquidity(HistoryBatch input) {
        var ranked=change(input,x->nodeAt(x,"/analytics").set("cohorts",JSON.valueToTree(
                new DescriptiveStudy.Cohorts("classes",T,Map.of(),1d))));
        var before=replay(input).analytics().nativeAlerts().stream()
                .filter(v->v.instrument().equals(id(1)) && v.source().equals("SNAPSHOT")).toList();
        var after=replay(ranked).analytics().nativeAlerts().stream()
                .filter(v->v.instrument().equals(id(1)) && v.source().equals("SNAPSHOT")).toList();
        assertTrue(before.size()>after.size() && !after.isEmpty());
        assertTrue(after.getFirst().at().isAfter(before.getFirst().at()));
        var lost=change(ranked,x->nodeAt(x,"/tape/lanes/0/synthetic/5").put("issue","PROVIDER_INTERRUPTION"));
        var checked=replay(lost).analytics().nativeAlerts().stream()
                .filter(v->v.instrument().equals(id(1)) && v.source().equals("SNAPSHOT")).toList();
        assertTrue(checked.stream().noneMatch(v->!v.at().isBefore(A.plusSeconds(5))));
        System.out.println("qualified native alert cuts pooled="+before.size()+" spread-stratified="+after.size()+" interrupted="+checked.size());
    }
    static void catalogue(HistoryBatch input,HistoryAnalytics.Reconstruction replay) {
        var base=request(0);
        var names=new ArrayList<Definition>();
        int total=0,terminal=0;
        for(var t:Template.values()) {
            var inputs=new ArrayList<Order>();
            int j=0;
            for(int id:StrategyProbe.instruments(t)) inputs.add(order(j++,id,1,id==1?25000:100));
            for(int sign:new int[]{1,-1}) {
                var orders=t==Template.CUSTOM ? List.copyOf(inputs):Portfolio.expand(t,inputs,65L*sign);
                names.add(new Definition(t+"_"+sign,"1",T,t,orders,BigDecimal.ZERO,BigDecimal.ZERO));
            }
        }
        for(int offset=0;offset<names.size();offset+=10) {
            var set=names.subList(offset,Math.min(offset+10,names.size()));
            var payload=new PortfolioStudy.Request("catalogue",List.of(A),set,List.of(base.scenarios().get(2),base.scenarios().get(3)),
                    List.of(),base.books(),base.costs(),Map.of(),4,base.tail(),2000,1000,.01,LIMITS);
            var actual=StrategyProbe.evaluate(attach(input,payload),replay);
            for(var c:actual.results()) {
                assertEquals("MARKED",c.status());
                assertEquals(2,c.stress().costed());
                var intermediate=c.stress().scenarios().getFirst();
                var finalStep=c.stress().scenarios().getLast();
                assertTrue(finalStep.moves().stream().allMatch(v->v.settlement()!=null));
                assertEquals(0,finalStep.unrealized().signum());
                if(c.payoff().beforeFees()!=null) {
                    var last=c.payoff().afterFees().pieces().stream().filter(p->p.left().doubleValue()<=25070)
                            .reduce((a,b)->b).orElseThrow();
                    assertEquals(0,last.at(BigDecimal.valueOf(25070)).compareTo(finalStep.net()));
                    terminal++;
                } else {
                    assertTrue(intermediate.moves().stream().anyMatch(v->v.remaining()>0));
                    assertNull(intermediate.approximation());
                }
                total++;
            }
        }
        System.out.println("catalogue at cut="+total+" common with costed diagram reconciliation="+terminal+" path-only="+(total-terminal));
    }
    static void stress(HistoryBatch source,HistoryAnalytics.Reconstruction r) {
        var base=request(0);
        var twist=new PortfolioScenarios.Term(.005,.0002,.0001,10);
        var paths=new ArrayList<PortfolioScenarios.Path>();
        for(var motion:GammaProfile.Motion.values()) for(long horizon:new long[]{0,60,300,900,1800,3600,86400}) {
            paths.add(new PortfolioScenarios.Path(motion+"_"+horizon,horizon,1,-.0001,.002,.01,.005,.01,.001,.0001,
                    1,motion,Map.of(END,twist),Map.of(),new PortfolioBooks.Stress(BigDecimal.ONE,BigDecimal.ONE,2,BigDecimal.ZERO)));
        }
        var systems=new ArrayList<PortfolioRisk.Target>();
        var d=com.qfae.pricing.blackscholes.Sensitivities.Risk.DELTA;
        var g=com.qfae.pricing.blackscholes.Sensitivities.Risk.GAMMA;
        var v=com.qfae.pricing.blackscholes.Sensitivities.Risk.VEGA;
        for(var risk:List.of(d,g,v)) systems.add(new PortfolioRisk.Target(List.of(risk),List.of("l1"),1e-10));
        for(var risk:List.of(g,v)) systems.add(new PortfolioRisk.Target(List.of(d,risk),List.of("l1","l2"),1e-10));
        var payload=new PortfolioStudy.Request("shocks",List.of(A),List.of(base.portfolios().get(0)),paths,
                List.of(),base.books(),base.costs(),Map.of("straddle",systems),4,base.tail(),2000,1000,.01,LIMITS);
        var c=StrategyProbe.evaluate(attach(source,payload),r).results().getFirst();
        assertEquals(paths.size(),c.stress().valued());
        for(var h:c.hedges()) {
            assertEquals("HYPOTHETICAL_INCREMENT",h.status());
            assertFalse(h.alternatives().isEmpty());
        }
        for(var x:c.stress().scenarios()) {
            assertNotNull(x.liquidityAdjusted());
            assertEquals(x.exactChange(),x.approximation()+x.taylorResidual(),1e-8);
        }
        System.out.println("all five transports, seven horizons, joint shocks="+paths.size()+" hedge systems="+systems.size());
    }
    public static void main(String[] args) {
        var j=StudyTest.job(0,null);
        var r=replay(j);
        opening(); liquidity(j); catalogue(j,r); stress(j,r);
    }
}
