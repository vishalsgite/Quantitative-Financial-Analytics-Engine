package com.qfae.ingestion.shadow;

import java.util.*;
import com.qfae.pricing.research.*;
import static com.qfae.pricing.research.Models.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;

class ResearchTest {
    static final Parameters LAW=new Parameters(.2,new Heston(.04,1.7,.05,.42,-.6),
            new Jump(.5,-.08,.14),new Kou(.5,.3,16,9),new Sabr(.2,1,-.25,.4,.6,1));
    static final Budget POLICY=new Budget(128,1024,800,.0001,160,1e-13);
    static final Extremes.Policy EVENTS=new Extremes.Policy(256,48,24,256,.05,.002,.0025,10,1,100,45,.02,.6);
    static HistoryBatch job(int revision,String prior) {
        var j=PortfolioTest.job(Math.min(revision,1),prior);
        var a=PortfolioTest.A;
        var b=PortfolioTest.B;
        var c=PortfolioTest.C;
        var terms=new ResearchStudy.Request("fixture-"+(revision==2?"2":"1"),T,List.of(c),List.of(),
                List.of(Family.values()),revision<2?LAW:new Parameters(.22,LAW.heston(),LAW.jump(),LAW.kou(),LAW.sabr()),
                POLICY,new Simulation.Settings(76543,256,8,4,1,true,true,1.96),null,
                new Distribution.Policy(16,8,1e-10,.5,1e-4),List.of(id(0),id(1),id(8)),EVENTS,
                List.of(new Reaction.Release(id(34),"synthetic-GMIE",b,b,b,1,1,.00001)),
                List.of(new Reaction.Expectation(id(0),c,PortfolioTest.END,j.policy().convention(),
                        "ONE_MINUTE","INTEGRATED_LOG_QV",a,"synthetic-P","synthetic-Q",.0001,.00015)),
                List.of(),List.of(Family.HESTON,Family.MERTON),Map.of(),new ResearchStudy.Validation(id(8),.00012,2048),new ResearchStudy.Limits(100,100000000,1200000,4096));
        return change(j,x->{
            x.set("research",JSON.valueToTree(terms));
            if(revision==2) {
                x.put("knowledge",j.knowledge().plusSeconds(1).toString());
                x.put("cause",id(990).toString());
            }
        });
    }
    static ResearchStudy.Cut first(HistoryBatch j) { return replay(j).research().cuts().getFirst(); }
    @Test void contractAndRecovery() {
        var j=job(0,null);
        var r=replay(j);
        var c=r.research().cuts().getFirst();
        assertEquals(28,c.observations().size());
        assertEquals(3,c.checks().size());
        assertEquals(14,c.shape().size());
        assertTrue(c.shape().stream().filter(v->v.family().equals("HESTON"))
                .allMatch(v->v.invalidButterflies()==0 && v.worstParity()<1e-6));
        assertEquals(5,c.packages().size());
        assertEquals(2,c.densities().size());
        assertEquals(1,c.local().size());
        assertTrue(c.local().getFirst().status().equals("INTERIOR_ONLY"),c.local()::toString);
        assertTrue(c.comparison().stream().allMatch(e->e.valued()>0),c.comparison()::toString);
        assertEquals(3,c.market().evaluationOnly().size());
        assertNotNull(c.market().evaluationOnly().getFirst().subsequent());
        assertEquals(.00005,c.market().expectations().getFirst().expectedSpread(),1e-14);
        assertArrayEquals(bytes(r),bytes(replay(parse(bytes(j),HistoryBatch.class))));
        assertTrue(r.research().cached()>0);
        var correction=first(job(1,"0".repeat(64)));
        assertEquals(c.logical(),correction.logical());
        assertNotEquals(c.revision(),correction.revision());
        assertNotEquals(c.surface(),correction.surface());
        assertEquals("PARAMETERS_NOT_AVAILABLE",first(change(j,x->nodeAt(x,"/research")
                .put("known",PortfolioTest.C.plusSeconds(1).toString()))).status());
        assertNull(replay(PortfolioTest.job(0,null)).research());
    }
    @Test void cacheAndWorkExhaustionKeepTheirOwnRefusalReasons() {
        var task=job(0,null);
        var baseline=replay(task).research();
        for(var budget:Map.of("work",baseline.charged(),"cache",(long)baseline.evaluations()).entrySet()) {
            var name=budget.getKey();
            long limit=budget.getValue();
            var exact=change(task,x->nodeAt(x,"/research/limits").put(name,limit));
            var shortByOne=change(task,x->nodeAt(x,"/research/limits").put(name,limit-1));
            var error=assertThrows(IllegalArgumentException.class,()->replay(shortByOne));
            assertEquals("MODEL_"+name.toUpperCase(Locale.ROOT)+"_LIMIT",error.getMessage());
            var accepted=replay(exact).research();
            assertEquals(baseline.charged(),accepted.charged());
            assertEquals(baseline.evaluations(),accepted.evaluations());
        }
    }

    @Test void causalReleaseAndLimits() {
        var j=job(0,null);
        var earlier=first(change(j,x->nodeAt(x,"/research").putArray("cuts").add(PortfolioTest.B.toString())));
        assertNull(earlier.market().evaluationOnly().getFirst().subsequent());
        assertNull(earlier.market().expectations().getFirst().expectedSpread());
        var late=first(change(j,x->nodeAt(x,"/research/releases/0").put("approved",j.knowledge().toString())));
        assertTrue(late.market().evaluationOnly().isEmpty());
        assertThrows(IllegalArgumentException.class,()->replay(change(j,x->nodeAt(x,"/research/limits").put("work",1))));
        assertThrows(IllegalArgumentException.class,()->replay(change(j,x->nodeAt(x,"/research/limits").put("bytes",100))));
        var noLeg=first(change(j,x->nodeAt(x,"/research").putArray("instruments").add(id(555).toString())));
        assertEquals("NO_ELIGIBLE_OPTIONS",noLeg.status());
        assertEquals("NO_CHAIN",noLeg.exclusions().get(id(555).toString()));
    }
    @Test void triggeredFitsAndStress() {
        var j=change(job(0,null),x->{
            var r=nodeAt(x,"/research");
            r.putArray("families").add("SABR");
            r.putArray("stress").add("SABR");
            r.set("fitting",JSON.valueToTree(new Calibration.Policy(2,10,2,1e-6,1e-8,Calibration.Weight.TICK,false,4,2)));
            var paths=nodeAt(x,"/portfolio").putArray("scenarios");
            for(double shock:new double[]{.005,.01,.02,.03,.05,.10}) for(int sign:new int[]{-1,1}) {
                var p=PortfolioTest.path("joint"+sign*shock,60,0,-sign*shock/2,GammaProfile.Motion.FIXED_IV,Map.of());
                var entry=JSON.<com.fasterxml.jackson.databind.node.ObjectNode>valueToTree(p);
                paths.add(entry.put("fraction",sign*shock));
            }
        });
        var result=first(j);
        assertEquals(4,result.calibrations().size());
        assertEquals(13,result.packages().getFirst().stresses().size());
        assertTrue(result.packages().getFirst().stresses().stream().allMatch(v->v.beforeFees()!=null));
    }
    @Test void distributionAndJumpControls() {
        var a=new double[256];
        for(int i=0;i<a.length;i++) a[i]=i%2==0?.0005:-.0005;
        assertTrue(Extremes.measure(a,EVENTS).candidates().isEmpty());
        a[140]=.08; a[210]=-.05;
        var sample=Extremes.measure(a,EVENTS);
        assertEquals(2,sample.clusters());
        assertEquals(.0064,sample.positiveSquares(),1e-12);
        assertEquals(.0025,sample.negativeSquares(),1e-12);
        assertNull(Extremes.measure(new double[30],EVENTS).ratioZ());
        assertThrows(IllegalArgumentException.class,()->Extremes.measure(new double[]{Double.NaN},EVENTS));
    }
    @Test void gapsAndNoReaction() {
        var study=job(0,null);
        var original=example(4,1,1,0,null,-1);
        var j=change(original,x->{
            var r=JSON.<com.fasterxml.jackson.databind.node.ObjectNode>valueToTree(study.research());
            r.putArray("stress");
            r.putArray("families").add("ANALYTIC");
            r.putArray("monitor").add(id(0).toString());
            r.remove("validation");
            x.set("research",r);
            nodeAt(x,"/policy").put("pricingFrame","ONE_MINUTE");
        });
        var a=first(j);
        assertEquals("MUTED",a.market().evaluationOnly().getFirst().state());
        assertNull(a.market().evaluationOnly().getFirst().intervalVolumeUnits());
        var gap=first(change(j,x->nodeAt(x,"/slices/1/pages/0/proofs/1/decision").remove("eligibleCandle")));
        assertNull(gap.market().evaluationOnly().getFirst().subsequent());
        assertTrue(gap.market().tracks().getFirst().evidence().contains("INTERRUPTED_BASELINE"));
        assertTrue(gap.market().tracks().getFirst().observations().isEmpty());
        var later=first(change(j,x->{
            for(String part:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle"))
                nodeAt(x,"/slices/1/pages/1/"+part).put("high",40000);
        }));
        assertEquals(a,later);
    }
    @Test void triggerHestonAndCashDividendControls() {
        var base=job(0,null);
        var j=change(base,x->{
            var r=nodeAt(x,"/research");
            r.putArray("stress");
            r.putArray("families").add("HESTON");
            r.set("fitting",JSON.valueToTree(new Calibration.Policy(2,2,2,1e-6,1e-8,Calibration.Weight.PRICE,false,4,2)));
            r.putArray("cash").add(JSON.<com.fasterxml.jackson.databind.JsonNode>valueToTree(
                    new ResearchStudy.Dividend(id(0),PortfolioTest.C.plusSeconds(300),T,20,"declared-cash")));
            nodeAt(x,"/research/mc").put("control",false);
            nodeAt(x,"/policy").set("dividend",JSON.valueToTree(curve(com.qfae.pricing.service.DatedCarry.Kind.DIVIDEND,0)));
        });
        var c=first(j);
        assertEquals(3,c.calibrations().size());
        assertEquals("INSUFFICIENT_SUPPORT",c.calibrations().getLast().fit().status());
        assertEquals(28,c.comparison().stream().filter(q->q.model().equals("CASH_GBM_MC")).findFirst().orElseThrow().valued());
        var b=first(change(j,x->nodeAt(x,"/policy").put("model","BLACK_76")));
        assertEquals(0,b.comparison().stream().filter(q->q.model().equals("CASH_GBM_MC")).findFirst().orElseThrow().valued());
    }
    @Test void persistenceCannotBeBackdated() {
        double[] x=new double[80];
        Arrays.fill(x,.0004); x[79]=.01;
        var before=Extremes.measure(x,EVENTS).candidates().getLast();
        assertTrue(before.simultaneous()); assertNull(before.retained());
        var y=Arrays.copyOf(x,81); y[80]=-.01;
        var after=Extremes.measure(y,EVENTS).candidates().getFirst();
        assertFalse(after.retained()); assertEquals(80,after.confirmationOffset());
        assertEquals(before.standardized(),after.standardized());
        assertEquals(before.twoSidedP(),after.twoSidedP());
    }
}
