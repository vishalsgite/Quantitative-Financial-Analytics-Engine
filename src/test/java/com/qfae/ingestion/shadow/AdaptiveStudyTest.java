package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.pricing.research.Calibration;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.ResearchStudy.*;
import static com.qfae.pricing.research.Models.*;
import static org.junit.jupiter.api.Assertions.*;

class AdaptiveStudyTest {
    private static Instant day(int n) { return T.plusSeconds(n*86400L+300); }

    static HistoryBatch task(int rev, String prior) {
        var batch=example(12,3,1,rev,prior,0);
        var claims=new EnumMap<Family,AdaptiveStudy.Law>(Family.class);
        var families=List.of(Family.ANALYTIC,Family.SABR,Family.MERTON,Family.HESTON,Family.KOU,Family.BATES);
        for(var f:families) claims.put(f,new AdaptiveStudy.Law("invented-"+f,T,day(11)));
        var policy=new AdaptiveStudy.Policy("adaptive-close-v1",claims,List.of(),6,1,2,10000000,.01,.01,1000,1000,
                1e-3,10,false,.002,86400000,86400000,172800000,1,1);
        var law=ResearchTest.LAW;
        var cuts=new ArrayList<Instant>();
        for(int i=5;i<11;i++) cuts.add(day(i));
        var settings=new ResearchStudy.Request("synthetic-independent",T,cuts,List.of(),families,
                new Parameters(.35,law.heston(),law.jump(),law.kou(),new Sabr(.11,1,0,0,.5,1)),
                ResearchTest.POLICY,null,null,null,List.of(),null,List.of(),List.of(),List.of(),List.of(),
                Map.of(),null,new ResearchStudy.Limits(100,10000000,1800000,1000),policy);
        var rules=new Variation.Rules(4,2,2,.94,null,Variation.Initial.FIRST,false,2,3,.05,4,.2,.7,.95,.05,3,.6,60);
        var advanced=new AdvancedVolatility.Request("synthetic","ONE_DAY",rules,null,AdvancedVolatility.Premium.CLOSE,
                60000,.01,32,2000,1000,null,List.of(),.01);
        return change(batch,x->{
            nodeAt(x,"/policy").putArray("frames").add("ONE_DAY");
            x.set("advanced",JSON.valueToTree(advanced));
            x.set("research",JSON.valueToTree(settings));
        });
    }

    private static Comparison price(String method, double error) {
        return new Comparison(method,"SYNTHETIC",10+error,error,20*error,null,null,null,null,0d,0,null);
    }
    private static Row observation(int n,List<Comparison> values) {
        var input=new BlackScholesFormula.Input(PricingModelType.BLACK_76,true,100,100+n,.5,.04,0);
        return new Row(id(n),id(100+n),id(500),day(181),input,10,.05,null,null,null,null,
                n<10?"LIQUID":"STRESSED/WING",values);
    }

    @Test void route19SameKeysUnequalEligibilityAndTailReasons() {
        var rows=new ArrayList<Row>();
        var out=new Comparison("A","SABR_SUPPORT",null,null,null,null,null,null,null,null,0,null);
        for(int i=0;i<28;i++) rows.add(observation(i,List.of(i<10?price("A",.04):out,price("B",i<10?.01:.5))));
        var sample=ModelComparison.evaluate(T,"pinned",rows,List.of("A","B"));
        assertEquals(28,sample.requested());
        assertEquals(28,sample.union());
        assertEquals(10,sample.common());
        var a=sample.models().get("A");
        var b=sample.models().get("B");
        assertEquals(10,a.own().n());
        assertEquals(28,b.own().n());
        assertEquals(.04,a.own().rmse(),1e-14);
        assertEquals(.40093640393458907,b.own().rmse(),1e-14);
        assertEquals(.04,a.common().rmse(),1e-14);
        assertEquals(.01,b.common().rmse(),1e-14);
        assertEquals(18,a.excludedByReason().get("SABR_SUPPORT"));
        assertEquals(18,a.excludedByGroup().entrySet().stream()
                .filter(e->e.getKey().contains("STRESSED/WING")).mapToInt(Map.Entry::getValue).sum());
        assertEquals(sample,ModelComparison.evaluate(T,"pinned",rows.reversed(),List.of("B","A")));
        assertEquals(0,ModelComparison.evaluate(T,"pinned",rows,List.of("C","A")).common());
        assertNull(ModelComparison.evaluate(T,"pinned",rows,List.of("C","A")).models().get("C").own().rmse());
        assertThrows(IllegalArgumentException.class,()->ModelComparison.evaluate(T,"pinned",
                List.of(rows.getFirst(),rows.getFirst()),List.of("A")));
        assertThrows(IllegalArgumentException.class,()->ModelComparison.evaluate(T,"pinned",
                List.of(observation(0,List.of(price("A",.2),price("A",.1)))),List.of("A")));
        save("route19",sample);
    }

    @Test void walkForwardAndReplayKeepTrainingApartFromTheScoredClose() {
        var j=task(0,null);
        var study=replay(j).research();
        var cuts=study.cuts();
        assertEquals("model-study-v4",study.formula());
        assertArrayEquals(bytes(study),bytes(replay(parse(bytes(j),HistoryBatch.class)).research()));
        assertNull(cuts.getFirst().decision().scoredThrough());
        assertEquals("ANALYTIC",cuts.getFirst().decision().method());
        for(int n=1;n<cuts.size();n++) {
            var previous=cuts.get(n-1).decision();
            var d=cuts.get(n).decision();
            if(d.scoredThrough()!=null) assertTrue(d.scoredThrough().isBefore(d.economicCut()));
            else assertNotEquals(previous.regime().level(),d.regime().level());
            assertTrue(d.applicable().models().containsKey("SABR"));
            assertEquals(6,d.required());
            assertEquals(previous.revision(),d.predecessor());
            assertEquals(6,d.scores().requested());
            assertEquals(j.knowledge(),d.asKnown());
            assertTrue(d.candidates().containsKey("SABR"));
        }
        assertTrue(cuts.stream().anyMatch(c->"SABR".equals(c.decision().method())),
                ()->cuts.stream().map(x->x.decision().reason()+x.decision().candidates()).toList().toString());
        assertTrue(cuts.stream().anyMatch(c->"PERSISTENCE_PENDING".equals(c.decision().reason())));
        var corrected=task(1,digest(bytes(j)));
        var replacement=replay(corrected).research();
        assertNotEquals(cuts.getFirst().revision(),replacement.cuts().getFirst().revision());
        assertEquals(cuts.getFirst().logical(),replacement.cuts().getFirst().logical());
        assertFalse(JSON.valueToTree(ResearchTest.job(0,null)).path("research").has("adaptive"));
        save("walk",Map.of("request",j.research(),"result",study));
        save("correction",Map.of("predecessor",corrected.predecessor(),"request",corrected.research(),"result",replacement));
    }

    private static List<Cut> evaluate(String name,HistoryBatch j) {
        var r=replay(j).research();
        save(name,Map.of("request",j.research(),"result",r));
        return r.cuts();
    }

    @Test void retirementImmediatelyInhibitsSelectionAndRestorationRequiresEvidence() {
        var base=task(0,null);
        var restricted=change(base,x->nodeAt(x,"/research/adaptive").putArray("restrictions")
                .add(JSON.<ObjectNode>valueToTree(new AdaptiveStudy.Restriction(day(8).minusSeconds(30),day(8),
                        day(8),AdaptiveStudy.Limit.HALT,"synthetic-halt"))));
        var cuts=evaluate("halt",restricted);
        assertNull(cuts.get(3).decision().method());
        assertEquals("HALT",cuts.get(3).decision().reason());
        assertNull(cuts.get(4).decision().scoredThrough());
        var stale=evaluate("stale",change(base,x->nodeAt(x,"/research/adaptive/independent/ANALYTIC")
                .put("validUntil",day(8).toString())));
        assertNull(stale.get(3).decision().method());
        assertEquals("STALE_PARAMETERS",stale.get(3).decision().candidates().get("ANALYTIC").applicability());
        var missing=evaluate("missing",change(base,x->nodeAt(x,"/slices/8/pages/1/proofs/1/decision")
                .remove("eligibleCandle")));
        assertNull(missing.get(3).decision().method());
        assertEquals("INCOMPLETE_CHAIN",missing.get(3).decision().reason());
        var changeProvider=evaluate("switch",change(base,x->nodeAt(x,"/slices/8").put("feedGeneration","next")));
        assertNull(changeProvider.get(3).decision().method());
        var changed=change(base,x->nodeAt(x,"/research/adaptive/independent/ANALYTIC")
                .put("trainedThrough",day(10).toString()));
        assertThrows(IllegalArgumentException.class,()->replay(changed));
        assertThrows(IllegalArgumentException.class,()->replay(change(base,x->nodeAt(x,"/research/limits").put("work",1))));
    }

    @Test void unauditedConstituentDoesNotDisappearFromTheRequiredPopulation() {
        var unproven=change(task(0,null),x->{
            for(int page=0;page<2;page++) nodeAt(x,"/slices/32/pages/"+page).putArray("proofs");
        });
        var d=evaluate("unproven",unproven).get(3).decision();
        assertEquals("INCOMPLETE_CHAIN",d.reason());
        assertNull(d.method());
        assertEquals(6,d.required());
        assertEquals(5,d.scores().requested());
        assertEquals(Map.of(id(2),"NO_QUALIFIED_MARK"),d.unavailable());
        assertEquals(0,d.scores().union());
    }

    @Test void noForcedWinnerOrReuseOfAnUnidentifiedFit() {
        var base=task(0,null);
        var same=evaluate("tie",change(base,x->{
            nodeAt(x,"/research/law").put("sigma",.11);
            nodeAt(x,"/research").putArray("families").add("SABR").add("ANALYTIC");
            nodeAt(x,"/research/adaptive/independent").retain("SABR","ANALYTIC");
        }));
        assertTrue(same.stream().anyMatch(c->c.decision().reason().startsWith("INCONCLUSIVE")));
        assertTrue(same.stream().noneMatch(c->"SABR".equals(c.decision().method())));
        var limited=evaluate("calibration",change(base,x->{
            nodeAt(x,"/research").set("fitting",JSON.valueToTree(new Calibration.Policy(2,3,2,1e-7,
                    1e-9,Calibration.Weight.PRICE,false,4,2)));
            nodeAt(x,"/research/adaptive").put("refitMs",172800000);
        }));
        assertTrue(limited.stream().anyMatch(c->!c.calibrations().isEmpty()));
        assertTrue(limited.stream().anyMatch(c->"CADENCE".equals(c.decision().calibration())));
        assertTrue(limited.stream().noneMatch(c->"SABR".equals(c.decision().method())));
        assertTrue(limited.stream().flatMap(c->c.calibrations().stream())
                .allMatch(r->"INSUFFICIENT_SUPPORT".equals(r.fit().status())));
    }

    private static void replaceClose(ObjectNode root,int slice,double close) {
        for(String path:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle")) {
            var x=nodeAt(root,"/slices/"+slice+"/pages/1/"+path);
            x.put("high",Math.max(close,x.get("high").intValue()));
            x.put("low",Math.min(close,x.get("low").intValue()));
            x.put("close",close);
        }
    }

    private static HistoryBatch shock(HistoryBatch base,int day,int mark,int extrinsic) {
        return change(base,x->{
            replaceClose(x,day,mark);
            for(int i=2;i<8;i++) {
                int strike=base.slices().get(12*i+day).pin().contract().strike().intValueExact();
                int premium=Math.max(0,(mark-strike)*(i%2==0?1:-1))+extrinsic;
                replaceClose(x,12*i+day,premium);
            }
        });
    }

    @Test void discontinuityChangesTheCandidateSetButNeverConfirmsCause() {
        var base=task(0,null);
        var crash=shock(base,8,22900,350);
        var result=evaluate("crash",crash);
        var move=result.get(3).decision();
        assertEquals("NEGATIVE",move.regime().jump());
        assertEquals("EXTREME",move.regime().level());
        assertEquals("SURGE",move.regime().motion());
        assertTrue(move.applicable().models().containsKey("MERTON"));
        assertNull(move.scoredThrough());
        var bad=evaluate("bad-feed",change(crash,x->nodeAt(x,"/research/adaptive").putArray("restrictions")
                .add(JSON.<ObjectNode>valueToTree(new AdaptiveStudy.Restriction(day(8).minusSeconds(30),
                        day(8),day(8),AdaptiveStudy.Limit.SUSPECT_FEED,"injected-status")))));
        var failed=bad.get(3).decision();
        assertEquals("UNKNOWN",failed.regime().jump());
        assertNull(failed.method());
        assertEquals("SUSPECT_FEED",failed.reason());
        assertTrue(bad.get(3).observations().isEmpty());
        assertEquals("WITHHELD",bad.get(3).status());
        assertEquals(6,failed.unavailable().size());
        assertEquals("UNKNOWN",bad.get(4).decision().regime().level());
        var earlier=replay(base).research().cuts();
        for(int k=0;k<3;k++) assertEquals(earlier.get(k).decision(),result.get(k).decision());
        var up=evaluate("up",shock(base,8,26900,310));
        assertEquals("POSITIVE",up.get(3).decision().regime().jump());
        assertEquals(6,up.get(3).decision().scores().models().get("MERTON").own().ivN());
        assertTrue(up.getLast().decision().regime().signals().contains("NEAR_EXPIRY"));
    }

    @Test void adaptiveCommonSupportDoesNotPromoteAPartialWingOrCircularRepricing() {
        var base=task(0,null);
        var restricted=evaluate("partial-wing",change(base,x->{
            nodeAt(x,"/research").putArray("families").add("ANALYTIC").add("SABR");
            nodeAt(x,"/research/adaptive/independent").retain("ANALYTIC","SABR");
            nodeAt(x,"/research/law/sabr").put("maxAbsLogK",.0015);
        }));
        var d=restricted.getLast().decision();
        var sabr=d.applicable().models().get("SABR");
        assertTrue(d.applicable().common()>0 && d.applicable().common()<d.applicable().requested());
        assertTrue(sabr.excludedByReason().containsKey("SABR_SUPPORT"));
        assertEquals("PARTIAL_SUPPORT",d.candidates().get("SABR").eligibility());
        assertEquals("ANALYTIC",d.method());
        var disagreement=evaluate("disagreement",change(base,x->nodeAt(x,"/research/adaptive")
                .put("maxDisagreement",.001)));
        assertEquals("MODEL_DISAGREEMENT",disagreement.getLast().decision().reason());
        assertNull(disagreement.getLast().decision().method());
        var book=evaluate("book",change(base,x->nodeAt(x,"/research/adaptive").put("requireBook",true)));
        assertTrue(book.stream().allMatch(c->"BOOK_UNAVAILABLE".equals(c.decision().reason())));
        var equal=evaluate("premature",change(base,x->nodeAt(x,"/research").put("known",day(5).toString())));
        assertNull(equal.getFirst().decision().method());
        assertEquals("IN_SAMPLE",equal.getFirst().decision().candidates().get("ANALYTIC").eligibility());
    }

    @Test void heldStrikeCalibrationIsOnlyUsableOnAnIndependentLaterPeriod() {
        var base=task(0,null);
        var seed=example(12,7,1,0,null,0,true);
        // Independent normal-CDF/Hagan reference at beta=1, alpha=.20, rho=-.4, nu=.8.
        // Both rights per ascending strike. Discretized only at the synthetic traded-price boundary.
        double[][] prices={
                {350.4,146.45,319.3,165.3,304.35,175.35,262.05,207.95,223.5,244.35,188.8,284.6,157.9,328.6},
                {328.5,122.7,296.65,140.85,281.4,150.6,238.45,182.6,199.75,218.85,165.3,259.35,135.1,304.05},
                {304,96.45,271.15,113.55,255.45,122.85,211.6,153.95,172.65,189.95,138.6,230.85,109.4,276.65}
        };
        var training=change(seed,x->{
            x.set("research",JSON.valueToTree(base.research()));
            x.set("advanced",JSON.valueToTree(base.advanced()));
            x.set("policy",JSON.valueToTree(base.policy()));
            var study=nodeAt(x,"/research");
            study.putArray("families").add("ANALYTIC").add("SABR");
            study.putArray("cuts").add(day(6).toString()).add(day(7).toString()).add(day(8).toString());
            study.set("fitting",JSON.valueToTree(new Calibration.Policy(4,50,2,1e-10,
                    1e-9,Calibration.Weight.PRICE,false,5,2)));
            nodeAt(x,"/research/adaptive/independent").retain("ANALYTIC");
            nodeAt(x,"/research/adaptive").put("refitMs",3*86400000);
            nodeAt(x,"/research/law/sabr").put("alpha",.19).put("rho",-.35).put("nu",.7);
            for(int j=0;j<prices.length;j++) for(int i=0;i<prices[j].length;i++)
                replaceClose(x,12*(2+i)+6+j,prices[j][i]);
        });
        var cuts=evaluate("trained",training);
        assertEquals("VALIDATED_FOR_LATER_CUT",cuts.getFirst().decision().calibration(),
                ()->cuts.getFirst().calibrations().toString());
        assertEquals("CALIBRATION_UNAVAILABLE",cuts.getFirst().decision().candidates().get("SABR").eligibility());
        assertEquals(14,cuts.get(1).decision().scores().common());
        assertEquals(2,cuts.getFirst().calibrations().getLast().fit().held());
        assertEquals("STALE_CALIBRATION",cuts.getLast().decision().candidates().get("SABR").eligibility());
        var warm=evaluate("warm-start",change(training,x->nodeAt(x,"/research/adaptive").put("refitMs",86400000)));
        assertEquals(day(6),warm.get(1).decision().schedule().get("SABR").warmStart().get(day(11)));
        var refused=evaluate("fit-refused",change(training,x->nodeAt(x,"/research/adaptive").put("maxFamilyWork",20)));
        assertEquals("FIT_WORK_LIMIT",refused.getFirst().decision().schedule().get("SABR").fitting());
        assertTrue(refused.stream().allMatch(c->c.calibrations().isEmpty()));
    }

    @Test void comparableSessionWindowsAndCoordinateReversal() {
        var base=task(0,null);
        int[] noise={0,-4,4,0,-2,4,-1,-2,-4,-1,2,3};
        var varied=change(base,x->{
            for(int d=0;d<noise.length;d++) replaceClose(x,d,25008+d*5+noise[d]);
            nodeAt(x,"/policy").put("model","BLACK_76");
        });
        var normal=evaluate("normal",varied);
        assertTrue(normal.stream().anyMatch(c->"NORMAL".equals(c.decision().regime().level())));
        var reordered=change(varied,x->nodeAt(x,"/research").set("families",
                JSON.valueToTree(varied.research().families().reversed())));
        var other=replay(reordered).research().cuts();
        for(int k=0;k<normal.size();k++) {
            assertEquals(normal.get(k).decision().method(),other.get(k).decision().method());
            assertEquals(normal.get(k).decision().scores(),other.get(k).decision().scores());
            assertTrue(normal.get(k).observations().stream().allMatch(r->r.input().model()==PricingModelType.BLACK_76));
        }
    }

    @Test void sparseRequestsCannotHideAnEarlierRestrictedObservation() {
        var shock=shock(task(0,null),8,22900,350);
        var one=change(shock,x->{
            nodeAt(x,"/research").putArray("cuts").add(day(9).toString());
            nodeAt(x,"/research/adaptive").putArray("restrictions").add(JSON.<ObjectNode>valueToTree(
                    new AdaptiveStudy.Restriction(day(8).minusSeconds(40),day(8),day(8),
                            AdaptiveStudy.Limit.SUSPECT_FEED,"bad-observation")));
        });
        var withheld=evaluate("sparse",one).getFirst();
        var d=withheld.decision();
        assertEquals("UNKNOWN",d.regime().level());
        assertEquals("UNKNOWN",d.regime().jump());
        assertFalse(withheld.observations().isEmpty());
        assertTrue(withheld.observations().stream().allMatch(r->r.group().contains("/UNKNOWN/UNKNOWN/")));
        assertEquals(Set.of("ANALYTIC"),d.applicable().models().keySet());
        var future=change(one,x->nodeAt(x,"/research/adaptive/restrictions/0")
                .put("known",one.knowledge().plusSeconds(1).toString()));
        assertEquals("POSITIVE",replay(future).research().cuts().getFirst().decision().regime().jump());
    }

    @Test void familySchedulingNeverSilentlyTruncatesOrElectsADiagnostic() {
        var j=task(0,null);
        var original=replay(j).research().cuts();
        var control=evaluate("cost",change(j,x->{
            nodeAt(x,"/research").withArray("families").add("CRR");
            nodeAt(x,"/research/adaptive").put("maxFamilyWork",20000);
        }));
        for(int k=0;k<original.size();k++) {
            var before=original.get(k).decision();
            var after=control.get(k).decision();
            assertEquals(before.method(),after.method());
            assertEquals(before.applicable(),after.applicable());
            assertEquals("FAMILY_WORK_LIMIT",after.schedule().get("CRR").valuation());
            assertEquals(6,after.scores().models().get("CRR").excludedByReason().get("FAMILY_WORK_LIMIT"));
        }
    }

    static void save(String name, Object value) {
        String dir=System.getProperty("qfae.modelEvidence");
        if(dir!=null) try {
            Files.write(Path.of(dir,name+".json"),bytes(value),StandardOpenOption.CREATE_NEW);
        } catch(java.io.IOException failure) { throw new AssertionError(failure); }
    }
}
