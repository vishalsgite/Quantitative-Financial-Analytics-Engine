package com.qfae.ingestion.shadow;

import java.util.*;
import java.math.BigDecimal;
import java.time.Instant;
import static com.qfae.ingestion.shadow.HistoryWorker.JSON;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;

class SessionRiskTest {
    static HistoryBatch holes(int... gaps) {
        return change(StudyTest.enable(example(2,0,0,0,null,0)),x->{
            nodeAt(x,"/analytics").put("cadence",1).putArray("frames").add("ONE_MINUTE");
            for(int i:gaps) nodeAt(x,"/slices/0/pages/"+i/3+"/proofs/"+i%3+"/decision").remove("eligibleCandle");
        });
    }
    @Test void sessionEvidenceSurvivesOnlyUnrelatedGaps() {
        var full=replay(holes()).analytics().intervals();
        for(int i:new int[]{0,1,2,3}) {
            var r=replay(holes(i,3)).analytics().intervals();
            var end=r.get(4).technical();
            assertEquals(1,end.samples());
            if(i<2) {
                assertEquals("OPENING_EVIDENCE_MISSING",end.openingState());
                assertFalse(end.values().containsKey("openingHigh"));
            } else {
                assertEquals("COMPLETE",end.openingState());
                assertEquals(full.get(1).technical().values().get("openingHigh"),end.values().get("openingHigh"));
                assertEquals(List.of(r.get(0).bar(),r.get(1).bar()),end.openingEvidence());
            }
            assertFalse(end.values().containsKey("gapReturn"));
            assertEquals("DEVELOPING",r.get(5).technical().openingState());
            assertEquals("COMPLETE",r.get(6).technical().openingState());
            assertEquals(HistoryWorker.JSON.valueToTree(r),HistoryWorker.JSON.valueToTree(replay(holes(i,3)).analytics().intervals()));
        }
        var changed=change(holes(3),x->{
            for(String path:List.of("response/page/items/0","proofs/0/archive","proofs/0/decision/eligibleCandle"))
                nodeAt(x,"/slices/0/pages/0/"+path).put("high",30000);
        });
        assertEquals(30000d,replay(changed).analytics().intervals().get(4).technical().values().get("openingHigh"));
        var longer=change(holes(2),x->nodeAt(x,"/analytics/indicators").put("opening",3));
        assertEquals("OPENING_EVIDENCE_MISSING",replay(longer).analytics().intervals().get(4).technical().openingState());
        var mixed=change(holes(),x->nodeAt(x,"/analytics").putArray("frames").add("ONE_DAY").add("THREE_MINUTE"));
        assertTrue(replay(mixed).analytics().intervals().stream().noneMatch(i->i.technical().values().containsKey("openingHigh")));
    }
    @Test void exactTail() {
        double[] x=new double[100];
        Arrays.fill(x,0,7,-.02); x[7]=-.001;
        for(String mass:List.of(".07",".05",".0699999999999999999","1e-400")) {
            var d=SampleStats.describe(x,null,new BigDecimal(mass));
            assertEquals(.02,d.historicalVar()); assertEquals(.02,d.expectedShortfall());
        }
        assertEquals(.001,SampleStats.describe(x,null,new BigDecimal(".0700000000000000001")).historicalVar());
        assertEquals(.1401/7.1,SampleStats.describe(x,null,.071).expectedShortfall(),1e-16);
        assertEquals(-1,SampleStats.describe(new double[]{1,2},null,.01).historicalVar());
        for(double p:new double[]{0,-.1,.5,1,Double.NaN,Double.POSITIVE_INFINITY})
            assertThrows(IllegalArgumentException.class,()->SampleStats.describe(x,null,p));
    }
    @Test void profilesAndPatterns() {
        var p=new PriceProfile(StudyTest.PROFILE,new BigDecimal(".05"),T,T.plusSeconds(180),false);
        var bars=new ArrayList<PriceProfile.Visit>();
        for(int i=0;i<3;i++) {
            var a=T.plusSeconds(i*60L);
            bars.add(new PriceProfile.Visit(a,a.plusSeconds(60),BigDecimal.valueOf(i==2?98:99),
                    BigDecimal.valueOf(i==2?102:101),BigDecimal.valueOf(100),BigDecimal.valueOf(100),0L));
        }
        var panel=p.panel(id(1),"ONE_MINUTE",bars,T.plusSeconds(180),null);
        assertEquals("TWO_SIDED",panel.session().sessionClass());
        assertEquals("UNAVAILABLE",panel.developing().sessionClass());
        assertEquals(99,panel.developing().initialLow());
        assertEquals(101,panel.session().initialHigh());
        assertEquals(11,panel.session().time().total());
        assertNull(panel.session().executionVwap());
        assertEquals("GAP_OR_PARTIAL",p.panel(id(1),"ONE_MINUTE",bars,T.plusSeconds(179),null).session().status());
        var filter=new Technicals(StudyTest.TA,null);
        assertTrue(filter.step(new Technicals.Bar(100,102,92,101,null)).patterns().contains("DOJI"));
        assertFalse(filter.step(new Technicals.Bar(100,102,93,101,null)).patterns().contains("DOJI"));
        assertTrue(filter.step(new Technicals.Bar(100,102,98,101,null)).patterns().contains("HAMMER_SHAPE"));
        assertFalse(filter.step(new Technicals.Bar(100,102,98.01,101,null)).patterns().contains("HAMMER_SHAPE"));
    }

    @Test void decimalRankThroughDailyStudy() {
        var j=change(StudyTest.enable(example(101,0,0,0,null,0)),x->{
            var r=nodeAt(x,"/analytics");
            r.putArray("frames").add("ONE_DAY");
            r.putArray("families").add("DISTRIBUTION");
            r.put("tail",new BigDecimal(".07")).put("window",100).put("cadence",101);
            double level=100;
            for(int i=0;i<=100;i++) {
                if(i>0) level*=Math.exp(i<=7?-.02:i==8?-.001:0);
                var b="/slices/"+i+"/pages/1/";
                for(String path:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle"))
                    nodeAt(x,b+path).put("high",level).put("low",level).put("close",level).put("open",level);
            }
        });
        var d=replay(j).analytics().intervals().getLast().distribution();
        assertEquals(100,d.count());
        assertEquals(.02,d.historicalVar(),1e-13); assertEquals(.02,d.expectedShortfall(),1e-13);
        var plus=change(j,x->nodeAt(x,"/analytics").put("tail",new BigDecimal(".0700000000000000001")));
        assertEquals(.001,replay(plus).analytics().intervals().getLast().distribution().historicalVar(),1e-13);
    }
    @Test void expiryAndSeasonalControl() {
        var settings=change(StudyTest.enable(example(5,0,1,0,null,0)),x->{
            var r=nodeAt(x,"/analytics");
            r.putArray("instruments").add(id(1).toString());
            r.putArray("pairs");
            r.putArray("frames").add("ONE_MINUTE");
            r.put("seasonal",true).put("cadence",1);
        });
        var result=replay(settings).analytics().intervals();
        var ratio=DescriptiveStudy.Field.SEASONAL_VOLUME_RATIO;
        for(int i=0;i<5;i++) {
            assertFalse(result.get(10+i).observations().containsKey(ratio));
            assertEquals(1d,result.get(15+i).observations().get(ratio));
            assertFalse(result.get(20+i).observations().containsKey(ratio));
        }
        var types=new TreeMap<Instant,String>();
        for(int i=0;i<5;i++) types.put(T.plusSeconds(86400L*i),i==3?"SPECIAL":"REGULAR");
        var policy=new DescriptiveStudy.Cohorts("classes",T,types,1d);
        assertEquals("WIDE",policy.spread(1.1));
        assertEquals("TIGHT",policy.spread(1d));
        assertEquals("NO_BOOK",policy.spread(null));
        var special=change(settings,x->nodeAt(x,"/analytics").set("cohorts",JSON.valueToTree(policy)));
        assertFalse(replay(special).analytics().intervals().get(15).observations().containsKey(ratio));
        var missing=change(settings,x->nodeAt(x,"/slices/7/pages/0/proofs/1/decision").remove("eligibleCandle"));
        assertFalse(replay(missing).analytics().intervals().get(16).observations().containsKey(ratio));
    }
}
