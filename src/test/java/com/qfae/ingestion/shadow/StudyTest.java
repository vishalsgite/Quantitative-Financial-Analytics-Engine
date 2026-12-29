package com.qfae.ingestion.shadow;

import java.util.*;
import java.time.*;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static com.qfae.ingestion.shadow.DescriptiveStudy.*;
import static com.qfae.ingestion.shadow.DescriptiveStudy.Field.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.JSON;

class StudyTest {
    static final Technicals.Settings TA=new Technicals.Settings(3,2,3,2,2,2,2,.1,.02,.2);
    static final Econometrics.Policy POLICY=new Econometrics.Policy(30,1,4,5,3,1e-9,1);
    static final AsyncStudy.Clock CLOCK=new AsyncStudy.Clock(1500,500,3000,1000,2048);
    static final PriceProfile.Policy PROFILE=new PriceProfile.Policy(20,60,.7,2,512,2048,3,T.plusSeconds(60));
    static Pair link(int a,Field x,int b,Field y) {
        return new Pair(new Ref(id(a),x),new Ref(id(b),y),null,x==CLOSE && y==CLOSE && a==0 && b==1);
    }
    static HistoryBatch enable(HistoryBatch input) {
        var req=new Request("offline-test",List.of(Family.values()),List.of(id(0),id(1),id(2),id(3),id(16)),
                List.of("ONE_MINUTE","ONE_DAY"),List.of(link(0,CLOSE,1,CLOSE),link(0,RETURN,1,RETURN),
                link(1,CLOSE,2,CLOSE),link(1,CLOSE,16,CLOSE),link(2,OI,2,CLOSE),link(2,IV,0,CLOSE)),30,3,4,2,.94,BigDecimal.valueOf(.05),2,false,TA,
                PROFILE,CLOCK,POLICY,new Limits(48,12,4096,1024,5000000,1800000),null);
        return change(input,x->x.set("analytics",JSON.valueToTree(req)));
    }
    static HistoryBatch job(int rev,String previous) { return enable(ExchangeTest.job(rev,previous)); }
    @Test void integrated() {
        var input=job(0,null);
        var report=HistoryTest.replay(input).analytics();
        assertTrue(report.missing().isEmpty());
        assertTrue(report.intervals().stream().anyMatch(v->v.technical().values().containsKey("rsi")));
        assertTrue(report.profiles().stream().anyMatch(v->v.session().executionVwap()!=null));
        assertTrue(report.relationships().stream().anyMatch(v->v.rolling()!=null));
        assertTrue(report.asynchronous().stream().anyMatch(v->!v.result().hy().isEmpty()));
    }

    @Test void candleCausalityAndFilters() {
        var ta=new Technicals(TA,null);
        var b=new Technicals.Bar(100,101,99,100,0d);
        var x=ta.step(b);
        assertNull(x.action().change());
        assertTrue(x.values().get("obv")==0);
        var middle=ta.step(new Technicals.Bar(100,106,99,102,10d));
        assertFalse(middle.values().containsKey("confirmedHigh"));
        var next=ta.step(new Technicals.Bar(102,103,99,100,20d));
        assertEquals(106d,next.values().get("confirmedHigh"));
        assertEquals(-10d,next.values().get("obv"));
        assertTrue(next.patterns().contains("ENGULFING"));
        assertFalse(middle.values().containsKey("confirmedHigh"));
        assertThrows(UnsupportedOperationException.class,()->middle.values().clear());
        ta.resetVolume();
        assertFalse(ta.step(b).values().containsKey("vwma"));
        var series=new Technicals(TA,null);
        for(int i=1;i<=30;i++) {
            var v=series.step(new Technicals.Bar(42,42,42,42,null));
            assertFalse(v.values().containsKey("obv"));
            assertFalse(v.values().containsKey("rsi"));
            assertFalse(v.values().containsKey("percentB"));
            assertEquals(i>=3,v.values().containsKey("ema"));
            if(i>6) assertEquals(42d,v.values().get("tema"));
        }
        assertThrows(IllegalArgumentException.class,()->new Technicals.Bar(2,1,2,3,0d));
    }
    @Test void statisticalProperties() {
        var flat=SampleStats.describe(new double[]{0,0,0},new double[3],.05);
        assertNull(flat.z()); assertNull(flat.weighted()); assertEquals(0d,flat.sd());
        var large=SampleStats.describe(new double[]{1e12+1,1e12+2,1e12+3},null,.1);
        assertEquals(1d,large.sampleVariance(),1e-12);
        var z=SampleStats.describe(new double[]{-.2,-.1,0,.1,.2},null,.3);
        assertEquals(1./6,z.expectedShortfall(),1e-14);
        assertEquals(-.1,z.q25(),1e-15);
        double[] r={1,2,2,3,4,4,7,0,7};
        var s=Relationships.compute(r,r,null,2,4,.95,null);
        assertEquals(1,s.kendall(),1e-12);
        assertNull(Relationships.compute(r,new double[r.length],null,1,3,.9,null).pearson());
        assertEquals("HIGH",SampleStats.alert("gap",9,new double[]{0,1,2,1,2},2,.94,0).state());
        assertEquals("ZERO_SCALE",SampleStats.alert("gap",9,new double[]{1,1,1},2,.94,0).state());
    }
    @Test void overlapAgainstAllPairs() {
        var random=new Random(4242);
        for(int k=0;k<150;k++) {
            var x=new ArrayList<AsyncStudy.Sample>();
            var y=new ArrayList<AsyncStudy.Sample>();
            for(var lane:List.of(x,y)) {
                long time=0;
                for(int i=0;i<19;i++) {
                    time+=random.nextInt(30)+1;
                    lane.add(new AsyncStudy.Sample(time,50+random.nextDouble(),time+100));
                }
            }
            long shift=random.nextInt(100)-50;
            double sum=0; int count=0;
            for(int i=1;i<x.size();i++) for(int j=1;j<y.size();j++) {
                var a=x.get(i-1); var b=x.get(i); var c=y.get(j-1); var d=y.get(j);
                if(Math.min(b.time()+shift,d.time())-Math.max(a.time()+shift,c.time())>0) {
                    count++;
                    sum+=Math.log(b.price()/a.price())*Math.log(d.price()/c.price());
                }
            }
            var result=AsyncStudy.estimate(x,y,shift);
            assertEquals(count,result.overlaps());
            assertEquals(sum,result.covariance(),1e-14);
        }
        var a=new AsyncStudy.Sample(0,5,4);
        var b=new AsyncStudy.Sample(1,6,4);
        var c=new AsyncStudy.Sample(2,9,4);
        assertNull(AsyncStudy.estimate(List.of(a,b),List.of(b,c),0).covariance());
        assertThrows(IllegalArgumentException.class,()->AsyncStudy.measure(T,List.of(a,a),List.of(a,c),CLOCK,1));
        assertThrows(IllegalArgumentException.class,()->AsyncStudy.measure(T,List.of(b,a),List.of(a,c),CLOCK,1));
    }
    @Test void plantedLagAndBreaks() {
        var g=new Random(18);
        double[] a=new double[300],b=new double[300],q=new double[300];
        for(int j=0;j<a.length;j++) {
            a[j]=g.nextGaussian();
            if(j>=3) b[j]=a[j-3];
            q[j]=a[j]*(j<150?1:5)+.01*g.nextGaussian();
        }
        assertEquals(3,Relationships.compute(a,b,null,6,20,.95,null).peak());
        assertEquals(-3,Relationships.compute(b,a,null,6,20,.95,null).peak());
        assertEquals("BREAK_SCREEN",Econometrics.compute(a,q,POLICY,true).status());
        assertEquals("SINGULAR",Econometrics.compute(a,a,POLICY,true).status());
        assertEquals("SINGULAR",Econometrics.compute(a,new double[300],POLICY,true).status());
        assertEquals("INSUFFICIENT",Econometrics.compute(new double[5],new double[5],POLICY,false).status());
    }
    @Test void profilesDoNotTurnQuotesOrBarsIntoTrades() {
        var v=new TreeMap<Long,Long>(Map.of(100L,2L,101L,8L,103L,8L,104L,2L));
        var shape=PriceProfile.shape(v,.7,null,105);
        assertEquals(101L,shape.poc()); assertEquals(20,shape.total());
        assertEquals(101L,shape.low()); assertEquals(103L,shape.high());
        assertEquals("ABOVE",shape.location());
        var a=new PriceProfile.Visit(T,T.plusSeconds(60),BigDecimal.valueOf(100),BigDecimal.valueOf(102),
                BigDecimal.valueOf(101),BigDecimal.valueOf(102),77L);
        var profile=new PriceProfile(PROFILE,new BigDecimal("0.05"),T,T.plusSeconds(120),false);
        var developing=profile.panel(id(1),"ONE_MINUTE",List.of(a),T.plusSeconds(60),null).session();
        assertNull(developing.executionVwap());
        assertEquals(77L,developing.volume().total()); assertEquals(3,developing.time().total());
        assertEquals("DEVELOPING",developing.phase());
        assertEquals("UNCOVERED_END",profile.panel(id(1),"ONE_MINUTE",List.of(a),T.plusSeconds(120),null).session().status());
    }
    @Test void pinnedRevisionAndPrivateEvaluation() {
        var a=enable(example(5,1,1,0,null,0));
        var b=enable(example(5,1,1,1,"0".repeat(64),0));
        var r=HistoryTest.replay(a).analytics();
        var fixed=HistoryTest.replay(b).analytics();
        assertFalse(r.evaluationOnly().isEmpty());
        assertFalse(r.profiles().stream().filter(s->s.instrument().equals(id(0))).anyMatch(s->s.session().volume()!=null));
        assertEquals(r.intervals().getFirst(),fixed.intervals().getFirst());
        assertNotEquals(r.intervals(),fixed.intervals());
        assertArrayEquals(HistoryWorker.bytes(r),HistoryWorker.bytes(HistoryTest.replay(a).analytics()));
        assertThrows(IllegalArgumentException.class,()->HistoryTest.replay(change(a,z->nodeAt(z,"/analytics/limits")
                .put("bytes",1024))));
        assertThrows(IllegalArgumentException.class,()->change(a,z->nodeAt(z,"/analytics").put("decay",1)));
    }
    @Test void longDailyPathAndSyntheticCustody() {
        var mixed=enable(example(45,0,1,0,null,37));
        assertEquals("STUDY_BYTES",assertThrows(IllegalArgumentException.class,()->HistoryTest.replay(mixed)).getMessage());
        var job=change(mixed,x->nodeAt(x,"/analytics").putArray("frames").add("ONE_DAY"));
        var results=HistoryTest.replay(job).analytics();
        assertTrue(results.relationships().stream().anyMatch(v->v.tests()!=null && v.tests().n()==30 && v.tests().x()!=null));
        var input=change(enable(MicroTest.attach(PositioningTest.matched(),false)),z->z.put("view","AS_KNOWN"));
        assertThrows(IllegalArgumentException.class,()->HistoryTest.replay(input));
    }
}
