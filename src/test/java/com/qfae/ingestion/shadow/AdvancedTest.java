package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.volatility.implied.SmileCalibration;
import java.math.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.Variation.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.volatility.implied.SmileCalibration.*;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;

class AdvancedTest {
    static final Rules RULES=new Rules(64,2,2,.92,null,Initial.FIRST,false,2,3,.01,64,.2,.7,.95,.05,3,.6,60);
    static final SmileCalibration.Policy FIT=new SmileCalibration.Policy(6,2,120,4,64,1e-10,.04,.002,
            .00001,10d/365,.4,true,true);
    static final Instant OPEN=MicroTest.OPEN;
    static final Instant START=OPEN.plusSeconds(60);
    static List<Sample> path(double... x) {
        List<Sample> samples=new ArrayList<>();
        for(int i=0;i<x.length;i++) samples.add(new Sample(T.plusSeconds((i+1)*60L),x[i],60));
        return samples;
    }
    static List<Slice> surface(double rho,double eta,double vol) {
        List<Slice> curves=new ArrayList<>();
        for(int days:List.of(7,21,42)) {
            double t=days/365d;
            double f=25000*Math.exp(.047*t),theta=t*vol*vol;
            List<Node> nodes=new ArrayList<>();
            for(int j=-7;j<=7;j++) {
                double k=j*.0125;
                double z=eta*k/Math.sqrt(theta);
                double w=.5*theta*(1+rho*z+Math.sqrt(Math.pow(z+rho,2)+1-rho*rho));
                nodes.add(new Node(f*Math.exp(k),k,w,.99*w,1.01*w,null,"planted"));
            }
            curves.add(new Slice(T.plusSeconds(days*86400L),t,f,Math.exp(-.061*t),"TEST",nodes,0));
        }
        return curves;
    }

    static CanonicalObservation vix(int i) {
        var at=T.plusSeconds(86400L*(i/5)+60L*(1+i%5));
        var b=new Binding(id(9000),id(9000),"kite",1999,"NSE","INDICES","INDIA VIX",
                Product.SPOT,null,null,null,BigDecimal.valueOf(.01),null,"vix-test");
        var wire=new Wire("KITE_V3",id(901),0,new Delivery("KITE",id(902),i,0,0),
                32,2,null,null,null,null,null,at.getEpochSecond(),null,null);
        var src=new Source("synthetic",0,i,"test",id(4000+i),"tick",1,b.providerToken(),"offline",null,null,wire);
        var clocks=new Clocks(at,at,null,at,at,at,at,at,at,at,TimestampSource.EXCHANGE_WIRE);
        var q=new Quality(true,Reason.ACCEPTED,true,"references",false,null);
        return new CanonicalObservation(1,id(5000+i),src,b,clocks,q,
                new Quote(BigDecimal.valueOf(14+i*.1),null,null,null,null,null,null,null,null,null));
    }
    static HistoryBatch combined(int rev,String predecessor) {
        return combined(rev,predecessor,2,FIT);
    }
    static HistoryBatch combined(int rev,String predecessor,int expiries,SmileCalibration.Policy fit) {
        var job=PositioningTest.enable(example(4,7,expiries,rev,predecessor,0,true),"ONE_DAY");
        var lanes=new ArrayList<MarketTape.Lane>();
        lanes.add(MicroTest.lane(job,1,200,rev>0));
        lanes.add(MicroTest.lane(job,16,20,false));
        for(int i=2;i<job.references().entries().size();i++) {
            var entry=job.references().entries().get(i);
            var b=entry.binding();
            if(b.product()!=Product.OPTION) continue;
            double strike=b.strike().doubleValue();
            var sample=MicroTest.lane(job,i,5,false);
            var updates=new ArrayList<MarketTape.Update>();
            for(int j=0;j<3;j++) {
                var at=START.plusSeconds(j*60L);
                double t=HistoryPricing.years(at,entry.expiresAt());
                double f=(25005+j*2)*Math.exp(.047*t);
                double atm=.22+.005*j+(rev>0 && j==1 ? .02 : 0);
                double theta=atm*atm*t;
                double rho=-.3+.05*j,phi=.8/Math.sqrt(theta),z=phi*Math.log(strike/f);
                double w=theta/2*(1+rho*z+Math.sqrt((z+rho)*(z+rho)+1-rho*rho));
                var input=new BlackScholesFormula.Input(BLACK_76,b.side()==Side.CE,f,strike,t,.061,0);
                double price=BlackScholesFormula.prepare(input).price(Math.sqrt(w/t));
                var center=BigDecimal.valueOf(Math.round(price*20)).multiply(b.tickSize());
                var spread=new BigDecimal("0.25");
                var bid=new DisplayedBook.Level(1,center.subtract(spread),120,6);
                var ask=new DisplayedBook.Level(1,center.add(spread),100,5);
                updates.add(new MarketTape.Update("premium"+i+"-"+j,new ProviderFields.Position(j,0,0),
                        at,at.plusMillis(10),null,List.of(bid),List.of(ask),false,null,null,null));
            }
            lanes.add(new MarketTape.Lane(sample.source(),OPEN,OPEN.plusSeconds(300),5,true,null,List.of(),
                    updates,List.of(),false));
        }
        var levels=java.util.stream.IntStream.range(0,20).mapToObj(AdvancedTest::vix).toList();
        var request=new AdvancedVolatility.Request("example","ONE_MINUTE",RULES,fit,
                AdvancedVolatility.Premium.PAIRED_BOOK,60000,1e-6,12,2000,1000,id(9000),levels,.02);
        var policy=new MarketTape.Rules("synthetic",2000,1200,65000,5,120000,BigDecimal.TEN,100,
                .45,2,.9,1500,100,1000,1000,3,5000);
        return change(job,x->{
            nodeAt(x,"/policy").put("pricingFrame","ONE_MINUTE");
            x.set("tape",JSON.valueToTree(new MarketTape.Input(policy,lanes)));
            x.set("advanced",JSON.valueToTree(request));
        });
    }

    @Test void pairedSurfaceMovesAndReplay() {
        var job=combined(0,null);
        var result=replay(job);
        var state=result.volatility();
        var fitted=state.surfaces().stream().filter(x->"FITTED".equals(x.status())).toList();
        assertEquals(3,fitted.size(),()->state.surfaces().stream().map(SurfaceHistory.Cut::status).toList().toString());
        var last=fitted.getLast();
        assertNotNull(last.constant().acceleration());
        assertNotNull(last.movements().getFirst().slope().acceleration());
        assertEquals(.23,last.fit().constantIv(),.001);
        assertTrue(last.fit().curves().stream().flatMap(c->c.data().nodes().stream()).allMatch(v->v.projected()!=null));
        assertTrue(state.contracts().stream().anyMatch(c->c.attribution()!=null));
        assertEquals(20,state.context().size());
        assertNull(state.context().getFirst().minus30dIv());
        assertEquals(.14,state.context().getFirst().annualVolatility(),1e-12);
        assertEquals(0,state.context().get(5).openChange());
        assertEquals(20,state.path().size());
        assertTrue(state.path().stream().flatMap(x->x.seasonal().stream()).anyMatch(s->s.previousSessions().count()>=2));
        assertTrue(state.spreads().stream().allMatch(s->s.trailingVariance()==null));
        assertArrayEquals(bytes(state),bytes(replay(job).volatility()));
        var updated=replay(combined(1,"supersedes")).volatility();
        assertEquals(fitted.getFirst(),updated.surfaces().get(5));
        assertNotEquals(fitted.get(1).fit().constantIv(),updated.surfaces().get(6).fit().constantIv());
        assertNull(state.surfaces().get(8).fit());
    }

    @Test void knownSurfacesAndIndependentDerivatives() {
        for(double rho:List.of(-.45,.0,.35)) {
            var s=calibrate(surface(rho,1,.2),FIT,null);
            assertTrue(s.valid(),s.status());
            assertEquals(rho,s.joint().rho(),1e-7);
            assertEquals(1,s.joint().eta(),1e-7);
            assertEquals(.2,s.constantIv(),1e-9);
            for(var c:s.curves()) {
                assertTrue(c.svi().valid(),()->rho+" "+c.svi());
                assertTrue(c.svi().errors().relativeRmse()<1e-6);
                assertTrue(c.ssvi().diagnostics().prices());
                for(var n:c.data().nodes()) {
                    var r=c.svi().parameters();
                    double k=n.k(),h=1e-6;
                    assertEquals((r.at(k+h)-r.at(k-h))/(2*h),r.first(k),1e-8);
                    assertEquals((r.at(k+h)+r.at(k-h)-2*r.at(k))/(h*h),r.second(k),1e-5);
                }
            }
        }
    }

    @Test void invalidGridsNegativeVarianceAndButterflyFailure() {
        var good=surface(-.3,1,.21);
        var a=good.getFirst();
        var b=good.get(1);
        var duplicate=new ArrayList<>(a.nodes());
        duplicate.add(3,a.nodes().get(3));
        var invalid=new Slice(a.expiry(),a.years(),a.forward(),a.discount(),a.basis(),duplicate,0);
        assertEquals("INVALID_OR_DUPLICATE_STRIKE",raw(invalid,FIT,null,false).status());
        assertEquals("STRIKE_COVERAGE",raw(new Slice(a.expiry(),a.years(),a.forward(),a.discount(),a.basis(),
                a.nodes().subList(5,10),0),FIT,null,false).status());
        assertEquals("MATURITY_OR_FORWARD",raw(new Slice(a.expiry(),1e-10,a.forward(),a.discount(),a.basis(),
                a.nodes(),0),FIT,null,false).status());
        assertFalse(calibrate(List.of(a),FIT,null).valid());
        var falling=new Slice(b.expiry(),b.years(),b.forward(),b.discount(),b.basis(),
                b.nodes().stream().map(x->new Node(x.strike(),x.k(),x.w()/10,null,null,null,"test")).toList(),0);
        var result=calibrate(List.of(a,falling),FIT,null);
        assertEquals("NEGATIVE_FORWARD_VARIANCE",result.status());
        assertNull(result.constantIv());
        assertTrue(result.terms().getFirst().forwardVariance()<0);
        assertNull(result.terms().getFirst().forwardVolatility());
        var raw=new Raw(.00001,1.45,.2,0,.0001);
        assertTrue(raw.admissible());
        assertFalse(diagnose(a,raw,128).prices());
        assertFalse(new Joint(.9,2).valid(.15));
        var limited=new SmileCalibration.Policy(6,2,1,2,64,1e-12,.01,.01,.0001,.05,.25,false,false);
        assertFalse(calibrate(good,limited,null).valid());
        var flat=new Slice(a.expiry(),a.years(),a.forward(),a.discount(),a.basis(),a.nodes().stream()
                .map(x->new Node(x.strike(),x.k(),.005,null,null,null,"flat")).toList(),0);
        var fit=raw(flat,FIT,null,false);
        assertFalse(fit.identified() && fit.valid());
    }

    @Test void signedVariationNoiseAndCausalJumpControls() {
        var flat=measure(path(0,0,0,0),RULES,240d,null);
        assertNull(flat.asymmetry());
        assertEquals(0,flat.kernel());
        assertEquals(0,flat.annualEwma());
        assertNull(measure(path(.1),RULES,240d,null).bipower());
        for(int sign:List.of(1,-1)) {
            var sample=measure(path(-.001,.001,.002,-.002,.15*sign),RULES,240d,null);
            assertEquals(sign==1 ? "POSITIVE" : "NEGATIVE",sample.jump().status());
            assertEquals(sample.rv(),sample.positive()+sample.negative());
            assertEquals(.15*sign,sample.jump().magnitude());
            assertTrue(sample.jumpShare()>.5);
            var one=measure(path(sign*.001,sign*.002,sign*.003),RULES,null,null);
            assertEquals(sign==1 ? 1 : 0,one.upShare());
            assertEquals(sign==1 ? 0 : 1,one.downShare());
        }
        var noise=measure(path(.01,-.01,.01,-.01,.01,-.01),RULES,null,null);
        assertTrue(noise.kernel()<noise.rv());
        assertTrue(noise.rawDifference()<0);
        assertEquals(0,noise.jumpVariation());
        var half=new Rules(32,2,1,null,60d,Initial.FIRST,true,2,4,.05,10,.2,.7,.9,.05,3,.6,60);
        var mixed=List.of(new Sample(T,.01,60),new Sample(T.plusSeconds(120),-.01,120));
        var estimate=measure(mixed,half,100d,null);
        assertNull(estimate.annualEwma());
        assertNull(estimate.kernel());
        assertEquals(.25*.75*.02*.02,estimate.ewma(),1e-16);
        assertThrows(IllegalArgumentException.class,()->measure(path(Double.NaN),RULES,null,null));
        var track=new Tracker(RULES);
        for(int i=0;i<6;i++) track.add(T.plusSeconds(i),.2+.001*i*i);
        assertEquals("CRUSH",track.add(T.plusSeconds(6),.09).state());
    }

    @Test void noStaleFitNoFutureInputsAndSourceReplacements() {
        var job=combined(0,null);
        var scheduled=replay(change(job,x->nodeAt(x,"/advanced").put("cadenceMs",300000).put("materialChange",.5)));
        assertEquals("CADENCE",scheduled.volatility().surfaces().get(6).status());
        assertNull(scheduled.volatility().surfaces().get(6).fit());
        var budget=replay(change(job,x->nodeAt(x,"/advanced").put("maxFits",1)));
        assertEquals("FIT_BUDGET",budget.volatility().surfaces().get(6).status());
        var future=change(job,x->nodeAt(x,"/advanced/vix/1/clocks").put("knownAt",job.knowledge().plusSeconds(5).toString()));
        assertEquals(19,replay(future).volatility().context().size());
        var replaced=change(job,x->nodeAt(x,"/advanced/vix/1/source/wire/delivery").put("generation",id(4901).toString()));
        assertNull(replay(replaced).volatility().context().get(1).dynamics().change());
        var denied=change(job,x->nodeAt(x,"/advanced/vix/1/instrument").put("provider","dhan"));
        assertThrows(IllegalArgumentException.class,()->replay(denied));
        var missing=change(job,x->nodeAt(x,"/slices/1/pages/0/proofs/1").put("scope","UNVERIFIED_V1"));
        var answer=replay(missing).volatility();
        assertNull(answer.path().get(6).sample());
        assertNull(answer.path().get(7).sample());
        assertNull(answer.surfaces().get(6).fit());
        var stale=change(job,x->{
            var nodes=(com.fasterxml.jackson.databind.node.ArrayNode)x.at("/tape/lanes");
            for(int i=2;i<nodes.size();i++) {
                var quotes=(com.fasterxml.jackson.databind.node.ArrayNode)nodes.get(i).get("synthetic");
                quotes.remove(1);
            }
        });
        assertNull(replay(stale).volatility().surfaces().get(6).fit());
    }

    @Test void oneCertifiedExpiryHasLivePositionChangeWithoutInventingOtherExpiries() throws Exception {
        var a=AutomaticPricingTest.carry(PricingInputs.Selection.BSM,.065,.012);
        var terms=new ChainCut.Carry(a.rate(),a.yield(),a.rateRef(),a.yieldRef(),a.effectiveFrom(),a.effectiveTo(),
                a.knownAt(),null,a.pricing(),PositioningTest.RULES);
        var base=AutomaticPricingTest.synthetic(terms,List.of(),QuotedChainTest.Case.EXACT);
        var x=base.captures().get("r");
        var observations=new ArrayList<CanonicalObservation>();
        var now=QuotedChainTest.T;
        for(var row:x.options()) {
            int index=Math.toIntExact(row.source().offset());
            var before=QuotedChainTest.tick(index,row.instrument().strike(),BigDecimal.ONE,BigDecimal.TWO,
                    now.minusSeconds(1),AutomaticPricingTest.EXP);
            observations.add(new CanonicalObservation(1,id(3300+index),before.source(),before.instrument(),
                    before.clocks(),before.quality(),new Quote(BigDecimal.ONE,7,110L,null,5L,17L,0L,null,null,null)));
        }
        var q=new ChainCut.QuantityEvidence("kite","v1","dated",ChainCut.QuantityUnit.CONTRACTS,
                now.minusSeconds(1),AutomaticPricingTest.EXP,now.minusSeconds(1));
        var cut=new ChainCut("grid",QuotedChainTest.SPOT,"NSE","NFO",AutomaticPricingTest.EXP,now,now,
                now.plusSeconds(10),"gen",terms,List.of(),q,x.cut().prefix());
        var cap=new ChainCut.Capture(cut,"r",x.requiredRoutes(),x.expectedContracts(),x.options(),x.spot(),
                x.futures(),observations,10,3);
        var active=new ChainCutCoordinator.Pending(cut,base.expected(),base.contracts(),
                new TreeMap<>(Map.of("r",cap)),false,3);
        var event=QuotedChainTest.WORKER.calculate(active,now,null,QuotedChainTest.TOPIC).event();
        assertTrue(event.eligibleForPointInTime());
        var pairs=event.payload().matchedPositions();
        assertNotNull(pairs);
        assertEquals(1,pairs.previousPcr());
        assertEquals(1.5,pairs.pcr());
        assertEquals(.5,pairs.velocity());
        assertNull(Positioning.matched(cut,event.payload().legs(),Map.of(),Map.of()));
    }

    @Test void vixComparisonsRequireThirtyDaysAndCompatibleObservedPath() {
        var policy=new SmileCalibration.Policy(6,2,120,4,64,1e-10,.04,.002,.00001,30d/365,.4,true,true);
        var job=combined(0,null,3,policy);
        var output=replay(job).volatility();
        var state=output.context().get(5);
        assertEquals(.145-.22,state.minus30dIv(),.001);
        assertEquals(3,output.context().get(7).persistence());
        var longRun=example(32,0,0,0,null,0);
        var grid=new TreeMap<Instant,HistoryAnalytics.Bucket>();
        for(var b:replay(longRun).bars()) if(b.frame().equals("ONE_DAY")) grid.put(b.end(),b);
        double expected=0;
        for(int j=2;j<32;j++) expected+=Math.pow(Math.log((25008+j*5.)/(25003+j*5.)),2);
        assertEquals(expected,AdvancedVolatility.trailing(grid,grid.lastKey(),Duration.ofDays(30)),1e-17);
        assertNull(AdvancedVolatility.trailing(grid,grid.lastKey(),Duration.ofDays(32)));
    }

    public static void main(String[] args) throws Exception {
        var root=java.nio.file.Path.of(args[0]);
        var random=new Random(7451);
        try(var out=Files.newBufferedWriter(root.resolve("variation.jsonl"))) {
            for(int i=0;i<128;i++) {
                double[] values=new double[4+i%61];
                for(int j=0;j<values.length;j++) {
                    double noise=i%2==0 ? (j%2==0 ? .002 : -.002) : 0;
                    values[j]=i==0 ? 0 : random.nextGaussian()*.001+noise;
                }
                if(i%5==1) values[values.length-1]+=i%2==0 ? .05 : -.05;
                var result=measure(path(values),RULES,246d,null);
                out.write(JSON.writeValueAsString(Map.of("r",values,"result",result)));
                out.newLine();
            }
        }
        var bean=(com.sun.management.ThreadMXBean)java.lang.management.ManagementFactory.getThreadMXBean();
        var os=(com.sun.management.OperatingSystemMXBean)java.lang.management.ManagementFactory.getOperatingSystemMXBean();
        var gc=java.lang.management.ManagementFactory.getGarbageCollectorMXBeans();
        for(int j=0;j<30;j++) calibrate(surface(-.3,.8,.19),FIT,null);
        long[] ns=new long[100];
        long bytes=0,cpu=os.getProcessCpuTime();
        int success=0,raw=0;
        long collections=gc.stream().mapToLong(java.lang.management.GarbageCollectorMXBean::getCollectionCount).sum();
        try(var out=Files.newBufferedWriter(root.resolve("smiles.jsonl"))) {
            for(int i=0;i<ns.length;i++) {
                double rho=-.6+1.2*random.nextDouble(),eta=.6+.6*random.nextDouble(),vol=.14+.2*random.nextDouble();
                var slices=surface(rho,eta,vol);
                long allocation=bean.getCurrentThreadAllocatedBytes(),start=System.nanoTime();
                var fit=calibrate(slices,FIT,null);
                ns[i]=System.nanoTime()-start;
                bytes+=bean.getCurrentThreadAllocatedBytes()-allocation;
                if(fit.valid()) success++;
                raw+=fit.curves().stream().filter(c->c.svi().valid()).count();
                out.write(JSON.writeValueAsString(Map.of("rho",rho,"eta",eta,"vol",vol,"output",fit)));
                out.newLine();
            }
        }
        Arrays.sort(ns);
        System.out.printf(Locale.ROOT,"surfaces=%d/100 raw=%d/300 us=%.2f/%.2f/%.2f/%.2f perSecond=%.2f allocated=%d cpu_ms=%.2f heap=%d gc=%d%n",
                success,raw,ns[49]/1e3,ns[94]/1e3,ns[98]/1e3,ns[99]/1e3,1e11/Arrays.stream(ns).sum(),bytes/100,
                (os.getProcessCpuTime()-cpu)/1e6,java.lang.management.ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed(),
                gc.stream().mapToLong(java.lang.management.GarbageCollectorMXBean::getCollectionCount).sum()-collections);
    }

    @Test void dailyCloseSessionsHaveSeparateOvernightAndPriorOnlySeasonality() {
        var input=example(8,0,0,0,null,84);
        var r=new AdvancedVolatility.Request("daily","ONE_DAY",RULES,null,AdvancedVolatility.Premium.CLOSE,
                1000,.01,1,2000,1000,null,List.of(),.01);
        var job=change(input,x->x.set("advanced",JSON.valueToTree(r)));
        var a=replay(job).volatility().path();
        assertNull(a.getFirst().sample());
        assertEquals(7,a.getLast().sample().n());
        assertEquals(a.getLast().logReturn(),a.getLast().overnight()+a.getLast().intraday(),1e-14);
        assertNotNull(a.getLast().sample().annualRv());
        var altered=change(job,x->nodeAt(x,"/slices/7/pages/1/proofs/1").put("scope","UNVERIFIED_V1"));
        var b=replay(altered).volatility().path();
        assertEquals(a.subList(0,7),b.subList(0,7));
        assertNull(b.getLast().sample());
        assertThrows(IllegalArgumentException.class,()->change(job,x->nodeAt(x,"/advanced/rules").put("lambda",1)));
    }

    @Test void termInversionIsNotNegativeForwardVariance() {
        var first=surface(.2,1,.26).getFirst();
        var second=surface(.2,1,.19).get(1);
        var s=calibrate(List.of(first,second),FIT,null);
        assertTrue(s.valid());
        assertTrue(s.terms().getFirst().inversion());
        assertTrue(s.terms().getFirst().forwardVariance()>0);
        assertNull(SmileCalibration.linear(first.nodes(),.5));
    }
}
