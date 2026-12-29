package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.Positioning.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static org.junit.jupiter.api.Assertions.*;

class PositioningTest {
    static BigDecimal v(long n) { return BigDecimal.valueOf(n); }
    static final Rules RULES=new Rules("synthetic",400000,2,4,v(0),v(0),0,v(0));
    static Config config(HistoryBatch job,String frame) {
        return new Config(RULES,frame,12,2,2,.333,2,v(24950),v(25020),v(60),
                Map.of(job.market(),"WEEK",job.market().plusSeconds(86400L*21),"MONTH"),
                job.policy().units(),false,false,false,0);
    }
    static HistoryBatch enable(HistoryBatch job,String frame) {
        return change(job,v->nodeAt(v,"/policy").set("positioning",JSON.valueToTree(config(job,frame))));
    }
    static HistoryBatch matched() { return enable(example(4,3,2,0,null,0),"ONE_DAY"); }

    static Mark mark(int second,Integer price,Long oi,int scale,String generation,int lag) {
        var b=new Binding(id(1),id(0),"kite",1,"NSE","NFO","SYN",Product.FUTURE,LocalDate.of(2026,12,29),
                null,null,new BigDecimal(".05"),50,"test");
        var at=T.plusSeconds(second);
        return new Mark(id(2000+second),b,T.plusSeconds(80000),generation,T,at,at,
                at.minusSeconds(lag),price==null ? null : v(price),at,oi,scale,100L,v(100),null,"INTERVAL",null);
    }
    static Mark mark(int at,Integer price,Long oi) { return mark(at,price,oi,50,"original",0); }

    @Test void quadrantsAndIndependentClocks() {
        var old=mark(0,100,100L);
        int j=0;
        for(var state:List.of("LONG_BUILDUP_PROXY","SHORT_BUILDUP_PROXY","LONG_UNWINDING_PROXY","SHORT_COVERING_PROXY",
                "BOTH_FLAT","FLAT_PRICE","FLAT_OI","MISSING_PRICE","MISSING_OI")) {
            Integer[] prices={101,99,99,101,100,100,101,null,101};
            Long[] oi={110L,110L,90L,90L,100L,110L,100L,120L,null};
            assertEquals(state,movement(old,mark(5,prices[j],oi[j]),RULES).classification());
            j++;
        }
        var x=movement(old,mark(5,null,120L),RULES);
        assertEquals(200,x.unitsPerSecond());
        assertNull(x.points());
        var stale=movement(old,mark(8,100,180L,50,"original",4),RULES);
        assertEquals("STALE_OR_NONADVANCING_PRICE",stale.classification());
        assertEquals(500,stale.unitsPerSecond());
        for(var b:List.of(mark(0,110,101L),mark(-1,110,100L),mark(4,110,101L,40,"original",0),
                mark(4,110,101L,50,"switched",0),mark(500000,110,101L))) {
            assertEquals("INCOMPATIBLE_BASELINE",movement(old,b,RULES).classification());
        }
        var signal=movement(mark(1,100,0L),mark(3,110,1L),RULES);
        assertNull(signal.oiPercent());
        assertEquals(200,signal.ticks().intValueExact());
        assertEquals(10,signal.percent());
        assertEquals(Math.log(1.1),signal.logReturn(),1e-15);
        assertEquals("BELOW_THRESHOLD",movement(old,mark(1,101,110L),new Rules("ticks",5,2,2,
                v(0),v(21),1,v(0))).classification());
        assertThrows(IllegalArgumentException.class,()->new Rules("invalid",0,1,3,v(0),v(1),1,v(1)));
    }

    @Test void nonUniformTimesAndPastOnlyStatistics() {
        var h=new ArrayList<Instrument>();
        var p=config(batch(),"ONE_MINUTE");
        for(int t:new int[]{0,2,7,12,21}) {
            var m=mark(t,100+t,(long)t*t);
            var row=instrument(m,h,h,null,null,p);
            if(t>=7) assertEquals(100,row.acceleration(),1e-12);
            if(t==7) {
                assertEquals(100,row.oiStats().mean());
                assertEquals(2,row.oiStats().n());
                assertEquals(1,row.oiStats().percentile());
                assertTrue(row.oiStats().abnormal());
            }
            if(t==21) assertEquals("CHECK_CLOCKS_AND_UNITS",row.activity().accounting());
            h.add(row);
        }
        var z=stats(40d,List.of(1d,1d,1d),p);
        assertNull(z.z());
        assertNull(z.robustZ());
        assertNull(stats(100d,List.of(1d),p).mean());
        assertEquals(0,mark(1,100,0L).contracts().signum());
        assertEquals(100,mark(1,100,100L,1,"original",0).units().intValueExact());
        assertEquals(2,mark(1,100,100L,1,"original",0).contracts().intValueExact());
    }

    @Test void completeIrregularChainExpiryAndAlignedFutures() {
        var job=matched();
        var cuts=replay(job).positioning().cuts();
        assertEquals(4,cuts.size());
        var third=cuts.get(2);
        var chain=third.chains().getFirst();
        assertEquals("MATCHED",chain.transition());
        assertEquals(3,chain.coverage().eligiblePairs());
        assertNotNull(chain.pcr().acceleration());
        assertEquals(86400,chain.elapsed());
        assertNotNull(chain.call().transportPoints());
        assertNotNull(third.expiryFlow().nextShareChange());
        assertEquals(1,third.expiryFlow().monthlyShare()+third.expiryFlow().weeklyShare(),1e-15);
        var strip=third.futures();
        assertNotNull(strip.nextOfNearNext().velocity());
        assertEquals(v(45),strip.spreads().getFirst().difference());
        assertEquals("SINGLE_MATURITY",cuts.getLast().futures().status());
        assertNull(cuts.getLast().futures().allDeferred());
        assertNull(cuts.getLast().expiryFlow().nextShareChange());
        assertTrue(cuts.getLast().instruments().stream().allMatch(x->x.years()>0));
        var noUnits=change(job,v->nodeAt(v,"/policy").putArray("units"));
        var withheld=replay(noUnits).positioning().cuts().getFirst();
        assertNull(withheld.chains().getFirst().pcr());
        assertNull(withheld.futures().nextOfNearNext());
        var noVolume=change(job,v->nodeAt(v,"/policy/positioning").putArray("volumeUnits"));
        var partial=replay(noVolume).positioning().cuts().get(1);
        assertNull(partial.chains().getFirst().pcr().interval());
        assertNotNull(partial.chains().getFirst().pcr().oi());
        assertNull(partial.futures().volumeDeferred());
        var gap=change(job,v->nodeAt(v,"/slices/9/pages/0/proofs/1/decision").remove("eligibleCandle"));
        var broken=replay(gap).positioning().cuts();
        assertNull(broken.get(1).chains().getFirst().pain());
        assertNull(broken.get(2).chains().getFirst().pcr().velocity());
        assertArrayEquals(bytes(cuts.getFirst()),bytes(broken.getFirst()));
    }

    @Test void sessionCounterAndPriorFitNeverBridgeUnprovenContinuity() {
        var j=enable(example(4,1,1,0,null,0),"ONE_MINUTE");
        var series=replay(j).positioning().cuts();
        var five=series.get(4).instruments().getFirst();
        assertEquals(530*65,five.mark().cumulative().intValueExact());
        assertEquals(-260,five.sessionChange().longValueExact());
        var next=series.get(5).instruments().getFirst();
        assertNull(next.movement().rawChange());
        assertEquals(6500,next.mark().cumulative().intValueExact());
        var sameSlot=replay(change(j,v->nodeAt(v,"/policy/positioning").put("sameTimeOfDay",true))).positioning().cuts();
        assertEquals(2,sameSlot.get(10).instruments().getFirst().oiStats().n());
        var replaced=change(j,v->nodeAt(v,"/slices/6").put("feedGeneration","replacement"));
        assertNull(replay(replaced).positioning().cuts().get(10).instruments().getFirst().movement().baseline());
    }

    @Test void liveChainUsesIdenticalMovementAndDatedUnits() throws Exception {
        var carry=AutomaticPricingTest.carry(PricingInputs.Selection.BSM,.065,.012);
        var configured=new ChainCut.Carry(carry.rate(),carry.yield(),carry.rateRef(),carry.yieldRef(),
                carry.effectiveFrom(),carry.effectiveTo(),carry.knownAt(),null,carry.pricing(),RULES);
        var original=AutomaticPricingTest.synthetic(configured,List.of(),QuotedChainTest.Case.EXACT);
        var x=original.captures().get("r");
        var at=QuotedChainTest.T;
        var first=at.minusSeconds(1);
        var q=new ChainCut.QuantityEvidence("kite","v1","dated",ChainCut.QuantityUnit.CONTRACTS,
                first,AutomaticPricingTest.EXP,first);
        var cut=new ChainCut("grid",QuotedChainTest.SPOT,"NSE","NFO",AutomaticPricingTest.EXP,at,at,at.plusSeconds(10),
                "gen",configured,List.of(),q,x.cut().prefix());
        var row=x.options().get(1);
        var before=QuotedChainTest.tick(2,row.instrument().strike(),BigDecimal.ONE,BigDecimal.TWO,
                first,AutomaticPricingTest.EXP);
        var old=new CanonicalObservation(1,id(5555),before.source(),before.instrument(),before.clocks(),before.quality(),
                new Quote(BigDecimal.ONE,7,110L,null,5L,17L,0L,null,null,null));
        var cap=new ChainCut.Capture(cut,"r",x.requiredRoutes(),x.expectedContracts(),x.options(),x.spot(),
                x.futures(),List.of(old),10,3);
        var active=new ChainCutCoordinator.Pending(cut,original.expected(),original.contracts(),
                new TreeMap<>(Map.of("r",cap)),false,3);
        var canonical=ShadowFoundationTest.JSON.readValue(ShadowFoundationTest.JSON.writeValueAsBytes(active),
                ChainCutCoordinator.Pending.class);
        var event=QuotedChainTest.WORKER.calculate(canonical,at,null,QuotedChainTest.TOPIC).event();
        assertTrue(event.eligibleForPointInTime());
        var signal=event.payload().legs().stream().filter(l->l.changes()!=null).findFirst().orElseThrow().changes().positioning();
        assertEquals(125,signal.unitsPerSecond());
        assertEquals("LONG_BUILDUP_PROXY",signal.classification());
        assertEquals(old.id(),signal.baseline());
    }

    @Test void changingAtmUniverseAndNearNextFar() {
        var job=enable(example(12,3,3,0,null,0),"ONE_DAY");
        var cuts=replay(job).positioning().cuts();
        var shifted=cuts.stream().flatMap(c->c.chains().stream()).filter(x->x.transition().equals("ATM_SHIFT"))
                .findFirst().orElseThrow();
        assertNotNull(shifted.pcr().sameAtmCohortChange());
        var last=cuts.get(10).futures();
        assertEquals(2,last.spreads().size());
        assertNotEquals(last.allDeferred().deferredFraction(),last.nextOfNearNext().deferredFraction());
        assertTrue(last.allDeferred().priorComparison().n()>=2);
        var end=cuts.getLast();
        assertEquals(2,end.futures().maturities().size());
        assertNull(end.futures().allDeferred().velocity());
        assertNull(end.expiryFlow().nextShareChange());
        var c=cuts.getFirst();
        var near=c.chains().getFirst();
        var rows=c.instruments().stream().filter(i->i.mark().contract().product()==Product.OPTION
                && near.expiry().equals(i.mark().expiry())).toList();
        var p=job.policy().positioning();
        var expected=rows.stream().map(i->i.mark().contract()).toList();
        var missing=PositionChain.expiry(p,c.at(),near.expiry(),v(25000),null,rows.subList(1,rows.size()),expected,List.of());
        assertNull(missing.pcr());
        assertFalse(missing.coverage().missing().isEmpty());
        var changed=PositionChain.expiry(p,c.at().plusSeconds(1),near.expiry(),v(25000),null,
                rows.subList(2,rows.size()),expected.subList(2,rows.size()),List.of(c));
        assertNull(changed.pcr().change());
        assertNull(changed.pain().velocity());
    }

    @Test void prefixSweepMatchesDirectPayoutForUnequalAndZeroWeights() {
        var r=new Random(52651);
        for(int n=0;n<200;n++) {
            var rows=new ArrayList<com.qfae.optionchain.maxpain.SettlementPayoffCalculator.GrossStrike>();
            int k=15000;
            for(int i=0;i<2+n%30;i++) {
                k+=1+r.nextInt(150);
                rows.add(new com.qfae.optionchain.maxpain.SettlementPayoffCalculator.GrossStrike(
                        v(k),v(n==0?7:r.nextInt(100000)),v(n==0?7:r.nextInt(100000))));
            }
            var sweep=com.qfae.optionchain.maxpain.SettlementPayoffCalculator.distribution(rows,v(16500));
            var paid=new TreeMap<BigDecimal,BigDecimal>();
            for(var x:sweep.candidates()) {
                long ce=0,pe=0;
                for(var b:rows) {
                    long gap=x.strike().longValueExact()-b.strike().longValueExact();
                    ce+=Math.max(0,gap)*b.callUnits().longValueExact();
                    pe+=Math.max(0,-gap)*b.putUnits().longValueExact();
                }
                assertEquals(v(ce),x.call());
                assertEquals(v(pe),x.put());
                paid.put(x.strike(),v(ce+pe));
            }
            var best=Collections.min(paid.values());
            assertEquals(best,sweep.minimum().payoff());
            assertEquals(paid.keySet().stream().filter(x->paid.get(x).equals(best)).toList(),sweep.minimum().tiedStrikes());
            if(n==0) assertEquals(2,sweep.minimum().tiedStrikes().size());
        }
    }

    @Test void zeroDenominatorCorrectionAndMissingOiAuthority() {
        var job=matched();
        var zero=change(job,v->{
            for(int i:List.of(8,16,24)) {
                String page="/slices/"+i+"/pages/1/";
                for(var key:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle"))
                    nodeAt(v,page+key).put("openInterest",0);
            }
        });
        var cuts=replay(zero).positioning().cuts();
        var first=cuts.getFirst().chains().getFirst();
        assertNull(first.pcr().oi());
        assertNull(first.call().centroid());
        assertNull(cuts.get(1).chains().getFirst().pcr().percent());
        var conflict=change(job,v->{
            var a=(com.fasterxml.jackson.databind.node.ArrayNode)v.at("/policy/units");
            a.add(a.get(0).deepCopy());
        });
        assertNull(replay(conflict).positioning().cuts().getFirst().chains().getFirst().pcr());
        var old=replay(job).positioning().cuts();
        var updated=replay(enable(example(4,3,2,1,digest(bytes(job)),0),"ONE_DAY")).positioning().cuts();
        assertEquals(old.getFirst().chains().getFirst().pcr(),updated.getFirst().chains().getFirst().pcr());
        assertNotEquals(old.get(2).chains().getFirst().pcr().velocity(),updated.get(2).chains().getFirst().pcr().velocity());
        assertNotEquals(old.get(2).futures().maturities().getFirst().acceleration(),updated.get(2).futures().maturities().getFirst().acceleration());
    }

    @Test void expiryMembershipAndLossDoNotMasqueradeAsMigration() {
        var input=matched();
        var missing=change(input,x->nodeAt(x,"/slices/9/pages/1/proofs/1/decision").remove("eligibleCandle"));
        var cuts=replay(missing).positioning().cuts();
        assertEquals(List.of(id(2)),cuts.get(1).membership().lostCoverage());
        assertEquals(List.of(id(2)),cuts.get(2).membership().enteredCoverage());
        assertEquals(7,cuts.getLast().membership().expired().size());
        assertNull(cuts.get(2).expiryFlow().nextShareChange());
        assertNull(cuts.get(2).chains().getFirst().call().transportPoints());
    }

    @Test void signedBasisCrossingAndExpiry() {
        var input=change(matched(),v->{
            for(var path:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle"))
                nodeAt(v,"/slices/5/pages/1/"+path).put("close",24998).put("low",24990);
        });
        var cuts=replay(input).positioning().cuts();
        var first=cuts.getFirst().futures().maturities().getFirst();
        var second=cuts.get(1).futures().maturities().getFirst();
        assertEquals("CONTANGO",first.state());
        assertEquals("BACKWARDATION",second.state());
        assertEquals((-15-19)/86400d,second.velocity(),1e-18);
        assertTrue(second.continuousCarry()<0);
        assertEquals(4,second.convergence().intValueExact());
        assertTrue(cuts.getLast().futures().expected().stream().noneMatch(t->!t.isAfter(input.market())));
    }

    @Test void oiAndPriceStalenessAreIndependentAndFutureBaselinesFail() {
        var b=mark(10,110,500L);
        var x=JSON.valueToTree(b);
        ((com.fasterxml.jackson.databind.node.ObjectNode)x).put("oiAt",T.plusSeconds(3).toString());
        var stale=movement(mark(1,100,200L),parse(bytes(x),Mark.class),RULES);
        assertEquals("STALE_OR_NONADVANCING_OI",stale.classification());
        assertNull(stale.rawChange());
        assertEquals(v(10),stale.points());
        var future=(com.fasterxml.jackson.databind.node.ObjectNode)JSON.valueToTree(mark(2,100,100L));
        future.put("known",T.plusSeconds(11).toString());
        assertNull(movement(parse(bytes(future),Mark.class),b,RULES).baseline());
        var current=movement(mark(0,100,100L),mark(9,102,90L),RULES);
        assertEquals(-500/9d,current.unitsPerSecond(),1e-13);
    }

    @Test void strictAccountingRequiresIndependentAuthorityAndAlignedIntervals() {
        var input=enable(example(4,1,1,0,null,0),"ONE_MINUTE");
        var breach=change(input,v->{
            for(var key:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle"))
                nodeAt(v,"/slices/4/pages/0/"+key).put("volume",0);
        });
        var diagnostic=replay(breach).positioning().cuts().get(1).instruments().getFirst().activity();
        assertEquals("CHECK_CLOCKS_AND_UNITS",diagnostic.accounting());
        assertNull(diagnostic.netShare());
        var strict=change(breach,v->nodeAt(v,"/policy/positioning").put("strictVolumeBound",true));
        assertEquals("BOUND_BREACH",replay(strict).positioning().cuts().get(1).instruments().getFirst().activity().accounting());
        var under=change(input,v->nodeAt(v,"/policy/positioning/volumeUnits/0").put("unit","UNDERLYING_UNITS"));
        var mark=replay(under).positioning().cuts().get(1).instruments().getFirst();
        assertEquals(103,mark.mark().interval().intValueExact());
        assertEquals(1009*65,mark.units().intValueExact());
    }

    public static void main(String[] args) throws Exception {
        var data=new ArrayList<Instrument>();
        var random=new Random(120731);
        var p=config(batch(),"ONE_MINUTE");
        int at=0;
        try(var file=java.nio.file.Files.newBufferedWriter(java.nio.file.Path.of(args[0]))) {
            for(int i=0;i<200;i++) {
                at+=1+random.nextInt(137);
                var m=mark(at,24000+random.nextInt(500),random.nextLong(1000));
                var x=instrument(m,data,data,null,null,p);
                file.write(JSON.writeValueAsString(x));
                file.newLine();
                data.add(x);
                if(data.size()>p.window()) data.removeFirst();
            }
        }
    }
}
