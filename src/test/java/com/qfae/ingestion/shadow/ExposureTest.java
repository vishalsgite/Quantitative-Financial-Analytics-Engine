package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.*;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.pricing.blackscholes.Sensitivities.Risk;
import com.qfae.pricing.service.PremiumAttribution;
import java.time.*;
import java.util.*;
import java.nio.file.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.GammaProfile.*;
import static com.qfae.pricing.model.PricingModelType.*;

class ExposureTest {
    static final Grid GRID=new Grid(.94,1.06,25,80,1e-11,.001,900);
    static Hedge.Assumption scenario(Hedge.Sign sign,Motion motion) {
        return new Hedge.Assumption(sign.name(),"1","Synthetic "+sign,"test-only",T,sign,
                Map.of(),motion,.001,.002,30);
    }
    static HistoryBatch job(int rev,String prior) {
        var base=AdvancedTest.combined(rev,prior);
        var request=new ExposureHistory.Request("synthetic",List.of(),30,2,3,11,3,60000,.001,2500000,GRID,
                List.of(scenario(Hedge.Sign.LONG,Motion.FIXED_IV),scenario(Hedge.Sign.CALL_LONG,Motion.STICKY_STRIKE),
                        scenario(Hedge.Sign.SHORT,Motion.SSVI_LOG_MONEYNESS)),base.policy().units());
        return change(base,x->x.set("exposure",JSON.valueToTree(request)));
    }
    @Test void qualifiedRevisionsAndCoverage() {
        var base=job(0,null);
        var r=replay(base).exposure();
        assertEquals(r,replay(base).exposure());
        var first=r.cuts().getFirst();
        assertEquals("QUALIFIED",first.status(),()->first.excluded().toString());
        assertEquals(28,first.expected());
        var next=r.cuts().get(2);
        assertEquals("MATCHED",next.migration().status());
        assertNotNull(next.migration().movement().get(Risk.CHARM).acceleration());
        assertEquals(0,next.migration().gammaDrivers().get("RESIDUAL"),1e-8);
        assertEquals("NO_ROOT_DETECTED",first.scenarios().getFirst().profile().status());
        for(var row:next.positions()) {
            assertEquals(row.rawOi()*65L,row.units().longValueExact());
            assertEquals(row.gammaHedgeNotionalOnePct()/200,row.gammaPnlOnePct(),1e-6);
            assertNotNull(row.attribution());
        }
        var changed=replay(job(1,"synthetic")).exposure();
        assertEquals(r.cuts().get(4),changed.cuts().get(4));
        assertEquals(r.cuts().get(5),changed.cuts().get(5));
        assertNotEquals(r.cuts().get(9).absoluteBounds(),changed.cuts().get(9).absoluteBounds());
        assertTrue(replay(change(base,x->nodeAt(x,"/policy").putArray("units"))).exposure()
                .cuts().stream().allMatch(c->c.scenarios().isEmpty()));
        var normalized=replay(change(base,x->nodeAt(x,"/policy/units/0").put("unit","UNDERLYING_UNITS")));
        for(var p:normalized.exposure().cuts().getFirst().positions()) assertEquals(p.rawOi(),p.units().longValueExact());
        assertThrows(IllegalArgumentException.class,()->replay(change(base,x->nodeAt(x,"/exposure").put("bytes",1))));
    }
    @Test void fixedForwardHedgesAndExplicitPositions() {
        var base=change(job(0,null),x->{
            nodeAt(x,"/policy").put("model","BLACK_76");
            var q=nodeAt(x,"/exposure");
            q.putArray("universe").add(id(2).toString()).add(id(17).toString());
            var a=nodeAt(q,"/assumptions/0").put("sign","SIGNED_CONTRACTS");
            a.putObject("positions").put(id(2).toString(),-5).put(id(17).toString(),8);
            nodeAt(q,"/assumptions/1").put("knownAt",T.plusSeconds(1000).toString());
        });
        var c=replay(base).exposure().cuts().getFirst();
        assertEquals("QUALIFIED",c.status());
        var signed=c.scenarios().getFirst();
        assertEquals(-325,signed.adjustments().getFirst().assumedUnits());
        assertEquals(520,signed.adjustments().getLast().assumedUnits());
        assertEquals("PARALLEL_RATIO",signed.profile().coordinate());
        assertTrue(signed.adjustments().stream().allMatch(a->a.futureLots()!=null));
        assertEquals("UNAVAILABLE_ASSUMPTION",c.scenarios().get(1).status());
    }

    static Leg planted(double k,double qty) {
        return new Leg(new Input(BLACK_76,true,100,k,.25,.02,0),.18,qty,null);
    }
    static GammaProfile.Result roots() {
        return new GammaProfile(List.of(planted(82,1),planted(100,-1),planted(124,1)),
                Motion.FIXED_IV,0,0,new Grid(.65,1.4,21,100,1e-11,1e-9,600)).search();
    }
    @Test void plantedRootsAndFlatZero() {
        var r=roots();
        assertEquals(2,r.roots().size());
        assertNotNull(r.nearest());
        assertEquals("FLAT_ZERO_GRID",new GammaProfile(List.of(planted(100,1),planted(100,-1)),
                Motion.FIXED_IV,0,0,GRID).search().status());
        double w=.09,d=.14;
        double k=100*Math.exp(.5*w*w);
        var legs=List.of(planted(k*Math.exp(-d),1),planted(k,-2*Math.exp(-d*d/(2*w*w))),planted(k*Math.exp(d),1));
        var t=new GammaProfile(legs,Motion.FIXED_IV,0,0,new Grid(.84,1.22,25,90,1e-9,1e-8,600)).search();
        assertNull(t.confirmedFlip());
        assertEquals(1,t.nearestCandidate().ratio(),1e-7);
        assertEquals("TANGENCY_CANDIDATE",t.nearestCandidate().type());
    }
    @Test void scaledPartialsBoundaryAndSurfaceDomain() {
        for(var model:List.of(BLACK_76,BLACK_SCHOLES_MERTON)) {
            for(double time:List.of(0d,1e-9,.5)) for(double vol:List.of(0d,1e-6,.2,4d)) {
                var a=new Input(model,false,100,100,time,0,0);
                var v=BlackScholesFormula.prepare(a).evaluate(vol);
                var h=Sensitivities.higher(a,vol,v);
                assertEquals(time*vol>0,h.usable());
                if(!h.usable()) continue;
                assertTrue(Double.isFinite(h.zomma()));
                var scaled=Sensitivities.scaled(Sensitivities.raw(v,h),65,2,.01,1d/365,.01);
                assertEquals(h.color()*65*4/365,scaled.get(Risk.COLOR),Math.abs(h.color())*1e-12);
                assertEquals(h.ultima()*65*1e-6,scaled.get(Risk.ULTIMA),Math.abs(h.ultima())*1e-15);
            }
        }
        var deep=new Input(BLACK_76,false,900,100,.1,0,0);
        assertFalse(Sensitivities.higher(deep,.001,BlackScholesFormula.prepare(deep).evaluate(.001)).usable());
        var fit=com.qfae.volatility.implied.SmileCalibration.calibrate(AdvancedTest.surface(.3,1,.2),AdvancedTest.FIT,null);
        var slice=fit.curves().getFirst();
        double f=slice.data().forward();
        var leg=new Leg(new Input(BLACK_76,true,f,f,slice.data().years(),.061,0),.2,100,slice);
        for(var mode:List.of(Motion.SVI_LOG_MONEYNESS,Motion.SSVI_LOG_MONEYNESS,Motion.STICKY_FORWARD_DELTA)) {
            assertNull(shift(leg,2,mode,0,0));
            assertNotNull(shift(leg,1.01,mode,.005,.0001));
        }
    }
}
