package com.qfae.ingestion.shadow;

import java.util.*;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import com.qfae.pricing.research.*;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.volatility.implied.SmileCalibration.*;
import static com.qfae.pricing.model.PricingModelType.*;
import static com.qfae.pricing.research.Models.*;
import static com.qfae.ingestion.shadow.ResearchTest.LAW;
import static java.lang.Math.*;

class ModelTest {
    static final Budget B=new Budget(512,1024,200,2e-7,512,1e-14);
    static final Input ATM=new Input(BLACK_SCHOLES_MERTON,true,100,100,1,.05,.02);
    static final Input FIXED=new Input(BLACK_76,true,100,95,.5,-.015,0);
    @Test void treeBoundsAndConvergence() {
        double prev=1;
        for(int n:new int[]{32,128,512,1024}) {
            double a=tree(ATM,.2,n),err=abs(a-analytic(ATM,.2));
            assertTrue(err<prev); prev=err;
            var put=new Input(ATM.model(),false,100,100,1,.05,.02);
            assertEquals(100*(exp(-.02)-exp(-.05)),a-tree(put,.2,n),1e-10);
        }
        assertTrue(prev<.002);
        assertEquals(analytic(FIXED,0),tree(FIXED,0,4));
        assertThrows(IllegalArgumentException.class,()->tree(ATM,.0001,10));
        assertThrows(IllegalArgumentException.class,()->tree(FIXED,100,1024));
        assertThrows(IllegalArgumentException.class,()->new Kou(.5,.1,1,2));
        assertThrows(IllegalArgumentException.class,()->new Heston(0,1,.01,.3,1));
        assertThrows(IllegalArgumentException.class,()->smile(100,500,1,LAW.sabr()));
    }
    @Test void transformReductionsAndLimits() {
        var h=new Heston(.03,2,.04,0,-.5);
        var p=new Parameters(sqrt(h.integrated(1)),h,LAW.jump(),LAW.kou(),LAW.sabr());
        assertEquals(analytic(ATM,p.sigma()),evaluate(Family.HESTON,ATM,p,B).price());
        assertEquals(evaluate(Family.MERTON,ATM,p,B).price(),evaluate(Family.BATES,ATM,p,B).price());
        p=new Parameters(.2,LAW.heston(),new Jump(0,-.08,.14),new Kou(0,.1,5,5),LAW.sabr());
        assertEquals(analytic(ATM,.2),evaluate(Family.MERTON,ATM,p,B).price());
        assertEquals(analytic(ATM,.2),evaluate(Family.KOU,ATM,p,B).price());
        assertEquals(evaluate(Family.HESTON,ATM,p,B).price(),evaluate(Family.BATES,ATM,p,B).price());
        var violation=new Parameters(.2,new Heston(.03,1,.01,.56,-.7),LAW.jump(),LAW.kou(),LAW.sabr());
        assertEquals("FELLER_VIOLATED",evaluate(Family.HESTON,ATM,violation,new Budget(8,2048,600,1e-5,16,1e-9)).diagnostic());
        var rough=new Budget(16,8,2,1e-12,2,1e-14);
        assertThrows(IllegalArgumentException.class,()->evaluate(Family.HESTON,ATM,LAW,rough));
        assertThrows(IllegalArgumentException.class,()->evaluate(Family.MERTON,ATM,LAW,rough));
        for(var f:List.of(Family.MERTON,Family.BATES,Family.KOU,Family.HESTON)) {
            var put=new Input(ATM.model(),false,100,100,1,.05,.02);
            assertEquals(100*(exp(-.02)-exp(-.05)),evaluate(f,ATM,LAW,B).price()-evaluate(f,put,LAW,B).price(),1e-10);
        }
    }
    @Test void generators() {
        for(var i:List.of(ATM,FIXED)) for(var family:List.of(Family.ANALYTIC,Family.HESTON,Family.MERTON)) {
            var a=GeneratorCheck.test(i,family,LAW,B,.002,256);
            var b=GeneratorCheck.test(i,family,LAW,B,.001,256);
            assertTrue(abs(b.residual())<abs(a.residual())+1e-8 && abs(b.residual())<.0001,b::toString);
        }
    }
    @Test void deterministicStreamsAndCash() {
        var call=new Simulation.Contract(ATM,1);
        var cfg=new Simulation.Settings(42,2048,8,8,1,true,true,1.96);
        var parallel=new Simulation.Settings(42,2048,8,8,3,true,true,1.96);
        var f=Family.BATES_MC;
        assertEquals(Simulation.simulate(List.of(call),f,LAW,cfg,List.of()),
                Simulation.simulate(List.of(call),f,LAW,parallel,List.of()));
        assertEquals(0,Simulation.simulate(List.of(call,new Simulation.Contract(ATM,-1)),f,LAW,parallel,List.of()).error());
        var cash=List.of(new Simulation.Cash(.5,2));
        assertThrows(IllegalArgumentException.class,()->Simulation.simulate(List.of(call),Family.GBM_MC,LAW,cfg,cash));
        var c=new Simulation.Contract(new Input(BLACK_SCHOLES_MERTON,true,100,90,1,0,0),1);
        var zero=new Parameters(0,null,null,null,null);
        var m=new Simulation.Settings(42,64,1,4,1,false,false,1.96);
        assertEquals(8,Simulation.simulate(List.of(c),Family.GBM_MC,zero,m,cash).price(),1e-12);
        assertThrows(IllegalArgumentException.class,()->Simulation.simulate(List.of(new Simulation.Contract(FIXED,1)),
                Family.GBM_MC,zero,m,cash));
    }
    static Slice slice(double t) {
        var nodes=new ArrayList<Node>();
        for(int strike:new int[]{58,71,83,95,100,103,120,141,184})
            nodes.add(new Node(strike,log(strike/100.),.04*t,null,null,null,"synthetic"));
        return new Slice(Instant.EPOCH.plusSeconds((long)(t*31536000)),t,100,exp(-.04*t),"flat",nodes,0);
    }
    @Test void finiteSupportAndLocalVariance() {
        var p=new Distribution.Policy(64,64,1e-8,.5,.0001);
        var a=new Raw(.02,0,0,0,1); var b=new Raw(.04,0,0,0,1);
        var law=Distribution.law(slice(1),b,.05,p);
        assertTrue(law.mass()<1 && law.mass()>.98);
        assertEquals(100*exp(-.02),law.quantile(),1e-9);
        var fit=Distribution.local(slice(.5),a,slice(1),b,p);
        assertEquals("INTERIOR_ONLY",fit.status());
        for(double v:fit.midpointVol()) assertEquals(.2,v,1e-12);
        assertTrue(fit.fineError()<fit.coarseError());
        assertEquals("CALENDAR_OR_GAMMA",Distribution.local(slice(.5),b,slice(1),a,p).status());
        assertThrows(IllegalArgumentException.class,()->Distribution.second(2,2,3,0,1,2));
    }
}
