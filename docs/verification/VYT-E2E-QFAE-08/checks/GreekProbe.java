package com.qfae.ingestion.shadow;

import java.util.*;
import java.nio.file.*;
import java.lang.management.*;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.pricing.blackscholes.Sensitivities;
import com.qfae.pricing.service.PremiumAttribution;
import static com.qfae.pricing.model.PricingModelType.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;

public class GreekProbe {
    static volatile Object sink;
    record Example(Input input,double vol,BlackScholesFormula.Valuation mark,Sensitivities.Higher high,
                   Input end,double volEnd,PremiumAttribution.Extended attribution) {}
    public static void main(String[] args) throws Exception {
        var examples=new ArrayList<Example>();
        var random=new Random(3451);
        for(var model:List.of(BLACK_SCHOLES_MERTON,BLACK_76)) for(int i=0;i<13;i++) {
            double t=i==0 ? 1./31536000 : .003+random.nextDouble();
            double vol=i==1 ? .002 : i==2 ? 3 : .06+random.nextDouble()*.5;
            double r=i<2 ? 0 : i%2==0 ? -.025 : .06;
            double q=i<2 || model==BLACK_76 ? 0 : .016;
            double x=25000,k=x*Math.exp(i<2 ? 0 : (i-7)*vol*Math.sqrt(t));
            for(boolean call:List.of(false,true)) {
                var a=new Input(model,call,x,k,t,r,q);
                var mark=BlackScholesFormula.prepare(a).evaluate(vol);
                var high=Sensitivities.higher(a,vol,mark);
                var b=new Input(model,call,x*(i%2==0 ? 1.0001 : 1.125),k,t*.94,r+.003,q);
                double v=vol*.98;
                examples.add(new Example(a,vol,mark,high,b,v,PremiumAttribution.extended(a,vol,
                        mark.price()+.2,b,v,BlackScholesFormula.prepare(b).price(v)+.3)));
            }
        }
        Path root=Path.of(args[0]);
        Files.write(root.resolve("greeks.json"),bytes(examples));
        Files.write(root.resolve("roots.json"),bytes(ExposureTest.roots()));
        var curve=com.qfae.volatility.implied.SmileCalibration.calibrate(
                AdvancedTest.surface(.3,1,.2),AdvancedTest.FIT,null).curves().getFirst();
        double f=curve.data().forward();
        var leg=new GammaProfile.Leg(new Input(BLACK_76,true,f,f,curve.data().years(),.061,0),.2,100,curve);
        var moves=new TreeMap<String,Object>();
        for(var mode:GammaProfile.Motion.values())
            moves.put(mode.name(),GammaProfile.shift(leg,1.01,mode,.005,.0001));
        Files.write(root.resolve("transport.json"),bytes(Map.of("curve",curve,"moves",moves)));
        var e=examples.get(10);
        bench("partials",10000,()->{
            var v=BlackScholesFormula.prepare(e.input).evaluate(e.vol);
            return Sensitivities.higher(e.input,e.vol,v);
        });
        var job=ExposureTest.job(0,null);
        var result=HistoryTest.replay(job);
        bench("multi",1,()->ExposureHistory.replay(job,result.bars(),result.chains(),result.volatility(),result.liquidity()));
        bench("profile",25,ExposureTest::roots);
    }
    static void bench(String name,int repeat,java.util.function.Supplier<?> work) {
        for(int i=0;i<20*repeat;i++) sink=work.get();
        var bean=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        long start=bean.getCurrentThreadAllocatedBytes();
        var times=new long[100];
        for(int j=0;j<100;j++) {
            long t=System.nanoTime();
            for(int i=0;i<repeat;i++) sink=work.get();
            times[j]=System.nanoTime()-t;
        }
        long alloc=bean.getCurrentThreadAllocatedBytes()-start;
        Arrays.sort(times);
        System.out.printf(Locale.ROOT,"%s ns=%.2f/%.2f/%.2f/%.2f bytes=%d perSecond=%.2f%n",name,
                (double)times[49]/repeat,(double)times[94]/repeat,(double)times[98]/repeat,
                (double)times[99]/repeat,alloc/(100*repeat),repeat*1e11/Arrays.stream(times).sum());
    }
}
