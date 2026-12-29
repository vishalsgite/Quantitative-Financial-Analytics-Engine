package com.qfae.ingestion.shadow;

import java.util.*;
import java.time.*;
import java.nio.file.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.bytes;
import static com.qfae.ingestion.shadow.StudyTest.*;
import static com.qfae.ingestion.shadow.GreekProbe.bench;

/** Generator exports the inputs as well as the candidate responses. No licensed observations. */
public class StudyProbe {
    private static final Technicals.Settings P=new Technicals.Settings(14,12,26,9,5,2,2,.1,.02,.2);
    private static final Random g=new Random(390600);
    static List<Technicals.Bar> candles(int n) {
        var rows=new ArrayList<Technicals.Bar>();
        double c=200;
        for(int i=0;i<n;i++) {
            double o=c+g.nextGaussian();
            c=o+.02+g.nextGaussian();
            rows.add(new Technicals.Bar(o,Math.max(o,c)+g.nextDouble()*2,Math.min(o,c)-g.nextDouble()*2,
                    c,10d+g.nextInt(10000)));
        }
        return rows;
    }
    static Technicals.Result batch(List<Technicals.Bar> bars) {
        var t=new Technicals(P,null);
        Technicals.Result last=null;
        for(var b:bars) last=t.step(b);
        return last;
    }
    public static void main(String[] argv) throws Exception {
        var dir=Path.of(argv[0]);
        var out=new TreeMap<String,Object>();
        var bars=candles(256);
        var filters=new Technicals(P,null);
        out.put("bars",bars);
        out.put("technical",bars.stream().map(filters::step).toList());
        var samples=new ArrayList<Object>();
        int n=300;
        double[] x=new double[n],y=new double[n],z=new double[n],tied=new double[n];
        for(int j=0;j<32;j++) {
            double walk=200,other=200;
            x=new double[n]; y=new double[n]; z=new double[n]; tied=new double[n];
            for(int i=0;i<n;i++) {
                walk+=g.nextGaussian();
                other+=g.nextGaussian();
                x[i]=walk+g.nextGaussian()*.2;
                y[i]=(j%2==0?walk:other)+g.nextGaussian()*.3;
                z[i]=g.nextGaussian()*.02;
                tied[i]=g.nextInt(7);
            }
            samples.add(List.of(x,y,z,tied,SampleStats.describe(z,tied,.05),
                    Relationships.compute(x,tied,y,5,20,.94,null),Econometrics.compute(x,y,POLICY,true)));
        }
        out.put("samples",samples);
        var a=new ArrayList<AsyncStudy.Sample>();
        var b=new ArrayList<AsyncStudy.Sample>();
        for(int i=0;i<300;i++) {
            long at=i*1000L+g.nextInt(401);
            a.add(new AsyncStudy.Sample(at,x[i],at+1500));
            b.add(new AsyncStudy.Sample(at+1000,x[i],at+2500));
        }
        out.put("native",List.of(a,b,AsyncStudy.measure(T,a,b,CLOCK,3)));
        var profile=StudyTest.job(0,null);
        var reconstruction=HistoryTest.replay(profile);
        var minima=new ArrayList<Object>();
        double w=.09,d=.14,center=100*Math.exp(w*w/2);
        for(double sign:new double[]{1,-1,1e-8}) for(double epsilon:new double[]{0,1e-7,-1e-7}) {
            var legs=List.of(ExposureTest.planted(center*Math.exp(-d),sign),
                    ExposureTest.planted(center,-2*sign*Math.exp(-d*d/(2*w*w))*(1+epsilon)),
                    ExposureTest.planted(center*Math.exp(d),sign));
            minima.add(List.of(epsilon,sign,new GammaProfile(legs,GammaProfile.Motion.FIXED_IV,
                    0,0,AdmissionTest.G).search()));
        }
        out.put("minima",minima);
        out.put("bytes",bytes(reconstruction.analytics()).length);
        Files.write(dir.resolve("numerics.json"),bytes(out));
        var first=HistoryTest.replay(StudyTest.job(1,"0".repeat(64)));
        System.out.println("correction intervals="+first.analytics().intervals().size());
        var step=new Technicals(P,null);
        bars.stream().limit(bars.size()-1).forEach(step::step);
        if(!step.step(bars.getLast()).equals(batch(bars))) throw new AssertionError();
        int[] next={0};
        bench("incremental",50,()->step.step(bars.get(next[0]++%bars.size())));
        bench("replay256",1,()->batch(bars));
        var states=new Technicals[48];
        Arrays.setAll(states,i->new Technicals(P,null));
        bench("48steps",2,()->{
            for(var state:states) GreekProbe.sink=state.step(bars.get(next[0]++%bars.size()));
            return states;
        });
        double[] u=x,v=y;
        bench("distribution300",40,()->SampleStats.describe(u,null,.05));
        bench("relationships300",4,()->Relationships.compute(u,v,null,5,20,.94,null));
        bench("econometrics300",3,()->Econometrics.compute(u,v,POLICY,true));
        bench("overlap300",40,()->AsyncStudy.estimate(a,b,1000));
        var rows=reconstruction.bars().stream().filter(k->k.contract().canonicalId().equals(id(1)) &&
                k.session().equals(T) && k.frame().equals("ONE_MINUTE")).map(k->new PriceProfile.Visit(k.start(),
                k.end(),k.low(),k.high(),k.open(),k.close(),k.volume())).toList();
        var calc=new PriceProfile(PROFILE,new java.math.BigDecimal(".05"),T,T.plusSeconds(300),false);
        bench("profile5",20,()->calc.panel(id(1),"ONE_MINUTE",rows,T.plusSeconds(300),null));
        var revised=StudyTest.job(1,"0".repeat(64));
        bench("correction",1,()->DescriptiveStudy.replay(revised,first.bars(),first.chains(),first.liquidity(),first.volatility(),first.exposure()));
    }
}
