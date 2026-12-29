package com.qfae.ingestion.shadow;

import java.lang.management.*;
import java.util.*;
import java.util.function.Supplier;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.pricing.research.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.PortfolioTest.*;
import static com.qfae.ingestion.shadow.ResearchTest.LAW;
import static com.qfae.pricing.research.Models.*;

public class Workload {
    static volatile Object sink;
    static final com.sun.management.ThreadMXBean thread=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
    static final com.sun.management.OperatingSystemMXBean os=(com.sun.management.OperatingSystemMXBean)ManagementFactory.getOperatingSystemMXBean();
    static long gc() { return ManagementFactory.getGarbageCollectorMXBeans().stream().mapToLong(GarbageCollectorMXBean::getCollectionCount).sum(); }
    static final class Case {
        final Supplier<?> task;
        final String label;
        final long[] times=new long[100];
        long cpu,allocated,heap,collections;
        Case(String label,Supplier<?> task) { this.task=task; this.label=label; }
        void step(int i) {
            if(i<0) {sink=task.get();return;}
            long g=gc(),a=thread.getCurrentThreadAllocatedBytes(),c=os.getProcessCpuTime(),t=System.nanoTime();
            sink=task.get();
            times[i]=System.nanoTime()-t;
            cpu+=os.getProcessCpuTime()-c;
            allocated+=thread.getCurrentThreadAllocatedBytes()-a;
            heap=Math.max(heap,ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
            collections+=gc()-g;
        }
        void report() {
            Arrays.sort(times);
            var result=task.get();
            String coverage="";
            if(result instanceof HistoryAnalytics.Reconstruction r) {
                if(!r.withheld().isEmpty()) throw new AssertionError();
                if(r.research()!=null) {
                    var study=r.research();
                    var observations=study.cuts().getFirst().comparison();
                    coverage=" bars="+r.bars().size()+" hits="+study.cached()+" evaluations="+study.evaluations()+
                            " valued="+observations.stream().mapToInt(ResearchStudy.Score::valued).sum();
                }
            }
            System.out.printf(Locale.ROOT,"%s ms=%.5f/%.5f/%.5f/%.5f jobs/s=%.3f cpu_ms/op=%.5f alloc/op=%d peak=%d gc=%d bytes=%d%s%n",
                    label,times[49]/1e6,times[94]/1e6,times[98]/1e6,times[99]/1e6,
                    1e11/Arrays.stream(times).sum(),cpu/1e8,allocated/100,heap,collections,bytes(result).length,coverage);
        }
    }
    static void run(List<Case> cases) {
        for(int i=-12;i<100;i++) for(int j=0;j<cases.size();j++) cases.get((i+12+j)%cases.size()).step(i);
        cases.forEach(Case::report);
    }
    public static void main(String[] args) {
        var old=PortfolioTest.job(0,null);
        var study=ResearchTest.job(0,null);
        var correction=ResearchTest.job(1,"0".repeat(64));
        System.out.printf("request bytes omitted=%d study=%d corrected=%d%n",bytes(old).length,bytes(study).length,bytes(correction).length);
        run(List.of(new Case("omitted",()->replay(old)),new Case("study",()->replay(study)),
                new Case("corrected",()->replay(correction))));
        var jobs=new ArrayList<Case>();
        var market=replay(study);
        var frame=market.chains().stream().filter(c->c.end().equals(C)).toList();
        var contracts=frame.stream().flatMap(e->e.options().stream()).map(HistoryPricing.Leg::input).toList();
        for(int n:new int[]{1,7,14,28}) jobs.add(new Case("heston"+n,()->contracts.subList(0,n).stream()
                .map(i->evaluate(Family.HESTON,i,LAW,ResearchTest.POLICY)).toList()));
        for(int n:new int[]{256,1024,4096}) {
            var cfg=new Simulation.Settings(17,n,12,4,1,true,true,1.96);
            var list=List.of(new Simulation.Contract(contracts.get(6),1));
            jobs.add(new Case("paths"+n,()->Simulation.simulate(list,Family.HESTON_MC,LAW,cfg,List.of())));
        }
        var calibration=new Calibration.Policy(3,20,1,1e-9,1e-7,Calibration.Weight.PRICE,false,5,2);
        var smile=contracts.subList(0,14).stream().map(i->new Calibration.Datum(i,
                evaluate(Family.SABR,i,LAW,ResearchTest.POLICY).price(),.05,1,null,null)).toList();
        jobs.add(new Case("smile",()->Calibration.fit(false,LAW,ResearchTest.POLICY,calibration,smile,List.of())));
        var panel=market.volatility().surfaces().stream().filter(q->q.at().equals(C)).findFirst().orElseThrow().fit();
        var slices=panel.curves().stream().map(c->c.data()).toList();
        jobs.add(new Case("SSVI",()->com.qfae.volatility.implied.SmileCalibration.calibrate(slices,AdvancedTest.FIT,null)));
        for(int n:new int[]{1,4,12}) {
            var input=change(study,x->{
                var paths=nodeAt(x,"/portfolio").putArray("scenarios");
                for(int j=0;j<n;j++) paths.add(JSON.<com.fasterxml.jackson.databind.JsonNode>valueToTree(
                        path("p"+j,60,(j-6)*20,.002*j,GammaProfile.Motion.FIXED_IV,Map.of())));
            });
            var port=PortfolioStudy.replay(input,market.bars(),market.chains(),market.liquidity(),market.volatility(),market.exchange());
            jobs.add(new Case("scenario"+n,()->ResearchStudy.replay(input,market.bars(),market.chains(),
                    market.liquidity(),market.volatility(),port)));
        }
        run(jobs);
    }
}
