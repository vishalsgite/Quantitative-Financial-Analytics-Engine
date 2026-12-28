package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.pricing.service.DatedCarry;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntFunction;

import static com.qfae.ingestion.shadow.QuotedChainTest.*;

/** Single-threaded paired kernel and worker probe. Run from the project root, including for R2. */
public final class ClockCost {
    private static volatile Object value;
    private static final com.sun.management.ThreadMXBean threads =
            ManagementFactory.getPlatformMXBean(com.sun.management.ThreadMXBean.class);
    private static final com.sun.management.OperatingSystemMXBean os =
            ManagementFactory.getPlatformMXBean(com.sun.management.OperatingSystemMXBean.class);

    static void time(String label, int n, IntFunction<Object> job) {
        for (int j=0;j<n/2;j++) value=job.apply(j);
        var durations=new long[n];
        var id=Thread.currentThread().threadId();
        long allocation=threads.getThreadAllocatedBytes(id), cpu=os.getProcessCpuTime(), start=System.nanoTime();
        for (int j=0;j<n;j++) {
            long now=System.nanoTime();
            value=job.apply(j);
            durations[j]=System.nanoTime()-now;
        }
        long elapsed=System.nanoTime()-start;
        double cores=(os.getProcessCpuTime()-cpu)/(double)elapsed;
        long bytes=(threads.getThreadAllocatedBytes(id)-allocation)/n;
        Arrays.sort(durations);
        System.out.printf("%s n=%d perSec=%.2f medianNs=%d p95Ns=%d allocBytes=%d CPUcores=%.3f%n",
                label,n,n*1e9/elapsed,durations[n/2],durations[n*95/100],bytes,cores);
    }

    public static void main(String[] args) throws Exception {
        var grid=fixture(grids().get(1).split(","),Case.TICK_SPREAD,true);
        var expiry=grid.cut().expiry();
        var solver=new BrentImpliedVolatilitySolver(100,1e-6,.0001,5,.05);
        var rate=new DatedCarry.Curve(DatedCarry.Kind.RATE,"r","INR",DatedCarry.Quote.SIMPLE,T,expiry,T,T,
                List.of(new DatedCarry.Knot(T.plusSeconds(1),.04),new DatedCarry.Knot(expiry,.065)));
        var div=new DatedCarry.Curve(DatedCarry.Kind.DIVIDEND,"q","INR",DatedCarry.Quote.ANNUAL_EFFECTIVE,T,expiry,T,T,
                List.of(new DatedCarry.Knot(T.plusSeconds(1),.01),new DatedCarry.Knot(expiry,.012)));
        for (int round=1;round<=3;round++) {
            for (var model:PricingModelType.values()) {
                var in=new BlackScholesFormula.Input(model,true,26000,26000,1./365,.065,.012);
                var prepared=BlackScholesFormula.prepare(in);
                time(model+"-price",200000,j->prepared.price(.1+(j%50)*.001));
                time(model+"-Greeks8",150000,j->prepared.evaluate(.1+(j%50)*.001));
                time(model+"-IV",50000,j->solver.solveMarket(in,60+(j%50)*.05,.05));
            }
            time("curve",150000,j->DatedCarry.resolve(rate,div,"INR",T,expiry.minusSeconds(j%60),T));
            worker("scalar",grid);
            if (args.length>0) Class.forName("com.qfae.ingestion.shadow.DatedCost").getMethod("run").invoke(null);
        }
        System.out.println("heapUsed="+ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
    }

    static void worker(String name,ChainCutCoordinator.Pending pending) {
        time(name,1600,j->{
            var event=WORKER.calculate(pending,T,null,TOPIC).event();
            if (!event.eligibleForPointInTime() || event.payload().coverage().eligible()!=6)
                throw new AssertionError("missing economic results");
            return event;
        });
    }
}
