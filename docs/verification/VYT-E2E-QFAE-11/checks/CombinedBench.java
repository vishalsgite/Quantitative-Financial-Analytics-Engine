package com.qfae.ingestion.shadow;

import java.lang.management.*;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.bytes;

/** Same market population and JVM. Alternate ordering to avoid giving one case all late JIT work. */
public class CombinedBench {
    static final com.sun.management.ThreadMXBean thread=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
    static final com.sun.management.OperatingSystemMXBean os=(com.sun.management.OperatingSystemMXBean)ManagementFactory.getOperatingSystemMXBean();
    static long gc() { return ManagementFactory.getGarbageCollectorMXBeans().stream().mapToLong(GarbageCollectorMXBean::getCollectionCount).sum(); }
    static volatile Object sink;
    static class Run {
        final HistoryBatch job;
        final String name;
        long allocated,cpu,collections,peak;
        final long[] times=new long[100];
        Run(String name,HistoryBatch j) { this.name=name; job=j; }
        void step(int i) {
            long before=gc(),c=os.getProcessCpuTime(),a=thread.getCurrentThreadAllocatedBytes(),start=System.nanoTime();
            var result=replay(job);
            long elapsed=System.nanoTime()-start;
            if(!result.withheld().isEmpty()) throw new AssertionError();
            sink=result;
            if(i<0) return;
            times[i]=elapsed;
            allocated+=thread.getCurrentThreadAllocatedBytes()-a;
            cpu+=os.getProcessCpuTime()-c;
            collections+=gc()-before;
            peak=Math.max(peak,ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
        }
        void report() {
            Arrays.sort(times);
            var result=replay(job);
            System.out.printf(Locale.ROOT,"%s ms=%.4f/%.4f/%.4f/%.4f jobs/s=%.3f allocated/op=%d cpu_ms/op=%.3f peak=%d GCs=%d bytes=%d bars=%d%n",
                    name,times[49]/1e6,times[94]/1e6,times[98]/1e6,times[99]/1e6,1e11/Arrays.stream(times).sum(),
                    allocated/times.length,cpu/1e8,peak,collections,bytes(result).length,result.bars().size());
        }
    }
    public static void main(String[] args) {
        var tests=List.of(new Run("omitted",StudyTest.job(0,null)),new Run("portfolio",PortfolioTest.job(0,null)),
                new Run("corrected",PortfolioTest.job(1,"0".repeat(64))));
        for(int i=-12;i<100;i++) for(int n=0;n<3;n++) tests.get((i+12+n)%3).step(i);
        tests.forEach(Run::report);
    }
}
