package com.qfae.ingestion.shadow;

import java.lang.management.*;
import java.math.*;
import java.util.*;
import static com.qfae.ingestion.shadow.DisplayedBook.*;

public class BookProbe {
    static volatile Object sink;
    static List<Level> side(boolean bid,int n,int shift,int qty) {
        var rows=new ArrayList<Level>();
        for(int i=1;i<=n;i++) rows.add(new Level(i,BigDecimal.valueOf(25000L+shift+(bid?-i:i)),
                4294967295L-qty,23));
        return rows;
    }
    static long collections() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream().mapToLong(GarbageCollectorMXBean::getCollectionCount).sum();
    }
    record Frame(int depth,List<Level> b,List<Level> a) {}
    static Object measure(Frame f) {
        return bands(f.depth,f.b,f.a,BigDecimal.ONE,BigDecimal.TEN,100);
    }
    public static void main(String[] args) {
        int checks=0;
        var old=List.of(new Level(1,BigDecimal.valueOf(90),123,1));
        var ask=List.of(new Level(1,BigDecimal.valueOf(110),127,1));
        for(int bid=87;bid<=93;bid++) for(int offer=107;offer<=113;offer++) for(int q=1;q<51;q++) {
            var db=List.of(new Level(1,BigDecimal.valueOf(bid),q,1));
            var da=List.of(new Level(1,BigDecimal.valueOf(offer),q*2,1));
            int expected=(bid>=90?q:0)-(bid<=90?123:0)-(offer<=110?q*2:0)+(offer>=110?127:0);
            if(expected!=change(old,ask,db,da,5).sum().intValueExact()) throw new AssertionError();
            checks++;
        }
        System.out.println("OFI="+checks);
        var thread=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        var os=(com.sun.management.OperatingSystemMXBean)ManagementFactory.getOperatingSystemMXBean();
        var modes=args.length>0 ? List.of("mixedSizes5","mixedSizes20","mixedSizes200") : List.of("5","20","200","partial","oneSide","mixed","rapid","repeat");
        for(String mode:modes) {
            var frames=new ArrayList<Frame>();
            for(int i=0;i<60;i++) {
                int n=switch(mode) { case "5","mixedSizes5" -> 5; case "20","mixedSizes20" -> 20; case "mixed" -> List.of(5,20,200).get(i%3); default -> 200; };
                int size=mode.equals("partial")?31:n;
                int shift=mode.equals("rapid")?i*3:0;
                if(mode.startsWith("mixedSizes")) {
                    var b=side(true,size,i,0);
                    var a=side(false,size,i,0);
                    var rng=new Random(619+i);
                    for(var rows:List.of(a,b)) for(int rank=0;rank<size;rank++)
                        rows.set(rank,new Level(rank+1,rows.get(rank).price(),rng.nextInt(100000)+1,10));
                    frames.add(new Frame(n,b,a));
                } else frames.add(new Frame(n,side(true,size,shift,mode.equals("oneSide")?i:0),side(false,size,shift,0)));
            }
            for(int i=0;i<1200;i++) sink=measure(frames.get(i%60));
            long[] costs=new long[2000];
            long allocated=thread.getCurrentThreadAllocatedBytes(),gc=collections(),cpu=os.getProcessCpuTime(),start=System.nanoTime();
            for(int i=0;i<costs.length;i++) {
                long t=System.nanoTime();
                sink=measure(frames.get(mode.equals("repeat")?0:i%60));
                costs[i]=System.nanoTime()-t;
            }
            double secs=(System.nanoTime()-start)*1e-9;
            long bytes=thread.getCurrentThreadAllocatedBytes()-allocated;
            cpu=os.getProcessCpuTime()-cpu;
            Arrays.sort(costs);
            System.out.printf(Locale.ROOT,"%s %.0f %.2f/%.2f/%.2f/%.2f %d %.2f %d %d%n",mode,2000/secs,
                    costs[999]/1e3,costs[1899]/1e3,costs[1979]/1e3,costs[1999]/1e3,bytes/2000,cpu/1e6,
                    ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed(),collections()-gc);
        }
    }
}
