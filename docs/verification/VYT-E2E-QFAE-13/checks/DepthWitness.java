package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.time.*;
import java.util.*;

/** Synthetic reference only. Native feed rate, rights and exchange sequence are unobserved. */
public final class DepthWitness {
    static final ObjectMapper JSON=new ObjectMapper();
    static final UUID SOURCE=new UUID(1,2);
    static final Instant OPEN=Instant.parse("2026-12-01T04:00:00Z");
    static final BigDecimal TICK=new BigDecimal("0.05");
    static List<DisplayedBook.Level> side(int count,int index,boolean bid) {
        var levels=new ArrayList<DisplayedBook.Level>();
        for(int i=1;i<=count;i++) levels.add(new DisplayedBook.Level(i,BigDecimal.valueOf(
                2500000L+(bid?-5:5)*i,2),10L+i+index%5,1));
        return levels;
    }
    static byte[] raw(int n,int i,boolean bid) throws Exception {
        var name=bid?"BID":"ASK";
        var at=OPEN.plusMillis(i*2L+(bid?0:1));
        var doc=JSON.createObjectNode().put("provider","DHAN").put("schema",1).put("analyticsEligible",false)
                .put("product","DEPTH_"+n+"_"+name).put("tradingDate","2026-12-01").put("sourceId",SOURCE.toString())
                .put("master",new UUID(2,1).toString()).put("delivery",SOURCE+"/"+(2*i+(bid?1:2))+"/0")
                .put("receipt",at.toString());
        doc.putArray("observations");
        doc.putObject("binding").put("canonical",new UUID(0,i%48+1).toString()).put("version",17)
                .putObject("key").put("segment","NSE_FNO").put("securityId",i%48+1);
        var levels=doc.putObject("data").put("side",name).put("capacity",n).put("staleAt",at.plusSeconds(2).toString())
                .putArray("levels");
        for(var l:side(n,i,bid)) levels.addObject().put("rank",l.rank()).put("price",l.price())
                .put("quantity",l.units()).put("orders",l.orders());
        return JSON.writeValueAsBytes(doc);
    }
    static DhanReference.Captured read(byte[] bytes,int i) throws Exception {
        var d=DhanReference.decode(JSON.readTree(bytes),1,new UUID(0,i%48+1).toString());
        if(d.analyticsEligible() || d.sides().getFirst().partial()) throw new AssertionError();
        return new DhanReference.Captured(d,d.receipt());
    }
    public static void main(String[] args) throws Exception {
        var thread=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        int count=Integer.parseInt(args[0]);
        for(int n:List.of(5,20,200)) {
            long[] times=new long[count];
            long alloc=0,wire=0,cpu=0;
            for(int i=0;i<500+count;i++) {
                byte[] x=n==5?null:raw(n,i,true), y=n==5?null:raw(n,i,false);
                var bid=side(5,i,true);
                var ask=side(5,i,false);
                long a=thread.getCurrentThreadAllocatedBytes(),c=thread.getCurrentThreadCpuTime(),start=System.nanoTime();
                List<DisplayedBook.Band> levels;
                if(n==5) levels=DisplayedBook.bands(5,bid,ask,TICK,BigDecimal.TEN,100);
                else {
                    var b=read(x,i);
                    var h=read(y,i);
                    var pair=DhanReference.specialist(List.of(h,b,h),SOURCE,n,h.captured(),Duration.ofMillis(2));
                    if(pair.analyticsEligible()) throw new AssertionError();
                    levels=DhanReference.bands(pair,TICK,BigDecimal.TEN,100);
                }
                long elapsed=System.nanoTime()-start;
                if(i>=500) {
                    times[i-500]=elapsed;
                    cpu+=thread.getCurrentThreadCpuTime()-c;
                    alloc+=thread.getCurrentThreadAllocatedBytes()-a;
                    if(n>5) wire+=x.length+y.length;
                }
                var last=levels.getLast();
                long expected=(10L+i%5)*n+(long)n*(n+1)/2;
                if(last.derived() || last.bidCumulative().getLast()!=expected || last.askCumulative().getLast()!=expected
                        || last.snapshot().bids().displayed()!=expected) throw new AssertionError();
            }
            Arrays.sort(times);
            System.out.printf(Locale.ROOT,"L%d n=%d ns=%d/%d/%d/%d cpuNs=%d alloc=%d bytes=%d ops=%.1f%n",n,count,
                    times[count/2-1],times[95*count/100-1],times[99*count/100-1],times[count-1],
                    cpu/count,alloc/count,wire/count,1e9*count/Arrays.stream(times).sum());
        }
    }
}
