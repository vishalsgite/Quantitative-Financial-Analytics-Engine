package com.qfae.ingestion.shadow;

import java.math.*;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.SampleStats.*;
import static java.lang.Math.*;

/** Price bins are left closed. TPO counts unique bracket visits, never seconds of residence. */
final class PriceProfile {
    record Policy(int ticks,int seconds,double fraction,int initialBrackets,int maxBins,int maxVisits,
                  int rollingBars,Instant anchor) {
        Policy {
            check(ticks>=1 && seconds>0 && fraction>0 && fraction<=1 && initialBrackets>=1 &&
                    maxBins>=1 && maxBins<=4096 && maxVisits>=maxBins && maxVisits<=100000 &&
                    rollingBars>=1 && rollingBars<=4096,"PROFILE_PARAMETERS");
        }
    }
    record Level(long bin,long quantity,double fraction,String node) {}
    record Shape(long total,long poc,long low,long high,double concentration,double entropy,double meanBin,
                 double varianceBin,Double skewness,Long pocShift,Long lowShift,Long highShift,
                 String location,List<Level> levels) {}
    record Snapshot(Instant start,Instant end,String source,String phase,String status,BigDecimal binWidth,
                    Shape volume,Shape time,Double executionVwap,Double deviation,Long initialLow,Long initialHigh,
                    Long extensionAbove,Long extensionBelow,int singles,int revisited,String openLocation,
                    int lowerExcess,int upperExcess,Double balance) {
        @com.fasterxml.jackson.annotation.JsonProperty
        String sessionClass() {
            if(!"COMPLETED".equals(phase) || extensionAbove==null) return "UNAVAILABLE";
            return extensionAbove>0?(extensionBelow>0?"TWO_SIDED":"UPPER_EXTENSION"):
                    extensionBelow>0?"LOWER_EXTENSION":"WITHIN_INITIAL_BALANCE";
        }
    }
    record Panel(UUID instrument,String frame,Snapshot developing,Snapshot session,Snapshot rolling,Snapshot anchored) {}
    record Visit(Instant at,Instant end,BigDecimal low,BigDecimal high,BigDecimal open,BigDecimal close,Long units) {}
    private static String locate(long x,Shape shape) {
        return shape==null?null:x<shape.low?"BELOW":x>shape.high?"ABOVE":"INSIDE";
    }
    static Shape shape(NavigableMap<Long,Long> map,double fraction,Shape prior,long last) {
        long total=0,poc=0,peak=0;
        for(var e:map.entrySet()) {
            total=Math.addExact(total,e.getValue());
            if(e.getValue()>peak) { peak=e.getValue(); poc=e.getKey(); }
        }
        if(total==0) return null;
        long lo=poc,hi=poc,covered=peak;
        long target=BigDecimal.valueOf(total).multiply(BigDecimal.valueOf(fraction)).setScale(0,RoundingMode.CEILING).longValueExact();
        while(covered<target) {
            var left=map.lowerEntry(lo);
            var right=map.higherEntry(hi);
            if(right==null || left!=null && left.getValue()>=right.getValue()) {
                lo=left.getKey(); covered+=left.getValue();
            } else { hi=right.getKey(); covered+=right.getValue(); }
        }
        double center=0,hhi=0,h=0,second=0,third=0;
        var levels=new ArrayList<Level>();
        for(var e:map.entrySet()) {
            double share=(double)e.getValue()/total;
            center+=(e.getKey()-poc)*share;
            hhi+=share*share;
            if(share>0) h-=share*log(share);
            var left=map.lowerEntry(e.getKey());
            var right=map.higherEntry(e.getKey());
            String node=left==null||right==null?"EDGE":
                    e.getValue()>max(left.getValue(),right.getValue())?"HIGH":
                    e.getValue()<min(left.getValue(),right.getValue())?"LOW":"INTERIOR";
            levels.add(new Level(e.getKey(),e.getValue(),share,node));
        }
        for(var e:levels) {
            double dx=e.bin-poc-center;
            second+=dx*dx*e.fraction; third+=dx*dx*dx*e.fraction;
        }
        return new Shape(total,poc,lo,hi,hhi,h,poc+center,second,div(third,pow(second,1.5)),
                prior==null?null:poc-prior.poc,prior==null?null:lo-prior.low,prior==null?null:hi-prior.high,
                last<lo?"BELOW":last>hi?"ABOVE":"INSIDE",List.copyOf(levels));
    }
    private final Policy p;
    private final BigDecimal tick,width;
    private final Instant open,end;
    private final boolean prints;
    PriceProfile(Policy p,BigDecimal tick,Instant open,Instant end,boolean prints) {
        this.p=p;
        this.tick=tick;
        width=tick.multiply(BigDecimal.valueOf(p.ticks));
        this.open=open; this.end=end; this.prints=prints;
    }
    private long bin(BigDecimal price) { return price.divide(width,0,RoundingMode.FLOOR).longValueExact(); }
    private Snapshot missing(Instant start,Instant cut,String phase,String status) {
        return new Snapshot(start,cut,prints?"TRADE":"BAR_RANGE",phase,status,width,null,null,null,null,null,null,null,null,
                0,0,null,0,0,null);
    }
    private static int edge(Iterator<Long> iterator) {
        int count=0;
        while(iterator.hasNext() && iterator.next()==1L) count++;
        return count;
    }
    Snapshot build(List<Visit> rows,Instant start,Instant cut,String phase,Snapshot last,Shape previous) {
        var volume=new TreeMap<Long,Long>();
        var time=new TreeMap<Long,Long>();
        var visited=new HashSet<Long>();
        long bracket=-1,ibMin=Long.MAX_VALUE,ibMax=-1;
        int visits=0;
        Instant next=start;
        boolean available=true;
        BigDecimal turnover=BigDecimal.ZERO;
        if(rows.isEmpty() || start.isBefore(open) || cut.isAfter(end)) return missing(start,cut,phase,"OUTSIDE_COVERAGE");
        for(var x:rows) {
            if(!prints && !x.at.equals(next) || x.at.isBefore(start) || !x.at.isBefore(cut) || x.end.isAfter(cut))
                return missing(start,cut,phase,"GAP_OR_PARTIAL");
            next=x.end;
            long k=Duration.between(open,x.at).getSeconds()/p.seconds;
            if(!prints && k!=Duration.between(open,x.end.minusNanos(1)).getSeconds()/p.seconds)
                return missing(start,cut,phase,"BRACKET_STRADDLE");
            if(k!=bracket) { visited.clear(); bracket=k; }
            if(x.low.remainder(tick).signum()!=0 || x.high.remainder(tick).signum()!=0 ||
                    x.close.remainder(tick).signum()!=0 || x.open.remainder(tick).signum()!=0)
                return missing(start,cut,phase,"OFF_TICK");
            long lo=bin(x.low),hi=bin(x.high);
            if(hi-lo>=p.maxVisits-visits) return missing(start,cut,phase,"VISIT_LIMIT");
            visits+=(int)(hi-lo+1);
            for(long b=lo;;b++) {
                if(visited.add(b)) time.merge(b,1L,Math::addExact);
                if(time.size()>p.maxBins) return missing(start,cut,phase,"BIN_LIMIT");
                if(b==hi) break;
            }
            if(k<p.initialBrackets) { ibMin=min(ibMin,lo); ibMax=max(ibMax,hi); }
            if(x.units==null) available=false;
            else {
                volume.merge(bin(x.close),x.units,Math::addExact);
                if(prints) turnover=turnover.add(x.close.multiply(BigDecimal.valueOf(x.units)));
            }
        }
        if(!prints && !next.equals(cut)) return missing(start,cut,phase,"UNCOVERED_END");
        long close=bin(rows.getLast().close);
        var v=available?shape(volume,p.fraction,last==null?null:last.volume,close):null;
        var t=shape(time,p.fraction,last==null?null:last.time,close);
        Double vwap=prints&&v!=null?turnover.divide(BigDecimal.valueOf(v.total),MathContext.DECIMAL128).doubleValue():null;
        boolean ib=start.equals(open) && ibMax>=0 && Duration.between(open,cut).getSeconds()>=(long)p.initialBrackets*p.seconds;
        int singles=Collections.frequency(time.values(),1L);
        return new Snapshot(start,cut,prints?"EXECUTIONS":"BAR_CLOSE_ALLOCATION_RANGE_INFERRED",phase,
                !available?"VOLUME_UNAVAILABLE":v==null?"ZERO_VOLUME":"MEASURED",width,v,t,vwap,
                vwap==null?null:rows.getLast().close.doubleValue()-vwap,ib?ibMin:null,ib?ibMax:null,
                ib?time.lastKey()-ibMax:null,ib?ibMin-time.firstKey():null,singles,time.size()-singles,
                locate(bin(rows.getFirst().open),previous),edge(time.values().iterator()),edge(time.descendingMap().values().iterator()),
                div(2d*t.poc-t.low-t.high,t.high-t.low));
    }

    Panel panel(UUID id,String frame,List<Visit> rows,Instant cut,Shape previous) {
        if(rows.isEmpty()) return new Panel(id,frame,null,missing(open,cut,"SESSION","NO_VISITS"),null,null);
        int n=rows.size();
        var tail=rows.subList(max(0,n-p.rollingBars),n);
        var rolling=build(tail,tail.getFirst().at,cut,prints?"ROLLING_PRINTS":"ROLLING_BARS",null,null);
        Snapshot anchored=null,developing=null;
        if(p.anchor!=null && !p.anchor.isBefore(open) && p.anchor.isBefore(cut)) {
            var selected=rows.stream().filter(x->!x.at.isBefore(p.anchor)).toList();
            anchored=build(selected,p.anchor,cut,"ANCHORED",null,null);
        }
        if(n>1 && rows.getLast().at.isAfter(open)) {
            var before=rows.subList(0,n-1);
            if(before.getLast().at.isBefore(rows.getLast().at))
                developing=build(before,open,rows.getLast().at,"DEVELOPING",null,previous);
        }
        var session=build(rows,open,cut,end.equals(cut)?"COMPLETED":"DEVELOPING",developing,previous);
        return new Panel(id,frame,developing,session,rolling,anchored);
    }
}
