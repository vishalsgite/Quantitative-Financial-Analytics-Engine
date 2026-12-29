package com.qfae.ingestion.shadow;

import java.time.*;
import java.util.*;
import static java.lang.Math.*;
import static com.qfae.ingestion.shadow.SampleStats.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;

final class AsyncStudy {
    record Clock(long ageMs,long stepMs,long gapMs,long lagStepMs,int maxSteps) {
        Clock {
            check(ageMs>0 && stepMs>0 && gapMs>=stepMs && ageMs<=gapMs && lagStepMs>0 &&
                    maxSteps>=2 && maxSteps<=16384 && max(gapMs,lagStepMs)<=86400000,"ASYNCHRONOUS_CLOCK");
        }
    }
    record Sample(long time,double price,long expires) {}
    record Estimate(long shiftMillis,int overlaps,Double covariance,Double normalized,String status) {}
    record Aligned(String method,long step,int observations,int increments,Double covariance,Double correlation) {}
    record Report(Instant open,int x,int y,String status,List<Estimate> hy,List<Aligned> aligned) {}
    private AsyncStudy() {}
    // X shifted forward means X leads. Half-open ends that merely touch do not overlap.
    static Estimate estimate(List<Sample> a,List<Sample> b,long shift) {
        double sum=0,c=0,xx=0,yy=0;
        int count=0,lastX=0,lastY=0;
        for(int i=1,j=1;i<a.size() && j<b.size();) {
            Sample x=a.get(i),xp=a.get(i-1),y=b.get(j),yp=b.get(j-1);
            long end=x.time+shift;
            if(end>yp.time && xp.time+shift<y.time) {
                double dx=log1p((x.price-xp.price)/xp.price),dy=log1p((y.price-yp.price)/yp.price);
                double v=dx*dy-c,t=sum+v;
                c=(t-sum)-v; sum=t;
                if(i!=lastX) xx+=dx*dx;
                if(j!=lastY) yy+=dy*dy;
                lastX=i; lastY=j; count++;
            }
            if(end<=y.time) i++;
            if(end>=y.time) j++;
        }
        Double r=div(sum,sqrt(xx)*sqrt(yy));
        return new Estimate(shift,count,count==0?null:sum,r,count==0?"NO_OVERLAP":
                r==null?"ZERO_VARIATION":abs(r)>1?"OUTSIDE_UNIT_RANGE":"MEASURED");
    }
    static List<Sample> samples(MarketTape.Series s,Clock clock,int cap,long validity) {
        var rows=new ArrayList<Sample>();
        int segment=-1;
        for(var x:s.points()) {
            if(!x.valid() || segment!=x.segment()) rows.clear();
            segment=x.segment();
            if(!x.valid()) continue;
            long at=x.at().toEpochMilli();
            if(x.at().getNano()%1000000!=0) return List.of();
            long until=min(x.bidAt().toEpochMilli(),x.askAt().toEpochMilli())+min(validity,clock.ageMs)+1;
            if(x.expires()!=null) until=min(until,x.expires().toEpochMilli());
            if(at>=until) { rows.clear(); continue; }
            var item=new Sample(at,x.mid(),until);
            if(!rows.isEmpty()) {
                var last=rows.getLast();
                if(at<last.time || at==last.time && !item.equals(last)) return List.of();
                if(at==last.time) continue;
                if(at-last.time>clock.gapMs) rows.clear();
            }
            rows.add(item);
        }
        check(rows.size()<=cap,"NATIVE_SAMPLE_LIMIT");
        return rows;
    }
    private static Aligned aligned(List<Sample> x,List<Sample> y,String method,long step,Clock p) {
        var a=new ArrayList<Double>();
        var b=new ArrayList<Double>();
        int i=0,j=0,n=0;
        long start=max(x.getFirst().time,y.getFirst().time);
        long stop=min(x.getLast().time,y.getLast().time);
        double u=0,v=0;
        long prior=0;
        boolean chain=false;
        long time=start;
        if(step>0 && stop>=start && (stop-start)/step>=p.maxSteps)
            return new Aligned("GRID_LIMIT",step,0,0,null,null);
        while(i<x.size() && j<y.size() && time<=stop) {
            if(step==0) time=max(x.get(i).time,y.get(j).time);
            while(i+1<x.size() && x.get(i+1).time<=time) i++;
            while(j+1<y.size() && y.get(j+1).time<=time) j++;
            Sample s=x.get(i),t=y.get(j);
            boolean exact="EXACT".equals(method);
            if(exact && s.time!=t.time) {
                if(s.time<t.time) i++; else j++;
                continue;
            }
            if(time<=stop && time-s.time<=p.ageMs && time-t.time<=p.ageMs && time<s.expires && time<t.expires) {
                if(chain && time-prior<=p.gapMs) {
                    a.add(log(s.price/u)); b.add(log(t.price/v));
                }
                n++; u=s.price; v=t.price; prior=time; chain=true;
            } else chain=false;
            if(step==0) { i++; j++; }
            else time+=step;
        }
        var dx=a.stream().mapToDouble(z->z).toArray();
        var dy=b.stream().mapToDouble(z->z).toArray();
        double xy=dot(dx,dy);
        return new Aligned(method,step,n,dx.length,dx.length==0?null:xy,div(xy,sqrt(dot(dx,dx))*sqrt(dot(dy,dy))));
    }
    static Report measure(Instant open,List<Sample> x,List<Sample> y,Clock clock,int lag) {
        if(x.size()<2 || y.size()<2) return new Report(open,x.size(),y.size(),"MISSING_OR_CONFLICTING_CLOCKS",List.of(),List.of());
        for(var rows:List.of(x,y)) for(int i=1;i<rows.size();i++) {
            long dt=rows.get(i).time-rows.get(i-1).time;
            check(dt>0 && dt<=clock.gapMs,"NATIVE_TIME_OR_GAP");
        }
        var hy=new ArrayList<Estimate>();
        for(int k=-lag;k<=lag;k++) hy.add(estimate(x,y,k*clock.lagStepMs));
        return new Report(open,x.size(),y.size(),hy.get(lag).status,List.copyOf(hy),List.of(
                aligned(x,y,"EXACT",0,clock),aligned(x,y,"REFRESH",0,clock),
                aligned(x,y,"PREVIOUS_TICK",clock.stepMs,clock),aligned(x,y,"PREVIOUS_TICK",clock.stepMs*2,clock)));
    }
}
