package com.qfae.ingestion.shadow;

import com.qfae.volatility.realized.CandleAction;
import java.util.*;
import static java.lang.Math.*;
import static com.qfae.ingestion.shadow.SampleStats.div;

/** One contiguous economic segment. Null inputs restart their own filters. */
final class Technicals {
    record Settings(int period,int fast,int slow,int signal,int opening,double width,double wick,
                    double doji,double sarStep,double sarMax) {
        Settings {
            if(period<2 || fast<2 || fast>=slow || signal<2 || opening<1 ||
                    max(max(period,slow),max(opening,signal))>512 || !(width>0 && width<=20 && wick>=1 &&
                    wick<=20 && doji>=0 && doji<.5 && sarStep>0 && sarStep<=sarMax && sarMax<=1))
                throw new IllegalArgumentException("INDICATOR_PARAMETERS");
        }
    }
    record Bar(double o,double h,double l,double c,Double volume) {
        Bar {
            if(!(l>0 && l<=min(o,c) && max(o,c)<=h && h<=1e50)
                    || volume!=null && !(volume>=0 && Double.isFinite(volume))) throw new IllegalArgumentException("OHLCV");
        }
        double typical() { return (h+l+c)/3; }
    }
    record Result(int samples,CandleAction action,Map<String,Double> values,List<String> patterns,
                  String openingState,List<UUID> openingEvidence) {}
    /** Session anchor is independent of a contiguous indicator segment. */
    static final class Opening {
        private final HistoryAnalytics.Bucket anchor;
        private final int required;
        private final List<UUID> ids=new ArrayList<>();
        private double high,low;
        private boolean broken;
        Opening(HistoryAnalytics.Bucket b,int count) { anchor=b; required=count; }
        boolean matches(HistoryAnalytics.Bucket b) { return anchor.session().equals(b.session()); }
        Result apply(HistoryAnalytics.Bucket b,Result result,java.time.Instant close) {
            long width=CanonicalObservation.Candle.nominalSeconds(b.frame());
            if(!b.same(anchor) || anchor.session().plusSeconds(width*required).isAfter(close)) broken=true;
            if(!broken && ids.size()<required) {
                if(!b.start().equals(anchor.session().plusSeconds(width*ids.size()))
                        || !b.end().equals(b.start().plusSeconds(width))) broken=true;
                else {
                    high=ids.isEmpty()?b.high().doubleValue():max(high,b.high().doubleValue());
                    low=ids.isEmpty()?b.low().doubleValue():min(low,b.low().doubleValue());
                    ids.add(b.id());
                }
            }
            var values=new TreeMap<>(result.values);
            String state=broken?"OPENING_EVIDENCE_MISSING":ids.size()==required?"COMPLETE":"DEVELOPING";
            if(state.equals("COMPLETE")) {
                values.put("openingHigh",high); values.put("openingLow",low);
            }
            return new Result(result.samples,result.action,Collections.unmodifiableMap(values),result.patterns,state,List.copyOf(ids));
        }
    }
    private static final class Filter {
        private int count;
        private double state;
        Double step(Double x,int length,boolean wilder) {
            if(x==null) { count=0; state=0; return null; }
            if(count<length) {
                state+=x;
                if(++count<length) return null;
                state/=length;
            } else state+=(x-state)*(wilder?1d/length:2d/(length+1));
            return state;
        }
    }
    private static final class Slot {
        final Bar b;
        Double rsi,k,hull,flow;
        Slot(Bar bar) { b=bar; }
    }
    private final Slot[] ring;
    private final Settings p;
    private final int n;
    private final Bar priorDay;
    private int size,streak;
    private double first,high,low,peak,worst,obv,adl,pvt;
    private double sar,extreme,factor;
    void resetVolume() {
        obv=adl=pvt=0;
        for(var row:ring) if(row!=null) row.flow=null;
    }
    private boolean bull,up=true;
    private Double upper,lower,lastBreakUp,lastBreakDown;
    private final Map<String,Filter> filters=new HashMap<>();
    private final TreeMap<String,Double> out=new TreeMap<>();
    Technicals(Settings p,Bar priorDay) {
        this.p=p;
        this.priorDay=priorDay;
        n=p.period;
        ring=new Slot[max(p.signal,max(2*p.slow+1,n+1))];
    }
    private Slot at(int i) { return ring[(size-1-i)%ring.length]; }
    private Bar b(int i) { return at(i).b; }
    private void put(String name,Double x) {
        if(x!=null) {
            if(!Double.isFinite(x)) throw new ArithmeticException("NON_FINITE_"+name);
            out.put(name,x);
        }
    }
    private Double smooth(String key,Double v,int len,boolean wilder) {
        Double r=filters.computeIfAbsent(key,k->new Filter()).step(v,len,wilder);
        put(key,r);
        return r;
    }
    private double edge(int offset,int width,boolean top) {
        double x=top?Double.NEGATIVE_INFINITY:Double.POSITIVE_INFINITY;
        for(int i=offset;i<offset+width;i++) x=top?max(x,b(i).h):min(x,b(i).l);
        return x;
    }
    private double center(int length) { return (edge(0,length,true)+edge(0,length,false))/2; }
    private double wma(int width) {
        double sum=0;
        for(int i=0;i<width;i++) sum+=b(i).c*(width-i);
        return 2*sum/(width*(width+1));
    }
    private static Double fraction(double up,double down) { return div(100*up,up+down); }

    Result step(Bar x) {
        var now=new Slot(x);
        ring[size++%ring.length]=now;
        out.clear();
        Bar prev=size>1?b(1):null;
        Double base=prev==null?null:prev.c;
        var a=CandleAction.of(x.o,x.h,x.l,x.c,base);
        var labels=new ArrayList<String>();
        action(x,prev,a,labels);
        Double e=smooth("ema",x.c,n,false);
        smooth("rma",x.c,n,true);
        Double d=smooth("secondEma",e,n,false),t=smooth("thirdEma",d,n,false);
        if(d!=null) put("dema",2*e-d);
        if(t!=null) put("tema",3*(e-d)+t);
        Double fast=smooth("fastEma",x.c,p.fast,false),slow=smooth("slowEma",x.c,p.slow,false);
        Double macd=slow==null?null:fast-slow;
        put("macd",macd);
        Double signal=smooth("signal",macd,p.signal,false);
        if(signal!=null) put("histogram",macd-signal);
        if(prev!=null) {
            double change=x.c-prev.c;
            Double gain=smooth("gain",max(0,change),n,true),loss=smooth("loss",max(0,-change),n,true);
            if(gain!=null) put("rsi",now.rsi=fraction(gain,loss));
            Double atr=smooth("atr",a.trueRange(),n,true);
            double rise=x.h-prev.h,fall=prev.l-x.l;
            Double pos=smooth("positiveDM",rise>max(fall,0)?rise:0,n,true);
            Double neg=smooth("negativeDM",fall>max(rise,0)?fall:0,n,true);
            Double dx=null;
            if(atr!=null && atr>0) {
                put("plusDI",100*pos/atr);
                put("minusDI",100*neg/atr);
                dx=div(100*abs(pos-neg),pos+neg);
                put("atrDisplacement",(x.c-e)/atr);
                put("keltnerHigh",e+p.width*atr);
                put("keltnerLow",e-p.width*atr);
                double u=(x.h+x.l)/2+p.width*atr,l=(x.h+x.l)/2-p.width*atr;
                upper=upper==null||prev.c>upper?u:min(u,upper);
                lower=lower==null||prev.c<lower?l:max(l,lower);
                up=up?x.c>=lower:x.c>upper;
                put("supertrend",up?lower:upper);
            } else { upper=lower=null; up=true; }
            smooth("adx",dx,n,true);
            parabolic(x,prev);
        }
        volumes(x,prev,a);
        if(size>=n) rolling(x,now);
        if(size>=p.fast) put("conversion",center(p.fast));
        if(size>=p.slow) {
            put("base",center(p.slow));
            put("spanAComputed",(center(p.fast)+center(p.slow))/2);
        }
        if(size>=2*p.slow) put("spanBComputed",center(p.slow*2));
        return new Result(size,a,Collections.unmodifiableMap(new TreeMap<>(out)),List.copyOf(labels),"NO_INTRADAY_ANCHOR",List.of());
    }

    private void parabolic(Bar x,Bar prev) {
        if(size==2) {
            bull=x.c>=prev.c;
            sar=bull?min(prev.l,x.l):max(prev.h,x.h);
            extreme=bull?max(prev.h,x.h):min(prev.l,x.l);
            factor=p.sarStep;
        } else {
            double next=sar+factor*(extreme-sar);
            sar=bull?min(next,min(prev.l,b(2).l)):max(next,max(prev.h,b(2).h));
            if(bull?x.l<sar:x.h>sar) {
                sar=bull?max(extreme,x.h):min(extreme,x.l);
                bull=!bull;
                extreme=bull?x.h:x.l;
                factor=p.sarStep;
            } else if(bull?x.h>extreme:x.l<extreme) {
                extreme=bull?x.h:x.l;
                factor=min(p.sarMax,factor+p.sarStep);
            }
        }
        put("sar",sar);
    }
    private void rolling(Bar x,Slot row) {
        double hi=edge(0,n,true),lo=edge(0,n,false),avg=0,tp=0,weight=0,weighted=0,volume=0,money=0;
        double minR=100,maxR=0,kSum=0;
        for(int i=0;i<n;i++) {
            avg+=b(i).c;
            tp+=b(i).typical();
            if(at(i).rsi==null) minR=Double.NaN;
            else { minR=min(minR,at(i).rsi); maxR=max(maxR,at(i).rsi); }
            if(at(i).flow==null) volume=Double.NaN;
            else {
                volume+=b(i).volume;
                money+=at(i).flow;
                weighted+=b(i).c*b(i).volume;
            }
        }
        avg/=n; tp/=n;
        double sq=0,dev=0,slope=0;
        for(int i=0;i<n;i++) {
            double d=b(i).c-avg;
            sq+=d*d;
            dev+=abs(b(i).typical()-tp);
            slope+=d*((n-1)/2d-i);
        }
        put("sma",avg);
        put("slope",12*slope/(n*(n*n-1)));
        put("distanceMean",x.c-avg);
        put("cci",div(x.typical()-tp,.015*dev/n));
        put("donchianHigh",hi); put("donchianLow",lo);
        double width=p.width*sqrt(sq/n);
        put("bollingerUpper",avg+width); put("bollingerLower",avg-width);
        put("bandwidth",2*width/avg); put("percentB",div(x.c-avg+width,2*width));
        put("stochasticK",row.k=div(100*(x.c-lo),hi-lo));
        if(row.k!=null) put("williamsR",row.k-100);
        if(size>=p.signal) {
            for(int i=0;i<p.signal;i++) kSum+=at(i).k==null?Double.NaN:at(i).k;
            if(Double.isFinite(kSum)) put("stochasticD",kSum/p.signal);
        }
        if(minR<maxR) put("stochasticRsi",100*(row.rsi-minR)/(maxR-minR));
        put("wma",wma(n));
        row.hull=2*wma(n/2)-wma(n);
        int root=(int)sqrt(n);
        if(size>=n+root-1) {
            for(int i=0;i<root;i++) weight+=(root-i)*at(i).hull;
            put("hma",2*weight/(root*(root+1)));
        }
        put("vwma",div(weighted,volume)); put("cmf",div(money,volume));
        if(size<=n) return;
        put("momentum",x.c-b(n).c); put("roc",x.c/b(n).c-1);
        double maxH=0,minL=Double.POSITIVE_INFINITY,pos=0,neg=0,old=0;
        for(int i=0;i<=n;i++) {
            if(b(i).h>maxH) { maxH=b(i).h; put("aroonUp",100d*(n-i)/n); }
            if(b(i).l<minL) { minL=b(i).l; put("aroonDown",100d*(n-i)/n); }
            if(at(i).flow==null) old=Double.NaN;
            else {
                if(i>0) old+=b(i).volume;
                if(i<n) {
                    double amount=b(i).typical()*b(i).volume;
                    if(b(i).typical()>b(i+1).typical()) pos+=amount;
                    if(b(i).typical()<b(i+1).typical()) neg+=amount;
                }
            }
        }
        if(Double.isFinite(old)) {
            put("mfi",fraction(pos,neg));
            put("volumeRoc",div(x.volume-b(n).volume,b(n).volume));
            put("relativeVolume",div(x.volume*n,old));
        }
    }

    private void volumes(Bar x,Bar prev,CandleAction a) {
        if(x.volume==null) { adl=pvt=obv=0; return; }
        if(prev!=null && prev.volume!=null && at(1).flow!=null) {
            obv+=signum(x.c-prev.c)*x.volume;
            pvt+=a.fractionalChange()*x.volume;
        }
        at(0).flow=x.volume*(a.closeLocation()==null?0:a.closeLocation());
        adl+=at(0).flow;
        put("obv",obv); put("adl",adl); put("pvt",pvt);
    }
    private void action(Bar x,Bar prev,CandleAction a,List<String> labels) {
        if(size==1) { first=x.o; low=x.l; high=x.h; peak=x.c; }
        high=max(high,x.h); low=min(low,x.l);
        peak=max(peak,x.c);
        worst=min(worst,x.c/peak-1);
        put("segmentReturn",x.c/first-1); put("segmentRange",high-low);
        put("drawdown",x.c/peak-1); put("worstDrawdown",worst); put("recovery",x.c/peak-1-worst);
        if(priorDay!=null) {
            double pivot=priorDay.typical();
            put("previousHigh",priorDay.h); put("previousLow",priorDay.l);
            put("overnight",first-priorDay.c); put("gapReturn",first/priorDay.c-1);
            put("pivot",pivot); put("r1",2*pivot-priorDay.l); put("s1",2*pivot-priorDay.h);
            put("distancePivot",x.c-pivot);
        }
        double body=abs(a.body());
        if(a.bodyFraction()!=null && a.bodyFraction()<=p.doji) labels.add("DOJI");
        if(body>0 && a.lowerShadow()>=p.wick*body && a.upperShadow()<=body) labels.add("HAMMER_SHAPE");
        if(body>0 && a.upperShadow()>=p.wick*body && a.lowerShadow()<=body)
            labels.add(size>=3 && prev.c>b(2).c?"SHOOTING_STAR_SHAPE":"INVERTED_HAMMER_SHAPE");
        if(prev==null) return;
        int dir=Double.compare(x.c,prev.c);
        streak=dir*streak>0?streak+dir:dir;
        put("streak",(double)streak); put("persistence",streak/(size-1d));
        put("highChange",x.h-prev.h); put("lowChange",x.l-prev.l);
        put("rangeChange",a.range()-(prev.h-prev.l));
        if(x.h<prev.h && x.l>prev.l) labels.add("INSIDE");
        if(x.h>prev.h && x.l<prev.l) labels.add("OUTSIDE");
        if((x.c-x.o)*(prev.c-prev.o)<0) {
            if(min(x.o,x.c)<=min(prev.o,prev.c) && max(x.o,x.c)>=max(prev.o,prev.c)) labels.add("ENGULFING");
            if(min(x.o,x.c)>min(prev.o,prev.c) && max(x.o,x.c)<max(prev.o,prev.c)) labels.add("HARAMI");
        }
        if(size>=3) {
            Bar z=b(2);
            if(prev.h>max(x.h,z.h)) put("confirmedHigh",prev.h);
            if(prev.l<min(x.l,z.l)) put("confirmedLow",prev.l);
            put("acceleration",(x.c-prev.c)-(prev.c-z.c));
            if(abs(prev.c-prev.o)<=p.doji*(prev.h-prev.l)) {
                if(z.c<z.o && x.c>x.o && x.c>(z.c+z.o)/2 && max(prev.o,prev.c)<=z.c) labels.add("MORNING_STAR");
                if(z.c>z.o && x.c<x.o && x.c<(z.c+z.o)/2 && min(prev.o,prev.c)>=z.c) labels.add("EVENING_STAR");
            }
        }
        if(size>n) {
            double top=edge(1,n,true),bottom=edge(1,n,false);
            put("resistance",top); put("support",bottom);
            put("breakout",x.c-top); put("breakdown",bottom-x.c);
            if(x.h>top && x.c<=top) put("failedUp",x.h-top);
            if(x.l<bottom && x.c>=bottom) put("failedDown",bottom-x.l);
            if(lastBreakUp!=null && x.l<=lastBreakUp && x.c>=lastBreakUp) put("retestUp",x.c-lastBreakUp);
            if(lastBreakDown!=null && x.h>=lastBreakDown && x.c<=lastBreakDown) put("retestDown",lastBreakDown-x.c);
            lastBreakUp=x.c>top?top:null;
            lastBreakDown=x.c<bottom?bottom:null;
        }
    }
}
