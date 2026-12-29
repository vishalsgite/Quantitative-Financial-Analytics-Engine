package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;
import static com.qfae.ingestion.shadow.DisplayedBook.*;
import static com.qfae.ingestion.shadow.MarketTape.*;
import static com.qfae.ingestion.shadow.Positioning.seconds;

/** State for one continuous observed segment. OFI is by rank, visible replacement is by price. */
final class Liquidity {
    record Shape(double distanceWeighted,Double convexity,Double midSlippage,Double fullSweepCost) {}
    record Extra(double spreadTicks,double relative,double topImbalance,double distanceImbalance,
                 Double orderImbalance,double hhi,Shape bid,Shape ask) {}
    record SideFlow(long removed,long added,int persistent,Double replenishment) {}
    record Flow(String baseline,Change multi,double best,double weighted,double rolling,double segmentSum,
                double normalized,Double perActivity,Double difference,Double velocity,Double acceleration,
                SideFlow bids,SideFlow asks,double spreadChange,double hhiChange) {}
    record Recovery(Instant shock,String side,double depthRatio,double spreadRatio,Double halfSeconds,
                    Double refillSeconds,Double spreadSeconds,double elapsed,String state,boolean rightCensored) {}
    record Intensity(int count,double elapsed,double quotes,double price,double size,double touch,double depth,
                     double meanArrival,double medianArrival,double p95Arrival,Double burstiness,double touchDuration,
                     int tradeUpdates,double tradeProxyPerSecond,Long volumeChange,Double volumePerSecond,String volumeStatus) {}
    private record Step(Instant end,double seconds,boolean price,boolean size,boolean touch,boolean changed,
                        boolean trade,double best,double absolute) {}
    private final Rules policy;
    private final Deque<Step> history=new ArrayDeque<>();
    private List<Level> bids,asks;
    private Band band;
    private Update previous;
    private Instant touchAt,tradeAt;
    private long baseDepth;
    private double baseSpread,postDepth,oldHhi,segmentSum,lastDt;
    Flow flow;
    Recovery recovery;
    Intensity intensity;

    Liquidity(Rules policy) { this.policy=policy; }

    static double imbalance(double x,double y) { return (x-y)/(x+y); }
    private static Shape shape(List<Level> levels,Side side,double mid,double tick) {
        double weighted=0;
        long cumulative=0;
        double first=levels.getFirst().price().doubleValue();
        for(var l:levels) {
            weighted+=l.units()/(1+Math.abs(l.price().doubleValue()-mid)/tick);
            cumulative=Math.addExact(cumulative,l.units());
        }
        Double curve=null;
        if(levels.size()>=3) {
            int i=levels.size()/2;
            double last=levels.getLast().price().doubleValue();
            double x=(levels.get(i).price().doubleValue()-first)/(last-first);
            long inner=0;
            for(int j=1;j<=i;j++) inner+=levels.get(j).units();
            // Second derivative of the interpolating quadratic on normalized distance vs cumulative depth.
            double y=(double)inner/(cumulative-levels.getFirst().units());
            if(x>0 && x<1) curve=2*(x-y)/(x*(1-x));
        }
        double slip=Math.abs(side.vwap().doubleValue()-mid);
        return new Shape(weighted,curve,slip,side.unfilled()>0 ? null : slip*side.filled());
    }
    private static long orders(List<Level> levels) {
        long n=0;
        for(var l:levels) n=Math.addExact(n,l.orders());
        return n;
    }
    private static SideFlow changes(List<Level> old,List<Level> now) {
        var oldSizes=new TreeMap<BigDecimal,Long>();
        for(var l:old) oldSizes.put(l.price(),l.units());
        long removed=0,added=0;
        int stay=0;
        for(var l:now) {
            var was=oldSizes.remove(l.price());
            if(was!=null) stay++;
            long d=l.units()-(was==null ? 0 : was);
            if(d>0) added+=d;
            else removed-=d;
        }
        for(long x:oldSizes.values()) removed+=x;
        return new SideFlow(removed,added,stay,removed==0 ? null : (double)added/removed);
    }
    private static boolean different(List<Level> a,List<Level> b,boolean price) {
        if(a.size()!=b.size()) return true;
        for(int i=0;i<a.size();i++) {
            var x=a.get(i);
            var y=b.get(i);
            if(price ? x.price().compareTo(y.price())!=0 : x.units()!=y.units() || x.orders()!=y.orders()) return true;
        }
        return false;
    }

    Extra advance(Update u,List<Level> b,List<Level> a,Band view,BigDecimal tick,boolean counts) {
        var s=view.snapshot();
        double mid=s.mid().doubleValue(),unit=tick.doubleValue(),spread=view.spread().doubleValue();
        var buy=shape(b,s.bids(),mid,unit);
        var sell=shape(a,s.asks(),mid,unit);
        long buys=counts ? orders(b) : 0,sells=counts ? orders(a) : 0;
        double hhi=(s.bids().concentration().doubleValue()+s.asks().concentration().doubleValue())/2;
        if(previous==null) touchAt=u.at();
        else {
            var change=change(bids,asks,b,a,view.nativeDepth());
            double best=change.byRank().getFirst().doubleValue(),weighted=0;
            for(int i=0;i<change.byRank().size();i++) weighted+=change.byRank().get(i).doubleValue()/(i+1);
            boolean touch=band.bestBid().compareTo(view.bestBid())!=0 || band.bestAsk().compareTo(view.bestAsk())!=0;
            boolean px=different(bids,b,true) || different(asks,a,true);
            boolean sz=different(bids,b,false) || different(asks,a,false);
            boolean trade=u.lastTrade()!=null && tradeAt!=null && u.lastTrade().isAfter(tradeAt);
            double duration=seconds(touchAt,u.at());
            if(touch) touchAt=u.at();
            double dt=seconds(previous.at(),u.at());
            history.addLast(new Step(u.at(),dt,px,sz,touch,px||sz,trade,best,Math.abs(best)));
            while(history.size()>policy.events() || late(history.getFirst().end,u.at(),policy.windowMs())) history.removeFirst();
            double sum=0,activity=0;
            for(var e:history) {
                sum+=e.best;
                activity+=e.absolute;
            }
            segmentSum+=best;
            double delta=flow==null ? 0 : best-flow.best;
            Double velocity=flow==null || dt<=0 ? null : delta/dt;
            Double accel=flow==null ? null : Positioning.acceleration(flow.velocity,velocity,lastDt,dt);
            flow=new Flow(previous.id(),change,best,weighted,sum,segmentSum,
                    best/(a.getFirst().units()+b.getFirst().units()),activity==0 ? null : sum/activity,
                    flow==null ? null : delta,velocity,accel,changes(bids,b),changes(asks,a),spread-band.spread().doubleValue(),hhi-oldHhi);
            intensity=rates(u,duration,dt);
            recover(u.at(),view);
            lastDt=dt;
        }
        if(u.lastTrade()!=null && (tradeAt==null || tradeAt.isBefore(u.lastTrade()))) tradeAt=u.lastTrade();
        previous=u;
        bids=b;
        asks=a;
        band=view;
        oldHhi=hhi;
        return new Extra(spread/unit,spread/mid,imbalance(b.getFirst().units(),a.getFirst().units()),
                imbalance(buy.distanceWeighted,sell.distanceWeighted),buys==0 && sells==0 ? null : imbalance(buys,sells),
                hhi,buy,sell);
    }

    private Intensity rates(Update u,double duration,double dt) {
        int n=history.size(),price=0,size=0,touch=0,changed=0,trades=0,i=0;
        double elapsed=0;
        double[] gaps=new double[n];
        for(var step:history) {
            if(step.price) price++;
            if(step.size) size++;
            if(step.touch) touch++;
            if(step.changed) changed++;
            if(step.trade) trades++;
            elapsed+=step.seconds;
            gaps[i++]=step.seconds;
        }
        if(elapsed<=0) return null;
        Arrays.sort(gaps);
        double mean=elapsed/n,sq=0;
        for(double gap:gaps) sq+=(gap-mean)*(gap-mean);
        double sd=Math.sqrt(sq/n);
        Long volume=u.volume()==null || previous.volume()==null ? null : u.volume()-previous.volume();
        String status=volume==null ? "NO_PAIR" : volume<0 ? "COUNTER_RESET" : "OBSERVED_INCREMENT";
        if(volume!=null && volume<0) volume=null;
        return new Intensity(n,elapsed,n/elapsed,price/elapsed,size/elapsed,touch/elapsed,changed/elapsed,mean,
                (gaps[(n-1)/2]+gaps[n/2])/2,gaps[(int)Math.ceil(.95*n)-1],n<2 ? null : (sd-mean)/(sd+mean),
                duration,trades,trades/elapsed,volume,volume==null || dt<=0 ? null : volume/dt,status);
    }

    private void recover(Instant at,Band now) {
        long bid=now.snapshot().bids().displayed(), ask=now.snapshot().asks().displayed();
        double spread=now.spread().doubleValue();
        if(recovery==null || !recovery.rightCensored) {
            recovery=null;
            long b=band.snapshot().bids().displayed(),a=band.snapshot().asks().displayed();
            baseSpread=band.spread().doubleValue();
            boolean left=(double)bid/b<=(double)ask/a;
            baseDepth=left ? b : a;
            postDepth=left ? bid : ask;
            if(postDepth/baseDepth>1-policy.shock() && spread/baseSpread<policy.widening()) return;
            recovery=new Recovery(at,left ? "BID" : "ASK",postDepth/baseDepth,spread/baseSpread,
                    null,null,null,0,"SHOCK",true);
            return;
        }
        double elapsed=seconds(recovery.shock,at);
        double depth=recovery.side.equals("BID") ? bid : ask;
        double fill=postDepth>=baseDepth ? depth/baseDepth : (depth-postDepth)/(baseDepth-postDepth);
        Double half=recovery.halfSeconds,refill=recovery.refillSeconds,normal=recovery.spreadSeconds;
        if(half==null && fill>=.5) half=elapsed;
        if(refill==null && fill>=policy.recovery()) refill=elapsed;
        if(normal==null && spread<=baseSpread) normal=elapsed;
        boolean done=fill>=policy.recovery() && spread<=baseSpread;
        String status=done ? elapsed*1000>=policy.persistentMs() ? "PERSISTENT_RECOVERED" : "TEMPORARY_RECOVERED"
                : elapsed*1000>=policy.persistentMs() ? "DROUGHT" : "CENSORED";
        recovery=new Recovery(recovery.shock,recovery.side,depth/baseDepth,spread/baseSpread,
                half,refill,normal,elapsed,status,!done);
    }
}
