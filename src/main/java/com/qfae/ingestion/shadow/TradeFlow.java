package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.MarketTape.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.Positioning.seconds;

/** Transaction evidence only. A complete test population can still have unknown aggressors. */
final class TradeFlow {
    private TradeFlow() {}
    record Print(String id,long sequence,Instant at,Instant known,BigDecimal price,long units,int aggressor) {
        Print {
            check(!id.isBlank() && sequence>=0 && !known.isBefore(at) && units>0 && price.signum()>0
                    && Double.isFinite(price.doubleValue()) && aggressor>=-1 && aggressor<=1,"TRANSACTION");
        }
    }
    record Response(String quote,Instant at,Instant known,double midpointChange,double signedImpact,
                    double realizedSpread,double temporary,double depthAdjusted) {}
    record Classified(String id,Instant at,Instant known,int sign,String method,String quote,Double lagSeconds,
                      long signed,long rolling,long cumulative,Double effectiveSpread,Response evaluationOnly) {}
    record Bin(Instant start,Instant end,long flow,double response) {}
    record Fit(String status,int observations,Double intercept,Double lambda,Double rSquared) {}
    record Summary(String status,List<Classified> classified,long buys,long sells,long unknown,Double coverage,
                   Long exactCvd,Double tradesPerSecond,BigDecimal turnoverInr,Double intradayAmihud,
                   Double sessionAmihud,List<Bin> intervals,Fit fit) {}

    private static Point quote(List<Point> rows,Instant at,Instant known,Rules p) {
        int lo=0,hi=rows.size();
        while(lo<hi) {
            int mid=(lo+hi)>>>1;
            var x=rows.get(mid);
            if(x.at().isAfter(at) || x.known().isAfter(known)) hi=mid;
            else lo=mid+1;
        }
        if(lo==0) return null;
        var q=rows.get(lo-1);
        return !q.valid() || q.expires()!=null && !at.isBefore(q.expires()) || late(q.bidAt(),at,p.ageMs()) || late(q.askAt(),at,p.ageMs()) ? null : q;
    }

    static Summary evaluate(Lane lane,List<Point> points,Rules p,Instant market,Instant knowledge,HistoryAnalytics.Bucket day) {
        var unique=new TreeMap<Long,Print>();
        var ids=new HashMap<String,Long>();
        for(var x:lane.prints()) {
            if(x.known.isAfter(knowledge) || x.at.isAfter(market)) continue;
            check(!x.at.isBefore(lane.open()) && x.at.isBefore(lane.close())
                    && x.price.remainder(lane.source().target().tickSize()).signum()==0,"TRADE_SCOPE");
            var seq=ids.putIfAbsent(x.id,x.sequence);
            var prior=unique.get(x.sequence);
            check((seq==null || seq==x.sequence) && (prior==null || x.id.equals(prior.id) && x.at.equals(prior.at)
                    && x.units==prior.units && x.aggressor==prior.aggressor && x.price.compareTo(prior.price)==0),"TRADE_CONFLICT");
            if(prior==null || prior.known.isAfter(x.known)) unique.put(x.sequence,x);
        }
        var rows=new ArrayList<Classified>();
        var rolling=new ArrayDeque<Classified>();
        var flows=new TreeMap<Instant,Long>();
        var invalid=new HashSet<Instant>();
        BigDecimal cash=BigDecimal.ZERO;
        long buy=0,sell=0,unknown=0,window=0;
        int tick=0;
        boolean full=lane.complete() && !lane.close().isAfter(market) && !unique.isEmpty()
                && unique.firstKey()==1 && unique.size()==lane.prints().stream().map(Print::id).distinct().count();
        boolean nativeOnly=true;
        Print previous=null;
        for(var x:unique.values()) {
            if(previous!=null) {
                check(!x.at.isBefore(previous.at) && !x.known.isBefore(previous.known),"TRADE_CLOCK");
                if(x.sequence!=previous.sequence+1) { full=false; tick=0; window=0; rolling.clear(); }
                else if(x.price.compareTo(previous.price)!=0) tick=x.price.compareTo(previous.price);
            }
            var q=quote(points,x.at.minusMillis(p.lagMs()),x.known,p);
            int sign=x.aggressor;
            int quoteSign=q==null ? 0 : x.price.compareTo(q.band().snapshot().mid());
            String method="NATIVE";
            if(sign==0) {
                nativeOnly=false;
                if(quoteSign!=0) { sign=quoteSign; method=p.lagMs()==0 ? "QUOTE" : "LAGGED_QUOTE"; }
                else if(tick!=0) { sign=tick; method=x.price.compareTo(previous.price)==0 ? "ZERO_TICK" : "TICK"; }
                else method="UNKNOWN";
            }
            if(sign==0) unknown=Math.addExact(unknown,x.units);
            else if(sign>0) buy=Math.addExact(buy,x.units);
            else sell=Math.addExact(sell,x.units);
            cash=cash.add(x.price.multiply(BigDecimal.valueOf(x.units)));
            while(!rolling.isEmpty() && (rolling.size()>=p.events() || late(rolling.getFirst().at,x.at,p.windowMs())))
                window=Math.subtractExact(window,rolling.removeFirst().signed);
            long signed=sign*x.units;
            window=Math.addExact(window,signed);
            var start=lane.open().plusMillis(Duration.between(lane.open(),x.at).toMillis()/p.regressionMs()*p.regressionMs());
            if(sign==0) invalid.add(start);
            flows.merge(start,signed,Math::addExact);
            Response outcome=null;
            Double effective=null;
            var touch=quote(points,x.at,x.known,p);
            if(touch!=null && sign!=0) {
                double price=x.price.doubleValue();
                effective=2*sign*(price-touch.mid());
                var target=x.at.plusMillis(p.responseMs());
                var later=target.isAfter(market) ? null : quote(points,target,knowledge,p);
                if(later!=null && later.segment()==touch.segment() && later.at().isAfter(x.at)) {
                    double dx=later.mid()-touch.mid();
                    var book=touch.band().snapshot();
                    outcome=new Response(later.id(),target,later.known().isAfter(target) ? later.known() : target,
                            dx,sign*dx,2*sign*(price-later.mid()),sign*(price-later.mid()),
                            sign*dx/(book.bids().displayed()+book.asks().displayed()));
                }
            }
            var row=new Classified(x.id,x.at,x.known,sign,method,q==null ? null : q.id(),
                    q==null ? null : seconds(q.at(),x.at),signed,window,buy-sell,effective,outcome);
            rolling.addLast(row);
            rows.add(row);
            previous=x;
        }
        var bins=new ArrayList<Bin>();
        if(full) for(var e:flows.entrySet()) {
            var start=e.getKey();
            var end=start.plusMillis(p.regressionMs());
            if(end.isAfter(lane.close()) || invalid.contains(start)) continue;
            var a=quote(points,start,knowledge,p);
            var b=quote(points,end,knowledge,p);
            if(a!=null && b!=null && a.segment()==b.segment() && b.at().isAfter(a.at()))
                bins.add(new Bin(start,end,e.getValue(),b.mid()-a.mid()));
        }
        double total=(double)buy+sell+unknown;
        Double amihud=full && cash.signum()>0 ? Math.abs(unique.lastEntry().getValue().price
                .divide(unique.firstEntry().getValue().price,java.math.MathContext.DECIMAL128)
                .subtract(BigDecimal.ONE).doubleValue())/cash.doubleValue() : null;
        Double daily=null;
        if(amihud!=null && day!=null && day.previousClose()!=null
                && unique.lastEntry().getValue().price.compareTo(day.close())==0) {
            daily=Math.abs(day.close().divide(day.previousClose(),java.math.MathContext.DECIMAL128)
                    .subtract(BigDecimal.ONE).doubleValue())/cash.doubleValue();
        }
        return new Summary(unique.isEmpty() ? "NO_TRANSACTIONS" : !full ? "INCOMPLETE" :
                nativeOnly ? "COMPLETE_NATIVE" : "CLASSIFICATION_PROXY",rows,buy,sell,unknown,
                total==0 ? null : (total-unknown)/total,full && nativeOnly ? buy-sell : null,
                full ? rows.size()/seconds(lane.open(),lane.close()) : null,
                rows.isEmpty() ? null : cash,amihud,daily,bins,fit(bins,p.minimum()));
    }

    static Fit fit(List<Bin> sample,int min) {
        int n=sample.size();
        if(n<min) return new Fit("INSUFFICIENT",n,null,null,null);
        double x=sample.stream().mapToDouble(Bin::flow).average().orElseThrow();
        double y=sample.stream().mapToDouble(Bin::response).average().orElseThrow();
        double xx=0,yy=0,xy=0;
        for(var b:sample) {
            double dx=b.flow-x,dy=b.response-y;
            xx+=dx*dx;
            yy+=dy*dy;
            xy+=dx*dy;
        }
        if(xx<=n*Math.pow(Math.ulp(x),2)) return new Fit("SINGULAR",n,null,null,null);
        double beta=xy/xx;
        return new Fit("DESCRIPTIVE_OLS",n,y-beta*x,beta,yy==0 ? null : xy*xy/(xx*yy));
    }
}
