package com.qfae.ingestion.shadow;

import java.math.*;
import java.util.*;
import java.time.*;
import static com.qfae.ingestion.shadow.Portfolio.*;
import static com.qfae.ingestion.shadow.PortfolioCosts.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static java.math.BigDecimal.*;

/** Reuse surviving, admitted sides of the exact tape point, never reconstruct a book from candles. */
final class PortfolioBooks {
    record Evidence(UUID generation,String reference,Unit unit,Instant from,Instant until,Instant known) {
        Evidence { check(generation!=null && label(reference) && unit!=null && known!=null && from.isBefore(until),"BOOK_UNIT"); }
    }
    record Stress(BigDecimal spreadFactor,BigDecimal retained,int levels,BigDecimal slippage) {
        Stress {
            for(var a:List.of(spreadFactor,retained,slippage)) { amount(a); check(a.signum()>=0,"LIQUIDITY_SHOCK"); }
            check(retained.compareTo(ONE)<=0 && levels>=0 && levels<=200,"DEPTH_SHOCK");
        }
    }
    record Quote(UUID generation,Instant bidAt,Instant askAt,Instant known,String bidId,String askId,int capacity,
                 BigDecimal mid,BigDecimal bid,BigDecimal ask,List<DisplayedBook.Level> bids,List<DisplayedBook.Level> asks) {}
    record Fill(UUID instrument,boolean buy,UUID generation,String bidId,String askId,Instant known,int capacity,
                BigDecimal mid,BigDecimal bid,BigDecimal ask,long displayed,long filled,long unfilled,BigDecimal vwap,
                BigDecimal halfSpreadCost,BigDecimal slippage,BigDecimal fees) {}
    record Exit(String status,List<Fill> estimates,Long skewMs,BigDecimal midPnl,BigDecimal displayedPnl,
                BigDecimal charges,BigDecimal afterFees) {}
    private final HistoryBatch job;
    private final Map<UUID,Evidence> evidence=new HashMap<>();
    private final Map<UUID,Map<Instant,MarketTape.Series>> series=new HashMap<>();
    private final Map<UUID,Map<Instant,MarketTape.Lane>> lanes=new HashMap<>();
    private final Map<UUID,Optional<Quote>> cache=new HashMap<>();
    PortfolioBooks(HistoryBatch job,MarketTape.Report tape) {
        this.job=job;
        for(var proof:job.portfolio().books()) check(evidence.put(proof.generation,proof)==null,"DUPLICATE_BOOK_PROOF");
        if(tape==null) return;
        for(var s:tape.series()) series.computeIfAbsent(s.source().target().canonicalId(),k->new HashMap<>()).put(s.open(),s);
        for(var l:job.tape().lanes()) lanes.computeIfAbsent(l.source().target().canonicalId(),k->new HashMap<>()).put(l.open(),l);
    }
    Quote quote(HistoryAnalytics.Bucket bar) {
        return cache.computeIfAbsent(bar.id(),k->Optional.ofNullable(select(bar))).orElse(null);
    }
    private Quote select(HistoryAnalytics.Bucket bar) {
        UUID id=bar.contract().canonicalId();
        var s=series.getOrDefault(id,Map.of()).get(bar.session());
        if(s==null || !bar.contract().equals(s.source().target())) return null;
        var at=bar.end();
        var proof=evidence.get(s.source().generation());
        if(proof==null || proof.known.isAfter(job.knowledge()) || at.isBefore(proof.from) || !at.isBefore(proof.until)) return null;
        MarketTape.Point point=null;
        for(var p:s.points()) if(!p.at().isAfter(at)) point=p;
        long age=Math.min(job.portfolio().ageMs(),job.tape().rules().ageMs());
        if(point==null || !point.valid() || point.known().isAfter(job.knowledge())
                || point.expires()!=null && !at.isBefore(point.expires())
                || MarketTape.late(point.bidAt(),at,age) || MarketTape.late(point.askAt(),at,age)
                || point.bidAt().isBefore(proof.from) || point.askAt().isBefore(proof.from)) return null;
        var lane=lanes.get(id).get(bar.session());
        String bidId=point.bidId(),askId=point.askId();
        List<DisplayedBook.Level> bids=null,asks=null;
        var selected=lane.synthetic().isEmpty()?lane.admitted().stream()
                .filter(o->!o.clocks().knownAt().isAfter(job.knowledge()) && !o.clocks().marketAt().isAfter(at)
                        && (o.id().toString().equals(bidId) || o.id().toString().equals(askId)))
                .map(o->MarketTape.kite(lane,o)).toList():lane.synthetic();
        for(var u:selected) if(!u.known().isAfter(job.knowledge()) && !u.at().isAfter(at)) {
            if(u.id().equals(bidId)) bids=u.bids();
            if(u.id().equals(askId)) asks=u.asks();
        }
        if(bids==null || asks==null) return null;
        var band=point.band();
        int scale=proof.unit==Unit.UNDERLYING_UNITS?1:bar.contract().lotSize();
        return new Quote(proof.generation,point.bidAt(),point.askAt(),point.known(),bidId,askId,lane.depth(),
                band.snapshot().mid(),band.bestBid(),band.bestAsk(),units(bids,band.snapshot().bidLevels(),scale),
                units(asks,band.snapshot().askLevels(),scale));
    }
    private static List<DisplayedBook.Level> units(List<DisplayedBook.Level> levels,int n,int scale) {
        return levels.stream().limit(n).map(l->new DisplayedBook.Level(l.rank(),l.price(),
                Math.multiplyExact(l.units(),scale),l.orders())).toList();
    }
    record Demand(Leg leg,Quote quote) {}
    private record Key(UUID id,boolean buy) {}
    static Exit exit(List<Demand> demand,Stress stress,Plan plan,Instant at,Instant known,long limit) {
        Map<Key,List<Leg>> groups=new LinkedHashMap<>();
        var quotes=new HashMap<UUID,Quote>();
        for(var d:demand) {
            var id=d.leg.order().instrument();
            if(d.quote==null) return new Exit("MISSING_DEPTH_OR_PROOF",List.of(),null,null,null,null,null);
            quotes.put(id,d.quote);
            groups.computeIfAbsent(new Key(id,d.leg.units()<0),k->new ArrayList<>()).add(d.leg);
        }
        if(groups.isEmpty()) return new Exit("NO_OPEN_LEGS",List.of(),null,null,null,null,null);
        BigDecimal pnl=ZERO,mid=ZERO,total=ZERO;
        Instant first=Instant.MAX,last=Instant.MIN;
        var fills=new ArrayList<Fill>();
        boolean full=true,priced=plan!=null;
        for(var entry:groups.entrySet()) {
            var key=entry.getKey();
            var q=quotes.get(key.id);
            if(first.isAfter(q.bidAt)) first=q.bidAt;
            if(first.isAfter(q.askAt)) first=q.askAt;
            if(last.isBefore(q.askAt)) last=q.askAt;
            if(last.isBefore(q.bidAt)) last=q.bidAt;
            int sign=key.buy?1:-1;
            var touch=key.buy?q.ask:q.bid;
            var side=key.buy?q.asks:q.bids;
            var tick=entry.getValue().getFirst().terms().tickSize();
            if(stress!=null) {
                var offset=touch.subtract(q.mid).multiply(stress.spreadFactor.subtract(ONE))
                        .add(stress.slippage.multiply(valueOf(sign)));
                side=side.stream().limit(stress.levels).map(l->{
                    var size=valueOf(l.units()).multiply(stress.retained).setScale(0,RoundingMode.DOWN).longValueExact();
                    var price=l.price().add(offset).divide(tick,0,key.buy?RoundingMode.UP:RoundingMode.FLOOR).multiply(tick);
                    return new DisplayedBook.Level(l.rank(),price.max(ZERO),price.signum()<=0?0:size,0);
                }).toList();
            }
            long needed=entry.getValue().stream().mapToLong(l->Math.abs(l.units())).sum();
            var sweep=DisplayedBook.sweep(side,needed);
            full&=sweep.unfilled()==0;
            var vwap=sweep.filled()==0?null:sweep.cash().divide(valueOf(sweep.filled()),MathContext.DECIMAL128);
            var half=side.isEmpty()?ZERO:side.getFirst().price().subtract(q.mid).abs().multiply(valueOf(sweep.filled()));
            var slip=sweep.cash().subtract(q.mid.multiply(valueOf(sweep.filled()))).multiply(valueOf(sign)).subtract(half);
            BigDecimal fees=ZERO;
            boolean knownCost=plan!=null && sweep.unfilled()==0;
            pnl=pnl.subtract(sweep.cash().multiply(valueOf(sign)));
            for(var leg:entry.getValue()) {
                pnl=pnl.subtract(leg.entry().multiply(leg.q()));
                mid=mid.add(leg.pnl(q.mid));
                if(knownCost) {
                    var bill=plan.charge(leg,Event.EXIT,vwap,at,known);
                    knownCost=bill!=null;
                    if(knownCost) fees=fees.add(bill.total());
                }
            }
            total=total.add(fees); priced&=knownCost;
            long displayed=0;
            for(var l:side) displayed=Math.addExact(displayed,l.units());
            fills.add(new Fill(key.id,key.buy,q.generation,q.bidId,q.askId,q.known,q.capacity,q.mid,q.bid,q.ask,
                    displayed,sweep.filled(),sweep.unfilled(),vwap,half,slip,knownCost?fees:null));
        }
        var skew=Duration.between(first,last);
        boolean aligned=skew.compareTo(Duration.ofMillis(limit))<=0;
        return new Exit(!aligned?"BOOK_SKEW":!full?"PARTIAL_FILL":"DISPLAYED_ONLY",List.copyOf(fills),skew.toMillis(),
                aligned?mid:null,aligned && full?pnl:null,aligned && priced?total:null,aligned && priced?pnl.subtract(total):null);
    }
}
