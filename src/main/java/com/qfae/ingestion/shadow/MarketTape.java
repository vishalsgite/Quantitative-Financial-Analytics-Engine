package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.DisplayedBook.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.Positioning.seconds;

/** Optional, independently captured evidence. No observations are inferred from candles.
 * Each lane is a single session, master, generation and economic instrument. */
final class MarketTape {
    private MarketTape() {}
    record Rules(String version,long ageMs,long skewMs,long gapMs,int events,long windowMs,BigDecimal bandBps,
                 long sweep,double shock,double widening,double recovery,long persistentMs,long lagMs,
                 long responseMs,long regressionMs,int minimum,int maxPairs) {
        Rules {
            check(!version.isBlank() && ageMs>0 && skewMs>=0 && gapMs>0 && events>0 && events<=1024
                    && windowMs>0 && bandBps.signum()>=0 && sweep>0 && shock>0 && shock<=1
                    && widening>1 && Double.isFinite(widening) && recovery>=.5 && recovery<=1 && persistentMs>0
                    && lagMs>=0 && responseMs>0 && regressionMs>0 && minimum>=3 && maxPairs>=0 && maxPairs<=65536,
                    "LIQUIDITY_POLICY");
        }
    }
    // null = untouched side. [] = explicit empty replacement.
    record Update(String id,Position position,Instant at,Instant known,Instant expires,List<Level> bids,List<Level> asks,
                  boolean reset,Long volume,Instant lastTrade,String issue) {
        Update {
            check(!id.isBlank() && position!=null && !known.isBefore(at) && (volume==null || volume>=0)
                    && (lastTrade==null || !lastTrade.isAfter(at)),"INVALID_UPDATE");
            if(bids!=null) bids=List.copyOf(bids);
            if(asks!=null) asks=List.copyOf(asks);
        }
        String payload() { return CutIdentity.hash(id,position,at,expires,bids,asks,reset,volume,lastTrade,issue); }
    }
    record Lane(Source source,Instant open,Instant close,int depth,boolean orders,ProviderPolicy policy,
                List<CanonicalObservation> admitted,List<Update> synthetic,List<TradeFlow.Print> prints,
                boolean complete) {
        Lane {
            admitted=List.copyOf(admitted);
            synthetic=List.copyOf(synthetic);
            prints=List.copyOf(prints);
            check(open.isBefore(close) && (depth==5 || depth==20 || depth==200),"BOOK_LANE");
        }
    }
    record Input(Rules rules,List<Lane> lanes) {
        Input {
            lanes=List.copyOf(lanes);
            check(rules!=null && !lanes.isEmpty() && lanes.size()<=256,"TAPE_SIZE");
        }
        int rows() {
            long total=0;
            for(var l:lanes) total+=(long)l.admitted.size()+l.synthetic.size()+l.prints.size();
            check(total<=16384,"TAPE_BUDGET");
            return (int)total;
        }
    }
    record Point(String id,Instant at,Instant known,Instant bidAt,Instant askAt,Instant expires,String bidId,String askId,
                 int segment,String status,List<Band> views,Liquidity.Extra extra,Liquidity.Flow flow,
                 Liquidity.Recovery recovery, Liquidity.Intensity intensity) {
        Band band() { return views.getLast(); }
        double mid() { return band().snapshot().mid().doubleValue(); }
        boolean valid() { return !views.isEmpty(); }
    }
    record Series(Source source,Instant open,Instant expiry,String status,List<Point> points,TradeFlow.Summary trades) {}
    record Pair(UUID a,UUID b,String first,String second,String group,String cycleA,String cycleB,
                Double logStrikeSpotA,Double logStrikeSpotB,double spreadBps,double imbalance,Double ofi,
                Double intensity,double concentration,Double spreadMigration) {}
    record Report(String formula,String policy,List<Series> series,List<Pair> comparisons) {}

    private static Update kite(Lane lane,CanonicalObservation o) {
        var facts=ProviderFields.kite(o);
        check(!facts.isEmpty() && facts.stream().allMatch(f->f.source().equals(lane.source))
                && o.quality().historicallyKnown() && o.quality().reason()==CanonicalObservation.Reason.ACCEPTED
                && o.source().instrumentToken()==lane.source.token() && !o.quality().partial(),"UNADMITTED_OR_SOURCE_REPLACED");
        var p=lane.policy;
        var c=o.clocks();
        var book=p.select(o.instrument(),Group.BOOK,ProviderPolicy.Use.PRIVATE_ANALYSIS,
                c.marketAt(),c.knownAt(),facts,List.of(),null);
        var volume=p.select(o.instrument(),Group.VOLUME,ProviderPolicy.Use.PRIVATE_ANALYSIS,
                c.marketAt(),c.knownAt(),facts,List.of(),null);
        var trade=p.select(o.instrument(),Group.TRADE,ProviderPolicy.Use.PRIVATE_ANALYSIS,
                c.marketAt(),c.knownAt(),facts,List.of(),null);
        var b=book.qualified() ? book.selected().fact() : null;
        var quote=(CanonicalObservation.Quote)o.body();
        return new Update(o.id().toString(),facts.getFirst().position(),c.marketAt(),c.knownAt(),
                b==null ? null : c.marketAt().plus(p.rule(o.instrument(),Group.BOOK).priority().stream()
                        .filter(x->x.provider()==Provider.KITE && x.capability().equals(b.source().capability()))
                        .findFirst().orElseThrow().fresh()),
                b==null ? null : b.bids(),b==null ? null : b.asks(),false,
                volume.qualified() ? quote.totalVolume() : null,trade.qualified() ? c.lastTradeAt() : null,
                b==null ? book.reason() : null);
    }

    static Report replay(HistoryBatch job,List<HistoryAnalytics.Bucket> bars) {
        var input=job.tape();
        if(input==null) return null;
        var ref=new ReferenceSnapshot(job.references());
        var output=new ArrayList<Series>();
        var unique=new HashSet<List<?>>();
        for(var lane:input.lanes) {
            var src=lane.source;
            var b=src.target();
            check(unique.add(List.of(b.canonicalId(),lane.open)),"OVERLAPPING_BOOK_GENERATIONS");
            var binding=ref.resolve(b.canonicalId(),b.provider(),b.providerToken(),lane.open,lane.close.minusNanos(1),
                    job.knowledge());
            check(b.product()!=CanonicalObservation.Product.SPOT && b.equals(binding.binding())
                    && binding.reason()==CanonicalObservation.Reason.ACCEPTED && !lane.close.isAfter(binding.expiresAt())
                    && src.reference().equals(ref.generation()) && ref.closesSession(b,lane.open,lane.close,job.knowledge())
                    && job.slices().stream().anyMatch(slice->slice.pin().contract().equals(b)
                            && slice.pin().opening().equals(lane.open) && slice.pin().closing().equals(lane.close))
                    && src.session().equals(lane.open.atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate())
                    && b.tickSize()!=null && b.tickSize().signum()>0,"UNBOUND_BOOK");
            boolean test=src.origin()==Origin.SYNTHETIC_QUALIFICATION;
            if(test) check(job.view()==HistoryBatch.View.SYNTHETIC_REPLAY && lane.admitted.isEmpty()
                    && src.nativeId().equals(b.canonicalId()) && src.mapping().equals(b.specVersion())
                    && src.token()==b.providerToken(),"SYNTHETIC_ONLY");
            else check(src.origin()==Origin.ADMITTED_KITE && lane.depth==5 && lane.policy!=null
                    && lane.synthetic.isEmpty() && lane.prints.isEmpty() && !lane.complete,"REFERENCE_ONLY");
            var updates=test ? lane.synthetic : lane.admitted.stream()
                    .filter(o->!o.clocks().knownAt().isAfter(job.knowledge()) && !o.clocks().marketAt().isAfter(job.market()))
                    .map(o->kite(lane,o)).toList();
            var points=books(lane,updates,input.rules,job.market(),job.knowledge());
            String status=test ? "SYNTHETIC_QUALIFICATION" : "KITE_SAMPLED";
            output.add(new Series(src,lane.open,binding.expiresAt(),status,points,
                    TradeFlow.evaluate(lane,points,input.rules,job.market(),job.knowledge(),bars.stream()
                            .filter(v->v.usable() && v.frame().equals("ONE_DAY") && v.contract().equals(b)
                                    && v.start().equals(lane.open) && v.end().equals(lane.close)).findFirst().orElse(null))));
        }
        output.sort(Comparator.comparing(Series::open).thenComparing(v->v.source.target().canonicalId()));
        return new Report("liquidity-v1",CutIdentity.hash(input.rules,input.lanes.stream().map(Lane::policy).toList()),
                List.copyOf(output),cross(output,job,bars,input.rules));
    }

    static boolean late(Instant start,Instant end,long millis) {
        return Duration.between(start,end).abs().compareTo(Duration.ofMillis(millis))>0;
    }

    static List<Point> books(Lane lane,List<Update> events,Rules r,Instant market,Instant knowledge) {
        var seen=new HashMap<String,Update>();
        for(var u:events) {
            if(u.known.isAfter(knowledge) || u.at.isAfter(market)) continue;
            check(u.bids!=null || u.asks!=null || u.issue!=null,"NO_BOOK_UPDATE");
            check(!u.at.isBefore(lane.open) && u.at.isBefore(lane.close),"BOOK_OUTSIDE_SESSION");
            var old=seen.get(u.id);
            if(old!=null) check(old.payload().equals(u.payload()),"CONFLICTING_DELIVERY");
            if(old==null || u.known.isBefore(old.known)) seen.put(u.id,u);
        }
        var rows=seen.values().stream().sorted(Comparator.comparing(Update::position)).toList();
        var out=new ArrayList<Point>();
        var state=new Liquidity(r);
        int segment=0;
        Update bid=null,ask=null,last=null;
        Instant prefix=null;
        for(var u:rows) {
            if(last!=null) check(!u.position.equals(last.position) && !u.at.isBefore(last.at),"POSITION_OR_CLOCK_CONFLICT");
            if(prefix==null || prefix.isBefore(u.known)) prefix=u.known;
            if(u.reset || last!=null && late(last.at,u.at,r.gapMs)) {
                bid=ask=null;
                state=new Liquidity(r);
                segment++;
            }
            last=u;
            if(u.bids!=null) bid=u;
            if(u.asks!=null) ask=u;
            String reason=u.issue;
            if(reason==null && (bid==null || ask==null)) reason="SIDE_MISSING";
            if(reason==null && (late(bid.at,ask.at,r.skewMs) || stale(bid,u.at,r) || stale(ask,u.at,r)))
                reason="STALE_OR_SKEW";
            if(reason==null) reason=quality(lane.depth,bid.bids,ask.asks);
            List<Band> views=List.of();
            Liquidity.Extra extra=null;
            var tick=lane.source.target().tickSize();
            if(reason==null) {
                if(bid.bids.getFirst().price().compareTo(ask.asks.getFirst().price())==0) reason="LOCKED";
                else if(invalid(bid.bids,tick) || invalid(ask.asks,tick)) reason="TICK_OR_SIZE";
            }
            if(reason==null) {
                views=bands(lane.depth,bid.bids,ask.asks,tick,r.bandBps,r.sweep);
                var view=views.getLast();
                extra=state.advance(u,bid.bids.subList(0,view.snapshot().bidLevels()),
                        ask.asks.subList(0,view.snapshot().askLevels()),view,tick,lane.orders);
            } else {
                state=new Liquidity(r);
                segment++;
            }
            out.add(new Point(u.id,u.at,prefix,bid==null ? null : bid.at,ask==null ? null : ask.at,
                    earliest(bid==null ? null : bid.expires,ask==null ? null : ask.expires),
                    bid==null ? null : bid.id,ask==null ? null : ask.id,segment,
                    reason==null ? "OBSERVED_SNAPSHOT" : reason,views,extra,state.flow,state.recovery,state.intensity));
            if(u.issue!=null) bid=ask=null;
        }
        return List.copyOf(out);
    }
    private static Instant earliest(Instant a,Instant b) {
        return a==null || b!=null && b.isBefore(a) ? b : a;
    }
    private static boolean stale(Update u,Instant at,Rules r) {
        return late(u.at,at,r.ageMs) || u.expires!=null && !at.isBefore(u.expires);
    }
    private static boolean invalid(List<Level> levels,BigDecimal tick) {
        for(var x:levels) if(x.units()>4294967295L || x.price().remainder(tick).signum()!=0) return true;
        return false;
    }

    private static List<Pair> cross(List<Series> all,HistoryBatch job,List<HistoryAnalytics.Bucket> bars,Rules r) {
        var result=new ArrayList<Pair>();
        var spots=new TreeMap<Instant,Double>();
        for(var bar:bars) if(bar.usable() && bar.contract().product()==CanonicalObservation.Product.SPOT)
            spots.put(bar.end(),bar.close().doubleValue());
        for(int i=0;i<all.size();i++) for(int j=i+1;j<all.size();j++) {
            var a=all.get(i);
            var b=all.get(j);
            if(!a.open.equals(b.open) || !a.status.equals(b.status)) continue;
            int index=0;
            Double previous=null;
            Point last=null;
            for(var x:a.points) {
                while(index<b.points.size() && !b.points.get(index).at.isAfter(x.at)) index++;
                var y=index==0 ? null : b.points.get(index-1);
                if(y==null || !x.valid() || !y.valid() || late(y.at,x.at,r.skewMs)
                        || y.expires!=null && !x.at.isBefore(y.expires) || late(y.bidAt,x.at,r.ageMs) || late(y.askAt,x.at,r.ageMs)) {
                    previous=null;
                    continue;
                }
                if(x.flow==null || last==null || last.segment!=y.segment) previous=null;
                var m=spots.floorEntry(x.at);
                Double spot=m==null || late(m.getKey(),x.at,r.ageMs) ? null : m.getValue();
                var left=x.band().snapshot();
                var right=y.band().snapshot();
                double spread=left.spreadBps().subtract(right.spreadBps()).doubleValue();
                var first=a.source.target();
                var second=b.source.target();
                var cfg=job.policy().positioning();
                String group=first.product()!=second.product() ? "OPTION_FUTURE"
                        : first.product()==CanonicalObservation.Product.FUTURE ? "FUTURES"
                        : !a.expiry.equals(b.expiry) ? "EXPIRIES"
                        : first.strike().compareTo(second.strike())==0 ? "MATCHED_RIGHTS" : "STRIKES";
                check(result.size()<r.maxPairs,"PAIR_BUDGET");
                result.add(new Pair(first.canonicalId(),second.canonicalId(),x.id,y.id,group,
                        cfg==null ? null : cfg.cycles().get(a.expiry),cfg==null ? null : cfg.cycles().get(b.expiry),
                        spot==null || first.strike()==null ? null : Math.log(first.strike().doubleValue()/spot),
                        spot==null || second.strike()==null ? null : Math.log(second.strike().doubleValue()/spot),
                        spread,left.imbalance().subtract(right.imbalance()).doubleValue(),
                        x.flow==null || y.flow==null ? null : x.flow.normalized()-y.flow.normalized(),
                        x.intensity==null || y.intensity==null ? null : x.intensity.quotes()-y.intensity.quotes(),
                        x.extra.hhi()-y.extra.hhi(),previous==null ? null : spread-previous));
                last=y;
                previous=spread;
            }
        }
        return List.copyOf(result);
    }
}
