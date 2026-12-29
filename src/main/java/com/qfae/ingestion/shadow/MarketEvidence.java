package com.qfae.ingestion.shadow;

import java.math.*;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static java.math.MathContext.DECIMAL128;

/** Complete, corrected trade rows or independently attested turnover and units per venue. */
final class MarketEvidence {
    private MarketEvidence() {}
    record Volume(String venue,BigDecimal turnover,long units) {}
    record Population(String session,String trades,String units,String revision) {
        Population {
            check(!session.isBlank() && !trades.isBlank() && !units.isBlank() && !revision.isBlank(),"TRADE_POPULATION");
        }
    }
    record Window(String instrument,Instant start,Instant end,Proof publication,List<Volume> venues,
                  List<String> expected,boolean complete,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                  Population population) {
        Window(String instrument,Instant start,Instant end,Proof publication,List<Volume> venues,
               List<String> expected,boolean complete) {
            this(instrument,start,end,publication,venues,expected,complete,null);
        }
        // Both windows have already passed the individual coverage and session checks.
        void subsetOf(Window session) {
            if(session==null) return;
            need(instrument.equals(session.instrument) && !start.isBefore(session.start) && end.equals(session.end)
                    && Objects.equals(population,session.population),"INCOMPATIBLE_TRADE_POPULATION");
            for(var part:venues) for(var all:session.venues) if(part.venue.equals(all.venue)) {
                int volume=Long.compare(part.units,all.units);
                int money=part.turnover.compareTo(all.turnover);
                need(volume<=0 && money==volume && (!start.equals(session.start) || volume==0),
                        "CONTRADICTORY_TRADE_WINDOWS");
            }
        }
        Window {
            venues=List.copyOf(venues);
            expected=List.copyOf(expected);
            check(venues.size()<=32 && expected.size()<=32,"VENUE_LIMIT");
        }
        BigDecimal price(Context ctx,String id,Instant open,Instant close,boolean pooled) {
            need(complete && instrument.equals(id) && start.equals(open) && end.equals(close) && start.isBefore(end)
                    && !start.isBefore(ctx.frame.session().open()) && !end.isAfter(ctx.at),"WINDOW_OR_CONTRACT");
            ctx.clock(end,publication,Authority.EXCHANGE);
            var all=new HashSet<>(expected);
            need(!all.isEmpty() && all.size()==expected.size() && all.contains(ctx.frame.venue().name())
                    && (pooled || all.size()==1),"VENUE_SCOPE");
            BigDecimal money=BigDecimal.ZERO,quantity=BigDecimal.ZERO;
            for(var v:venues) {
                need(all.remove(v.venue) && v.units>=0 && v.turnover.signum()==Long.compare(v.units,0),"VOLUME_OR_VENUE");
                money=money.add(v.turnover);
                quantity=quantity.add(BigDecimal.valueOf(v.units));
            }
            need(all.isEmpty(),"MISSING_VENUE");
            return quantity.signum()==0 ? null : money.divide(quantity,DECIMAL128);
        }
    }
    record Level(BigDecimal price,long buy,long sell) {
        long matched() { return Math.min(buy,sell); }
        long unmatched() { return Math.abs(buy-sell); }
    }
    record Auction(List<Level> levels,boolean complete,Proof proof) {
        Auction {
            levels=List.copyOf(levels);
            check(levels.size()<=4096,"AUCTION_LIMIT");
        }
        BigDecimal equilibrium(Context ctx,BigDecimal reference) {
            ctx.proof(proof,Authority.EXCHANGE);
            need(complete,"AUCTION_COVERAGE");
            var ordered=levels.stream().sorted(Comparator.comparing(Level::price)).toList();
            Level previous=null,best=null;
            BigDecimal result=null;
            var order=Comparator.comparingLong(Level::matched).reversed().thenComparingLong(Level::unmatched)
                    .thenComparing(l->l.price.subtract(reference).abs());
            for(var v:ordered) {
                need(v.price.signum()>0 && v.buy>=0 && v.sell>=0 && (previous==null ||
                        v.price.compareTo(previous.price)>0 && v.buy<=previous.buy && v.sell>=previous.sell),
                        "INVALID_AUCTION_CURVE");
                previous=v;
                if(v.matched()==0) continue;
                if(best==null || order.compare(v,best)<0) {
                    best=v;
                    result=v.price;
                } else if(order.compare(v,best)==0) result=reference;
            }
            return result;
        }
    }
    enum Route { OPEN_AUCTION, FIRST_TRADE, LAST_TRADE, PREVIOUS_ADJUSTED, CLOSE_VWAP, CLOSE_AUCTION,
        CTS_SETTLEMENT, PROVIDER_OPEN, PROVIDER_CLOSE, DIRECTIVE }
    record Price(Route route,Instant time,Proof source,BigDecimal value,BigDecimal adjustedPrevious,
                 Window window,Auction auction,boolean noTrade) {
        BigDecimal resolve(Context ctx,String id,IndexReplay.Phase phase) {
            var day=ctx.frame.session();
            ctx.clock(time,source,route==Route.DIRECTIVE ? Authority.INDEX_PROVIDER : Authority.EXCHANGE);
            need(!time.isBefore(day.open()),"SESSION_PRICE");
            boolean nse=ctx.frame.venue()==Venue.NSE;
            if(phase==IndexReplay.Phase.SETTLEMENT) {
                need(route==Route.CTS_SETTLEMENT && window!=null && !ctx.at.isBefore(day.continuousEnd()),"CTS_BASIS");
                return positive(window.price(ctx,id,day.continuousEnd().minusSeconds(1800),day.continuousEnd(),false),
                        "NO_CTS_TRADES");
            }
            if(phase==IndexReplay.Phase.CLOSE) need(!ctx.at.isBefore(day.continuousEnd())
                    && (route!=Route.CLOSE_AUCTION || ctx.at.equals(day.close())),"CLOSE_CLOCK");
            if(phase==IndexReplay.Phase.CLOSE && (route==Route.PROVIDER_CLOSE || route==Route.DIRECTIVE))
                need(!ctx.at.isBefore(day.close()) && !time.isBefore(day.close())
                        && !source.published().isBefore(day.close()),"PREMATURE_FINAL_CLOSE");
            if(route==Route.DIRECTIVE) return positive(value,"DIRECTIVE");
            if(phase==IndexReplay.Phase.OPEN && route==Route.OPEN_AUCTION && nse && auction!=null) {
                var price=auction.equilibrium(ctx,positive(adjustedPrevious,"OPEN_REFERENCE"));
                return positive(price,"FIRST_TRADE_REQUIRED");
            }
            if(phase==IndexReplay.Phase.CLOSE && route==Route.CLOSE_AUCTION && nse && auction!=null && window!=null) {
                need(!auction.proof().published().isBefore(day.close()),"PREMATURE_AUCTION");
                var ref=window.price(ctx,id,day.continuousEnd().minusSeconds(900),day.continuousEnd(),false);
                need(!noTrade || ref==null,"TRADE_CONFLICT");
                if(ref==null) ref=positive(noTrade ? adjustedPrevious : value,"CAS_FALLBACK_MISSING");
                var eq=auction.equilibrium(ctx,ref);
                return eq==null ? ref : eq;
            }
            if(phase==IndexReplay.Phase.CLOSE && route==Route.CLOSE_VWAP && nse && window!=null) {
                var v=window.price(ctx,id,day.continuousEnd().minusSeconds(1800),day.continuousEnd(),false);
                return positive(v,"NO_CLOSE_TRADES");
            }
            if(route==Route.PREVIOUS_ADJUSTED && noTrade && phase==IndexReplay.Phase.INTRADAY)
                return positive(adjustedPrevious,"NO_ADJUSTED_CLOSE");
            need(switch(phase) {
                case OPEN -> route==Route.FIRST_TRADE || route==Route.PROVIDER_OPEN;
                case INTRADAY -> route==Route.LAST_TRADE;
                case CLOSE -> route==Route.PROVIDER_CLOSE;
                default -> false;
            },"PRICE_CONVENTION");
            return positive(value,"PRICE_MISSING");
        }
    }
}
