package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.iv.*;
import com.qfae.pricing.service.DatedCarry;
import com.qfae.volatility.implied.PointInTimeIvHistory;
import com.qfae.volatility.realized.LogReturnCalculator;
import java.math.BigDecimal;
import java.time.*;
import java.util.*;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.HistoryAnalytics.Bucket;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.pricing.model.PricingModelType.*;

/** Aligned bucket closes, never a BBO, a trade-clock cut or an independent volatility mark. */
final class HistoryPricing {
    record Leg(UUID bar, BigDecimal strike, Side side, BlackScholesFormula.Input input, ImpliedVolatilityResult iv,
               BlackScholesFormula.Valuation inversionCheck, Double totalVariance, Double logMoneyness) {}
    record Parity(BigDecimal strike,double closeImpliedForward,double minusCarry) {}
    record EvaluationOnly(UUID option,PointInTimeIvHistory.Horizon horizon,
                          PointInTimeIvHistory.VarianceSpread integrated,
                          PointInTimeIvHistory.VolatilitySpread annual) {}
    record Chain(Instant end,Instant expiry,UUID spot,UUID future,BigDecimal basis,Double carryForward,
                 String premium,String status,List<Leg> options,List<Parity> parity,List<EvaluationOnly> evaluationOnly) {}

    static double years(Instant at,Instant expiry) {
        var d=Duration.between(at,expiry);
        return (d.getSeconds()+d.getNano()*1e-9)/(365d*86400);
    }

    record Mark(BlackScholesFormula.Input input, ImpliedVolatilityResult iv,
                BlackScholesFormula.Valuation inversionCheck) {}

    static Mark invert(HistoryBatch.Policy policy, BrentImpliedVolatilitySolver solver, Binding b,
                       double coordinate, double t, double r, double q, BigDecimal premium) {
        var input=new BlackScholesFormula.Input(policy.model(),b.side()==Side.CE,coordinate,
                b.strike().doubleValue(),t,r,policy.model()==BLACK_76 ? 0 : q);
        var iv=solver.solveMarket(input,premium.doubleValue(),b.tickSize()==null ? null : b.tickSize().doubleValue());
        return new Mark(input,iv,iv.isSuccess() ? BlackScholesFormula.prepare(input).evaluate(iv.impliedVolatility()) : null);
    }

    static List<Chain> price(HistoryBatch job,List<Bucket> bars) {
        var policy=job.policy();
        if(policy.pricingFrame()==null) return List.of();
        var solver=new BrentImpliedVolatilitySolver(policy.iterations(),policy.tolerance(),policy.volMin(),
                policy.volMax(),policy.volRadius());
        var spot=new TreeMap<Instant,Bucket>();
        var groups=new TreeMap<Instant,TreeMap<Instant,List<Bucket>>>();
        for(var b:bars) if(b.frame().equals(policy.pricingFrame())) {
            if(b.contract().product()==Product.SPOT) check(spot.put(b.end(),b)==null,"DUPLICATE_SPOT");
            else groups.computeIfAbsent(b.end(),k->new TreeMap<>()).computeIfAbsent(b.expiry(),k->new ArrayList<>()).add(b);
        }
        var output=new ArrayList<Chain>();
        groups.forEach((end,chain)->chain.forEach((expiry,contracts)-> {
            var s=spot.get(end);
            Bucket future=null;
            String status="CLOSE_DIAGNOSTIC";
            var legs=new ArrayList<Leg>();
            var pairs=new ArrayList<Parity>();
            var outcomes=new ArrayList<EvaluationOnly>();
            for(var row:contracts) if(row.contract().product()==Product.FUTURE && row.usable()) {
                check(future==null,"AMBIGUOUS_FUTURE");
                future=row;
            }
            BigDecimal basis=future!=null && future.samePeriod(s) ? future.close().subtract(s.close()) : null;
            Double forward=null;
            boolean fixed=policy.model()==BLACK_76;
            if(!expiry.isAfter(end)) status="EXPIRED";
            else if(s==null || !s.usable()) status="NO_SPOT";
            else if(fixed && basis==null) status="EXACT_FUTURE_REQUIRED";
            else if(contracts.stream().anyMatch(b->!b.samePeriod(s))) status="INCOMPLETE_OR_UNALIGNED";
            else {
                DatedCarry.Resolved rates=null;
                try { rates=DatedCarry.resolve(policy.rate(),policy.dividend(),policy.currency(),end,expiry,end); }
                catch(IllegalArgumentException unavailable) { status="UNAVAILABLE_CARRY"; }
                if(rates!=null) {
                    double t=years(end,expiry), r=rates.rateContinuous(), q=rates.yieldContinuous();
                    forward=s.close().doubleValue()*Math.exp((r-q)*t);
                    double coordinate=fixed ? future.close().doubleValue() : s.close().doubleValue();
                    double f=fixed ? coordinate : forward;
                    check(Double.isFinite(forward) && forward>0,"FORWARD_DOMAIN");
                    var strikes=new TreeMap<BigDecimal,EnumMap<Side,Double>>();
                    Double realized=realized(spot,s,expiry);
                    for(var bar:contracts) if(bar.contract().product()==Product.OPTION) {
                        var b=bar.contract();
                        var sides=strikes.computeIfAbsent(b.strike(),k->new EnumMap<>(Side.class));
                        check(sides.put(b.side(),bar.close().doubleValue())==null,"AMBIGUOUS_PAIR");
                        var priced=invert(policy,solver,b,coordinate,t,r,q,bar.close());
                        var input=priced.input();
                        var iv=priced.iv();
                        var mark=priced.inversionCheck();
                        Double v=mark==null ? null : iv.impliedVolatility()*iv.impliedVolatility()*t;
                        legs.add(new Leg(bar.id(),b.strike(),b.side(),input,iv,mark,v,Math.log(input.strike()/f)));
                        if(realized!=null && v!=null) {
                            var h=new PointInTimeIvHistory.Horizon(end,expiry,"ACT/365F_CLOSE_GRID");
                            outcomes.add(new EvaluationOnly(bar.id(),h,PointInTimeIvHistory.compareVariance(h,v,h,realized),
                                    PointInTimeIvHistory.compareVolatility(h,iv.impliedVolatility(),h,Math.sqrt(realized/t),"CLOSE_GRID")));
                        }
                    }
                    for(var entry:strikes.entrySet()) if(entry.getValue().size()==2) {
                        var map=entry.getValue();
                        double parity=entry.getKey().doubleValue()+(map.get(Side.CE)-map.get(Side.PE))*Math.exp(r*t);
                        pairs.add(new Parity(entry.getKey(),parity,parity-forward));
                    }
                }
            }
            output.add(new Chain(end,expiry,s==null ? null : s.id(),future==null ? null : future.id(),basis,forward,
                    "HISTORICAL_CLOSE",status,legs,pairs,outcomes));
        }));
        return output;
    }

    // Ex-post only. Never sent to a calibration, live baseline or earlier market cut.
    private static Double realized(NavigableMap<Instant,Bucket> spot,Bucket start,Instant expiry) {
        if(!spot.containsKey(expiry)) return null;
        var previous=start;
        double rv=0;
        for(var b:spot.subMap(start.end(),false,expiry,true).values()) {
            if(!b.same(previous) || b.previousClose()==null) return null;
            double r=LogReturnCalculator.logRatio(b.close().doubleValue(),previous.close().doubleValue());
            rv+=r*r;
            previous=b;
        }
        return rv;
    }
}
