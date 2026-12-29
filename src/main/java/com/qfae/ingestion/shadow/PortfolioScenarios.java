package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.*;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.pricing.service.PremiumAttribution;
import com.qfae.volatility.implied.SmileCalibration.Curve;
import java.math.*;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.Portfolio.*;
import static com.qfae.ingestion.shadow.PortfolioCosts.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;
import static java.math.BigDecimal.*;
import static java.lang.Math.*;

/** Each path starts at the cut. A future settlement is an explicit assumption, never a captured future quote. */
final class PortfolioScenarios {
    record Term(double volatility,double rate,double yield,double basis) {
        Term { check(Double.isFinite(volatility+rate+yield+basis),"TERM_SHOCK"); }
    }
    record Path(String name,long seconds,double points,double fraction,double volatility,double relative,
                double skew,double curvature,double rate,double dividend,double basis,GammaProfile.Motion motion,
                Map<Instant,Term> twists,Map<Instant,BigDecimal> settlement,PortfolioBooks.Stress liquidity) {
        Path {
            twists=Collections.unmodifiableMap(new TreeMap<>(twists));
            settlement=Collections.unmodifiableMap(new TreeMap<>(settlement));
            check(label(name) && seconds>=0 && seconds<=315576000L && motion!=null && twists.size()<=32
                    && settlement.size()<=32 && twists.values().stream().noneMatch(Objects::isNull)
                    && Double.isFinite(points+fraction+volatility+relative+skew+curvature+rate+dividend+basis),"SCENARIO");
            for(var a:settlement.values()) { amount(a); check(a.signum()>=0,"PATH_PRICE"); }
        }
    }
    record Model(Input input,double volatility,BlackScholesFormula.Valuation mark,String source,
                 Curve curve,String surfaceId) {}
    record Active(Leg leg,HistoryAnalytics.Bucket bar,Model model,PortfolioBooks.Quote quote) {}
    record Move(String order,String basis,BigDecimal settlement,Double coordinate,Double k,Double remaining,
                Double volatility,Double price,BigDecimal pnl,Double deltaChange,PremiumAttribution.Extended attribution) {}
    record Result(String path,Instant horizon,String status,List<Move> moves,BigDecimal realized,
                  BigDecimal unrealized,BigDecimal beforeFees,BigDecimal charges,BigDecimal net,
                  Double exactChange,Double approximation,Double taylorResidual,BigDecimal liquidityAdjusted,
                  String liquidityStatus) {}
    record Range(int requested,int valued,int costed,BigDecimal lowestBeforeFees,BigDecimal highestBeforeFees,
                 BigDecimal worstNet,BigDecimal stressLoss,BigDecimal worstDropFromMark,
                 BigDecimal worstLiquidityNet,List<Result> scenarios) {}
    private record Key(UUID bar,Path path) {}
    private record Shift(Input input,double vol,double price,Double delta,double k) {}
    private final Map<Key,Optional<Shift>> cache=new HashMap<>();
    int evaluations;
    private static final Term FLAT=new Term(0,0,0,0);

    private Shift reprice(Active row,Path p) {
        evaluations++;
        var leg=row.leg;
        var term=p.twists.getOrDefault(leg.expiry(),FLAT);
        var base=row.model;
        double x=leg.future()?row.bar.close().doubleValue():base.input.underlying();
        double price=x*(1+p.fraction)+p.points;
        if(leg.future() || base.input.model()==BLACK_76) price+=p.basis+term.basis;
        if(price<0 || !Double.isFinite(price)) return null;
        if(leg.future()) return new Shift(null,0,price,1d,0);
        var i=base.input;
        double r=i.rate()+p.rate+term.rate;
        double q=i.model()==BLACK_76?0:i.yield()+p.dividend+term.yield;
        var a=new Input(i.model(),i.call(),x,i.strike(),i.time(),r,q);
        double elapsed=HistoryPricing.years(row.bar.end(),row.bar.end().plusSeconds(p.seconds));
        double time=i.time()-elapsed;
        if(price==0) {
            if((p.motion!=GammaProfile.Motion.FIXED_IV && p.motion!=GammaProfile.Motion.STICKY_STRIKE)
                    || p.skew!=0 || p.curvature!=0) return null;
            double v=base.volatility*(1+p.relative)+p.volatility+term.volatility;
            double limit=i.call()?0:i.strike()*exp(-r*time);
            return v>0 && Double.isFinite(v+limit)?new Shift(null,v,limit,null,0):null;
        }
        double k=log(i.strike()/price)-(i.model()==BLACK_76?0:r-q)*time;
        double shock=p.volatility+base.volatility*p.relative+term.volatility+p.skew*k+p.curvature*k*k;
        if(p.motion==GammaProfile.Motion.FIXED_IV || p.motion==GammaProfile.Motion.STICKY_STRIKE) {
            double v=base.volatility+shock;
            if(!(v>0)) return null;
            var b=new Input(i.model(),i.call(),price,i.strike(),time,r,q);
            var value=BlackScholesFormula.prepare(b).evaluate(v);
            return new Shift(b,v,value.price(),value.greeks()==null?null:value.greeks().delta(),k);
        }
        var shift=GammaProfile.shift(new GammaProfile.Leg(a,base.volatility,1,base.curve),price/x,p.motion,shock,elapsed);
        return shift==null?null:new Shift(shift.input(),shift.volatility(),shift.value().price(),shift.value().greeks().delta(),k);
    }
    static Result unavailable(Path p,Instant at,String reason) {
        return new Result(p.name,at,reason,List.of(),null,null,null,null,null,null,null,null,null,null);
    }
    Result run(Path p,Instant at,Instant knowledge,List<Active> rows,BigDecimal settled,BigDecimal financing,
               BigDecimal incurred,Plan plan,long skew) {
        var horizon=at.plusSeconds(p.seconds);
        BigDecimal realized=settled,remaining=ZERO,cost=incurred,impact=ZERO;
        boolean attributable=true,liquid=p.liquidity!=null;
        double exact=0,approx=0;
        var moves=new ArrayList<Move>();
        var needed=new ArrayList<PortfolioBooks.Demand>();
        for(var row:rows) {
            var l=row.leg;
            boolean settle=!horizon.isBefore(l.expiry());
            BigDecimal unit;
            if(settle) {
                unit=p.settlement.get(l.expiry());
                if(unit==null) return unavailable(p,horizon,"SETTLEMENT_PATH_REQUIRED");
                var value=l.terminal(unit);
                realized=realized.add(value);
                moves.add(new Move(l.order().id(),"SCENARIO_SETTLEMENT",unit,null,null,0d,null,null,value,null,null));
                attributable=false;
            } else {
                if(!l.future() && row.model==null) return unavailable(p,horizon,"MODEL_UNAVAILABLE");
                Shift s;
                try {
                    s=cache.computeIfAbsent(new Key(row.bar.id(),p),k->Optional.ofNullable(reprice(row,p))).orElse(null);
                } catch(ArithmeticException | IllegalArgumentException bad) { return unavailable(p,horizon,"REPRICE_DOMAIN"); }
                if(s==null) return unavailable(p,horizon,"VOLATILITY_OR_SURFACE_DOMAIN");
                unit=valueOf(s.price);
                var value=l.pnl(unit);
                remaining=remaining.add(value);
                var m=row.model;
                PremiumAttribution.Extended attribution=null;
                Double deltaChange=null;
                if(l.future()) {
                    double change=(s.price-row.bar.close().doubleValue())*l.units();
                    exact+=change; approx+=change; deltaChange=0d;
                } else {
                    // No future premium exists. Both endpoints here are model prices.
                    if(s.input!=null) attribution=PremiumAttribution.extended(m.input,m.volatility,m.mark.price(),s.input,s.vol,s.price);
                    exact+=l.units()*(s.price-m.mark.price());
                    if(attribution==null) attributable=false; else approx+=l.units()*attribution.approximation();
                    if(s.delta!=null && m.mark.greeks()!=null) deltaChange=(s.delta-m.mark.greeks().delta())*l.units();
                }
                moves.add(new Move(l.order().id(),l.future()?"SHOCKED_FUTURE":p.motion.name(),null,
                        l.future()?s.price:s.input==null?0d:s.input.underlying(),l.future() || s.input==null?null:s.k,HistoryPricing.years(horizon,l.expiry()),
                        l.future()?null:s.vol,s.price,value,deltaChange,attribution));
                if(liquid) needed.add(new PortfolioBooks.Demand(l,row.quote));
            }
            if(cost!=null) {
                var b=plan.charge(l,settle?Event.SETTLE:Event.EXIT,unit,settle?l.expiry():horizon,knowledge);
                cost=b==null?null:cost.add(b.total());
            }
        }
        var pnl=realized.add(remaining).add(financing);
        var net=cost==null?null:pnl.subtract(cost);
        String status="NOT_REQUESTED";
        if(liquid && !needed.isEmpty()) {
            var exit=PortfolioBooks.exit(needed,p.liquidity,null,at,knowledge,skew);
            status=exit.status();
            if(exit.displayedPnl()==null) liquid=false;
            else impact=exit.displayedPnl().subtract(exit.midPnl());
        } else if(liquid) status="SETTLED";
        boolean changed=moves.stream().anyMatch(m->m.settlement!=null);
        return new Result(p.name,horizon,changed?"CONDITIONAL_PATH":"REPRICED",List.copyOf(moves),realized,remaining,
                pnl,cost,net,changed?null:exact,attributable?approx:null,attributable?exact-approx:null,
                liquid && net!=null?net.add(impact):null,status);
    }
    static Range range(List<Result> rows,BigDecimal initialMark) {
        var pnl=rows.stream().map(Result::beforeFees).filter(Objects::nonNull).toList();
        var net=rows.stream().map(Result::net).filter(Objects::nonNull).toList();
        var worst=net.isEmpty()?null:Collections.min(net);
        return new Range(rows.size(),pnl.size(),net.size(),pnl.isEmpty()?null:Collections.min(pnl),
                pnl.isEmpty()?null:Collections.max(pnl),worst,worst==null?null:worst.negate().max(ZERO),
                pnl.isEmpty()?null:initialMark.subtract(Collections.min(pnl)).max(ZERO),
                rows.stream().map(Result::liquidityAdjusted).filter(Objects::nonNull).min(BigDecimal::compareTo).orElse(null),
                List.copyOf(rows));
    }
}
