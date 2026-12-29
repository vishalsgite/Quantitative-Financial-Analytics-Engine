package com.qfae.ingestion.shadow;

import com.qfae.futures.basis.ImpliedCarryCalculator;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.service.DatedCarry;
import java.math.*;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.pricing.model.PricingModelType.*;
import static java.math.BigDecimal.*;

/** Reference and payoff diagnostics. No account or settlement instructions. */
final class Settlement {
    private Settlement() {}
    enum Purpose { DAILY, FINAL, BASE }
    record Terms(UUID instrument,UUID underlying,String symbol,String segment,String version,Instant expiry,
                 BigDecimal tick,int lot,Boolean call,BigDecimal strike,Proof proof) {}
    record Mark(BigDecimal last,BigDecimal bid,BigDecimal ask,Instant at,Proof source) {}
    record Distribution(Instant at,BigDecimal points,Proof proof) {}
    record Model(BigDecimal spot,Instant spotAt,Proof spotProof,Double volatility,Double prescribedRate,
                 Proof parameters,BigDecimal matchingForward,Instant forwardExpiry,Instant forwardAt,Proof forwardProof,
                 List<Distribution> dividends) {
        Model {
            dividends=List.copyOf(dividends);
            check(dividends.size()<=256,"DISTRIBUTION_BUDGET");
        }
    }
    record Rebase(IndexReplay.Action action,BigDecimal before,BigDecimal size,BigDecimal ratio,
                  BigDecimal cash,BigDecimal stock,Proof directive) {}
    record Contract(String id,Kind kind,Purpose purpose,Terms terms,Mark mark,MarketEvidence.Window window,
                    MarketEvidence.Window session,BigDecimal priorSettlement,Proof priorProof,Model model,
                    BigDecimal decision,Proof exception,String reason,Rebase rebase) {}
    record Diagnostics(BigDecimal last,BigDecimal bid,BigDecimal ask,BigDecimal middle,BigDecimal sessionVwap,
                       BigDecimal historicalClose,UUID historicalBar,Double marketIv,Double calibratedReprice,
                       Double bsm,Double black76,Double intrinsic,Double timeValue,Double carryFuture,
                       Double discreteFuture,Double impliedRate,Double observedBasis,Double theoreticalBasis,
                       Double residual) {}
    record Result(String contract,String terms,Instant expiry,Method branch,String convention,
                  BigDecimal unrounded,BigDecimal reference,BigDecimal payoffUnit,BigDecimal payoffLot,
                  BigDecimal mtmUnit,String delivery,Diagnostics diagnostics,Adjustment adjustment) {}
    record Adjustment(BigDecimal factor,BigDecimal strikeOrFutureBase,BigDecimal lot) {}

    static Adjustment adjust(IndexReplay.Action action,BigDecimal price,BigDecimal size,
                             BigDecimal ratio,BigDecimal cash,BigDecimal priorStock) {
        BigDecimal factor=ONE;
        switch(action) {
            case BONUS,SPLIT,REVERSE -> factor=positive(ratio,"ACTION_FACTOR");
            case RIGHTS -> {
                positive(priorStock,"RIGHTS_PRICE");
                positive(ratio,"RIGHTS_RATIO");
                var theoretical=priorStock.add(ratio.multiply(positive(cash,"SUBSCRIPTION_PRICE")))
                        .divide(ONE.add(ratio),MathContext.DECIMAL128);
                factor=priorStock.divide(theoretical,MathContext.DECIMAL128);
            }
            case SPECIAL -> price=positive(price.subtract(positive(cash,"DIVIDEND")),"ADJUSTED_PRICE");
            case ORDINARY -> { }
            default -> throw new Unavailable("VENUE_ADJUSTMENT_REQUIRED");
        }
        return new Adjustment(factor,price.divide(factor,MathContext.DECIMAL128),size.multiply(factor));
    }

    private static BigDecimal window(Context ctx,Contract c,boolean pooled,boolean session,boolean underlying) {
        var w=session ? c.session : c.window;
        need(w!=null,"NO_TRADE_COVERAGE");
        var day=ctx.frame.session();
        var end=underlying ? day.continuousEnd() : ctx.at;
        return w.price(ctx,underlying ? c.terms.underlying.toString() : c.terms.instrument.toString(),
                session ? day.open() : end.minusSeconds(1800),end,pooled || session);
    }
    private static double price(BlackScholesFormula.Input i,double v) {
        try { return BlackScholesFormula.prepare(i).price(v); }
        catch(IllegalArgumentException bad) { throw new Unavailable("PRICING_INPUT"); }
    }
    private static Diagnostics diagnostics(Context ctx,Contract c,boolean option) {
        var terms=c.terms;
        BigDecimal last=null,bid=null,ask=null,middle=null,close=null;
        UUID bar=null;
        Double iv=null,reprice=null,bsm=null,black=null,intrinsic=null,timeValue=null,forward=null,
                discrete=null,implied=null,basis=null,theory=null,residual=null;
        var session=c.session==null ? null : window(ctx,c,false,true,false);
        if(c.mark!=null) {
            ctx.clock(c.mark.at,c.mark.source,Authority.EXCHANGE);
            need(!c.mark.at.isBefore(ctx.frame.session().open()),"TRADE_SESSION");
            last=c.mark.last;
            bid=c.mark.bid;
            ask=c.mark.ask;
            for(var value:new BigDecimal[]{last,bid,ask}) if(value!=null)
                need(value.signum()>0 && value.remainder(terms.tick).signum()==0,"QUOTE_TICK");
            if(bid!=null && ask!=null) {
                need(ask.compareTo(bid)>=0,"CROSSED_BOOK");
                middle=bid.add(ask).divide(TWO);
            }
        }
        if(ctx.frame.venue()==Venue.NSE) for(var row:ctx.bars)
            if(row.contract().canonicalId().equals(terms.instrument) && row.frame().equals(ctx.job.policy().pricingFrame())
                    && row.end().equals(ctx.at) && row.usable()) {
                need(terms.expiry.equals(row.expiry()) && terms.version.equals(row.contract().specVersion()),
                        "HISTORICAL_TERMS_MISMATCH");
                close=row.close();
                bar=row.id();
                if(option) for(var chain:ctx.chains) if(chain.end().equals(ctx.at) && chain.expiry().equals(terms.expiry))
                    for(var leg:chain.options()) if(leg.bar().equals(bar) && leg.iv().isSuccess()) {
                        iv=leg.iv().impliedVolatility();
                        reprice=leg.inversionCheck().price();
                    }
            }
        var model=c.model;
        if(model!=null && terms.expiry.isAfter(ctx.at)) {
            ctx.clock(model.spotAt,model.spotProof,Authority.INDEX_PROVIDER);
            var s=positive(model.spot,"SPOT");
            double t=HistoryPricing.years(ctx.at,terms.expiry);
            var p=ctx.job.policy();
            DatedCarry.Resolved rates=null;
            try { rates=DatedCarry.resolve(p.rate(),p.dividend(),p.currency(),ctx.at,terms.expiry,ctx.at); }
            catch(IllegalArgumentException unavailable) { /* leave dependent diagnostics absent */ }
            if(!option && last!=null) {
                implied=new ImpliedCarryCalculator().calculate(s,last,t);
                basis=last.subtract(s).doubleValue();
            }
            if(rates!=null) {
                double r=rates.rateContinuous(),q=rates.yieldContinuous();
                forward=s.doubleValue()*Math.exp((r-q)*t);
                theory=forward-s.doubleValue();
                if(basis!=null) residual=basis-theory;
                if(!model.dividends.isEmpty()) {
                    double pv=0;
                    for(var cash:model.dividends) {
                        ctx.proof(cash.proof,Authority.INDEX_PROVIDER);
                        need(cash.at.isAfter(ctx.at) && !cash.at.isAfter(terms.expiry)
                                && !cash.proof.published().isAfter(ctx.at),"DIVIDEND_CLOCK");
                        double zero=p.rate().continuousZero(ctx.at,cash.at,ctx.at);
                        pv+=positive(cash.points,"DIVIDEND_POINTS").doubleValue()*Math.exp(-zero*HistoryPricing.years(ctx.at,cash.at));
                    }
                    need(s.doubleValue()>pv,"PREPAID_FORWARD");
                    discrete=(s.doubleValue()-pv)*Math.exp(r*t);
                }
                if(option && model.volatility!=null) {
                    ctx.proof(model.parameters,Authority.EXCHANGE);
                    need(!model.parameters.published().isAfter(ctx.at),"VOLATILITY_CLOCK");
                    bsm=price(new BlackScholesFormula.Input(BLACK_SCHOLES_MERTON,terms.call,s.doubleValue(),
                            terms.strike.doubleValue(),t,r,q),model.volatility);
                    if(model.matchingForward!=null) {
                        ctx.clock(model.forwardAt,model.forwardProof,Authority.EXCHANGE);
                        need(terms.expiry.equals(model.forwardExpiry),"FORWARD_EXPIRY");
                        black=price(new BlackScholesFormula.Input(BLACK_76,terms.call,
                                positive(model.matchingForward,"FORWARD").doubleValue(),terms.strike.doubleValue(),t,r,0),model.volatility);
                    }
                }
            }
            if(option) {
                intrinsic=Math.max(0,(terms.call?1:-1)*s.subtract(terms.strike).doubleValue());
                if(last!=null) timeValue=last.doubleValue()-intrinsic;
            }
        }
        return new Diagnostics(last,bid,ask,middle,session,close,bar,iv,reprice,bsm,black,intrinsic,timeValue,
                forward,discrete,implied,basis,theory,residual);
    }
    private static BigDecimal prescribed(Context ctx,Contract c,boolean option) {
        var p=c.model;
        need(p!=null && p.prescribedRate!=null && Double.isFinite(p.prescribedRate),"NO_PRESCRIBED_RATE");
        ctx.proof(p.parameters,c.purpose==Purpose.BASE ? Authority.EXCHANGE : Authority.CLEARING);
        need(!p.parameters.published().isAfter(ctx.at),"PARAMETER_TIME");
        double t=HistoryPricing.years(ctx.at,c.terms.expiry);
        double s=p.spot.doubleValue(),v;
        if(option) {
            need(p.volatility!=null && p.volatility>=0,"NO_PRESCRIBED_VOL");
            v=price(new BlackScholesFormula.Input(BLACK_SCHOLES_MERTON,c.terms.call,s,
                    c.terms.strike.doubleValue(),t,p.prescribedRate,0),p.volatility);
        } else v=s*Math.exp(p.prescribedRate*t);
        need(Double.isFinite(v),"THEORY_RANGE");
        return valueOf(v);
    }
    static Outcome<Result> compute(Context ctx,Contract c,Outcome<IndexReplay.Result> index) {
        boolean option=c.kind==Kind.INDEX_OPTION || c.kind==Kind.STOCK_OPTION;
        boolean stock=c.kind==Kind.STOCK_FUTURE || c.kind==Kind.STOCK_OPTION;
        boolean nse=ctx.frame.venue()==Venue.NSE;
        var t=c.terms;
        need(c.kind!=Kind.INDEX && c.kind!=Kind.VIX && c.purpose!=null && t!=null
                && !t.version.isBlank() && !t.symbol.isBlank() && t.lot>0 && t.tick.signum()>0
                && !t.instrument.equals(t.underlying) && (option ? t.call!=null && t.strike!=null && t.strike.signum()>0
                : t.call==null && t.strike==null),"DERIVATIVE_TERMS");
        need((nse && !stock ? t.underlying.equals(ctx.request.underlying())
                : ctx.job.view()==HistoryBatch.View.SYNTHETIC_REPLAY),"COMPARATIVE_ONLY");
        ctx.proof(t.proof,Authority.EXCHANGE);
        if(nse && !stock) {
            var active=ctx.job.references().entries().stream()
                    .filter(e->e.binding().canonicalId().equals(t.instrument) && !e.knownAt().isAfter(ctx.known)
                            && e.effectiveFrom().isBefore(ctx.at) && (e.effectiveTo()==null || !e.effectiveTo().isBefore(ctx.at)))
                    .toList();
            need(active.size()==1,"MISSING_OR_AMBIGUOUS_MASTER");
            var entry=active.getFirst();
            var b=entry.binding();
            need("kite".equals(b.provider()) && t.expiry.equals(entry.expiresAt()) && t.version.equals(b.specVersion())
                    && t.underlying.equals(b.underlyingId()) && Objects.equals(b.lotSize(),t.lot)
                    && b.tickSize()!=null && t.tick.compareTo(b.tickSize())==0 && t.segment.equals(b.segment())
                    && t.symbol.equals(b.symbol()) && (option ? b.product()==CanonicalObservation.Product.OPTION
                    && t.call==(b.side()==CanonicalObservation.Side.CE) && t.strike.compareTo(b.strike())==0
                    : b.product()==CanonicalObservation.Product.FUTURE),"CONTRACT_MISMATCH");
        }
        var authority=c.purpose==Purpose.BASE ? Authority.EXCHANGE : Authority.CLEARING;
        var rule=ctx.select(c.kind,t.segment,authority,c.purpose);
        need(c.purpose==Purpose.FINAL ? ctx.at.equals(t.expiry) : ctx.at.isBefore(t.expiry),"SETTLEMENT_CLOCK");
        if(c.purpose==Purpose.DAILY || c.purpose==Purpose.BASE && rule.method()==Method.OPTION_CLOSE)
            need(ctx.at.equals(ctx.frame.session().close()),"SESSION_NOT_FINAL");
        Adjustment adjustment=null;
        if(c.rebase!=null) {
            need(stock && nse,"STOCK_ACTION_SCOPE");
            var a=c.rebase;
            ctx.proof(a.directive,Authority.EXCHANGE);
            adjustment=adjust(a.action,positive(a.before,"OLD_PRICE"),positive(a.size,"OLD_LOT"),a.ratio,a.cash,a.stock);
        }
        Diagnostics d=diagnostics(ctx,c,option);
        if(c.window!=null && c.purpose!=Purpose.FINAL) {
            var terminal=window(ctx,c,!option,false,false);
            c.window.subsetOf(c.session);
            if(d.last!=null) {
                boolean traded=!c.mark.at.isBefore(c.window.start());
                // A pooled future may have activity only on another venue.
                var local=c.window.venues().stream().filter(v->v.venue().equals(ctx.frame.venue().name())).findFirst().orElseThrow();
                need(traded==(local.units()>0) && (!traded || terminal!=null),"TRADE_CONFLICT");
            }
        }
        if(d.last!=null && c.session!=null)
            need(c.session.venues().stream().anyMatch(v->v.venue().equals(ctx.frame.venue().name()) && v.units()>0),
                    "TRADE_CONFLICT");
        String convention=rule.method().name();
        BigDecimal value;
        switch(rule.method()) {
            case FUTURE_VWAP -> {
                need(!option && c.purpose==Purpose.DAILY,"DAILY_ONLY");
                value=positive(window(ctx,c,true,false,false),"ILLIQUID_DECISION_REQUIRED");
            }
            case ILLIQUID_CARRY -> {
                need(!option && c.purpose==Purpose.DAILY && c.reason!=null && !c.reason.isBlank(),"ILLIQUID_STATUS");
                ctx.proof(c.exception,Authority.CLEARING);
                value=prescribed(ctx,c,false);
            }
            case INDEX_CTS,INDEX_CLOSE -> {
                need(!stock && c.purpose==Purpose.FINAL && index!=null && index.result()!=null
                        && ctx.frame.basket().index().equals(t.underlying) && index.status().equals("SUPPLIED") && index.result().phase()==(rule.method()==Method.INDEX_CTS
                        ? IndexReplay.Phase.SETTLEMENT : IndexReplay.Phase.CLOSE),"SETTLEMENT_INDEX_REQUIRED");
                value=index.result().value();
            }
            case STOCK_CTS -> {
                need(stock && c.purpose==Purpose.FINAL,"STOCK_ONLY");
                value=positive(window(ctx,c,true,false,true),"NO_UNDERLYING_TRADES");
            }
            case OPTION_CLOSE -> {
                need(option && c.purpose==Purpose.BASE && nse,"OPTION_CLOSE_SCOPE");
                value=window(ctx,c,false,false,false);
                if(value==null) {
                    if(d.last!=null) {
                        need(c.mark.at.isBefore(c.window.start()) && d.sessionVwap!=null,"TRADE_CONFLICT");
                        value=d.last;
                        convention="SESSION_LAST";
                    } else {
                        need(c.session!=null && d.sessionVwap==null,"UNTRADED_PROOF");
                        value=prescribed(ctx,c,true);
                        convention="UNTRADED_BASE";
                    }
                }
            }
            case THEORY_BASE -> {
                need(c.purpose==Purpose.BASE && nse,"BASE_SCOPE");
                value=prescribed(ctx,c,option);
            }
            case EXCEPTION -> {
                ctx.proof(c.exception,authority);
                need(c.reason!=null && !c.reason.isBlank(),"EXCEPTION_REASON");
                value=positive(c.decision,"MISSING_DECISION");
            }
            default -> throw new Unavailable("RULE_SCOPE");
        }
        need(value.signum()>=0 && Double.isFinite(value.doubleValue()),"REFERENCE_RANGE");
        var reference=rule.round(value);
        BigDecimal payoff=null,mtm=null;
        if(c.purpose==Purpose.FINAL && option)
            payoff=(t.call ? reference.subtract(t.strike) : t.strike.subtract(reference)).max(ZERO);
        if(!option && c.purpose!=Purpose.BASE && c.priorSettlement!=null) {
            ctx.proof(c.priorProof,Authority.CLEARING);
            mtm=reference.subtract(positive(c.priorSettlement,"PRIOR_SETTLEMENT"));
        }
        String delivery=c.purpose!=Purpose.FINAL ? "REFERENCE" : stock ? "PHYSICAL_IF_ASSIGNED" : "CASH";
        return new Outcome<>(convention,rule.version(),new Result(c.id,t.version,t.expiry,rule.method(),convention,
                value,reference,payoff,payoff==null?null:payoff.multiply(valueOf(t.lot)),mtm,delivery,d,adjustment),
                ctx.compare(c.id,value,rule,t.tick,authority,rule.method()==Method.EXCEPTION ? "DIRECTIVE_ONLY" : null));
    }
}
