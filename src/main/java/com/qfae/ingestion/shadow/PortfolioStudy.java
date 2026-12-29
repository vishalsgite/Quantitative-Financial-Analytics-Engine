package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.*;
import com.qfae.pricing.blackscholes.Sensitivities.Risk;
import com.qfae.volatility.implied.SmileCalibration.Curve;
import java.math.*;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.Portfolio.*;
import static com.qfae.ingestion.shadow.PortfolioCosts.*;
import static com.qfae.ingestion.shadow.PortfolioScenarios.*;
import static com.qfae.ingestion.shadow.HistoryAnalytics.Bucket;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;
import static java.math.BigDecimal.*;

/** Optional trigger on completed price cuts. Caches are private to a single immutable replay. */
final class PortfolioStudy {
    record Limits(int portfolios,int legs,int expiries,int scenarios,long units,int evaluations,int bytes) {
        Limits {
            check(portfolios>=1 && portfolios<=64 && legs>=1 && legs<=128 && expiries>=1 && expiries<=32
                    && scenarios>=0 && scenarios<=512 && units>=1 && units<=1000000000
                    && evaluations>=1 && evaluations<=200000 && bytes>=1024 && bytes<=8000000,"PORTFOLIO_LIMITS");
        }
    }
    record Volatility(UUID instrument,double decimal,String reference,Instant at,Instant known) {
        Volatility {
            check(instrument!=null && label(reference) && decimal>=0 && Double.isFinite(decimal)
                    && !known.isBefore(at),"INDEPENDENT_VOLATILITY");
        }
    }
    record Request(String version,List<Instant> cuts,List<Definition> portfolios,List<Path> scenarios,
                   List<Volatility> independent,List<PortfolioBooks.Evidence> books,Plan costs,
                   Map<String,List<PortfolioRisk.Target>> hedges,int lookback,BigDecimal tail,
                   long ageMs,long skewMs,double valueFloor,Limits limits) {
        Request {
            cuts=List.copyOf(cuts); portfolios=List.copyOf(portfolios); scenarios=List.copyOf(scenarios);
            independent=List.copyOf(independent); books=List.copyOf(books);
            var targets=new TreeMap<String,List<PortfolioRisk.Target>>();
            hedges.forEach((id,h)->targets.put(id,List.copyOf(h)));
            hedges=Collections.unmodifiableMap(targets);
            SampleStats.probability(tail);
            check(label(version) && !cuts.isEmpty() && cuts.size()<=256 && !portfolios.isEmpty()
                    && portfolios.size()<=limits.portfolios && scenarios.size()<=limits.scenarios
                    && scenarios.stream().map(Path::name).distinct().count()==scenarios.size()
                    && independent.size()<=4096 && books.size()<=256
                    && lookback>=1 && lookback<=4096 && ageMs>=0 && skewMs>=0 && ageMs<=86400000
                    && skewMs<=86400000 && valueFloor>0 && Double.isFinite(valueFloor),"STRATEGY_POLICY");
            check(new ArrayList<>(new TreeSet<>(cuts)).equals(cuts),"ORDERED_CUTS_REQUIRED");
            var ids=new HashSet<String>();
            long work=0;
            for(var d:portfolios) {
                int n=d.orders().size();
                var hedging=hedges.getOrDefault(d.id(),List.of());
                check(ids.add(d.id()) && n<=limits.legs && hedging.size()<=8,"DUPLICATE_OR_LIMIT");
                for(var l:d.orders()) check(l.units()>=-limits.units && l.units()<=limits.units,"QUANTITY_LIMIT");
                work+=(long)n*(n+lookback+1+scenarios.size()+hedging.size()*8)*cuts.size();
            }
            check(ids.containsAll(hedges.keySet()) && work<=limits.evaluations,"STRATEGY_BUDGET");
        }
    }
    record Mark(Leg leg,UUID bar,String evidence,String status,BigDecimal market,BigDecimal realized,
                BigDecimal openPnl,Bill entryFees,Bill terminalFees,String volatilitySource,Double sigma,
                Double model,Double intrinsic,Double timeValue,String surface,Double lowK,Double highK,
                PortfolioRisk.Exposure greeks) {
        @com.fasterxml.jackson.annotation.JsonProperty BigDecimal pnlPerLongUnit() {
            return (realized==null?openPnl:realized).divide(leg.q());
        }
        @com.fasterxml.jackson.annotation.JsonProperty BigDecimal pnlPerSignedLot() {
            return pnlPerLongUnit().multiply(valueOf(Long.signum(leg.units())*leg.order().lot()));
        }
    }
    record Ledger(BigDecimal realized,BigDecimal unrealized,BigDecimal cash,BigDecimal financing,
                  BigDecimal beforeFees,BigDecimal incurred,BigDecimal afterIncurred,BigDecimal liquidationNet,
                  BigDecimal signedOpenPremium,BigDecimal modelMinusClose) {}
    record Cut(String strategy,Instant at,String status,UUID logical,UUID revision,List<Mark> positions,
               Ledger ledger,Payoff.Report payoff,PortfolioRisk.Summary exposure,PortfolioBooks.Exit liquidation,
               List<PortfolioRisk.Hedge> hedges,Range stress,PortfolioHistory.Report history,
               PortfolioChecks.Report diagnostics) {}
    record Report(String formula,String policy,String scope,Instant knowledge,UUID datasetRevision,
                  Request request,List<Cut> results,int sharedMarks,int repricings) {}
    record Id(UUID instrument,Instant at) {}
    record Final(BigDecimal price,String proof) {}
    private record Fit(Curve curve,String id) {}
    private final Request r;
    final HistoryBatch job;
    final Map<Id,Bucket> bars=new HashMap<>();
    final Map<UUID,Bucket> slots=new HashMap<>();
    private final Map<Instant,Map<Instant,Double>> carry=new HashMap<>();
    final Map<UUID,Bucket> coordinate=new HashMap<>();
    final Map<UUID,HistoryPricing.Leg> prices=new HashMap<>();
    private final Map<Instant,Map<Instant,Fit>> fits=new HashMap<>();
    private final Map<UUID,List<ReferenceSnapshot.Entry>> master=new HashMap<>();
    private final Map<Id,Volatility> vols=new HashMap<>();
    private final Map<UUID,Optional<Model>> models=new HashMap<>();
    private final Map<Id,Final> settlement=new HashMap<>();
    private final PortfolioBooks books;
    private final PortfolioScenarios scenarios=new PortfolioScenarios();
    final Map<String,NavigableSet<Instant>> calendar;
    private final String policy;

    private PortfolioStudy(HistoryBatch job,List<Bucket> all,List<HistoryPricing.Chain> chains,MarketTape.Report tape,
                           AdvancedVolatility.Report advanced,ExchangeStudy.Report exchange) {
        this.job=job; r=job.portfolio();
        check(!r.cuts.getLast().isAfter(job.market()),"FUTURE_VALUATION");
        policy=CutIdentity.hash("portfolio-v2",job.historyShock(),r,job.policy(),job.references().generation());
        calendar=AdvancedVolatility.calendar(job);
        for(var e:job.references().entries()) master.computeIfAbsent(e.binding().canonicalId(),k->new ArrayList<>()).add(e);
        for(var b:all) if(b.frame().equals(job.policy().pricingFrame()))
            check(slots.put(b.origin().logical(),b)==null && bars.put(new Id(b.contract().canonicalId(),b.end()),b)==null,"AMBIGUOUS_MARK");
        var indexed=new HashMap<UUID,Bucket>();
        for(var b:bars.values()) indexed.put(b.id(),b);
        for(var chain:chains) {
            var axis=indexed.get(job.policy().model()==BLACK_76?chain.future():chain.spot());
            for(var l:chain.options()) {
                prices.put(l.bar(),l);
                if(axis!=null) coordinate.put(l.bar(),axis);
            }
            if(chain.basis()!=null && chain.carryForward()!=null)
                carry.computeIfAbsent(chain.end(),k->new HashMap<>()).put(chain.expiry(),chain.carryForward());
        }
        for(var v:r.independent) check(vols.put(new Id(v.instrument,v.at),v)==null,"DUPLICATE_VOLATILITY");
        books=new PortfolioBooks(job,tape);
        if(advanced!=null && job.policy().pricingFrame().equals(advanced.frame()))
            for(var cut:advanced.surfaces()) if(cut.fit()!=null && cut.fit().valid() && r.cuts.contains(cut.at())) {
                // lineage is a compatibility key. Include the actual jointly calibrated population and output.
                var revision=CutIdentity.hash("surface-fit-v1",cut.at(),cut.lineage(),job.advanced().fit(),cut.fit());
                for(var c:cut.fit().curves()) fits.computeIfAbsent(cut.at(),k->new HashMap<>())
                        .put(c.data().expiry(),new Fit(c,revision));
            }
        if(exchange!=null) for(var cut:exchange.cuts()) if(cut.venue()==ExchangeStudy.Venue.NSE) {
            var frame=job.exchange().frames().stream().filter(f->f.id().equals(cut.id())).findFirst().orElseThrow();
            for(var contract:frame.contracts()) {
                var result=cut.contracts().get(contract.id());
                var c=result.comparison();
                if(contract.purpose()!=Settlement.Purpose.FINAL || result.result()==null || !"CASH".equals(result.result().delivery())
                        || c==null || !"COMPARED".equals(c.status()) || !cut.at().equals(contract.terms().expiry())) continue;
                var key=new Id(contract.terms().instrument(),cut.at());
                check(settlement.put(key,new Final(c.published(),c.source()+"/"+result.method()+"/"+cut.lineage()))==null,
                        "AMBIGUOUS_SETTLEMENT");
            }
        }
    }
    static Report replay(HistoryBatch job,List<Bucket> bars,List<HistoryPricing.Chain> pricing,MarketTape.Report tape,
                         AdvancedVolatility.Report advanced,ExchangeStudy.Report exchange) {
        if(job.portfolio()==null) return null;
        var engine=new PortfolioStudy(job,bars,pricing,tape,advanced,exchange);
        return engine.run();
    }
    private Report run() {
        var results=new ArrayList<Cut>();
        int size=HistoryWorker.bytes(r).length;
        var previous=new HashMap<String,Cut>();
        for(var at:r.cuts) for(var d:r.portfolios) {
            var key=CutIdentity.id("portfolio",job.series(),d.id(),at,job.policy().pricingFrame());
            Cut c;
            try { c=value(key,d,at,previous.get(d.id())); }
            catch(Unavailable e) {
                c=new Cut(d.id(),at,e.getMessage(),key,CutIdentity.id(key,policy,job.revisionId(),job.cause(),e.getMessage()),
                        List.of(),null,null,null,null,List.of(),null,null,null);
            }
            size=Math.addExact(size,HistoryWorker.bytes(c).length);
            check(size<=r.limits.bytes,"STRATEGY_OUTPUT_LIMIT");
            previous.put(d.id(),c);
            results.add(c);
        }
        var report=new Report("portfolio-v2",policy,"HYPOTHETICAL_INR/"+job.view(),job.knowledge(),job.revisionId(),
                r,List.copyOf(results),models.size(),scenarios.evaluations);
        check(HistoryWorker.bytes(report).length<=r.limits.bytes,"STRATEGY_OUTPUT_LIMIT");
        return report;
    }
    private static class Unavailable extends RuntimeException {
        Unavailable(String reason) { super(reason); }
    }
    private static void need(boolean ok,String reason) { if(!ok) throw new Unavailable(reason); }
    private List<Leg> bind(Definition d,Instant at) {
        need(!d.known().isAfter(job.knowledge()) && !d.known().isAfter(at),"POSITION_NOT_KNOWN");
        var entries=new ArrayList<Leg>();
        for(var o:d.orders()) {
            need(!o.entered().isAfter(at) && !o.known().isAfter(at) && !o.known().isAfter(job.knowledge()),"ENTRY_UNAVAILABLE/"+o.id());
            var terms=master.getOrDefault(o.instrument(),List.of()).stream().filter(e-> "kite".equals(e.binding().provider()) && "NSE".equals(e.binding().exchange())
                    && !e.knownAt().isAfter(job.knowledge()) && !e.effectiveFrom().isAfter(o.entered())
                    && e.expiresAt()!=null && (e.effectiveTo()==null ||
                    (at.isBefore(e.expiresAt())?at.isBefore(e.effectiveTo()):!e.effectiveTo().isBefore(e.expiresAt())))).toList();
            need(terms.size()==1,"MISSING_OR_REPLACED_TERMS/"+o.id());
            var ref=terms.getFirst();
            need(o.specification().equals(ref.binding().specVersion()) && Objects.equals(o.lot(),ref.binding().lotSize()),
                    "DATED_LOT_OR_TERMS_CHANGED/"+o.id());
            entries.add(new Leg(o,ref.binding(),ref.expiresAt(),o.units()));
        }
        check(entries.stream().map(Leg::expiry).distinct().count()<=r.limits.expiries,"EXPIRY_LIMIT");
        d.template().validate(entries);
        return List.copyOf(entries);
    }
    private Model model(Bucket b) {
        var price=prices.get(b.id());
        if(price==null || price.input()==null) return null;
        var input=price.input();
        var vol=vols.get(new Id(b.contract().canonicalId(),b.end()));
        var fit=fits.getOrDefault(b.end(),Map.of()).get(b.expiry());
        if(vol!=null && vol.known.isAfter(job.knowledge())) return null;
        if(vol==null && (price.iv()==null || !price.iv().isSuccess())) return null;
        double v=vol==null?price.iv().impliedVolatility():vol.decimal;
        var mark=vol==null?price.inversionCheck():BlackScholesFormula.prepare(input).evaluate(v);
        return new Model(input,v,mark,vol==null?"CALIBRATED_CLOSE":"SUPPLIED/"+vol.reference,
                fit==null?null:fit.curve,fit==null?null:fit.id);
    }
    private static PortfolioRisk.Exposure exposure(Active active) {
        var m=active.model();
        var l=active.leg();
        var axis="FORWARD/"+l.expiry();
        if(l.future()) return new PortfolioRisk.Exposure(l,axis,active.bar().close().doubleValue(),
                active.bar().close().doubleValue(),PortfolioRisk.future());
        var price=active.bar().close().doubleValue();
        if(m==null) return new PortfolioRisk.Exposure(l,"UNAVAILABLE",0,price,null);
        var h=Sensitivities.higher(m.input(),m.volatility(),m.mark());
        return new PortfolioRisk.Exposure(l,m.input().model()==BLACK_76?axis:"SPOT",m.input().underlying(),price,
                h.usable()?Sensitivities.raw(m.mark(),h):null);
    }
    private Cut value(UUID key,Definition d,Instant at,Cut previous) {
        var legs=bind(d,at);
        var positions=new ArrayList<Mark>();
        var open=new ArrayList<Active>();
        var greeks=new ArrayList<PortfolioRisk.Exposure>();
        var costs=r.costs;
        var spot=bars.get(new Id(legs.getFirst().terms().underlyingId(),at));
        boolean priced=costs!=null,modelled=true;
        BigDecimal realized=ZERO,pnl=ZERO,incurred=ZERO,premium=ZERO,residual=ZERO;
        for(var leg:legs) {
            var o=leg.order();
            Bill entry=costs==null?null:costs.charge(leg,Event.ENTRY,o.entry(),o.entered(),job.knowledge());
            if(entry==null) priced=false; else incurred=incurred.add(entry.total());
            if(!leg.expiry().isAfter(at)) {
                var f=settlement.get(new Id(o.instrument(),leg.expiry()));
                need(f!=null,"FINAL_PUBLICATION_REQUIRED/"+o.id());
                var finalFee=costs==null?null:costs.charge(leg,Event.SETTLE,f.price,leg.expiry(),job.knowledge());
                if(finalFee==null) priced=false; else incurred=incurred.add(finalFee.total());
                var cash=leg.terminal(f.price);
                realized=realized.add(cash);
                positions.add(new Mark(leg,null,f.proof,"SETTLED",f.price,cash,null,entry,finalFee,
                        null,null,null,null,null,null,null,null,null));
                continue;
            }
            var b=bars.get(new Id(o.instrument(),at));
            need(b!=null && b.samePeriod(spot) && b.contract().equals(leg.terms()) && leg.expiry().equals(b.expiry()),
                    "MISSING_OR_UNALIGNED_MARK/"+o.id());
            var m=leg.future()?null:models.computeIfAbsent(b.id(),k->Optional.ofNullable(model(b))).orElse(null);
            var row=new Active(leg,b,m,books.quote(b));
            open.add(row);
            var exp=exposure(row);
            greeks.add(exp);
            var gain=leg.pnl(b.close());
            pnl=pnl.add(gain);
            if(!leg.future()) premium=premium.add(leg.q().multiply(b.close()));
            if(m!=null) residual=residual.add(leg.q().multiply(valueOf(m.mark().price()).subtract(b.close())));
            else if(!leg.future()) modelled=false;
            var nodes=m==null || m.curve()==null?null:m.curve().data().nodes();
            Double intrinsic=leg.future()?null:leg.intrinsic(spot.close()).doubleValue();
            positions.add(new Mark(leg,b.id(),b.source(),leg.future()?"FUTURE_CLOSE":m==null?"CLOSE_ONLY":"OPTION_CLOSE",
                    b.close(),null,gain,entry,null,m==null?null:m.source(),m==null?null:m.volatility(),m==null?null:m.mark().price(),
                    intrinsic,intrinsic==null?null:b.close().doubleValue()-intrinsic,m==null?null:m.surfaceId(),
                    nodes==null?null:nodes.getFirst().k(),nodes==null?null:nodes.getLast().k(),exp));
        }
        var cash=d.cashInr().add(d.financingInr());
        var gross=realized.add(pnl).add(cash);
        var exit=PortfolioBooks.exit(open.stream().map(o->new PortfolioBooks.Demand(o.leg(),o.quote())).toList(),
                null,costs,at,job.knowledge(),r.skewMs);
        var net=priced?gross.subtract(incurred):null;
        var liquidation=open.isEmpty()?net:!priced || exit.afterFees()==null?null:
                exit.afterFees().add(realized).add(cash).subtract(incurred);
        var ledger=new Ledger(realized,pnl,d.cashInr(),d.financingInr(),gross,priced?incurred:null,net,liquidation,
                premium,modelled?residual:null);
        var factors=new TreeMap<String,Double>();
        factors.put("SPOT",1d);
        if(!open.isEmpty()) carry.getOrDefault(at,Map.of()).forEach((expiry,forward)->
                factors.put("FORWARD/"+expiry,forward/spot.close().doubleValue()));
        var risk=PortfolioRisk.aggregate(greeks,r.valueFloor,factors);
        var hedges=r.hedges.getOrDefault(d.id(),List.of()).stream().map(h->PortfolioRisk.hedge(h,greeks,risk,open,job,at)).toList();
        var paths=new ArrayList<Result>();
        if(!open.isEmpty()) for(var path:r.scenarios)
            paths.add(scenarios.run(path,at,job.knowledge(),open,realized,cash,priced?incurred:null,costs,r.skewMs));
        var payoff=open.isEmpty()?null:Payoff.compute(legs,spot.close(),cash,costs,job.knowledge());
        var history=open.isEmpty()?null:PortfolioHistory.compute(this,open,d);
        var diag=open.isEmpty()?null:PortfolioChecks.compute(d,open,spot,previous,ledger,risk);
        var rev=CutIdentity.id(key,policy,job.revisionId(),job.cause(),job.knowledge(),positions,exit,paths,history,diag);
        return new Cut(d.id(),at,open.isEmpty()?"SETTLED":!modelled?"MARK_ONLY":
                open.size()==legs.size()?"MARKED":"PARTIALLY_SETTLED",key,rev,List.copyOf(positions),ledger,payoff,risk,exit,
                hedges,range(paths,gross),history,diag);
    }
}
