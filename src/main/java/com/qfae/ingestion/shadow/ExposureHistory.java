package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.pricing.blackscholes.Sensitivities;
import com.qfae.pricing.blackscholes.Sensitivities.Risk;
import com.qfae.pricing.service.PremiumAttribution;
import com.qfae.volatility.implied.SmileCalibration.Curve;
import java.time.*;
import java.math.*;
import java.util.*;

import static com.qfae.ingestion.shadow.HistoryAnalytics.Bucket;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.CanonicalObservation.Product;
import static com.qfae.ingestion.shadow.Positioning.seconds;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;

/** An exposure universe is the complete effective roster, or a named subset fixed by the request. */
final class ExposureHistory {
    private ExposureHistory() {}
    record Request(String version,List<UUID> universe,int instruments,int expiries,int scenarios,int cuts,
                   int topK,long cadenceMs,double trigger,int bytes,GammaProfile.Grid grid,
                   List<Hedge.Assumption> assumptions,List<ChainCut.QuantityEvidence> depthUnits) {
        Request {
            universe=List.copyOf(universe);
            assumptions=List.copyOf(assumptions);
            depthUnits=List.copyOf(depthUnits);
            check(!version.isBlank() && instruments>0 && instruments<=512 && universe.size()<=instruments
                    && new HashSet<>(universe).size()==universe.size() && expiries>0 && expiries<=32
                    && cuts>0 && cuts<=512 && topK>0 && scenarios>0 && scenarios<=32
                    && cadenceMs>0 && trigger>=0 && Double.isFinite(trigger) && bytes>0 && grid!=null
                    && assumptions.size()<=scenarios && assumptions.stream().map(Hedge.Assumption::id).distinct().count()==assumptions.size()
                    && (long)cuts*instruments*scenarios*grid.evaluations()<=12_000_000,"EXPOSURE_BUDGET");
        }
    }
    record Report(String formula,String policy,String basis,List<Cut> cuts,int skipped) {}
    record Cut(Instant at,String status,int expected,Map<UUID,String> excluded,List<Row> positions,
               Map<Risk,Double> absoluteBounds,Map<Risk,Concentration> distribution,
               Migration migration,List<Hedge.Result> scenarios) {}
    record Row(UUID instrument,UUID bar,UUID context,Instant expiry,double strike,String right,String cycle,
               double distanceAtm,String moneyness,long rawOi,int lot,BigDecimal contracts,BigDecimal units,
               String proof,Sensitivities.Higher extra,Map<Risk,Double> oiTimesGreek,
               double deltaNotional,double gammaHedgeNotionalOnePct,double gammaPnlOnePct,
               PremiumAttribution.Extended attribution) {}
    record Concentration(Double centroid,Double hhi,List<Double> top,Map<Double,Double> share) {}
    record Motion(double change,double velocity,Double acceleration,Double centroidChange,Double redistribution) {}
    record Migration(String status,Instant baseline,int matched,List<UUID> entered,List<UUID> left,
                     Map<Risk,Motion> movement,Map<String,Double> gammaDrivers,
                     @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
                     Map<UUID,DatedExposure.Change> terms) {}
    record Holding(Bucket bar,Bucket context,HistoryPricing.Leg leg,double vol,ChainCut.QuantityEvidence proof,
                   double units,Map<Risk,Double> raw,Curve curve,Row row) {}
    record Frame(Instant at,Map<UUID,Holding> members,Cut result) {}

    static Report replay(HistoryBatch job,List<Bucket> bars,List<HistoryPricing.Chain> pricing,
                         AdvancedVolatility.Report advanced,MarketTape.Report tape) {
        var r=job.exposure();
        if(r==null) return null;
        var calendar=AdvancedVolatility.calendar(job);
        var byId=new HashMap<UUID,Bucket>();
        for(var b:bars) byId.put(b.id(),b);
        var grid=new TreeMap<Instant,List<HistoryPricing.Chain>>();
        for(var c:pricing) grid.computeIfAbsent(c.end(),k->new ArrayList<>()).add(c);
        var fits=new HashMap<Instant,Map<Instant,Curve>>();
        if(advanced!=null) for(var c:advanced.surfaces()) if(c.fit()!=null && c.fit().valid())
            for(var curve:c.fit().curves()) fits.computeIfAbsent(c.at(),k->new HashMap<>()).put(curve.data().expiry(),curve);
        var books=job.advanced()==null ? null : new SurfaceHistory.Index(tape,job.advanced());
        var out=new ArrayList<Cut>();
        Frame previous=null;
        int size=0;
        Instant last=null;
        double anchor=0;
        Set<UUID> requested=Set.copyOf(r.universe);
        for(var entry:grid.entrySet()) {
            var at=entry.getKey();
            var spot=byId.get(entry.getValue().getFirst().spot());
            if(last!=null && Duration.between(last,at).toMillis()<r.cadenceMs && spot!=null && spot.usable()
                    && anchor>0 && Math.abs(spot.close().doubleValue()/anchor-1)<r.trigger) continue;
            if(out.size()>=r.cuts) break;
            anchor=spot!=null && spot.usable() ? spot.close().doubleValue() : 0;
            last=at;
            var expected=new TreeMap<UUID,String>();
            for(var e:job.references().entries()) if(e.binding().product()==Product.OPTION
                    && "kite".equals(e.binding().provider()) && !e.knownAt().isAfter(job.knowledge())
                    && e.effectiveFrom().isBefore(at) && at.isBefore(e.expiresAt())
                    && (e.effectiveTo()==null || !e.effectiveTo().isBefore(at))
                    && (requested.isEmpty() || requested.contains(e.binding().canonicalId())))
                check(expected.put(e.binding().canonicalId(),"MISSING_OR_INELIGIBLE_LEG")==null,"AMBIGUOUS_UNIVERSE");
            if(!requested.isEmpty()) for(var id:requested) expected.putIfAbsent(id,"NOT_ACTIVE");
            int n=expected.size();
            check(n<=r.instruments,"INSTRUMENT_LIMIT");
            var current=new TreeMap<UUID,Holding>();
            var atm=new TreeMap<Instant,Double>();
            for(var c:entry.getValue()) for(var leg:c.options()) {
                var b=byId.get(leg.bar());
                if(!expected.containsKey(b.contract().canonicalId())) continue;
                double x=leg.input().underlying();
                atm.merge(c.expiry(),leg.input().strike(),(a,d)->Math.abs(a-x)<=Math.abs(d-x)
                        ? (Math.abs(a-x)==Math.abs(d-x) ? Math.min(a,d) : a) : d);
            }
            check(atm.size()<=r.expiries,"EXPIRY_LIMIT");
            for(var chain:entry.getValue()) for(var leg:chain.options()) {
                var b=byId.get(leg.bar());
                var binding=b.contract();
                var id=binding.canonicalId();
                if(!expected.containsKey(id) || expected.get(id).equals("NOT_ACTIVE")) continue;
                var proof=Positioning.evidence(b,job.policy().units(),job.knowledge());
                Integer lot=binding.lotSize();
                if(proof==null || b.oi()==null || lot==null || lot<=0) { expected.put(id,"QUANTITY_PROOF"); continue; }
                if(!leg.iv().isSuccess()) { expected.put(id,leg.iv().status().name()); continue; }
                double vol=leg.iv().impliedVolatility();
                var input=leg.input();
                var h=Sensitivities.higher(input,vol,leg.inversionCheck());
                if(!h.usable()) { expected.put(id,h.status()); continue; }
                var units=Positioning.scale(b.oi(),proof.verifiedMultiplier(binding));
                var raw=Sensitivities.raw(leg.inversionCheck(),h);
                var gross=Sensitivities.scaled(raw,units.doubleValue(),1,1,1,1);
                var context=byId.get(input.model()==BLACK_76 ? chain.future() : chain.spot());
                var curve=fits.getOrDefault(at,Map.of()).get(chain.expiry());
                var cfg=job.policy().positioning();
                String cycle=cfg==null ? "UNKNOWN" : cfg.cycles().getOrDefault(chain.expiry(),"UNKNOWN");
                double x=input.underlying(),k=input.strike(),offset=k-atm.get(chain.expiry());
                double g=gross.get(Risk.GAMMA)*x*x;
                var prior=previous==null ? null : previous.members.get(id);
                var attribution=prior!=null && adjacent(b,context,prior,calendar)
                        ? PremiumAttribution.extended(prior.leg.input(),prior.vol,prior.bar.close().doubleValue(),
                        input,vol,b.close().doubleValue()) : null;
                var row=new Row(id,b.id(),context.id(),b.expiry(),k,leg.side().name(),cycle,offset,
                        offset==0 ? "ATM" : (k<x)==input.call() ? "ITM" : "OTM",b.oi(),lot,
                        units.divide(BigDecimal.valueOf(lot),MathContext.DECIMAL128),units,proof.reference(),h,gross,
                        gross.get(Risk.DELTA)*x,.01*g,.00005*g,attribution);
                current.put(id,new Holding(b,context,leg,vol,proof,units.doubleValue(),raw,curve,row));
                expected.remove(id);
            }
            boolean complete=n>0 && expected.isEmpty();
            var bounds=new EnumMap<Risk,Double>(Risk.class);
            var distribution=new EnumMap<Risk,Concentration>(Risk.class);
            if(complete) for(var risk:Risk.values()) {
                double bound=current.values().stream().mapToDouble(h->Math.abs(h.row.oiTimesGreek.get(risk))).sum();
                bounds.put(risk,bound);
                if(bound>0) distribution.put(risk,concentration(current.values(),risk,bound,r.topK));
            }
            var migration=migrate(job,current,previous,at,complete,bounds,distribution,calendar);
            var scenarios=new ArrayList<Hedge.Result>();
            if(complete) for(var assumption:r.assumptions)
                scenarios.add(Hedge.run(job,assumption,current,books,previous,migration));
            var cut=new Cut(at,complete ? "QUALIFIED" : "INCOMPLETE",n,expected,current.values().stream()
                    .map(Holding::row).toList(),bounds,distribution,migration,scenarios);
            size=Math.addExact(size,HistoryWorker.bytes(cut).length);
            check(size<=r.bytes,"EXPOSURE_OUTPUT_LIMIT");
            out.add(cut);
            previous=complete ? new Frame(at,current,cut) : null;
        }
        return new Report("exposure-v1/"+Sensitivities.VERSION,CutIdentity.hash(job.policy(),r),
                job.policy().model()+"/INR/HISTORICAL_CLOSE/ACT365F/DECIMAL_IV/CONTINUOUS",out,grid.size()-out.size());
    }

    private static boolean adjacent(Bucket b,Bucket context,Holding old,Map<String,NavigableSet<Instant>> calendar) {
        return AdvancedVolatility.adjacent(b,old.bar,calendar) && AdvancedVolatility.adjacent(context,old.context,calendar);
    }
    private static Concentration concentration(Collection<Holding> members,Risk risk,double sum,int top) {
        var map=new TreeMap<Double,Double>();
        for(var h:members) map.merge(h.row.strike,Math.abs(h.row.oiTimesGreek.get(risk))/sum,Double::sum);
        var leaders=map.keySet().stream().sorted(Comparator.comparingDouble(k->-map.get(k))).limit(top).toList();
        return new Concentration(map.entrySet().stream().mapToDouble(e->e.getKey()*e.getValue()).sum(),
                map.values().stream().mapToDouble(x->x*x).sum(),leaders,map);
    }
    private static Migration migrate(HistoryBatch job,Map<UUID,Holding> current,Frame prior,Instant at,boolean complete,
                                     Map<Risk,Double> bounds,Map<Risk,Concentration> distribution,
                                     Map<String,NavigableSet<Instant>> calendar) {
        var old=prior==null ? Map.<UUID,Holding>of() : prior.members;
        var entered=current.keySet().stream().filter(x->!old.containsKey(x)).toList();
        var left=old.keySet().stream().filter(x->!current.containsKey(x)).toList();
        var motion=new EnumMap<Risk,Motion>(Risk.class);
        var drivers=new TreeMap<String,Double>();
        int count=0;
        var terms=new TreeMap<UUID,DatedExposure.Change>();
        for(var e:current.entrySet()) {
            var a=old.get(e.getKey());
            var b=e.getValue();
            if(a!=null && a.proof.equals(b.proof) && adjacent(b.bar,b.context,a,calendar)) count++;
            else if (complete && a!=null && entered.isEmpty() && left.isEmpty()) {
                var change=DatedExposure.compare(job,a,b,calendar);
                if (change!=null) terms.put(e.getKey(),change);
            }
        }
        String status=!complete ? "COVERAGE" : prior==null ? "INITIAL" : !entered.isEmpty() || !left.isEmpty()
                ? "MEMBERSHIP" : count==current.size() ? "MATCHED"
                : count+terms.size()==current.size() ? "DATED_TERMS" : "TERMS_SOURCE_OR_GAP";
        if(status.equals("MATCHED")) {
            double dt=seconds(prior.at,at);
            for(var risk:Risk.values()) {
                var a=prior.result.distribution.get(risk);
                var b=distribution.get(risk);
                var before=prior.result.migration;
                double delta=bounds.get(risk)-prior.result.absoluteBounds.get(risk);
                var previous=before.movement.get(risk);
                Double acc=previous==null ? null : Positioning.acceleration(previous.velocity,delta/dt,
                        seconds(before.baseline,prior.at),dt);
                Double shift=null;
                if(a!=null && b!=null) shift=.5*b.share.entrySet().stream()
                        .mapToDouble(e->Math.abs(e.getValue()-a.share.get(e.getKey()))).sum();
                motion.put(risk,new Motion(delta,delta/dt,acc,a==null || b==null ? null : b.centroid-a.centroid,shift));
            }
            for(var e:current.entrySet()) explain(old.get(e.getKey()),e.getValue(),drivers);
            drivers.put("RESIDUAL",motion.get(Risk.GAMMA).change-drivers.values().stream().mapToDouble(x->x).sum());
        }
        return new Migration(status,prior==null ? null : prior.at,count,entered,left,motion,drivers,terms);
    }
    private static void explain(Holding a,Holding b,Map<String,Double> drivers) {
        Input start=a.leg.input(),end=b.leg.input();
        double last=a.row.oiTimesGreek.get(Risk.GAMMA);
        int step=0;
        for(String key:List.of("COORDINATE","IV","TIME","RATE","DIVIDEND","OI")) {
            var x=new Input(start.model(),start.call(),end.underlying(),start.strike(),step>=2 ? end.time() : start.time(),
                    step>=3 ? end.rate() : start.rate(),step>=4 ? end.yield() : start.yield());
            var value=BlackScholesFormula.prepare(x).evaluate(step>=1 ? b.vol : a.vol);
            if(value.greeks()==null || value.greeks().gamma()<Double.MIN_NORMAL) return;
            double next=value.greeks().gamma()*(step>=5 ? b.units : a.units);
            drivers.merge(key,next-last,Double::sum);
            last=next;
            step++;
        }
    }
}
