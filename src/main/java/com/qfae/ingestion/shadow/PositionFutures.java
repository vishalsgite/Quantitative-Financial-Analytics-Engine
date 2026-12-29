package com.qfae.ingestion.shadow;

import com.qfae.futures.basis.ImpliedCarryCalculator;
import com.qfae.pricing.service.DatedCarry;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;

import static com.qfae.ingestion.shadow.CanonicalObservation.Product.FUTURE;
import static com.qfae.ingestion.shadow.Positioning.*;

/** Absolute and ACT/365F basis. Adjacent and all-deferred maturity denominators are deliberately distinct. */
final class PositionFutures {
    record Basis(UUID bar,Instant maturity,BigDecimal price,BigDecimal units,BigDecimal volume,BigDecimal basis,
                 Double percent,Double simpleAnnualizedPercent,Double continuousCarry,Double theoreticalForward,
                 Double theoreticalBasis,Double residual,Double velocity,Double acceleration,BigDecimal convergence,
                 String state,UUID baseline,Double elapsed) {}
    record Spread(Instant from,Instant to,BigDecimal difference,BigDecimal change,Double velocity,String shape) {}
    record Share(BigDecimal denominator,Double deferredFraction,Double change,Double velocity,Stats priorComparison) {}
    record Strip(String status,List<Instant> expected,List<Basis> maturities,List<Spread> spreads,
                 Share nextOfNearNext,Share allDeferred,Share volumeNext,Share volumeDeferred,String cohort) {}

    private static String shape(int sign) { return sign==0 ? "FLAT" : sign>0 ? "CONTANGO" : "BACKWARDATION"; }
    static Strip strip(HistoryBatch job,Instant end,HistoryAnalytics.Bucket spot,List<Instrument> positions,
                       List<ReferenceSnapshot.Entry> inventory,List<Cut> previous) {
        var cfg=job.policy().positioning();
        var expected=inventory.stream().filter(e->e.binding().product()==FUTURE).map(ReferenceSnapshot.Entry::expiresAt)
                .sorted().toList();
        var futures=positions.stream().filter(i->i.mark().contract().product()==FUTURE)
                .sorted(Comparator.comparing(i->i.mark().expiry())).toList();
        boolean complete=!expected.isEmpty() && expected.stream().distinct().count()==expected.size()
                && expected.equals(futures.stream().map(i->i.mark().expiry()).toList());
        var old=previous.isEmpty() ? null : previous.getLast();
        var results=new ArrayList<Basis>();
        var spreads=new ArrayList<Spread>();
        var keys=new ArrayList<String>();
        boolean connected=old!=null && advances(old.at(),end,cfg.rules());
        for(var i:futures) {
            var b=i.mark();
            keys.add(CutIdentity.hash(b.contract(),b.expiry(),b.source()));
            Basis prior=old==null ? null : old.futures().maturities().stream()
                    .filter(f->f.bar.equals(i.movement().baseline())).findFirst().orElse(null);
            if(prior==null) connected=false;
            BigDecimal s=spot==null ? null : spot.close();
            var basis=sub(b.price(),s);
            var pct=pct(basis,s);
            double t=i.years();
            Double forward=null;
            if(s!=null && t>0) {
                var policy=job.policy();
                try {
                    var terms=DatedCarry.resolve(policy.rate(),policy.dividend(),policy.currency(),end,b.expiry(),end);
                    double f=s.doubleValue()*Math.exp((terms.rateContinuous()-terms.yieldContinuous())*t);
                    if(Double.isFinite(f) && f>0) forward=f;
                } catch(IllegalArgumentException unavailable) {
                    // Observed basis remains useful if no dated curve brackets this maturity.
                }
            }
            var implied=new ImpliedCarryCalculator().calculate(s,b.price(),t);
            boolean paired=basis!=null && prior!=null && prior.basis!=null && spot.previousClose()!=null
                    && advances(old.at(),end,cfg.rules());
            Double dt=paired ? seconds(old.at(),end) : null;
            Double v=paired ? basis.subtract(prior.basis).doubleValue()/dt : null;
            var a=paired ? acceleration(prior.velocity,v,prior.elapsed,dt) : null;
            results.add(new Basis(b.id(),b.expiry(),b.price(),i.units(),b.interval(),basis,pct,
                    pct==null || t<=0 ? null : pct/t,implied,forward,forward==null ? null : forward-s.doubleValue(),
                    forward==null || b.price()==null ? null : b.price().doubleValue()-forward,v,a,
                    paired ? prior.basis.abs().subtract(basis.abs()) : null,basis==null ? "UNAVAILABLE" : shape(basis.signum()),
                    paired ? prior.bar : null,dt));
        }
        String cohort=CutIdentity.hash(keys,expected);
        var history=new ArrayList<Cut>();
        if(connected && complete) for(var c:previous.reversed()) {
            if(!cohort.equals(c.futures().cohort)) break;
            history.add(c);
        }
        if(complete) for(int j=1;j<results.size();j++) {
            var near=results.get(j-1);
            var far=results.get(j);
            var gap=sub(far.price,near.price);
            var before=history.isEmpty() ? null : old.futures().spreads.get(j-1).difference;
            var change=sub(gap,before);
            spreads.add(new Spread(near.maturity,far.maturity,gap,change,
                    change==null ? null : change.doubleValue()/seconds(old.at(),end),gap==null?"UNAVAILABLE":shape(gap.signum())));
        }
        String state=!complete ? "MISSING_OR_AMBIGUOUS" : results.size()<2 ? "SINGLE_MATURITY"
                : results.stream().anyMatch(i->i.units==null) ? "INCOMPLETE_OI" : "MATCHED";
        if(!complete || results.size()<2) return new Strip(state,expected,results,spreads,null,null,null,null,cohort);
        return new Strip(state,expected,results,spreads,share(results,aligned(futures,history,false),end,cfg,false,false),
                share(results,aligned(futures,history,false),end,cfg,false,true),
                share(results,aligned(futures,history,true),end,cfg,true,false),
                share(results,aligned(futures,history,true),end,cfg,true,true),cohort);
    }

    private static List<Cut> aligned(List<Instrument> futures,List<Cut> previous,boolean volume) {
        var keys=proofs(futures,volume);
        return previous.stream().takeWhile(c->keys.equals(proofs(c.instruments(),volume))).toList();
    }

    private static Map<UUID,String> proofs(List<Instrument> rows,boolean volume) {
        var proofs=new HashMap<UUID,String>();
        for(var row:rows) {
            var b=row.mark();
            if(b.contract().product()==FUTURE) proofs.put(b.contract().canonicalId(),
                    volume ? b.fields().volume() : b.fields().oi());
        }
        return proofs;
    }

    static Share share(List<Basis> sorted,List<Cut> previous,Instant end,Config cfg,boolean volume,boolean all) {
        var values=sorted.stream().limit(all ? sorted.size() : 2).map(b->volume ? b.volume : b.units).toList();
        if(values.size()<2 || values.contains(null)) return null;
        var sum=values.stream().reduce(BigDecimal.ZERO,BigDecimal::add);
        var current=ratio(sum.subtract(values.getFirst()),sum);
        var series=previous.stream().map(Cut::futures)
                .map(f->volume ? all ? f.volumeDeferred : f.volumeNext : all ? f.allDeferred : f.nextOfNearNext)
                .map(m->m==null ? null : m.deferredFraction).toList();
        var delta=series.isEmpty() ? null : difference(current,series.getFirst());
        return new Share(sum,current,delta,delta==null ? null : delta/seconds(previous.getFirst().at(),end),
                stats(current,series,cfg));
    }
}
