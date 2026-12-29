package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import java.math.*;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryAnalytics.Bucket;
import static com.qfae.ingestion.shadow.PortfolioScenarios.*;
import static java.lang.Math.*;

/** INR changes only. Separates the marked hypothetical position from repricing today's position. */
final class PortfolioHistory {
    record Statistics(int observations,double worst,double downsideDeviation,Double volatility,
                      SampleStats.Loss loss) {}
    record Interval(List<UUID> from,List<UUID> to,Instant start,Instant end,double markChange,Double shock,List<Shift> shifts) {}
    record Report(String unit,String stop,List<Interval> intervals,Statistics marked,Double maximumDrawdown,
                  Statistics replayedShocks,int excludedShocks,Convention convention) {}
    static Statistics statistics(double[] x,BigDecimal tail) {
        if(x.length==0) return null;
        var dx=SampleStats.centered(x);
        double downside=0;
        for(double v:x) if(v<0) downside+=v*v;
        var sorted=x.clone();
        Arrays.sort(sorted);
        return new Statistics(x.length,sorted[0],sqrt(downside/x.length),
                x.length>1?sqrt(SampleStats.dot(dx,dx)/(x.length-1)):null,SampleStats.loss(sorted,tail));
    }
    enum Convention { POINTS, RELATIVE, LOG_RETURN, SPOT_RELATIVE_FORWARD_POINTS }
    record Shift(UUID base,UUID from,UUID to,double level) {}
    // Resolve by actual economic bar, so a forward option and its future share a single shock.
    private static Shift resolve(PortfolioStudy s,Active row,Bucket a,Bucket b,Convention rule,
                                 Map<UUID,Shift> shifts) {
        boolean future=row.leg().future();
        Bucket base=future?row.bar():s.coordinate.get(row.bar().id());
        Bucket left=future?a:s.coordinate.get(a.id()), right=future?b:s.coordinate.get(b.id());
        if(base==null || left==null || right==null || !base.same(left) || !base.samePeriod(row.bar())
                || !left.samePeriod(a) || !right.samePeriod(b)
                || !AdvancedVolatility.adjacent(right,left,s.calendar)) return null;
        var existing=shifts.get(base.id());
        if(existing!=null) return existing.from.equals(left.id()) && existing.to.equals(right.id())?existing:null;
        double x=base.close().doubleValue(),y=left.close().doubleValue(),z=right.close().doubleValue();
        if(!(x>0 && y>0 && z>0)) return null;
        var actual=rule==Convention.SPOT_RELATIVE_FORWARD_POINTS?
                (base.expiry()==null?Convention.RELATIVE:Convention.POINTS):rule;
        double level=switch(actual) {
            case POINTS -> base.close().add(right.close().subtract(left.close())).doubleValue();
            case RELATIVE -> x*(z/y);
            case LOG_RETURN -> x*exp(log(z)-log(y));
            default -> throw new IllegalStateException();
        };
        if(!(level>0 && Double.isFinite(level))) return null;
        var shift=new Shift(base.id(),left.id(),right.id(),level);
        shifts.put(base.id(),shift);
        return shift;
    }
    private static Double shock(PortfolioStudy s,Active active,Bucket a,Bucket b,double elapsed,Shift shift) {
        if(shift==null) return null;
        if(active.leg().future()) return active.leg().units()*BigDecimal.valueOf(shift.level)
                .subtract(active.bar().close()).doubleValue();
        var m=active.model();
        var before=s.prices.get(a.id());
        var after=s.prices.get(b.id());
        if(m==null || before==null || after==null || !before.iv().isSuccess() || !after.iv().isSuccess()
                || m.input().time()<=elapsed) return null;
        var i=m.input();
        double v=m.volatility()+(after.iv().impliedVolatility()-before.iv().impliedVolatility());
        if(!(v>0)) return null;
        var f=before.input();
        var g=after.input();
        double x=shift.level;
        try {
            var trial=new BlackScholesFormula.Input(i.model(),i.call(),x,i.strike(),i.time()-elapsed,
                    i.rate()+(g.rate()-f.rate()),i.yield()+(g.yield()-f.yield()));
            return active.leg().units()*(BlackScholesFormula.prepare(trial).price(v)-m.mark().price());
        } catch(IllegalArgumentException | ArithmeticException e) { return null; }
    }
    static Report compute(PortfolioStudy study,List<Active> rows,Portfolio.Definition d) {
        var settings=study.job.portfolio();
        var rule=Objects.requireNonNullElse(study.job.historyShock(),Convention.SPOT_RELATIVE_FORWARD_POINTS);
        var all=new ArrayList<Interval>();
        var current=rows.stream().map(Active::bar).toList();
        String stop="LOOKBACK";
        Long seconds=null;
        if(rows.size()!=d.orders().size()) return new Report("INR","SETTLEMENT_TRANSITION",List.of(),null,null,null,0,rule);
        outer: for(int n=0;n<settings.lookback();n++) {
            var prior=new ArrayList<Bucket>();
            BigDecimal marked=BigDecimal.ZERO;
            var shifts=new TreeMap<UUID,Shift>();
            double movement=0;
            boolean supported=true;
            for(int i=0;i<rows.size();i++) {
                var row=rows.get(i);
                var b=current.get(i);
                var a=study.slots.get(b.origin().previous());
                if(!AdvancedVolatility.adjacent(b,a,study.calendar) || i>0 && !a.samePeriod(prior.getFirst())) {
                    stop="END_OF_CONTIGUOUS_EVIDENCE"; break outer;
                }
                if(a.end().isBefore(row.leg().order().entered())) { stop="BEFORE_ENTRY"; break outer; }
                long width=Duration.between(a.end(),b.end()).toSeconds();
                if(width<=0 || seconds!=null && width!=seconds ||
                        !b.frame().equals("ONE_DAY") && width!=CanonicalObservation.Candle.nominalSeconds(b.frame())) {
                    stop="HORIZON_CHANGE"; break outer;
                }
                seconds=width;
                prior.add(a);
                marked=marked.add(b.close().subtract(a.close()).multiply(row.leg().q()));
                var shock=shock(study,row,a,b,HistoryPricing.years(a.end(),b.end()),resolve(study,row,a,b,rule,shifts));
                if(shock==null) supported=false; else movement+=shock;
            }
            all.add(new Interval(prior.stream().map(Bucket::id).toList(),current.stream().map(Bucket::id).toList(),
                    prior.getFirst().end(),current.getFirst().end(),marked.doubleValue(),supported?movement:null,List.copyOf(shifts.values())));
            current=prior;
        }
        Collections.reverse(all);
        double high=0,draw=0,cumulative=0;
        for(var a:all) {
            cumulative+=a.markChange;
            high=max(high,cumulative); draw=max(draw,high-cumulative);
        }
        var shocks=all.stream().map(Interval::shock).filter(Objects::nonNull).mapToDouble(Double::doubleValue).toArray();
        return new Report("INR",stop,List.copyOf(all),statistics(all.stream().mapToDouble(Interval::markChange).toArray(),
                settings.tail()),all.isEmpty()?null:draw,statistics(shocks,settings.tail()),all.size()-shocks.length,rule);
    }
}
