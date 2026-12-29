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
    record Interval(List<UUID> from,List<UUID> to,Instant start,Instant end,double markChange,Double shock) {}
    record Report(String unit,String stop,List<Interval> intervals,Statistics marked,Double maximumDrawdown,
                  Statistics replayedShocks,int excludedShocks) {}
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
    private static Double shock(PortfolioStudy s,Active active,Bucket a,Bucket b,double elapsed) {
        if(active.leg().future()) return active.leg().units()*b.close().subtract(a.close()).doubleValue();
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
        double x=i.underlying()*(g.underlying()/f.underlying());
        try {
            var trial=new BlackScholesFormula.Input(i.model(),i.call(),x,i.strike(),i.time()-elapsed,
                    i.rate()+(g.rate()-f.rate()),i.yield()+(g.yield()-f.yield()));
            return active.leg().units()*(BlackScholesFormula.prepare(trial).price(v)-m.mark().price());
        } catch(IllegalArgumentException | ArithmeticException e) { return null; }
    }
    static Report compute(PortfolioStudy study,List<Active> rows,Portfolio.Definition d) {
        var settings=study.job.portfolio();
        var all=new ArrayList<Interval>();
        var current=rows.stream().map(Active::bar).toList();
        String stop="LOOKBACK";
        Long seconds=null;
        if(rows.size()!=d.orders().size()) return new Report("INR","SETTLEMENT_TRANSITION",List.of(),null,null,null,0);
        outer: for(int n=0;n<settings.lookback();n++) {
            var prior=new ArrayList<Bucket>();
            BigDecimal marked=BigDecimal.ZERO;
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
                var shock=shock(study,row,a,b,HistoryPricing.years(a.end(),b.end()));
                if(shock==null) supported=false; else movement+=shock;
            }
            all.add(new Interval(prior.stream().map(Bucket::id).toList(),current.stream().map(Bucket::id).toList(),
                    prior.getFirst().end(),current.getFirst().end(),marked.doubleValue(),supported?movement:null));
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
                settings.tail()),all.isEmpty()?null:draw,statistics(shocks,settings.tail()),all.size()-shocks.length);
    }
}
