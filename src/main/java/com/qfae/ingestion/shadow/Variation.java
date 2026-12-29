package com.qfae.ingestion.shadow;

import java.time.Instant;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.Positioning.seconds;
import static com.qfae.pricing.blackscholes.NormalDistribution.cdf;

/** All rates are per elapsed second. No completed window is fitted using its own endpoint as a baseline. */
final class Variation {
    private Variation() {}
    enum Initial { FIRST, ZERO }
    record Rules(int window,int minimum,int burnIn,Double lambda,Double halfLifeSeconds,Initial initial,
                 boolean centered,int bandwidth,int jumpMinimum,double alpha,int family,
                 double low,double elevated,double extreme,double hysteresis,double shock,double jumpShare,
                 long seasonSeconds) {
        Rules {
            check(window>=minimum && minimum>=2 && window<=4096 && burnIn>=1 && burnIn<=window
                    && (lambda==null)!=(halfLifeSeconds==null) && initial!=null
                    && (lambda==null || lambda>0 && lambda<1)
                    && (halfLifeSeconds==null || halfLifeSeconds>0 && Double.isFinite(halfLifeSeconds))
                    && bandwidth>=1 && bandwidth<window && jumpMinimum>=3 && jumpMinimum<=window
                    && alpha>0 && alpha<1 && family>0 && low>0 && low<elevated && elevated<extreme && extreme<1
                    && hysteresis>=0 && hysteresis<Math.min(elevated-low,extreme-elevated)
                    && shock>0 && Double.isFinite(shock) && jumpShare>0 && jumpShare<=1 && seasonSeconds>0,
                    "VARIATION_POLICY");
        }
    }
    record Stats(int count,Double mean,Double sd,Double median,Double mad,Double relativeDeviation,
                 Double z,Double robustZ,Double percentile,Double rank) {}
    record Sample(Instant at,double value,double dt) {}
    record Jump(String status,double threshold,Double statistic,Double magnitude,int cluster,Double postJumpRv) {}
    record Measure(int n,double rv,double volatility,double positive,double negative,double upVol,double downVol,
                   Double upShare,Double downShare,Double asymmetry,Double bipower,Double rawDifference,
                   Double jumpVariation,Double jumpShare,List<Double> autocovariances,Double kernel,
                   Double noiseDifference,Double ewma,Double annualEwma,double effective,Double annualRv,
                   Jump jump) {}
    record Move(Instant baseline,Double change,Double relative,Double velocity,Double acceleration,Double variance,
                Double volOfVol,Stats level,Stats changes,String state,int persistence,Instant since) {}
    record State(String regime,int persistence,Instant since,boolean jumpDominated,boolean illiquid) {}

    static double median(List<Double> sorted) {
        int m=sorted.size()/2;
        return (sorted.get((sorted.size()-1)/2)+sorted.get(m))/2;
    }
    static Stats describe(double current,List<Double> history,int minimum) {
        var v=history.stream().sorted().toList();
        int n=v.size();
        if(n<minimum) return new Stats(n,null,null,null,null,null,null,null,null,null);
        double mean=v.stream().mapToDouble(x->x).average().orElseThrow();
        double sd=Math.sqrt(v.stream().mapToDouble(x->(x-mean)*(x-mean)).sum()/(n-1));
        double med=median(v),mad=median(v.stream().map(x->Math.abs(x-med)).sorted().toList());
        double p=v.stream().mapToDouble(x->current>x ? 1 : current==x ? .5 : 0).sum()/n;
        double range=v.getLast()-v.getFirst();
        return new Stats(n,mean,sd,med,mad,mean==0 ? null : (current-mean)/Math.abs(mean),
                sd==0 ? null : (current-mean)/sd,mad==0 ? null : .6744897501960817*(current-med)/mad,
                p,range==0 ? null : (current-v.getFirst())/range);
    }
    static double parzen(double x) {
        if(x<0 || x>1) throw new IllegalArgumentException("KERNEL_SUPPORT");
        return x<=.5 ? 1-6*x*x+6*x*x*x : 2*(1-x)*(1-x)*(1-x);
    }
    static Measure measure(List<Sample> values,Rules policy,Double periods,Jump prior) {
        int n=values.size();
        check(n>0 && n<=policy.window,"SAMPLE_SIZE");
        double pos=0,neg=0,bp=0,ew=0,mean=0,weights=0,sumSquares=0;
        boolean uniform=true;
        for(int i=0;i<n;i++) {
            Sample x=values.get(i);
            check(Double.isFinite(x.value) && x.dt>0 && Double.isFinite(x.dt)
                    && (i==0 || x.at.isAfter(values.get(i-1).at)),"RETURN_ORDER");
            uniform&=x.dt==values.getFirst().dt;
            double r=x.value;
            if(r>0) pos+=r*r;
            else neg+=r*r;
            if(i>0) bp+=Math.abs(r*values.get(i-1).value);
            double decay=policy.lambda!=null ? policy.lambda : Math.exp(-Math.log(2)*x.dt/policy.halfLifeSeconds);
            if(i==0 && policy.initial==Initial.FIRST) decay=0;
            double w=1-decay;
            ew=policy.centered ? decay*(ew+w*(r-mean)*(r-mean)) : decay*ew+w*r*r;
            mean+=w*(r-mean);
            weights=weights*decay+w;
            sumSquares=sumSquares*decay*decay+w*w;
        }
        double rv=pos+neg;
        check(Double.isFinite(rv+ew) && sumSquares>0,"UNSTABLE_VARIATION");
        Double bv=n>=2 && uniform ? (Math.PI/2)*bp*n/(n-1) : null;
        Double raw=bv==null ? null : rv-bv, jump=raw==null ? null : Math.max(0,raw);
        var ac=new ArrayList<Double>();
        Double kernel=null;
        if(uniform && n>policy.bandwidth && n>=policy.minimum) {
            ac.add(rv);
            double estimate=rv;
            for(int h=1;h<=policy.bandwidth;h++) {
                double gamma=0;
                for(int i=h;i<n;i++) gamma+=values.get(i).value*values.get(i-h).value;
                ac.add(gamma);
                estimate+=2*parzen((double)h/(policy.bandwidth+1))*gamma;
            }
            if(estimate>=0 && Double.isFinite(estimate)) kernel=estimate;
        }
        boolean annual=uniform && periods!=null && periods>0 && Double.isFinite(periods*(rv+ew));
        boolean ready=n>=policy.burnIn && (uniform || policy.halfLifeSeconds!=null);
        var latest=values.getLast();
        var past=values.subList(0,n-1).stream().map(Sample::value).toList();
        var stats=describe(latest.value,past,policy.jumpMinimum);
        Double z=uniform ? stats.robustZ : null;
        double threshold=policy.alpha/policy.family;
        boolean signal=z!=null && 2*cdf(-Math.abs(z))<=threshold;
        String status=z==null ? "INSUFFICIENT_OR_DEGENERATE" : !signal ? "NO_REJECTION"
                : z>0 ? "POSITIVE" : "NEGATIVE";
        Double post=null;
        if(prior!=null && prior.cluster>0) post=Math.abs(latest.value);
        var test=new Jump(status,threshold,z,signal ? latest.value-stats.median : null,
                signal ? (prior==null ? 1 : prior.cluster+1) : 0,post);
        return new Measure(n,rv,Math.sqrt(rv),pos,neg,Math.sqrt(pos),Math.sqrt(neg),rv==0 ? null : pos/rv,
                rv==0 ? null : neg/rv,rv==0 ? null : (pos-neg)/rv,bv,raw,jump,rv==0 || jump==null ? null : jump/rv,
                ac,kernel,kernel==null ? null : rv-kernel,ready ? ew : null,ready && annual ? Math.sqrt(periods*ew) : null,
                weights*weights/sumSquares,annual ? Math.sqrt(periods*rv/n) : null,test);
    }

    static Move warmup(String reason) {
        var empty=describe(0,List.of(),1);
        return new Move(null,null,null,null,null,null,null,empty,empty,reason,0,null);
    }

    static final class Tracker {
        final Rules rules;
        private final List<Sample> prior=new ArrayList<>();
        private Move last;
        Tracker(Rules rules) { this.rules=rules; }
        Move add(Instant at,double x) {
            var old=prior.isEmpty() ? null : prior.getLast();
            check(Double.isFinite(x) && (old==null || old.at.isBefore(at)),"INVALID_DYNAMICS");
            double dt=old==null ? 0 : seconds(old.at,at);
            Double diff=old==null ? null : x-old.value;
            Double velocity=old==null ? null : diff/dt;
            Double acceleration=old==null ? null : Positioning.acceleration(last.velocity,velocity,old.dt,dt);
            var deltas=new ArrayList<Double>();
            for(int i=1;i<prior.size();i++) deltas.add(prior.get(i).value-prior.get(i-1).value);
            var stats=describe(x,prior.stream().map(Sample::value).toList(),rules.minimum);
            var changes=describe(diff==null ? 0 : diff,deltas,rules.minimum);
            String state=diff==null ? "NO_BASELINE" : diff==0 ? "UNCHANGED"
                    : changes.robustZ!=null && changes.robustZ<=-rules.shock && diff<0 ? "CRUSH"
                    : changes.robustZ!=null && changes.robustZ>=rules.shock && diff>0 ? "SURGE"
                    : diff>0 ? "EXPANSION" : "CONTRACTION";
            boolean same=last!=null && last.state.equals(state);
            last=new Move(old==null ? null : old.at,diff,old==null || old.value==0 ? null : diff/Math.abs(old.value),
                    velocity,acceleration,changes.sd==null ? null : changes.sd*changes.sd,changes.sd,stats,changes,
                    state,same ? last.persistence+1 : 1,same ? last.since : at);
            prior.add(new Sample(at,x,dt));
            if(prior.size()>rules.window) prior.removeFirst();
            return last;
        }
    }

    static State regime(Instant now,Move m,Measure v,boolean illiquid,State prior,Rules r) {
        var p=m.level.percentile;
        var previous=prior==null ? "UNKNOWN" : prior.regime;
        String name=p==null ? "UNKNOWN" :
                p>=r.extreme || previous.equals("EXTREME") && p>=r.extreme-r.hysteresis ? "EXTREME" :
                p>=r.elevated || previous.equals("ELEVATED") && p>=r.elevated-r.hysteresis ? "ELEVATED" :
                p<=r.low || previous.equals("LOW") && p<=r.low+r.hysteresis ? "LOW" : "NORMAL";
        boolean same=previous.equals(name) && prior!=null;
        return new State(name,same ? prior.persistence+1 : 1,same ? prior.since : now,
                v.jumpShare!=null && v.jumpShare>=r.jumpShare,illiquid);
    }
}
