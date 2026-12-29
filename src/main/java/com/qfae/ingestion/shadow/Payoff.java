package com.qfae.ingestion.shadow;

import java.math.*;
import java.time.Instant;
import java.util.*;
import static com.qfae.ingestion.shadow.Portfolio.*;
import static com.qfae.ingestion.shadow.PortfolioCosts.*;
import static java.math.BigDecimal.*;

/** Exact affine coefficients on the nonnegative settlement domain. Null right edge means +infinity. */
final class Payoff {
    private Payoff() {}
    record Segment(BigDecimal left,BigDecimal right,BigDecimal slope,BigDecimal intercept,
                   BigDecimal valueLeft,BigDecimal valueRight,String interior,String turnAtLeft) {
        BigDecimal at(BigDecimal x) { return intercept.add(slope.multiply(x)); }
    }
    record Zero(BigDecimal from,BigDecimal to,BigDecimal numerator,BigDecimal denominator,
                BigDecimal distance,BigDecimal fractionalDistance) {}
    record Bound(String state,BigDecimal amount) {}
    record Diagram(List<Segment> pieces,List<Zero> breakevens,Bound maximumProfit,Bound maximumLoss,
                   BigDecimal rewardToRisk) {}
    record Report(String status,BigDecimal entryCash,BigDecimal longPremiumAtRisk,Diagram terminal,
                  Diagram beforeFees,Diagram afterFees,String costs) {}
    private static final MathContext MC=MathContext.DECIMAL128;
    static Report compute(List<Leg> legs,BigDecimal spot,BigDecimal cash,Plan plan,Instant knowledge) {
        var expiry=legs.getFirst().expiry();
        boolean common=true;
        var knots=new TreeSet<BigDecimal>();
        knots.add(ZERO);
        BigDecimal entry=ZERO,risk=ZERO,fees=ZERO;
        boolean available=plan!=null,affine=true;
        for(var leg:legs) {
            if(!leg.future()) knots.add(leg.terms().strike());
            common&=expiry.equals(leg.expiry());
            entry=entry.add(leg.entryFlow());
            risk=risk.add(leg.entryFlow().negate().max(ZERO));
            if(available) {
                var fee=plan.charge(leg,Event.ENTRY,leg.entry(),leg.order().entered(),knowledge);
                available=fee!=null && plan.available(expiry,knowledge);
                if(available) fees=fees.add(fee.total());
                affine&=plan.affineSettlement(leg);
            }
        }
        if(!common) return new Report("PATH_REQUIRED",entry,risk,null,null,null,"CONDITIONAL_ONLY");
        var points=new ArrayList<>(knots);
        points.add(knots.last().add(ONE));
        var gross=new ArrayList<BigDecimal>();
        var before=new ArrayList<BigDecimal>();
        var after=new ArrayList<BigDecimal>();
        for(var x:points) {
            BigDecimal value=ZERO,cost=fees;
            for(var leg:legs) {
                value=value.add(leg.intrinsic(x).multiply(leg.q()));
                if(available && affine) cost=cost.add(plan.charge(leg,Event.SETTLE,x,expiry,knowledge).total());
            }
            gross.add(value);
            before.add(value.add(entry).add(cash));
            after.add(before.getLast().subtract(cost));
        }
        return new Report("COMMON_EXPIRY",entry,risk,solve(points,gross,spot),solve(points,before,spot),
                available && affine?solve(points,after,spot):null,!available?"COST_EVIDENCE_MISSING":
                affine?"AFFINE":"NONLINEAR_COST_SCENARIOS_ONLY");
    }
    private static Bound bound(boolean infinite,BigDecimal value) {
        return infinite?new Bound("UNBOUNDED",null):new Bound("FINITE",value.max(ZERO));
    }
    private static Diagram solve(List<BigDecimal> x,List<BigDecimal> y,BigDecimal reference) {
        var pieces=new ArrayList<Segment>();
        var roots=new ArrayList<Zero>();
        BigDecimal high=y.getFirst(),low=high;
        int last=0;
        for(int i=0;i<x.size()-1;i++) {
            var a=x.get(i);
            var v=y.get(i);
            var b=i+2==x.size()?null:x.get(i+1);
            var w=b==null?null:y.get(i+1);
            high=high.max(v); low=low.min(v);
            var slope=y.get(i+1).subtract(v).divide(x.get(i+1).subtract(a));
            var intercept=v.subtract(a.multiply(slope));
            int sign=slope.signum();
            int end=b==null?sign:w.signum();
            boolean crossing=v.signum()*end<0;
            String region=crossing?(sign>0?"LOSS_TO_PROFIT":"PROFIT_TO_LOSS"):
                    v.signum()+end>0?"PROFIT":v.signum()+end<0?"LOSS":"FLAT_ZERO";
            String turn=i==0?"BOUNDARY":last>0 && sign<=0?"MAX":last<0 && sign>=0?"MIN":
                    last==0 && sign>0?"FLAT_END_RISING":last==0 && sign<0?"FLAT_END_FALLING":null;
            pieces.add(new Segment(a,b,slope,intercept,v,w,region,turn));
            if(v.signum()==0 || crossing) {
                var prior=roots.isEmpty()?null:roots.getLast();
                boolean continuation=prior!=null && prior.to!=null && prior.to.compareTo(a)==0;
                if(sign==0) {
                    var start=continuation?roots.removeLast().from:a;
                    var nearest=b==null?start.max(reference):start.max(reference.min(b));
                    roots.add(zero(start,b,null,null,nearest,reference));
                } else if(!continuation) {
                    var point=v.signum()==0?a:intercept.negate().divide(slope,MC);
                    roots.add(zero(point,point,intercept.negate(),slope,point,reference));
                }
            }
            last=sign;
        }
        return new Diagram(List.copyOf(pieces),List.copyOf(roots),bound(last>0,high),bound(last<0,low.negate()),
                last==0 && high.signum()>0 && low.signum()<0?high.divide(low.negate(),MC):null);
    }
    private static Zero zero(BigDecimal from,BigDecimal to,BigDecimal num,BigDecimal den,BigDecimal nearest,BigDecimal spot) {
        var d=nearest.subtract(spot);
        return new Zero(from,to,num,den,d,spot.signum()>0?d.divide(spot,MC):null);
    }
}
