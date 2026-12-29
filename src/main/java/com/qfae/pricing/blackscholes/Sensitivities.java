package com.qfae.pricing.blackscholes;

import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Valuation;
import com.qfae.pricing.model.PricingModelType;
import java.util.*;

/** Partials at independent spot or fixed forward. Time advances towards expiry. */
public final class Sensitivities {
    private Sensitivities() {}
    public static final String VERSION="partials-v1";
    public record Higher(String status,Double speed,Double color,Double zomma,Double ultima,Double veta,
                         Double elasticity,String elasticityStatus) {
        public boolean usable() { return speed!=null; }
    }
    private static Higher empty(String reason) { return new Higher(reason,null,null,null,null,null,null,reason); }

    public static Higher higher(Input input,double sigma,Valuation value) {
        if(value.greeks()==null) return empty(value.status().name());
        var g=value.greeks();
        double x=input.underlying(), t=input.time(), w=sigma*Math.sqrt(t);
        if(g.gamma()<Double.MIN_NORMAL || g.vega()<Double.MIN_NORMAL || value.d1()==null || value.d2()==null)
            return empty("UNDERFLOW");
        double a=value.d1(), b=value.d2(), product=a*b;
        boolean fixed=input.model()==PricingModelType.BLACK_76;
        double funding=fixed ? input.rate() : input.yield();
        double dt=(fixed ? 0 : (input.rate()-input.yield())/w)-b/(2*t);
        double speed=-g.gamma()*(1+a/w)/x;
        double color=g.gamma()*(funding+a*dt+.5/t);
        double veta=g.vega()*(funding+a*dt-.5/t);
        double zomma=g.gamma()*(product-1)/sigma;
        double ultima=g.vega()/sigma/sigma*(product*(product-1)-a*a-b*b);
        if(!Double.isFinite(speed+color+veta+zomma+ultima)) return empty("NUMERICAL_RANGE");
        double elasticity=g.delta()*x/value.price();
        boolean stable=value.price()>Math.max(Double.MIN_NORMAL,64*Math.ulp(value.upperBound()))
                && Double.isFinite(elasticity);
        return new Higher("INTERIOR",speed,color,zomma,ultima,veta,stable ? elasticity : null,
                stable ? "CONDITIONED" : "PREMIUM_TOO_SMALL");
    }

    /** Powers of the independent variables. Scaling does not include Taylor factorials. */
    public enum Risk {
        DELTA(1,0,0,0), GAMMA(2,0,0,0), THETA(0,0,1,0), VEGA(0,1,0,0), RHO(0,0,0,1),
        VANNA(1,1,0,0), VOLGA(0,2,0,0), CHARM(1,0,1,0), SPEED(3,0,0,0), COLOR(2,0,1,0),
        ZOMMA(2,1,0,0), ULTIMA(0,3,0,0), VETA(0,1,1,0);
        private final int dx,dv,dt,dr;
        Risk(int x,int v,int t,int r) { dx=x;dv=v;dt=t;dr=r; }
        public double scale(double x,double vol,double years,double rate) {
            return Math.pow(x,dx)*Math.pow(vol,dv)*Math.pow(years,dt)*Math.pow(rate,dr);
        }
    }

    public static Map<Risk,Double> raw(Valuation v,Higher h) {
        if(!h.usable()) throw new IllegalArgumentException(h.status());
        var g=v.greeks();
        return Map.ofEntries(Map.entry(Risk.DELTA,g.delta()),Map.entry(Risk.GAMMA,g.gamma()),
                Map.entry(Risk.THETA,g.theta()),Map.entry(Risk.VEGA,g.vega()),Map.entry(Risk.RHO,g.rho()),
                Map.entry(Risk.VANNA,g.vanna()),Map.entry(Risk.VOLGA,g.volga()),Map.entry(Risk.CHARM,g.charm()),
                Map.entry(Risk.SPEED,h.speed()),Map.entry(Risk.COLOR,h.color()),Map.entry(Risk.ZOMMA,h.zomma()),
                Map.entry(Risk.ULTIMA,h.ultima()),Map.entry(Risk.VETA,h.veta()));
    }

    public static Map<Risk,Double> scaled(Map<Risk,Double> raw,double units,double x,double vol,double years,double rate) {
        var out=new EnumMap<Risk,Double>(Risk.class);
        raw.forEach((risk,v)->{
            double term=units*v*risk.scale(x,vol,years,rate);
            if(!Double.isFinite(term)) throw new ArithmeticException("EXPOSURE_RANGE");
            out.put(risk,term);
        });
        return Collections.unmodifiableMap(out);
    }
}
