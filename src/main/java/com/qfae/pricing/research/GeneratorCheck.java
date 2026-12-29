package com.qfae.pricing.research;

import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import static com.qfae.pricing.research.Models.*;
import static java.lang.Math.*;

/** Finite-difference verification of the backward pricing generator at an interior point.
 * The price function supplies only values. Time here is elapsed time. */
public final class GeneratorCheck {
    private GeneratorCheck() {}
    public record Residual(double step,double delta,double gamma,double diffusion,double theta,
                           double volatilityTerms,double jumpGenerator,double residual) {}
    private record Grid(Input i,Family family,Parameters p,Budget b,double variance) {
        double at(double x,double t,double v) {
            var shifted=p;
            if(v!=variance) {
                var h=p.heston();
                shifted=new Parameters(p.sigma(),new Heston(v,h.kappa(),h.theta(),h.xi(),h.rho()),p.jump(),p.kou(),p.sabr());
            }
            return evaluate(family,new Input(i.model(),i.call(),x,i.strike(),t,i.rate(),i.yield()),shifted,b).price();
        }
    }
    public static Residual test(Input i,Family family,Parameters p,Budget b,double step,int panels) {
        boolean stochastic=family==Family.HESTON;
        require(stochastic || family==Family.ANALYTIC || family==Family.MERTON,"NO_GENERATOR");
        require(i.time()>0 && step>0 && step<.1 && panels>=16 && panels<=2048 && panels%2==0,"GENERATOR_GRID");
        double x=i.underlying(),t=i.time(),v=stochastic?p.heston().v0():p.sigma()*p.sigma();
        require(v>0,"INTERIOR_VARIANCE");
        double dx=step*x,dt=step*t,dv=step*v;
        var g=new Grid(i,family,p,b,v);
        double center=g.at(x,t,v),up=g.at(x+dx,t,v),down=g.at(x-dx,t,v);
        double theta=(g.at(x,t-dt,v)-g.at(x,t+dt,v))/(2*dt);
        double delta=(up-down)/(2*dx),gamma=(up-2*center+down)/(dx*dx);
        double varianceTerms=0,jumps=0;
        if(stochastic) {
            var h=p.heston();
            double high=g.at(x,t,v+dv),low=g.at(x,t,v-dv);
            double mixed=(g.at(x+dx,t,v+dv)-g.at(x+dx,t,v-dv)
                    -g.at(x-dx,t,v+dv)+g.at(x-dx,t,v-dv))/(4*dx*dv);
            varianceTerms=h.kappa()*(h.theta()-v)*(high-low)/(2*dv)
                    +.5*h.xi()*h.xi()*v*(high-2*center+low)/(dv*dv)+h.rho()*h.xi()*x*v*mixed;
        }
        if(family==Family.MERTON) {
            var jump=p.jump();
            require(jump.sd()<=1,"PIDE_SEVERITY_SUPPORT");
            double integral=0;
            for(int n=0;n<=panels;n++) {
                double z=-10+20.*n/panels,move=expm1(jump.mean()+jump.sd()*z);
                double value=g.at(x*(1+move),t,v)-center-move*x*delta;
                integral+=(n==0 || n==panels?1:n%2==0?2:4)*exp(-z*z/2)*value;
            }
            jumps=jump.intensity()*integral*(20./panels)/(3*sqrt(2*PI));
        }
        double residual=theta+carry(i)*x*delta+.5*v*x*x*gamma-i.rate()*center+varianceTerms+jumps;
        require(Double.isFinite(residual),"GENERATOR_DOMAIN");
        return new Residual(step,delta,gamma,x*sqrt(v)*delta,theta,varianceTerms,jumps,residual);
    }
}
