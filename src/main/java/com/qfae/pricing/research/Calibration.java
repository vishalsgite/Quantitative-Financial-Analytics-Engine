package com.qfae.pricing.research;

import java.util.*;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import static com.qfae.pricing.research.Models.*;
import static java.lang.Math.*;

/** Bounded multi-start damped least squares on log-positive and Fisher coordinates.
 * Fits are diagnostics, never automatically substituted for supplied dynamics. */
public final class Calibration {
    private Calibration() {}
    public enum Weight { PRICE,TICK,VEGA,INTERVAL }
    public record Policy(int starts,int iterations,double huber,double tolerance,double minPivot,
                         Weight weight,boolean freeBeta,int minStrikes,int minTenors) {
        public Policy {
            require(starts>=2 && starts<=8 && iterations>0 && iterations<=100 && huber>0 && tolerance>0 &&
                    Double.isFinite(huber+tolerance) && minPivot>0 && minPivot<1 && weight!=null &&
                    minStrikes>=4 && minTenors>=2,"FIT_POLICY");
        }
    }
    public record Datum(Input input,double close,double tick,double vega,Double bid,Double ask) {}
    public record Fit(String status,int starts,int iterations,int training,int held,List<Double> parameters,
                      Double objective,Double rmse,Double heldRmse,Double minPivot,List<Double> localErrors,
                      Double startDispersion,Double influence) {}
    private record Attempt(double[] point,double cost,int count,boolean converged) {}
    private record System(double[][] gram,double[] rhs,double[][] jac,double[] residual) {}
    private static double logistic(double x) { return 1/(1+exp(-x)); }
    private static double transform(double rho) { return .5*log((1+rho)/(1-rho)); }
    private static double[] encode(Parameters p,boolean h,boolean beta) {
        if(h) {
            var a=p.heston();
            require(a!=null && a.v0()>0 && a.theta()>0 && a.xi()>0,"HESTON_START");
            return new double[]{log(a.v0()),log(a.kappa()),log(a.theta()),log(a.xi()),transform(a.rho())};
        }
        var a=p.sabr();
        require(a!=null && a.nu()>0 && (!beta || a.beta()>0 && a.beta()<1),"SABR_START");
        var x=new double[]{log(a.alpha()),transform(a.rho()),log(a.nu())};
        if(!beta) return x;
        return new double[]{x[0],x[1],x[2],log(a.beta()/(1-a.beta()))};
    }
    private static Parameters decode(Parameters p,boolean h,double[] x,double reference) {
        if(h) return new Parameters(p.sigma(),new Heston(exp(x[0]),exp(x[1]),exp(x[2]),exp(x[3]),tanh(x[4])),null,null,null);
        var a=p.sabr();
        double beta=x.length==4?logistic(x[3]):a.beta();
        // Fit log(alpha * F_ref^(beta-1)) so a beta step preserves the starting ATM scale.
        double alpha=exp(x[0]+(x.length==4?(1-beta)*log(reference):0));
        return new Parameters(p.sigma(),null,null,null,new Sabr(alpha,beta,
                tanh(x[1]),exp(x[2]),a.maxAbsLogK(),a.maxNuRootT()));
    }
    private static List<Double> values(Parameters p,boolean h) {
        if(h) {
            var a=p.heston(); return List.of(a.v0(),a.kappa(),a.theta(),a.xi(),a.rho());
        }
        var a=p.sabr(); return List.of(a.alpha(),a.beta(),a.rho(),a.nu());
    }
    private record Problem(boolean h,Parameters initial,Budget budget,Policy policy,List<Datum> data,double reference) {
        double[] errors(double[] point,boolean raw) {
            var p=decode(initial,h,point,reference);
            var e=new double[data.size()];
            for(int i=0;i<e.length;i++) {
                var d=data.get(i);
                double price=evaluate(h?Family.HESTON:Family.SABR,d.input,p,budget).price();
                e[i]=raw?price-d.close:switch(policy.weight) {
                    case PRICE -> price-d.close;
                    case TICK -> (price-d.close)/d.tick;
                    case VEGA -> (price-d.close)/max(d.tick,abs(d.vega));
                    case INTERVAL -> (price-max(d.bid,min(price,d.ask)))/max(d.tick,d.ask-d.bid);
                };
                require(Double.isFinite(e[i]),"FIT_RESIDUAL");
            }
            return e;
        }
        double cost(double[] x) {
            double sum=0,h=policy.huber;
            for(double r:errors(x,false)) sum+=abs(r)<=h?r*r:h*(2*abs(r)-h);
            return sum;
        }
        System system(double[] x) {
            int n=x.length;
            var residual=errors(x,false);
            double[][] jac=new double[n][data.size()],a=new double[n][n];
            double[] b=new double[n];
            for(int i=0;i<n;i++) {
                double[] xp=x.clone(); xp[i]+=1e-5;
                double[] plus=errors(xp,false);
                for(int l=0;l<residual.length;l++) {
                    double w=abs(residual[l])>policy.huber?policy.huber/abs(residual[l]):1;
                    jac[i][l]=(plus[l]-residual[l])/1e-5;
                    b[i]-=w*jac[i][l]*residual[l];
                    for(int j=0;j<=i;j++) a[i][j]+=w*jac[i][l]*jac[j][l];
                }
                for(int j=0;j<i;j++) a[j][i]=a[i][j];
            }
            return new System(a,b,jac,residual);
        }
        Attempt optimize(double[] x) {
            double lm=.001,cost=cost(x);
            for(int n=1;n<=policy.iterations;n++) {
                if(cost<=policy.tolerance*policy.tolerance) return new Attempt(x,cost,n,true);
                var s=system(x);
                var delta=solve(s.gram,s.rhs,lm,0);
                if(delta==null) break;
                var next=x.clone();
                double norm=0;
                for(int i=0;i<x.length;i++) {
                    next[i]+=copySign(min(1,abs(delta.x[i])),delta.x[i]);
                    norm=max(norm,abs(delta.x[i]));
                }
                double trial;
                try { trial=cost(next); } catch(IllegalArgumentException invalid) { trial=Double.POSITIVE_INFINITY; }
                if(trial<=cost) {
                    double gain=cost-trial;
                    x=next; cost=trial;
                    if(norm<=policy.tolerance || gain<=policy.tolerance*max(1,cost) && lm<.01)
                        return new Attempt(x,cost,n,true);
                    lm=max(1e-12,lm/3);
                } else lm*=10;
            }
            return new Attempt(x,cost,policy.iterations,false);
        }
    }
    private record Solution(double[] x,double pivot) {}
    private static Solution solve(double[][] a,double[] b,double lm,double floor) {
        int n=b.length;
        var m=new double[n][n+1];
        double pivot=1;
        for(int i=0;i<n;i++) {
            if(!(a[i][i]>0)) return null;
            for(int j=0;j<n;j++) m[i][j]=a[i][j]/sqrt(a[i][i]*a[j][j]);
            m[i][i]+=lm;
            m[i][n]=b[i]/sqrt(a[i][i]);
        }
        for(int i=0;i<n;i++) {
            // positive definite correlation matrix. A small Schur complement fails the rank test.
            double p=m[i][i];
            if(!(p>max(floor,1e-14))) return null;
            pivot=min(pivot,p);
            for(int j=i;j<=n;j++) m[i][j]/=p;
            for(int l=0;l<n;l++) if(i!=l) {
                double f=m[l][i];
                for(int j=i;j<=n;j++) m[l][j]-=f*m[i][j];
            }
        }
        var x=new double[n];
        for(int i=0;i<n;i++) x[i]=m[i][n]/sqrt(a[i][i]);
        return new Solution(x,pivot);
    }
    private static double rms(double[] x) { return sqrt(Arrays.stream(x).map(a->a*a).average().orElseThrow()); }
    public static Fit fit(boolean h,Parameters p,Budget budget,Policy policy,List<Datum> data,List<Datum> held) {
        try {
            if(data.stream().map(d->d.input.strike()).distinct().count()<policy.minStrikes ||
                    h && data.stream().map(d->d.input.time()).distinct().count()<policy.minTenors ||
                    policy.weight==Weight.INTERVAL && data.stream().anyMatch(d->d.bid==null || d.ask==null || d.ask<=d.bid))
                throw new IllegalArgumentException("INSUFFICIENT_SUPPORT");
            var seed=encode(p,h,policy.freeBeta);
            require(data.size()>seed.length,"FIT_DEGREES");
            double reference=forward(data.getFirst().input());
            if(!h && policy.freeBeta) seed[0]+=(p.sabr().beta()-1)*log(reference);
            var problem=new Problem(h,p,budget,policy,data,reference);
            var trials=new ArrayList<Attempt>();
            for(int s=0;s<policy.starts;s++) {
                var x=seed.clone();
                for(int j=0;j<x.length;j++) x[j]+=.45*sin(s*(j+1)*1.7);
                try { trials.add(problem.optimize(x)); } catch(IllegalArgumentException unsupported) { /* failed start */ }
            }
            require(!trials.isEmpty(),"NO_VALID_START");
            var best=trials.stream().min(Comparator.comparingDouble(Attempt::cost)).orElseThrow();
            var x=best.point;
            double dispersion=0;
            for(var other:trials) if(other.converged && other.cost<=best.cost*1.01+policy.tolerance)
                for(int i=0;i<x.length;i++) dispersion=max(dispersion,abs(x[i]-other.point[i]));
            var sys=problem.system(x);
            double pivot=1,influence=0;
            var errors=new ArrayList<Double>();
            for(int i=0;i<x.length;i++) {
                var col=new double[x.length]; col[i]=1;
                var inv=solve(sys.gram,col,0,policy.minPivot);
                if(inv==null) { pivot=0; errors.clear(); break; }
                pivot=min(pivot,inv.pivot);
                errors.add(sqrt(inv.x[i]*best.cost/(data.size()-x.length)));
                for(int k=0;k<data.size();k++) {
                    double term=0;
                    for(int j=0;j<x.length;j++) term+=inv.x[j]*sys.jac[j][k];
                    influence=max(influence,abs(term*sys.residual[k]));
                }
            }
            String status=!best.converged?"ITERATION_LIMIT":pivot==0 || dispersion>sqrt(policy.tolerance) ||
                    trials.stream().filter(Attempt::converged).count()<2?"WEAK_IDENTIFICATION":"LOCAL_FIT";
            Double out=null;
            if(!held.isEmpty()) try { out=rms(new Problem(h,p,budget,policy,held,reference).errors(x,true)); }
            catch(IllegalArgumentException e) { status="HOLDOUT_OUTSIDE_SUPPORT"; }
            return new Fit(status,trials.size(),best.count,data.size(),held.size(),values(decode(p,h,x,reference),h),
                    best.cost,rms(problem.errors(x,true)),out,pivot,List.copyOf(errors),dispersion,pivot==0?null:influence);
        } catch(IllegalArgumentException invalid) {
            return new Fit(invalid.getMessage(),0,0,data.size(),held.size(),List.of(),null,null,null,null,List.of(),null,null);
        }
    }
}
