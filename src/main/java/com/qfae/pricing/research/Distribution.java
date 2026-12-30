package com.qfae.pricing.research;

import java.time.Instant;
import java.util.*;
import static com.qfae.pricing.blackscholes.NormalDistribution.*;
import static com.qfae.pricing.research.Models.require;
import static com.qfae.volatility.implied.SmileCalibration.*;
import static java.lang.Math.*;

/** Finite-support Q diagnostics. No replacement of the missing tails. */
public final class Distribution {
    private Distribution() {}
    public record Point(double strike,double density,double cdf,double intervalMass,
                        Double directDensity,Double directTickSensitivity,double call) {}
    public record Law(Instant expiry,String status,String directStatus,List<Point> points,
                      Double leftTail,Double rightTail,Double mass,Double firstMoment,
                      Double unresolvedFirstMoment,Double partialLogContract,Double quantile) {}
    public record Local(Instant from,Instant to,String status,double kLow,double kHigh,
                        List<Double> midpointVol,Double coarseError,Double fineError) {}
    public record Policy(int cells,int steps,double minDensityFactor,double quantile,double maxError) {
        public Policy {
            require(cells>=4 && cells<=512 && steps>=2 && steps<=512 && minDensityFactor>0 && quantile>0 &&
                    quantile<1 && maxError>0 && Double.isFinite(minDensityFactor+maxError),"LOCAL_POLICY");
        }
    }
    private static double d2(double k,double w) { return -k/sqrt(w)-.5*sqrt(w); }
    private static double normalized(double k,double w) {
        double d=d2(k,w);
        return cdf(d+sqrt(w))-exp(k)*cdf(d);
    }
    private static double cumulative(Raw r,double k) {
        double w=r.at(k),d=d2(k,w);
        return cdf(-d)+pdf(d)*r.first(k)/(2*sqrt(w));
    }
    public static double second(double x0,double x1,double x2,double a,double b,double c) {
        require(x0>0 && x0<x1 && x1<x2 && Double.isFinite(x2)
                && Double.isFinite(a) && Double.isFinite(b) && Double.isFinite(c),"STRIKE_GRID");
        return 2*((c-b)/(x2-x1)-(b-a)/(x1-x0))/(x2-x0);
    }
    private static double moment(double k,double w,double f,double cdf) {
        // Integral from K to infinity of S dQ = undiscounted call + K Q(S>K).
        return f*(normalized(k,w)+exp(k)*(1-cdf));
    }
    public static Law law(Slice s,Raw r,double tick,Policy policy) {
        String problem=gridIssue(s);
        require(problem==null,problem);
        require(policy!=null && r!=null && Double.isFinite(tick),"DENSITY_SUPPORT");
        var nodes=s.nodes();
        int n=nodes.size();
        try {
            require(n>=3 && s.forward()>0 && s.discount()>0 && tick>0 && r.admissible(),"DENSITY_SUPPORT");
            var rows=new ArrayList<Point>();
            double[] x=new double[n],y=new double[n];
            double f=s.forward(),df=s.discount(),prior=0,strip=0,prevOtm=0;
            boolean direct=true;
            for(int j=0;j<n;j++) {
                var node=nodes.get(j);
                x[j]=node.strike();
                require(node.w()>0 && abs(log(x[j]/f)-node.k())<1e-10 && (j==0 || x[j]>x[j-1]),"DENSITY_GRID");
                y[j]=df*f*normalized(node.k(),node.w());
                if(j>0) {
                    double slope=(y[j]-y[j-1])/(x[j]-x[j-1]);
                    direct&=slope>=-df && slope<=0;
                }
            }
            for(int j=0;j<n;j++) {
                double k=nodes.get(j).k(),w=r.at(k),g=r.densityFactor(k),c=cumulative(r,k);
                require(w>0 && g>0 && c>=prior && c<=1,"INVALID_DENSITY");
                double d=pdf(d2(k,w))*g/(x[j]*sqrt(w)),price=f*normalized(k,w);
                Double fd=null,noise=null;
                if(j>0 && j+1<n) {
                    fd=second(x[j-1],x[j],x[j+1],y[j-1],y[j],y[j+1])/df;
                    noise=2*tick/((x[j]-x[j-1])*(x[j+1]-x[j])*df);
                    direct&=fd>=0;
                }
                double otm=(price-max(0,f-x[j]))/(x[j]*x[j]);
                if(j>0) strip+=(x[j]-x[j-1])*(otm+prevOtm);
                prevOtm=otm;
                rows.add(new Point(x[j],d,c,j==0?0:c-prior,fd,noise,price*df));
                prior=c;
            }
            double lo=nodes.getFirst().k(),hi=nodes.getLast().k(),left=rows.getFirst().cdf;
            double first=moment(lo,r.at(lo),f,left)-moment(hi,r.at(hi),f,prior);
            require(first>=0 && first<=f && strip>=0,"MOMENT_DOMAIN");
            Double quantile=null;
            if(left<=policy.quantile && policy.quantile<=prior) {
                for(int j=0;j<60;j++) {
                    double k=(lo+hi)*.5;
                    if(cumulative(r,k)<policy.quantile) lo=k; else hi=k;
                }
                quantile=f*exp((lo+hi)*.5);
            }
            return new Law(s.expiry(),"FITTED_FINITE_SUPPORT",direct?"OBSERVED_GRID":"RAW_SHAPE_FAILURE",
                    List.copyOf(rows),left,1-prior,prior-left,first,f-first,strip,quantile);
        } catch(IllegalArgumentException e) {
            return new Law(s.expiry(),e.getMessage(),"UNAVAILABLE",List.of(),null,null,null,null,null,null,null);
        }
    }

    // Between the two fitted slices w is linear in T at fixed log-forward moneyness.
    private record Cell(double w0,double w1,double d0,double d1,double h0,double h1,double k) {
        double local(double t,double dt,double floor) {
            double w=w0+t*(w1-w0),d=d0+t*(d1-d0),h=h0+t*(h1-h0);
            double g=pow(1-k*d/(2*w),2)-.25*d*d*(1/w+.25)+.5*h;
            require(w>0 && w1>=w0 && g>floor,"CALENDAR_OR_GAMMA");
            return (w1-w0)/(dt*g);
        }
    }
    private static Cell cell(Raw a,Raw b,double k) {
        return new Cell(a.at(k),b.at(k),a.first(k),b.first(k),a.second(k),b.second(k),k);
    }
    public static Local local(Slice a,Raw u,Slice b,Raw v,Policy p) {
        String problem=gridIssue(a);
        if(problem==null) problem=gridIssue(b);
        require(problem==null,problem);
        require(p!=null && u!=null && v!=null,"LOCAL_SUPPORT");
        require(a.basis().equals(b.basis()) && b.expiry().isAfter(a.expiry()),"INCOMPATIBLE_GRID");
        double lo=max(a.nodes().getFirst().k(),b.nodes().getFirst().k());
        double hi=min(a.nodes().getLast().k(),b.nodes().getLast().k());
        try {
            double dt=b.years()-a.years();
            require(lo<hi && dt>0 && a.nodes().size()>=3 && b.nodes().size()>=3 &&
                    u.admissible() && v.admissible(),"LOCAL_SUPPORT");
            var vols=new ArrayList<Double>();
            for(int j=1;j<p.cells;j++)
                vols.add(sqrt(cell(u,v,lo+j*(hi-lo)/p.cells).local(.5,dt,p.minDensityFactor)));
            double coarse=propagate(u,v,lo,hi,dt,p.cells,p.steps,p.minDensityFactor);
            double fine=propagate(u,v,lo,hi,dt,2*p.cells,2*p.steps,p.minDensityFactor);
            boolean ok=fine<=p.maxError;
            return new Local(a.expiry(),b.expiry(),ok?"INTERIOR_ONLY":"PDE_RESIDUAL",lo,hi,
                    ok?List.copyOf(vols):List.of(),coarse,fine);
        } catch(IllegalArgumentException e) {
            return new Local(a.expiry(),b.expiry(),e.getMessage(),lo,hi,List.of(),null,null);
        }
    }
    // Forward equation for C/(D F): c_T = localVariance*(c_kk-c_k)/2.
    // Implicit Euler and tridiagonal elimination. Both edges are conditional fitted boundary values.
    private static double propagate(Raw u,Raw v,double lo,double hi,double dt,int n,int steps,double floor) {
        double dx=(hi-lo)/n;
        require(dx<2,"LOCAL_GRID");
        var cells=new Cell[n+1];
        var x=new double[n+1];
        var upper=new double[n+1];
        for(int j=0;j<=n;j++) {
            var c=cell(u,v,lo+dx*j);
            c.local(0,dt,floor);
            cells[j]=c; x[j]=normalized(c.k,c.w0);
        }
        for(int m=1;m<=steps;m++) {
            double t=m/(double)steps;
            for(int j=0;j<=n;j++) {
                var c=cells[j];
                double factor=.5*dt/steps*c.local(t,dt,floor)/(dx*dx);
                if(j==0 || j==n) x[j]=normalized(c.k,c.w0+(c.w1-c.w0)*t);
                else {
                    double lower=-factor*(1+dx/2);
                    double diag=1+2*factor-lower*upper[j-1];
                    upper[j]=-factor*(1-dx/2)/diag;
                    x[j]=(x[j]-lower*x[j-1])/diag;
                }
            }
            for(int j=n-1;j>0;j--) x[j]-=upper[j]*x[j+1];
        }
        double e=0;
        for(int j=1;j<n;j++) e=max(e,abs(x[j]-normalized(cells[j].k,cells[j].w1)));
        return e;
    }
}
