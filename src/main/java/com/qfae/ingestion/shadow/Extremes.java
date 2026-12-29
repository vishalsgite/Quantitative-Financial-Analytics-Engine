package com.qfae.ingestion.shadow;

import java.util.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static java.lang.Math.*;
import static com.qfae.pricing.blackscholes.NormalDistribution.cdf;

/** Equal-width, contiguous log increments only. Thresholds and family size are fixed before observation. */
final class Extremes {
    private Extremes() {}
    record Policy(int lookback,int minimum,int local,int family,double alpha,double threshold,double higher,
                  int clusters,int quiet,int bootstrap,long seed,double tail,double tolerance) {
        Policy {
            check(lookback>=minimum && lookback<=4096 && minimum>=16 && local>=5 && local<minimum &&
                    family>=lookback && alpha>0 && alpha<.5 && alpha/family>1e-14 && threshold>0 &&
                    higher>threshold && clusters>=8 && clusters<=lookback && quiet>=0 && quiet<lookback &&
                    bootstrap>=40 && bootstrap<=2048 && tail>0 && tail<.5 && tolerance>0 &&
                    Double.isFinite(higher+tolerance),"EXTREME_POLICY");
        }
    }
    record Tail(String status,double threshold,int exceedances,int peaks,double frequency,Double shape,Double scale,
                Double higherShape,Double leaveMaxOut,Double shapeLow,Double shapeHigh,Double quantile,Double es) {}
    record Event(int offset,double value,double standardized,boolean bounceCandidate,
                 double priorRmsT,double twoSidedP,boolean simultaneous,Boolean retained,Integer confirmationOffset) {}
    // Under independent zero-mean Gaussian increments the ratio to the PRIOR RMS is Student t(width).
    // Evaluate the two-sided tail via the cos^(width-1) integral, independently of the LM screen.
    static double student(double t,int width) {
        double theta=atan(abs(t)/sqrt(width)),s=sin(theta),c=cos(theta);
        int start=(width-1)%2;
        double sum=start==0?theta:s,total=start==0?PI/2:1;
        for(int n=start+2;n<width;n+=2) {
            sum=((n-1)*sum+s*pow(c,n-1))/n;
            total*=((double)n-1)/n;
        }
        // A roundoff-sized tail is reported at a conservative floating-point resolution.
        return max(ulp(1d)*width,(total-sum)/total);
    }
    record Sample(int n,String status,double rv,Double bipower,Double quarticity,Double ratioZ,Double p,
                  boolean reject,Double jumpProxy,double lmThreshold,List<Event> candidates,int clusters,
                  Double detectionsPerEligibleInterval,double positiveSquares,double negativeSquares,
                  double maxDrawdown,double worst,double best,Tail upside,Tail downside) {}
    // E|Z|^(4/3) = 2^(2/3) Gamma(7/6)/sqrt(pi).
    private static final double MU=0.8308609250295591;
    static Sample measure(double[] r,Policy policy) {
        int n=r.length;
        check(n>0 && n<=policy.lookback,"EXTREME_LENGTH");
        double rv=0,bv=0,tq=0,pos=0,neg=0,high=0,level=0,dd=0,local=0;
        double scale=sqrt(2*log(policy.family));
        double threshold=scale-(log(PI)+log(log(policy.family)))/(2*scale)
                -log(-log1p(-policy.alpha))/scale;
        int width=policy.local,last=-2,count=0,eligible=0;
        var events=new ArrayList<Event>();
        for(int j=0;j<n;j++) {
            double x=r[j];
            check(Double.isFinite(x),"RETURN_DOMAIN");
            level+=x; high=max(level,high); dd=max(dd,high-level);
            rv+=x*x;
            if(j>=width) {
                // The denominator never includes r[j]. Local scale includes the pi/2 correction.
                if(local>0) {
                    eligible++;
                    double z=x/sqrt(.5*PI*local/(width-1));
                    if(abs(z)>threshold) {
                        if(j!=last+1) count++;
                        last=j;
                        if(x>0) pos+=x*x; else neg+=x*x;
                        double sum=0;
                        for(int k=j-width;k<j;k++) sum+=r[k]*r[k];
                        if(sum>0) {
                            double t=x/sqrt(sum/width),p=student(t,width);
                            // Confirmation is a separate observation, and the final candidate stays censored.
                            Boolean retained=j+1==n?null:signum(x)*(x+r[j+1])>=abs(x)/2;
                            events.add(new Event(j,x,z,x*r[j-1]<0 && abs(x+r[j-1])<abs(x)/2,
                                    t,p,p<=policy.alpha/policy.family,retained,retained==null?null:j+1));
                        }
                    }
                }
                local-=abs(r[j-width]*r[j-width+1]);
                if(j%width==0 || local<0) {
                    local=0;
                    for(int i=j-width+2;i<j;i++) local+=abs(r[i]*r[i-1]);
                }
            }
            if(j>0) { double a=abs(x*r[j-1]); bv+=a; local+=a; }
            if(j>=2) tq+=pow(abs(x*r[j-1]*r[j-2]),4./3);
        }
        boolean enough=n>=policy.minimum;
        bv*=.5*PI*n/max(1,n-1);
        tq*=n*(double)n/(max(1,n-2)*MU*MU*MU);
        Double z=enough && bv>0 && rv>0?sqrt(n)*(1-bv/rv)/sqrt((PI*PI/4+PI-5)*max(1,tq/(bv*bv))):null;
        Double probability=z==null?null:cdf(-z);
        return new Sample(n,!enough?"INSUFFICIENT":z==null?"ZERO_SCALE":"ASYMPTOTIC",rv,n<2?null:bv,
                n<3?null:tq,z,probability,probability!=null && probability<=policy.alpha/policy.family,
                n<2?null:max(0,rv-bv),threshold,List.copyOf(events),count,eligible==0?null:events.size()/(double)eligible,
                pos,neg,dd,Arrays.stream(r).min().orElseThrow(),Arrays.stream(r).max().orElseThrow(),
                tail(r,1,policy),tail(r,-1,policy));
    }
    private record Pareto(double shape,double scale) {}
    // Probability weighted moments b0 and b1=E[X(1-F(X))], with the standard positive-heavy-tail sign.
    private static Pareto fit(double[] a) {
        Arrays.sort(a);
        double b=0,m=0;
        for(int i=0;i<a.length;i++) { m+=a[i]; b+=a[i]*(a.length-1-i)/(a.length-1); }
        m/=a.length; b/=a.length;
        if(m<=2*b || b<=0) return null;
        return new Pareto(2-m/(m-2*b),2*m*b/(m-2*b));
    }
    private static double[] peaks(double[] r,int direction,double u,int quiet) {
        double[] peaks=new double[r.length];
        int n=0,last=-1;
        for(int j=0;j<r.length;j++) if(direction*r[j]>u) {
            if(n==0 || j-last>quiet) n++;
            peaks[n-1]=max(peaks[n-1],direction*r[j]-u);
            last=j;
        }
        return Arrays.copyOf(peaks,n);
    }
    static Tail tail(double[] r,int sign,Policy p) {
        var a=peaks(r,sign,p.threshold,p.quiet);
        var b=peaks(r,sign,p.higher,p.quiet);
        int hits=(int)Arrays.stream(r).filter(x->x*sign>p.threshold).count();
        double freq=hits/(double)r.length;
        var fit=a.length>=p.clusters?fit(a):null;
        if(fit==null) return new Tail("INSUFFICIENT_OR_TIED",p.threshold,hits,a.length,freq,null,null,null,null,null,null,null,null);
        var higher=b.length>=p.clusters?fit(b):null;
        var without=fit(Arrays.copyOf(a,a.length-1));
        var rng=new Random(p.seed);
        double[] sample=new double[a.length],shapes=new double[p.bootstrap];
        int n=0;
        for(int i=0;i<p.bootstrap;i++) {
            for(int j=0;j<a.length;j++) sample[j]=a[rng.nextInt(a.length)];
            var res=fit(sample);
            if(res!=null) shapes[n++]=res.shape;
        }
        Arrays.sort(shapes,0,n);
        double x=fit.shape,scale=fit.scale;
        Double low=n==0?null:shapes[(int)(p.alpha/2*n)],high=n==0?null:shapes[(int)((1-p.alpha/2)*n)];
        String status="DESCRIPTIVE";
        Double quantile=null,es=null;
        if(higher==null || without==null || abs(x-higher.shape)>p.tolerance || abs(x-without.shape)>p.tolerance ||
                n<.9*p.bootstrap || high-low>2*p.tolerance || high>=1) status="UNSTABLE";
        else if(p.tail>=freq || p.tail*r.length<2 || p.quiet>0 && hits!=a.length) status="OUTSIDE_EMPIRICAL_SUPPORT";
        else {
            double a0=log(freq/p.tail);
            quantile=p.threshold+scale*(x==0?a0:expm1(x*a0)/x);
            if(x<1) es=quantile+(scale+x*(quantile-p.threshold))/(1-x);
        }
        return new Tail(status,p.threshold,hits,a.length,freq,x,scale,higher==null?null:higher.shape,
                without==null?null:without.shape,low,high,quantile,es);
    }
}
