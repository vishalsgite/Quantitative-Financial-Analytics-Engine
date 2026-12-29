package com.qfae.ingestion.shadow;

import java.util.*;
import static java.lang.Math.*;
import static com.qfae.ingestion.shadow.SampleStats.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;

/** Bivariate diagnostic with a constant. Window is closed and fixed before estimation. */
final class Econometrics {
    private Econometrics() {}
    record Policy(int minimum,int lags,int bandwidth,int alphaPercent,int varianceHorizon,double tolerance,
                  double breakThreshold) {
        Policy {
            check(minimum>=30 && minimum<=4096 && lags>=0 && lags<=12 && minimum>3*lags+8
                    && bandwidth>=0 && bandwidth<minimum/2 && Set.of(1,5,10).contains(alphaPercent)
                    && varianceHorizon>=2 && varianceHorizon<minimum/2 && tolerance>0 && tolerance<.01
                    && breakThreshold>0 && Double.isFinite(breakThreshold),"ECONOMETRICS_POLICY");
        }
    }
    record Test(double statistic,double critical,boolean reject,int n) {}
    record Unit(Test level,Test differences,Test kpss,Test pp,Double varianceRatio,Double hurst,boolean i1Screen) {}
    record Discovery(double adjustmentX,double adjustmentY,double componentX,double componentY,
                     double informationXFirst,double informationXLast,double lowerX,double upperX,
                     double innovationCorrelation) {}
    record Study(String status,int n,Unit x,Unit y,Double hedge,Double intercept,Double spread,Test residual,
                 Double ar,Double halfLife,Double slopeBreak,Discovery discovery) {}
    private record Fit(double coefficient,double error,double sigma,double[] residuals) {}
    // MacKinnon (2010) Table 2. Intercept only, one or two variables, left tail.
    private static final double[][] CRITICAL={
        {-3.43035,-6.5393,-16.786,-79.433},{-2.86154,-2.8903,-4.234,-40.040},{-2.56677,-1.5384,-2.809,0},
        {-3.89644,-10.9519,-33.527,0},{-3.33613,-6.1101,-6.823,0},{-3.04445,-4.2412,-2.720,0}
    };
    private static int index(Policy p) { return p.alphaPercent==1?0:p.alphaPercent==5?1:2; }
    private static Test test(double stat,int n,boolean eg,Policy p) {
        var c=CRITICAL[index(p)+(eg?3:0)];
        double critical=c[0]+(c[1]+(c[2]+c[3]/n)/n)/n;
        return new Test(stat,critical,stat<critical,n);
    }
    // Frisch-Waugh-Lovell. Orthogonalize nuisance columns twice before testing lagged levels.
    private static Fit fit(double[] y,int lag,boolean constant,double tol) {
        int n=y.length-1-lag;
        double[] d=differences(y);
        double[] response=Arrays.copyOfRange(d,lag,d.length);
        double[] level=Arrays.copyOfRange(y,lag,y.length-1);
        if(constant) { response=centered(response); level=centered(level); }
        double length=sqrt(dot(level,level));
        var vectors=new ArrayList<double[]>();
        for(int j=1;j<=lag;j++) {
            double[] q=Arrays.copyOfRange(d,lag-j,lag-j+n);
            if(constant) q=centered(q);
            double initial=sqrt(dot(q,q));
            for(int pass=0;pass<2;pass++) for(double[] v:vectors) subtract(q,v,dot(q,v));
            double norm=sqrt(dot(q,q));
            if(!(norm>tol*initial)) return null;
            for(int i=0;i<n;i++) q[i]/=norm;
            vectors.add(q);
            subtract(level,q,dot(level,q));
            subtract(response,q,dot(response,q));
        }
        double scale=sqrt(dot(level,level));
        if(!(scale>tol*length)) return null;
        double b=dot(level,response)/(scale*scale);
        double base=dot(response,response);
        subtract(response,level,b);
        double ss=dot(response,response);
        if(!(ss>tol*tol*base)) return null;
        double sigma=sqrt(ss/(n-1-lag-(constant?1:0)));
        return new Fit(b,sigma/scale,sigma,response);
    }
    private static void subtract(double[] a,double[] b,double k) {
        for(int i=0;i<a.length;i++) a[i]-=b[i]*k;
    }
    private static Test adf(double[] series,Policy p,boolean eg) {
        Fit f=fit(series,p.lags,!eg,p.tolerance);
        return f==null?null:test(f.coefficient/f.error,series.length-1-(eg?0:p.lags),eg,p);
    }
    private static double longRun(double[] x,int lag) {
        double value=dot(x,x);
        for(int i=1;i<=lag;i++) {
            double cross=0;
            for(int j=i;j<x.length;j++) cross+=x[j]*x[j-i];
            value+=2*(1-i/(lag+1.))*cross;
        }
        return value/x.length;
    }
    private static Unit unit(double[] y,Policy p) {
        var level=adf(y,p,false);
        var diff=adf(differences(y),p,false);
        var residuals=centered(y);
        int n=y.length;
        double longVar=longRun(residuals,p.bandwidth);
        Test kpss=null,pp=null;
        if(longVar>0) {
            double acc=0,total=0;
            for(double v:residuals) { acc+=v; total+=acc*acc; }
            double s=total/n/n/longVar;
            double cv=new double[]{.739,.463,.347}[index(p)];
            kpss=new Test(s,cv,s>cv,n);
        }
        var f=fit(y,0,true,p.tolerance);
        if(f!=null) {
            double q=longRun(f.residuals,p.bandwidth);
            double g=dot(f.residuals,f.residuals)/(n-1);
            if(q>0) pp=test(sqrt(g/q)*f.coefficient/f.error-.5*(q-g)/sqrt(q)*(n-1)*f.error/f.sigma,n-1,false,p);
        }
        double one=variation(y,1);
        Double vr=div(variation(y,p.varianceHorizon),p.varianceHorizon*one);
        var scales=new ArrayList<Double>();
        var vars=new ArrayList<Double>();
        for(int k=1;k<=n/4;k*=2) {
            double v=variation(y,k);
            if(v>0) {scales.add(log(k)); vars.add(log(v));}
        }
        var slope=scales.size()<3?null:Relationships.line(scales.stream().mapToDouble(x->x).toArray(),
                vars.stream().mapToDouble(x->x).toArray());
        return new Unit(level,diff,kpss,pp,vr,slope==null?null:slope.beta()/2,
                level!=null && !level.reject && diff!=null && diff.reject && kpss!=null && kpss.reject
                        && pp!=null && !pp.reject);
    }
    private static double variation(double[] y,int lag) {
        var d=new double[y.length-lag];
        for(int i=0;i<d.length;i++) d[i]=y[i+lag]-y[i];
        double[] e=centered(d);
        return dot(e,e)/(d.length-1);
    }

    private static Discovery shares(double[] x,double[] y,Policy p) {
        int n=x.length;
        double[] s=new double[n];
        for(int i=0;i<n;i++) s[i]=x[i]-y[i];
        var test=adf(s,p,false);
        if(test==null || !test.reject) return null;
        var z=Arrays.copyOf(s,n-1);
        var a=Relationships.line(z,differences(x));
        var b=Relationships.line(z,differences(y));
        if(a==null||b==null) return null;
        double speed=b.beta()-a.beta();
        if(speed<=p.tolerance || speed>=2-p.tolerance) return null;
        double wx=b.beta()/speed,wy=-a.beta()/speed;
        double xx=dot(a.errors(),a.errors()),yy=dot(b.errors(),b.errors()),xy=dot(a.errors(),b.errors());
        double det=xx*yy-xy*xy;
        double total=wx*wx*xx+wy*wy*yy+2*wx*wy*xy;
        if(!(det>p.tolerance*xx*yy && total>p.tolerance*max(xx,yy))) return null;
        double first=pow(wx*xx+wy*xy,2)/(xx*total),last=wx*wx*det/(yy*total);
        return new Discovery(a.beta(),b.beta(),wx,wy,first,last,min(first,last),max(first,last),xy/sqrt(xx*yy));
    }
    static Study compute(double[] x,double[] y,Policy p,boolean commonPrice) {
        int n=x.length;
        if(n<p.minimum) return new Study("INSUFFICIENT",n,null,null,null,null,null,null,null,null,null,null);
        var a=unit(x,p);
        var b=unit(y,p);
        var line=Relationships.line(x,y);
        if(line==null || 1-line.rSquared()<=p.tolerance*p.tolerance)
            return new Study("SINGULAR",n,a,b,null,null,null,null,null,null,null,null);
        double[] res=line.errors();
        var eg=adf(res,p,true);
        var ar=Relationships.line(Arrays.copyOf(res,n-1),Arrays.copyOfRange(res,1,n));
        var left=Relationships.line(Arrays.copyOf(x,n/2),Arrays.copyOf(y,n/2));
        var right=Relationships.line(Arrays.copyOfRange(x,n/2,n),Arrays.copyOfRange(y,n/2,n));
        Double change=left==null||right==null?null:abs(left.beta()-right.beta())/max(p.tolerance,abs(line.beta()));
        String status=eg==null || change==null?"UNIDENTIFIED":change>p.breakThreshold?"BREAK_SCREEN"
                :!a.i1Screen || !b.i1Screen?"INTEGRATION_UNCONFIRMED":!eg.reject?"NO_COINTEGRATION":"SUPPORTED";
        boolean valid="SUPPORTED".equals(status);
        Double halflife=valid && ar!=null && ar.beta()>0 && ar.beta()<1? -log(2)/log(ar.beta()):null;
        var discovery=valid && commonPrice ? shares(x,y,p) : null;
        return new Study(status,n,a,b,line.beta(),line.alpha(),line.lastResidual(),eg,
                ar==null?null:ar.beta(),halflife,change,discovery);
    }
}
