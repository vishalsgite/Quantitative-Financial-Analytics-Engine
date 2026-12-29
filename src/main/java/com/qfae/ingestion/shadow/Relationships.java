package com.qfae.ingestion.shadow;

import java.util.*;
import static com.qfae.ingestion.shadow.SampleStats.*;
import static java.lang.Math.*;

final class Relationships {
    private Relationships() {}
    record Line(double alpha,double beta,double rSquared,double lastResidual,double[] errors) {}
    record Lag(int steps,int n,double covariance,Double correlation,Double response) {}
    record Report(int n,String status,Double covariance,Double pearson,Double spearman,Double kendall,
                  Double beta,Double alpha,Double rSquared,Double residual,Double weightedCovariance,
                  Double weightedCorrelation,Double effectiveSamples,Double partial,Double autoCovariance,
                  Double autocorrelation,Double partialAuto,List<Lag> lags,Integer peak,Double asymmetry,
                  Double stability,Double lagShift) {}
    static Line line(double[] x,double[] y) {
        var a=centered(x);
        var b=centered(y);
        double xx=dot(a,a),yy=dot(b,b),xy=dot(a,b);
        if(xx<=0 || yy<=0) return null;
        double beta=xy/xx;
        for(int i=0;i<x.length;i++) b[i]-=beta*a[i];
        return new Line(mean(y)-mean(x)*beta,beta,1-dot(b,b)/yy,b[x.length-1],b);
    }
    static Double correlation(double[] x,double[] y) {
        var a=centered(x);
        var b=centered(y);
        return div(dot(a,b),sqrt(dot(a,a))*sqrt(dot(b,b)));
    }
    private static Integer[] order(double[] x) {
        Integer[] indices=new Integer[x.length];
        for(int i=0;i<x.length;i++) indices[i]=i;
        Arrays.sort(indices,Comparator.comparingDouble(i->x[i]));
        return indices;
    }
    static double[] ranks(double[] x) {
        var idx=order(x);
        var result=new double[x.length];
        for(int i=0,j;i<x.length;i=j) {
            j=i+1;
            while(j<x.length && x[idx[j]]==x[idx[i]]) j++;
            for(int k=i;k<j;k++) result[idx[k]]=(i+j+1)*.5;
        }
        return result;
    }
    private static long prefix(int[] tree,int i) {
        long sum=0;
        while(i>0) { sum+=tree[i]; i-=i&-i; }
        return sum;
    }
    static Double kendall(double[] x,double[] rankY) {
        int n=x.length;
        var sorted=order(x);
        int[] tree=new int[2*n+1],freq=new int[2*n+1];
        long score=0,nx=(long)n*(n-1)/2,ny=nx;
        for(int i=0,j;i<n;i=j) {
            j=i+1;
            while(j<n && x[sorted[j]]==x[sorted[i]]) j++;
            nx-=(long)(j-i)*(j-i-1)/2;
            for(int k=i;k<j;k++) {
                int r=(int)(2*rankY[sorted[k]]);
                score+=prefix(tree,r-1)-(i-prefix(tree,r));
                ny-=freq[r]++;
            }
            for(int k=i;k<j;k++)
                for(int v=(int)(2*rankY[sorted[k]]);v<=2*n;v+=v&-v) tree[v]++;
        }
        return div(score,sqrt((double)nx*ny));
    }
    static Report compute(double[] x,double[] y,double[] control,int maxLag,int minimum,double decay,Report previous) {
        int n=x.length;
        var a=centered(x);
        var b=centered(y);
        var line=line(x,y);
        Double r=correlation(x,y),partial=null;
        if(control!=null && control.length==n) {
            var first=line(control,x);
            var second=line(control,y);
            if(first!=null && second!=null && first.rSquared<1-1e-12 && second.rSquared<1-1e-12)
                partial=correlation(first.errors,second.errors);
        }
        double sw=0,sq=0,mx=0,my=0,xx=0,xy=0,yy=0;
        for(int i=0;i<n;i++) {
            double dx=a[i]-mx,dy=b[i]-my;
            sw=1+decay*sw;
            sq=1+decay*decay*sq;
            mx+=dx/sw;
            my+=dy/sw;
            xx=decay*xx+dx*(a[i]-mx);
            xy=decay*xy+dx*(b[i]-my);
            yy=decay*yy+dy*(b[i]-my);
        }
        var rankY=ranks(y);
        var rows=new ArrayList<Lag>();
        Lag best=null;
        Double plus=null,minus=null;
        for(int lag=-maxLag;lag<=maxLag;lag++) {
            int count=n-abs(lag);
            if(count<minimum) continue;
            double[] u=centered(Arrays.copyOfRange(x,max(0,-lag),max(0,-lag)+count));
            double[] v=centered(Arrays.copyOfRange(y,max(0,lag),max(0,lag)+count));
            double uv=dot(u,v),uu=dot(u,u);
            var item=new Lag(lag,count,uv/(count-1),div(uv,sqrt(uu)*sqrt(dot(v,v))),div(uv,uu));
            rows.add(item);
            if(lag==1) plus=item.correlation;
            if(lag==-1) minus=item.correlation;
            if(item.correlation!=null && (best==null || abs(item.correlation)>abs(best.correlation)
                    || abs(item.correlation)==abs(best.correlation) && abs(lag)<abs(best.steps))) best=item;
        }
        double var=dot(a,a),c1=0,c2=0;
        for(int i=1;i<n;i++) {
            c1+=a[i]*a[i-1];
            if(i>1) c2+=a[i]*a[i-2];
        }
        var rho=div(c1,var);
        return new Report(n,r==null?"ZERO_VARIANCE":"MEASURED",dot(a,b)/(n-1),r,
                correlation(ranks(x),rankY),kendall(x,rankY),
                line==null?null:line.beta,line==null?null:line.alpha,line==null?null:line.rSquared,
                line==null?null:line.lastResidual,xy/sw,div(xy,sqrt(xx)*sqrt(yy)),sw*sw/sq,partial,
                c1/n,rho,n<4||rho==null?null:div(c2/var-rho*rho,1-rho*rho),List.copyOf(rows),
                best==null?null:best.steps,plus==null||minus==null?null:plus-minus,
                previous==null||previous.pearson==null||r==null?null:r-previous.pearson,
                previous==null||previous.peak==null||best==null?null:(double)best.steps-previous.peak);
    }
}
