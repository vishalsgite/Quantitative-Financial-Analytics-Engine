package com.qfae.ingestion.shadow;

import java.util.*;
import java.math.*;
import static java.lang.Math.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;

/** Finite populations. No annualization or significance inference. */
final class SampleStats {
    private SampleStats() {}
    record Distribution(int count,double mean,Double weighted,Double geometricReturn,double median,double min,
                        double max,double range,double populationVariance,Double sampleVariance,Double sd,
                        double downsideDeviation,double negativeSemivariance,double upsideSemivariance,
                        double meanAbsoluteDeviation,double mad,double q25,double q75,double iqr,Double skewness,
                        Double excessKurtosis,Double z,Double robustZ,double ecdf,double lowerTail,double upperTail,
                        double historicalVar,double expectedShortfall,double entropy,double maxDrawdown) {}
    static Double div(double a,double b) { return b!=0 && Double.isFinite(a/b) ? a/b : null; }
    static double mean(double[] x) {
        double base=x[0],s=0,c=0;
        for(double v:x) {
            double d=(v-base)-c,t=s+d;
            c=(t-s)-d;
            s=t;
        }
        return base+s/x.length;
    }
    static double quantile(double[] sorted,double p) {
        double f=p*(sorted.length-1);
        int i=(int)f;
        return sorted[i]+(f-i)*(sorted[min(i+1,sorted.length-1)]-sorted[i]);
    }
    static double[] differences(double[] x) {
        var d=new double[x.length-1];
        for(int i=0;i<d.length;i++) d[i]=x[i+1]-x[i];
        return d;
    }
    static double dot(double[] a,double[] b) {
        double s=0,c=0;
        for(int i=0;i<a.length;i++) {
            double d=a[i]*b[i]-c,t=s+d;
            c=(t-s)-d;
            s=t;
        }
        return s;
    }
    static double[] centered(double[] a) {
        double[] x=a.clone();
        for(int i=0;i<x.length;i++) x[i]-=a[0];
        double center=mean(x);
        for(int i=0;i<x.length;i++) x[i]-=center;
        return x;
    }
    static double entropy(double[] amounts,double total) {
        double h=0;
        for(double n:amounts) if(n>0) h-=n/total*log(n/total);
        return h;
    }
    // Returns are natural log returns. Tail risk is loss in the same unit.
    static Distribution describe(double[] x,double[] weights,double tail) {
        check(Double.isFinite(tail),"TAIL");
        return describe(x,weights,BigDecimal.valueOf(tail));
    }
    record Loss(int rank,double historicalVar,double expectedShortfall) {}
    static void probability(BigDecimal p) {
        check(p!=null && p.scale()<=1000 && p.precision()<=1000 && p.signum()>0
                && p.compareTo(BigDecimal.valueOf(.5))<0,"TAIL");
    }
    // Ascending P&L or log returns. Only the weight of the boundary sample can be fractional.
    static Loss loss(double[] sorted,BigDecimal tail) {
        probability(tail);
        check(sorted.length>0,"EMPTY_TAIL");
        var mass=tail.multiply(BigDecimal.valueOf(sorted.length));
        int rank=mass.setScale(0,RoundingMode.CEILING).intValueExact();
        double boundary=-sorted[rank-1];
        if(rank==1) return new Loss(rank,boundary,boundary);
        var total=mass.subtract(BigDecimal.valueOf(rank-1)).multiply(BigDecimal.valueOf(boundary));
        for(int i=0;i<rank-1;i++) total=total.subtract(BigDecimal.valueOf(sorted[i]));
        return new Loss(rank,boundary,total.divide(mass,MathContext.DECIMAL128).doubleValue());
    }
    static Distribution describe(double[] x,double[] weights,BigDecimal probability) {
        probability(probability);
        double tail=probability.doubleValue();
        int n=x.length;
        check(n>0 && (weights==null || weights.length==n),"DISTRIBUTION_INPUT");
        var sorted=x.clone();
        Arrays.sort(sorted);
        double median=quantile(sorted,.5),q1=quantile(sorted,.25),q3=quantile(sorted,.75),avg=mean(x);
        double[] dev=new double[n],dx=centered(x);
        double m2=dot(dx,dx),sd=sqrt(m2/n),m3=0,m4=0,neg=0,pos=0,ad=0,w=0,wv=0;
        double wealth=0,high=0,draw=0;
        int rank=0;
        var histogram=new double[max(1,(int)ceil(sqrt(n)))];
        double min=sorted[0],max=sorted[n-1];
        for(int i=0;i<n;i++) {
            double r=x[i];
            check(Double.isFinite(r),"NONFINITE_SAMPLE");
            if(weights!=null) {
                check(weights[i]>=0 && Double.isFinite(weights[i]),"WEIGHT");
                w+=weights[i];
                wv+=weights[i]*(r-avg);
            }
            if(r<0) neg+=r*r; else pos+=r*r;
            if(r<=x[n-1]) rank++;
            ad+=abs(dx[i]);
            dev[i]=abs(r-median);
            if(sd>0) {
                double z=dx[i]/sd;
                m3+=z*z*z;
                m4+=z*z*z*z;
            }
            wealth+=r;
            high=max(high,wealth);
            draw=max(draw,-expm1(wealth-high));
            histogram[max==min?0:min(histogram.length-1,(int)((r-min)/(max-min)*histogram.length))]++;
        }
        check(Double.isFinite(m2+neg+pos+ad+wv),"DISTRIBUTION_RANGE");
        Arrays.sort(dev);
        double mad=quantile(dev,.5);
        var losses=loss(sorted,probability);
        return new Distribution(n,avg,w>0?avg+wv/w:null,Double.isFinite(expm1(avg))?expm1(avg):null,median,min,max,
                max-min,m2/n,div(m2,n-1),n>1?sqrt(m2/(n-1)):null,sqrt(neg/n),neg,pos,ad/n,mad,q1,q3,q3-q1,
                n>=3 && sd>0?m3/n:null,n>=4 && sd>0?m4/n-3:null,div(dx[n-1],sd),
                div(x[n-1]-median,1.482602218505602*mad),rank/(double)n,quantile(sorted,tail),
                quantile(sorted,1-tail),losses.historicalVar,losses.expectedShortfall,entropy(histogram,n),draw);
    }

    record Alert(String field,double value,int observations,double center,double scale,double median,double mad,
                 Double z,Double robustZ,double rank,double lowerFence,double upperFence,double ewma,
                 Double cusum,double threshold,String state,int duration) {}
    /** A fixed lookback of earlier, comparable observations excluding the evaluation itself. */
    static Alert alert(String key,double current,double[] past,double threshold,double decay,int priorDuration) {
        int n=past.length;
        double avg=mean(past),ew=past[0];
        var centered=centered(past);
        double sd=sqrt(dot(centered,centered)/(n-1));
        double up=0,down=0;
        for(double x:past) {
            ew=decay*ew+(1-decay)*x;
            if(sd>0) {
                up=max(0,up+(x-avg)/sd-.5);
                down=min(0,down+(x-avg)/sd+.5);
            }
        }
        var sorted=past.clone();
        Arrays.sort(sorted);
        double q1=quantile(sorted,.25),q3=quantile(sorted,.75),iqr=q3-q1,m=quantile(sorted,.5);
        double rank=0;
        for(int j=0;j<n;j++) {
            if(sorted[j]<=current) rank++;
            sorted[j]=abs(sorted[j]-m);
        }
        Arrays.sort(sorted);
        double mad=quantile(sorted,.5);
        Double z=div(current-avg,sd),robust=div(current-m,mad*1.482602218505602);
        Double score=robust!=null?robust:z;
        Double cusum=z==null?null:z>=0?max(0,up+z-.5):min(0,down+z+.5);
        String state=score==null?(current==m?"FLAT":"ZERO_SCALE"):abs(score)<threshold?"NORMAL":score>0?"HIGH":"LOW";
        return new Alert(key,current,n,avg,sd,m,mad,z,robust,rank/n,q1-1.5*iqr,q3+1.5*iqr,ew,cusum,
                threshold,state,state.equals("HIGH") || state.equals("LOW") ? priorDuration+1 : 0);
    }
}
