package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.volatility.implied.SmileCalibration.Curve;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;

/** Parallel fractional coordinate paths, separately identified forwards for each maturity. */
final class GammaProfile {
    enum Motion { FIXED_IV, STICKY_STRIKE, SVI_LOG_MONEYNESS, SSVI_LOG_MONEYNESS, STICKY_FORWARD_DELTA }
    record Grid(double low,double high,int nodes,int iterations,double xTolerance,double residual,int evaluations) {
        Grid {
            check(low>0 && low<1 && high>1 && Double.isFinite(high) && nodes>=5 && nodes<=513
                    && iterations>=4 && iterations<=128 && evaluations>=nodes && evaluations<=8192
                    && xTolerance>0 && xTolerance<(high-low)/(nodes-1) && residual>0 && Double.isFinite(residual),
                    "PROFILE_BUDGET");
        }
    }
    record Leg(Input input,double vol,double signedUnits,Curve surface) {}
    record Shift(Input input,double volatility,BlackScholesFormula.Valuation value) {}
    record Point(double ratio,Double gammaNotional,String region) {}
    record Root(double ratio,double distance,Double distancePoints,double residual,int iterations,
                String type,Double slope) {}
    record Result(String status,Grid grid,List<Point> profile,List<Root> roots,Root nearest,
                  int evaluations,String coordinate,Root nearestCandidate,List<Root> nearZero) {
        Root confirmedFlip() { return nearest!=null && nearest.type().equals("CROSSING") ? nearest : null; }
    }
    static Shift shift(Leg leg,double ratio,Motion mode,double shock,double elapsed) {
        var i=leg.input;
        double t=i.time()-elapsed,x=i.underlying()*ratio;
        if(t<=0 || x<=0 || !Double.isFinite(x)) return null;
        double v=leg.vol;
        if(mode!=Motion.FIXED_IV && mode!=Motion.STICKY_STRIKE) {
            Curve c=leg.surface;
            if(c==null) return null;
            var fit=mode==Motion.SVI_LOG_MONEYNESS ? c.svi() : c.ssvi();
            if(fit==null || !fit.valid()) return null;
            var data=c.data();
            double low=data.nodes().getFirst().k(),high=data.nodes().getLast().k();
            double carry=i.model()==PricingModelType.BLACK_76 ? 0 : i.rate()-i.yield();
            double k=Math.log(i.strike()/x)-carry*t;
            if(k<low || k>high) return null;
            var raw=fit.parameters();
            if(mode==Motion.STICKY_FORWARD_DELTA && (elapsed!=0 || shock!=0)) {
                // Match N(d1) on the original expiry slice at unchanged forward delta.
                // Only accept a single bracket in the observed, positive-density domain.
                double left=low,right=high,last=Double.NaN;
                for(int pass=0;pass<60;pass++) {
                    double z=pass==0 ? low : pass==1 ? high : (left+right)/2;
                    double width=Math.sqrt(raw.at(z));
                    double next=(width/Math.sqrt(data.years())+shock)*Math.sqrt(t);
                    if(!(next>0) || !(width>0)) return null;
                    double error=(-z/width+.5*width)-(-k/next+.5*next);
                    if(!Double.isFinite(error) || pass==0 && error<0 || pass==1 && error>0) return null;
                    if(Math.abs(error)<1e-11) { last=z; break; }
                    if(pass>1) { if(error>0) left=z; else right=z; }
                }
                if(!Double.isFinite(last)) return null;
                k=last;
            }
            v=Math.sqrt(raw.at(k)/data.years());
        }
        v+=shock;
        if(!(v>0) || !Double.isFinite(v)) return null;
        var next=new Input(i.model(),i.call(),x,i.strike(),t,i.rate(),i.yield());
        try {
            var mark=BlackScholesFormula.prepare(next).evaluate(v);
            return mark.greeks()==null || mark.greeks().gamma()<Double.MIN_NORMAL ? null : new Shift(next,v,mark);
        } catch(IllegalArgumentException | ArithmeticException e) { return null; }
    }

    private final List<Leg> legs;
    private final Motion motion;
    private final double shock,elapsed;
    private final Grid grid;
    private final Double reference;
    private final List<Root> roots=new ArrayList<>();
    private int calls;
    private boolean limited,unsupported,unresolved;
    private final boolean mixed;
    private double gross;
    private final List<Root> near=new ArrayList<>();
    GammaProfile(List<Leg> legs,Motion motion,double shock,double elapsed,Grid grid) {
        this.legs=List.copyOf(legs);
        this.motion=motion;
        this.shock=shock;
        this.elapsed=elapsed;
        this.grid=grid;
        double x=legs.getFirst().input.underlying();
        reference=legs.stream().allMatch(l->l.input.underlying()==x) ? x : null;
        mixed=legs.stream().anyMatch(l->l.signedUnits>0) && legs.stream().anyMatch(l->l.signedUnits<0);
    }
    private double evaluate(double ratio) {
        if(calls>=grid.evaluations) { limited=true; return Double.NaN; }
        calls++;
        double sum=0,correction=0;
        gross=0;
        for(var leg:legs) {
            if(leg.signedUnits==0) continue;
            var shifted=shift(leg,ratio,motion,shock,elapsed);
            if(shifted==null) { unsupported=true; return Double.NaN; }
            double x=shifted.input.underlying();
            double term=leg.signedUnits*shifted.value.greeks().gamma()*x*x*.01;
            gross+=Math.abs(term);
            if(!Double.isFinite(gross) || Math.abs(term)<Double.MIN_NORMAL) {
                unsupported=true;
                return Double.NaN;
            }
            double tmp=sum+term;
            correction+=Math.abs(sum)>=Math.abs(term) ? (sum-tmp)+term : (term-tmp)+sum;
            sum=tmp;
        }
        return sum+correction;
    }
    private double noise() { return 64*Math.ulp(gross); }
    private void add(double x,double y,int n,String type) {
        if(!Double.isFinite(y) || roots.stream().anyMatch(r->Math.abs(r.ratio-x)<=grid.xTolerance*4)) return;
        double step=Math.min(Math.min(x-grid.low,grid.high-x),Math.sqrt(Math.ulp(1d))*x);
        double slope=step>0 ? (evaluate(x+step)-evaluate(x-step))/(2*step) : Double.NaN;
        var row=new Root(x,x-1,reference==null ? null : reference*(x-1),y,n,type,
                Double.isFinite(slope) ? slope : null);
        if(type.equals("NEAR_ZERO_EXTREMUM")) near.add(row); else roots.add(row);
    }
    // Enter only with opposite signs outside the cancellation band.
    private void cross(double l,double r,double yl) {
        for(int i=1;i<=grid.iterations;i++) {
            double x=(l+r)*.5,y=evaluate(x);
            if(!Double.isFinite(y)) return;
            if(Math.abs(y)<=Math.max(grid.residual,noise()) &&
                    (y==0 || r-l<=grid.xTolerance && Math.abs(y)<=Math.max(noise(),gross*1e-7))) {
                add(x,y,i,"CROSSING");
                return;
            }
            if(Math.signum(yl)==Math.signum(y)) l=x; else r=x;
        }
        unresolved=true;
    }
    private void extremum(double l,double r,double sign) {
        double a=l,b=r;
        for(int i=1;i<=grid.iterations;i++) {
            double h=(b-a)/3;
            double y=evaluate(a+h)*sign,z=evaluate(b-h)*sign;
            if(!Double.isFinite(y) || !Double.isFinite(z)) return;
            if(y<=z) b-=h; else a+=h;
            if(b-a<=grid.xTolerance) {
                double x=(a+b)/2,f=evaluate(x);
                if(Math.abs(f)<=noise()) add(x,f,i,"TANGENCY_CANDIDATE");
                else if(f*sign<0) { cross(l,x,sign); cross(x,r,f); }
                else if(Math.abs(f)<=grid.residual) add(x,f,i,"NEAR_ZERO_EXTREMUM");
                return;
            }
        }
        unresolved=true;
    }
    Result search() {
        var points=new ArrayList<Point>();
        var signs=new int[grid.nodes];
        boolean flat=true;
        for(int j=0;j<grid.nodes;j++) {
            double x=grid.low+(grid.high-grid.low)*j/(grid.nodes-1);
            double y=evaluate(x);
            if(y!=0) flat=false;
            signs[j]=!Double.isFinite(y) || Math.abs(y)<=noise() ? 0 : y>0 ? 1 : -1;
            points.add(new Point(x,Double.isFinite(y) ? y : null,!Double.isFinite(y) ? "UNSUPPORTED"
                    : y==0 ? "ZERO" : signs[j]==0 ? "CANCELLATION" : y>0 ? "POSITIVE" : "NEGATIVE"));
        }
        if(mixed && !flat) for(int j=0;j<points.size();j++) {
            var p=points.get(j);
            if(p.gammaNotional==null) continue;
            if(j==0 || j==points.size()-1) {
                if(signs[j]==0) add(p.ratio,p.gammaNotional,0,"BOUNDARY_CANDIDATE");
            }
            if(j==0) continue;
            var a=points.get(j-1);
            if(signs[j-1]*signs[j]<0) cross(a.ratio,p.ratio,a.gammaNotional);
            if(j==points.size()-1) continue;
            var b=points.get(j+1);
            if(signs[j]==0) {
                if(signs[j-1]*signs[j+1]<0) cross(a.ratio,b.ratio,a.gammaNotional);
                else if(signs[j-1]*signs[j+1]>0) extremum(a.ratio,b.ratio,signs[j-1]);
                else unresolved=true;
            } else if(signs[j]==signs[j-1] && signs[j]==signs[j+1]
                    && Math.abs(p.gammaNotional)<Math.min(Math.abs(a.gammaNotional),Math.abs(b.gammaNotional)))
                extremum(a.ratio,b.ratio,signs[j]);
        }
        roots.sort(Comparator.comparingDouble(Root::ratio));
        var distance=Comparator.comparingDouble((Root r)->Math.abs(r.distance));
        Root candidate=roots.stream().min(distance).orElse(null);
        Root crossing=roots.stream().filter(r->r.type.equals("CROSSING")).min(distance).orElse(null);
        String status=limited ? "BUDGET" : unresolved ? "UNRESOLVED" : unsupported ? "PARTIAL_DOMAIN"
                : flat ? "FLAT_ZERO_GRID" : crossing!=null ? "RESOLVED" : candidate!=null ? "CANDIDATE_ONLY"
                : near.isEmpty() ? "NO_ROOT_DETECTED" : "NEAR_ZERO_ONLY";
        return new Result(status,grid,points,roots,status.equals("RESOLVED") ? crossing : null,calls,
                reference==null ? "PARALLEL_RATIO" : "SINGLE_COORDINATE",candidate,List.copyOf(near));
    }
}
