package com.qfae.volatility.implied;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;
import java.time.Instant;
import java.util.*;

/** Bounded cross-sectional estimates, using forward log strike and integrated variance throughout. */
public final class SmileCalibration {
    private SmileCalibration() {}
    public record Policy(int minStrikes,int minMaturities,int iterations,int starts,int grid,
                         double tolerance,double maxRelativeRmse,double wing,double minimumYears,
                         double targetYears,double delta,boolean warm,boolean holdouts) {
        public Policy {
            if(minStrikes<6 || minStrikes>512 || minMaturities<2 || minMaturities>32 || iterations<1
                    || iterations>2000 || starts<2 || starts>16 || grid<10 || grid>2048
                    || !(tolerance>0 && tolerance<.01 && maxRelativeRmse>0 && maxRelativeRmse<1
                    && wing>0 && wing<1 && minimumYears>0 && targetYears>=minimumYears
                    && Double.isFinite(targetYears) && delta>0 && delta<.5))
                throw new IllegalArgumentException("SMILE_POLICY");
        }
    }
    public record Node(double strike,double k,double w,Double bidW,Double askW,Double projected,String evidence) {}
    public record Slice(Instant expiry,double years,double forward,double discount,String basis,List<Node> nodes,int excluded) {
        public Slice {
            if(nodes==null || nodes.stream().anyMatch(Objects::isNull))
                throw new IllegalArgumentException("MISSING_STRIKE_GRID");
            nodes=List.copyOf(nodes);
        }
    }
    public record Raw(double a,double b,double rho,double m,double sigma) {
        public double at(double k) {
            double x=k-m;
            return a+b*(rho*x+Math.hypot(x,sigma));
        }
        public double first(double k) { return b*(rho+(k-m)/Math.hypot(k-m,sigma)); }
        public double second(double k) {
            double h=Math.hypot(k-m,sigma);
            return b*(sigma/h)*(sigma/h)/h;
        }
        public double densityFactor(double k) {
            double w=at(k),d=first(k),v=1-k*d/(2*w);
            return v*v-.25*d*d*(1/w+.25)+.5*second(k);
        }
        public boolean admissible() {
            return b>=0 && sigma>0 && Math.abs(rho)<1 && b*(1+Math.abs(rho))<2
                    && a+b*sigma*Math.sqrt(1-rho*rho)>0 && Double.isFinite(a+b+rho+m+sigma);
        }
    }
    public record Joint(double rho,double eta) {
        public Raw slice(double theta) {
            double scale=Math.sqrt(theta)/eta;
            return new Raw(theta*(1-rho*rho)/2,eta*Math.sqrt(theta)/2,rho,-rho*scale,scale*Math.sqrt(1-rho*rho));
        }
        public boolean valid(double theta) {
            return theta>0 && Math.abs(rho)<1 && eta>0 && Math.sqrt(theta)*eta*(1+Math.abs(rho))<4
                    && eta*eta*(1+Math.abs(rho))<=4;
        }
    }
    public record Diagnostics(double minG,double minConvexity,double maxParityError,boolean prices) {}
    public record Error(double weightedCost,double maxAbsolute,double relativeRmse,Double maxSpreadUnits,
                        List<Double> residuals) {}
    public record Fit(String status,Raw parameters,int iterations,boolean identified,Error errors,
                      Diagnostics diagnostics,Double heldOutError,Double linearHeldOutError) {
        public boolean valid() { return "FITTED".equals(status); }
    }
    public record Shape(double theta,double atm,double slope,double curvature,Double riskReversal,
                        Double butterfly,Double callDeltaIv,Double putDeltaIv) {}
    public record Term(double years,Instant from,Instant until,double ivSpread,double forwardVariance,
                       Double forwardVolatility,boolean inversion) {}
    public record Curve(Slice data,Fit svi,Fit ssvi,Shape shape,Double heldMaturityError) {}
    public record Surface(String status,List<Curve> curves,Joint joint,List<Term> terms,Double constantIv,
                          String sviCalendar) {
        public boolean valid() { return "FITTED".equals(status); }
    }

    // Reuse the paired fixed-forward call projection. Convert its result back on the OTM coordinate.
    public static List<Node> project(List<Node> nodes,double[] lower,double[] upper,double[] target,double forward,
                                     double discount,double t,double tick,BrentImpliedVolatilitySolver solver,Policy p) {
        double[] k=nodes.stream().mapToDouble(Node::strike).toArray();
        var fit=QuoteProjection.solve(k,lower,upper,target,discount,p.tolerance,p.iterations);
        if(fit.state()!=QuoteProjection.State.SOLVED) return List.of();
        var result=new ArrayList<Node>();
        for(int i=0;i<k.length;i++) {
            var n=nodes.get(i);
            var call=k[i]>=forward;
            var input=new BlackScholesFormula.Input(BLACK_76,call,forward,k[i],t,-Math.log(discount)/t,0);
            var iv=solver.solveMarket(input,fit.calls()[i]-(call ? 0 : discount*(forward-k[i])),tick);
            result.add(new Node(k[i],n.k,n.w,n.bidW,n.askW,
                    iv.isSuccess() ? t*iv.impliedVolatility()*iv.impliedVolatility() : null,n.evidence));
        }
        return List.copyOf(result);
    }

    static double width(Node n) {
        return n.askW==null || n.bidW==null ? n.w : Math.max(n.askW-n.bidW,Math.ulp(n.w));
    }
    public static Double linear(List<Node> nodes,double k) {
        for(int i=1;i<nodes.size();i++) {
            var x=nodes.get(i-1);
            var y=nodes.get(i);
            if(x.k<=k && y.k>=k) return x.w+(y.w-x.w)*(k-x.k)/(y.k-x.k);
        }
        return null;
    }
    /** Shared support for raw calibration and finite-domain density/local-volatility recovery. */
    public static String gridIssue(Slice s) {
        if(s==null || s.expiry==null) return "MISSING_EXPIRY";
        if(s.basis==null || s.basis.isBlank()) return "MISSING_BASIS";
        if(s.nodes.size()<3 || s.nodes.size()>512 || s.excluded<0) return "STRIKE_COVERAGE";
        if(!(s.years>0 && s.forward>0 && s.discount>0 && Double.isFinite(s.years+s.discount+s.forward)))
            return "MATURITY_OR_FORWARD";
        double prior=Double.NEGATIVE_INFINITY,priorStrike=0;
        for(Node n:s.nodes) {
            // Adjacent rounded log coordinates need not represent distinct contractual strikes.
            if(!(n.k>prior && n.w>0 && n.strike>priorStrike && Double.isFinite(n.k+n.w+n.strike)
                    && Math.abs(Math.log(n.strike/s.forward)-n.k)<1e-10
                    && (n.projected==null || n.projected>=0 && Double.isFinite(n.projected))
                    && (n.bidW==null && n.askW==null || n.bidW!=null && n.askW!=null
                    && n.bidW>0 && n.bidW<=n.w && n.askW>=n.w && Double.isFinite(n.askW))))
                return "INVALID_OR_DUPLICATE_STRIKE";
            prior=n.k;
            priorStrike=n.strike;
        }
        return null;
    }
    private static String invalid(Slice s,Policy p) {
        String reason=gridIssue(s);
        if(reason!=null) return reason;
        if(s.nodes.size()<p.minStrikes) return "STRIKE_COVERAGE";
        if(s.years<p.minimumYears) return "MATURITY_OR_FORWARD";
        return s.nodes.getFirst().k<0 && s.nodes.getLast().k>0 ? null : "ATM_UNBRACKETED";
    }

    public static Diagnostics diagnose(Slice s,Raw model,int grid) {
        String reason=gridIssue(s);
        if(reason!=null) throw new IllegalArgumentException(reason);
        if(model==null || grid<1 || grid>2048) throw new IllegalArgumentException("SMILE_DIAGNOSTIC");
        double minimum=Double.POSITIVE_INFINITY,convexity=Double.POSITIVE_INFINITY,parity=0;
        double lo=s.nodes.getFirst().k,hi=s.nodes.getLast().k;
        var points=new TreeSet<Double>();
        for(var node:s.nodes) points.add(node.k);
        for(int i=0;i<=grid;i++) {
            double k=i==grid ? hi : lo+(hi-lo)*i/grid;
            Double floor=points.floor(k),ceil=points.ceiling(k);
            if((floor==null || k-floor>1e-8) && (ceil==null || ceil-k>1e-8)) points.add(k);
        }
        double lastK=0,lastPrice=0,lastSlope=0;
        int index=0;
        boolean good=model.admissible();
        for(double k:points) {
            double w=model.at(k),g=model.densityFactor(k);
            double strike=s.forward*Math.exp(k);
            if(!(w>0 && Double.isFinite(w+g) && strike>lastK)) return new Diagnostics(0,0,0,false);
            minimum=Math.min(minimum,g);
            var call=price(s,true,strike,w);
            var put=price(s,false,strike,w);
            double gap=Math.abs(call.price()-put.price()-s.discount*(s.forward-strike));
            parity=Math.max(parity,gap);
            double eps=1e-10*s.discount*s.forward;
            good&=gap<=eps && call.price()>=call.lowerBound()-eps && call.price()<=call.upperBound()+eps
                    && put.price()>=put.lowerBound()-eps && put.price()<=put.upperBound()+eps;
            if(index>0) {
                double slope=(call.price()-lastPrice)/(strike-lastK);
                good&=slope>=-s.discount-1e-6 && slope<=1e-6;
                if(index>1) convexity=Math.min(convexity,slope-lastSlope);
                lastSlope=slope;
            }
            lastK=strike;
            lastPrice=call.price();
            index++;
        }
        return new Diagnostics(minimum,convexity,parity,good && minimum>=0 && convexity>=-1e-6);
    }
    private static BlackScholesFormula.Valuation price(Slice s,boolean call,double strike,double w) {
        return BlackScholesFormula.prepare(new BlackScholesFormula.Input(BLACK_76,call,s.forward,strike,s.years,
                -Math.log(s.discount)/s.years,0)).evaluate(Math.sqrt(w/s.years));
    }
    private static Error error(List<Node> nodes,Raw raw) {
        double cost=0,relative=0,max=0;
        Double spread=null;
        var residuals=new ArrayList<Double>();
        for(var n:nodes) {
            double x=raw.at(n.k)-n.w;
            residuals.add(x);
            cost+=x*x/(width(n)*width(n));
            relative+=(x/n.w)*(x/n.w);
            max=Math.max(max,Math.abs(x));
            if(n.bidW!=null && n.askW>n.bidW)
                spread=Math.max(spread==null ? 0 : spread,Math.abs(x)/(n.askW-n.bidW));
        }
        return new Error(cost,max,Math.sqrt(relative/nodes.size()),spread,residuals);
    }
    private static Fit unavailable(String status) { return new Fit(status,null,0,false,null,null,null,null); }

    // A small damped least squares problem in scaled variables. Pivot rejection is
    // also used on the undamped normal matrix to flag unidentifiable parameters.
    private record Datum(double x,double w,double width,double theta) {}
    private record Solution(double[] values,int count,double cost,boolean converged,boolean identified) {}
    private static double[] solve(double[][] h,double[] rhs,double lambda) {
        int n=h.length;
        double[][] a=new double[n][n+1];
        double max=0;
        for(int i=0;i<n;i++) {
            System.arraycopy(h[i],0,a[i],0,n);
            a[i][i]+=lambda*Math.max(1,h[i][i]);
            max=Math.max(max,a[i][i]);
            a[i][n]=rhs[i];
        }
        for(int j=0;j<n;j++) {
            int pivot=j;
            for(int i=j+1;i<n;i++) if(Math.abs(a[i][j])>Math.abs(a[pivot][j])) pivot=i;
            var swap=a[j];
            a[j]=a[pivot];
            a[pivot]=swap;
            double d=a[j][j];
            if(!(Math.abs(d)>max*1e-13)) return null;
            for(int k=n;k>=j;k--) a[j][k]/=d;
            for(int i=0;i<n;i++) if(i!=j) {
                double weight=a[i][j];
                for(int k=j;k<=n;k++) a[i][k]-=weight*a[j][k];
            }
        }
        double[] x=new double[n];
        for(int i=0;i<n;i++) x[i]=a[i][n];
        return x;
    }
    private static double value(double[] v,Datum p,double[] derivative) {
        if(v.length==2) {
            double z=v[1]*p.x/Math.sqrt(p.theta),rho=v[0],u=Math.sqrt(1+z*z+2*rho*z);
            derivative[0]=p.theta*.5*z*(1+1/u);
            derivative[1]=Math.sqrt(p.theta)*.5*p.x*(rho+(z+rho)/u);
            return p.theta*.5*(1+rho*z+u);
        }
        double x=p.x-v[3],h=Math.hypot(x,v[4]);
        derivative[0]=1;
        derivative[1]=v[2]*x+h;
        derivative[2]=v[1]*x;
        derivative[3]=-v[1]*(v[2]+x/h);
        derivative[4]=v[1]*v[4]/h;
        return v[0]+v[1]*derivative[1];
    }
    private static double cost(List<Datum> points,double[] v,double[][] h,double[] rhs) {
        double sum=0;
        double[] d=new double[v.length];
        for(var p:points) {
            double r=(p.w-value(v,p,d))/p.width;
            sum+=r*r;
            if(h!=null) for(int i=0;i<d.length;i++) {
                rhs[i]+=d[i]*r/p.width;
                for(int j=0;j<d.length;j++) h[i][j]+=d[i]*d[j]/(p.width*p.width);
            }
        }
        return sum;
    }
    private static boolean domain(double[] v,double bound) {
        return v.length==2 ? new Joint(v[0],v[1]).valid(bound) :
                new Raw(v[0]*bound,v[1]*bound,v[2],v[3],v[4]).admissible();
    }
    private static Solution optimize(List<Datum> points,double[] v,double bound,Policy p) {
        if(!domain(v,bound)) return null;
        double lambda=.001;
        double best=Double.POSITIVE_INFINITY;
        boolean identified=false;
        for(int iteration=1;iteration<=p.iterations;iteration++) {
            double[][] h=new double[v.length][v.length];
            double[] rhs=new double[v.length];
            best=cost(points,v,h,rhs);
            identified=solve(h,rhs,0)!=null;
            if(best<=p.tolerance*p.tolerance) return new Solution(v,iteration,best,true,identified);
            double[] step=solve(h,rhs,lambda);
            if(step==null) break;
            var candidate=v.clone();
            for(int j=0;j<v.length;j++) candidate[j]+=step[j];
            double next=domain(candidate,bound) ? cost(points,candidate,null,null) : Double.POSITIVE_INFINITY;
            if(next<best) {
                v=candidate;
                if(best-next<=p.tolerance*Math.max(best,p.tolerance))
                    return new Solution(v,iteration,next,true,identified);
                lambda=Math.max(1e-12,lambda/4);
            } else {
                if(next==best && lambda<=1) return new Solution(v,iteration,best,true,identified);
                if(lambda>1e12) break;
                lambda*=8;
            }
        }
        return new Solution(v,p.iterations,best,false,identified);
    }
    private static Solution choose(Solution old,Solution next) {
        if(next==null || !Double.isFinite(next.cost)) return old;
        if(old==null || next.converged && !old.converged || old.converged==next.converged && next.cost<old.cost)
            return next;
        return old;
    }
    private static Fit qualify(Slice s,Raw raw,Solution solution,Policy p,Double hold,Double interpolation) {
        var errors=error(s.nodes,raw);
        var tests=diagnose(s,raw,p.grid);
        String status=!solution.converged ? "ITERATION_LIMIT" : !tests.prices ? "ARBITRAGE"
                : errors.relativeRmse>p.maxRelativeRmse ? "RESIDUAL_LIMIT" : "FITTED";
        return new Fit(status,raw,solution.count,solution.identified,errors,tests,hold,interpolation);
    }
    public static Fit raw(Slice s,Policy p,Raw warm,boolean hold) {
        if(p==null) throw new IllegalArgumentException("SMILE_POLICY");
        String missing=invalid(s,p);
        if(missing!=null) return unavailable(missing);
        if(warm!=null && p.warm && !warm.admissible()) return unavailable("INVALID_WARM_START");
        double theta=linear(s.nodes,0);
        double span=s.nodes.getLast().k-s.nodes.getFirst().k;
        var points=new ArrayList<Datum>();
        for(var node:s.nodes) points.add(new Datum(node.k/span,node.w/theta,width(node)/theta,1));
        Solution best=null;
        if(warm!=null && p.warm) best=optimize(points,new double[]{warm.a/theta,warm.b*span/theta,
                warm.rho,warm.m/span,warm.sigma/span},theta/span,p);
        // A local quadratic gives an additional starting shape on shallow smiles.
        // Use only this expiry's training nodes, including for a held-out strike.
        int at=1;
        for(int i=2;i<s.nodes.size()-1;i++) if(Math.abs(s.nodes.get(i).k)<Math.abs(s.nodes.get(at).k)) at=i;
        Node l=s.nodes.get(at-1),c=s.nodes.get(at),r=s.nodes.get(at+1);
        double left=(c.w-l.w)/(c.k-l.k),right=(r.w-c.w)/(r.k-c.k);
        double curvature=2*(right-left)/(r.k-l.k);
        double slope=left-curvature*(l.k+c.k)/2;
        double eta=Math.sqrt(2*curvature+slope*slope/theta);
        if(eta>0 && Double.isFinite(eta)) {
            var shape=new Joint(slope/(eta*Math.sqrt(theta)),eta);
            if(shape.valid(theta)) {
                var seed=shape.slice(theta);
                best=choose(best,optimize(points,new double[]{seed.a/theta,seed.b*span/theta,
                        seed.rho,seed.m/span,seed.sigma/span},theta/span,p));
            }
        }
        for(int j=0;j<p.starts;j++) {
            double sigma=.15+.4*j;
            double b=Math.min(.2/sigma,.25*span/theta);
            best=choose(best,optimize(points,new double[]{1-b*sigma,b,j==0 ? 0 : j%2==1 ? -.4 : .4,
                    0,sigma},theta/span,p));
        }
        if(best==null) return unavailable("NUMERICAL");
        var v=best.values;
        var model=new Raw(v[0]*theta,v[1]*theta/span,v[2],v[3]*span,v[4]*span);
        Double held=null,linearError=null;
        if(hold && p.holdouts && s.nodes.size()>p.minStrikes) {
            var train=new ArrayList<>(s.nodes);
            var removed=train.remove(train.size()/3);
            var test=raw(new Slice(s.expiry,s.years,s.forward,s.discount,s.basis,train,s.excluded+1),p,null,false);
            linearError=linear(train,removed.k)-removed.w;
            if(test.valid()) held=test.parameters.at(removed.k)-removed.w;
        }
        return qualify(s,model,best,p,held,linearError);
    }
    private static Solution joint(List<Slice> slices,Policy p,Joint warm) {
        var all=new ArrayList<Datum>();
        double last=0;
        for(var s:slices) {
            double theta=linear(s.nodes,0);
            if(theta<last) return null;
            last=theta;
            for(var n:s.nodes) all.add(new Datum(n.k,n.w,width(n),theta));
        }
        Solution best=warm==null || !p.warm ? null : optimize(all,new double[]{warm.rho,warm.eta},last,p);
        for(int i=0;i<p.starts;i++) best=choose(best,optimize(all,
                new double[]{i==0 ? 0 : i%2==0 ? .35 : -.35,.3+(i%4)*.3},last,p));
        return best;
    }
    private static Double deltaVol(Slice s,Raw raw,boolean call,double delta) {
        double low=s.nodes.getFirst().k,high=s.nodes.getLast().k;
        // Undiscounted Black forward delta. The root must be bracketed in the observed domain.
        double target=call ? delta : 1-delta;
        for(int i=0;i<64;i++) {
            double k=i==0 ? low : i==1 ? high : (low+high)/2;
            double w=raw.at(k);
            double d=com.qfae.pricing.blackscholes.NormalDistribution.cdf((.5*w-k)/Math.sqrt(w));
            if(i==0 && d<target || i==1 && d>target) return null;
            if(i>=2) {
                if(d>target) low=k;
                else high=k;
            }
        }
        return Math.sqrt(raw.at((low+high)/2)/s.years);
    }
    private static Shape shape(Slice s,Raw raw,Policy p) {
        double theta=raw.at(0),atm=Math.sqrt(theta/s.years);
        double slope=raw.first(0)/(2*s.years*atm);
        double curvature=raw.second(0)/(2*s.years*atm)-slope*slope/atm;
        var ce=deltaVol(s,raw,true,p.delta);
        var pe=deltaVol(s,raw,false,p.delta);
        return new Shape(theta,atm,slope,curvature,ce==null || pe==null ? null : ce-pe,
                ce==null || pe==null ? null : .5*(ce+pe)-atm,ce,pe);
    }
    private static boolean nested(Slice a,Slice b,Raw x,Raw y,int n) {
        double l=Math.max(a.nodes.getFirst().k,b.nodes.getFirst().k);
        double h=Math.min(a.nodes.getLast().k,b.nodes.getLast().k);
        for(int i=0;i<=n;i++) {
            double k=l+(h-l)*i/n;
            if(x.at(k)>y.at(k)+1e-13) return false;
        }
        return true;
    }

    private static boolean validSeed(Surface previous,Policy p,List<Slice> slices) {
        if(previous.curves==null || previous.curves.size()!=slices.size() || previous.joint==null) return false;
        for(int i=0;i<slices.size();i++) {
            var c=previous.curves.get(i);
            var now=slices.get(i);
            if(c==null || invalid(c.data,p)!=null || !now.expiry.equals(c.data.expiry)
                    || !now.basis.equals(c.data.basis) || c.data.years<now.years
                    || c.ssvi==null || !c.ssvi.valid() || c.ssvi.parameters==null || !c.ssvi.parameters.admissible()
                    || !previous.joint.valid(linear(c.data.nodes,0)) || c.svi==null
                    || c.svi.valid() && (c.svi.parameters==null || !c.svi.parameters.admissible())) return false;
        }
        return true;
    }
    public static Surface calibrate(List<Slice> slices,Policy p,Surface previous) {
        if(p==null) throw new IllegalArgumentException("SMILE_POLICY");
        if(slices==null) throw new IllegalArgumentException("MISSING_MATURITIES");
        if(slices.size()>32) throw new IllegalArgumentException("MATURITY_BUDGET");
        String status=slices.size()<p.minMaturities ? "MATURITY_COVERAGE" : "FITTED";
        var curves=new ArrayList<Curve>();
        var terms=new ArrayList<Term>();
        Double constant=null;
        Slice prior=null;
        boolean valid=true;
        double priorTheta=0;
        for(var s:slices) {
            String reason=invalid(s,p);
            if(reason!=null) return new Surface(reason,List.of(),null,List.of(),null,"UNAVAILABLE");
            double theta=linear(s.nodes,0);
            if(prior!=null) {
                if(!prior.basis.equals(s.basis) || prior.years>=s.years || !s.expiry.isAfter(prior.expiry))
                    return new Surface("INCOMPATIBLE_GRID",List.of(),null,List.of(),null,"UNAVAILABLE");
                double variance=(theta-priorTheta)/(s.years-prior.years);
                double spread=Math.sqrt(theta/s.years)-Math.sqrt(priorTheta/prior.years);
                terms.add(new Term(s.years-prior.years,prior.expiry,s.expiry,spread,variance,
                        variance<0 ? null : Math.sqrt(variance),spread<0));
                if(variance<0) status="NEGATIVE_FORWARD_VARIANCE";
                else if(prior.years<=p.targetYears && p.targetYears<=s.years)
                    constant=Math.sqrt((priorTheta+(p.targetYears-prior.years)*variance)/p.targetYears);
            }
            prior=s;
            priorTheta=theta;
        }
        boolean warm=p.warm && previous!=null && previous.valid();
        if(warm && !validSeed(previous,p,slices))
            return new Surface("INVALID_WARM_START",List.of(),null,List.of(),null,"UNAVAILABLE");
        Solution solution=status.equals("FITTED") ? joint(slices,p,warm ? previous.joint : null) : null;
        Joint params=solution==null ? null : new Joint(solution.values[0],solution.values[1]);
        if(params==null && status.equals("FITTED")) status="JOINT_UNAVAILABLE";
        for(int i=0;i<slices.size();i++) {
            var s=slices.get(i);
            var seed=warm ? previous.curves.get(i).svi : null;
            var svi=raw(s,p,seed==null || !seed.valid() ? null : seed.parameters,true);
            double theta=linear(s.nodes,0);
            var ssvi=params==null ? unavailable(status) : qualify(s,params.slice(theta),solution,p,null,null);
            if(params!=null && !ssvi.valid()) status=ssvi.status;
            if(!svi.valid()) valid=false;
            if(i>0) {
                var old=curves.getLast();
                if(valid && !nested(old.data,s,old.svi.parameters,svi.parameters,p.grid)) valid=false;
                if(ssvi.valid() && old.ssvi.valid() && !nested(old.data,s,old.ssvi.parameters,ssvi.parameters,p.grid))
                    status="CALENDAR_CROSSING";
            }
            Double hold=null;
            if(p.holdouts && params!=null && i>0 && i+1<slices.size() && slices.size()>p.minMaturities) {
                var train=new ArrayList<>(slices);
                train.remove(i);
                var fit=joint(train,p,null);
                if(fit!=null && fit.converged) {
                    var left=slices.get(i-1);
                    var right=slices.get(i+1);
                    double t=linear(left.nodes,0)+(linear(right.nodes,0)-linear(left.nodes,0))
                            *(s.years-left.years)/(right.years-left.years);
                    hold=error(s.nodes,new Joint(fit.values[0],fit.values[1]).slice(t)).relativeRmse;
                }
            }
            curves.add(new Curve(s,svi,ssvi,ssvi.valid() ? shape(s,ssvi.parameters,p) : null,hold));
        }
        return new Surface(status,curves,params,terms,status.equals("FITTED") ? constant : null,
                valid && !terms.isEmpty() ? "GRID_CHECKED" : "UNAVAILABLE_OR_CROSSING");
    }
}
