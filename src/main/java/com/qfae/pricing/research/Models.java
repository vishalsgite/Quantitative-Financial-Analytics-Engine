package com.qfae.pricing.research;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;
import static com.qfae.pricing.blackscholes.NormalDistribution.cdf;
import static java.lang.Math.*;

/** European, continuously compounded, decimal volatility. All parameters are conditional Q inputs. */
public final class Models {
    private Models() {}
    public enum Family { ANALYTIC, CRR, GBM_MC, HESTON, HESTON_MC, SABR, MERTON, MERTON_MC, BATES, BATES_MC, KOU, KOU_MC }
    public record Heston(double v0,double kappa,double theta,double xi,double rho) {
        public Heston {
            require(v0>=0 && kappa>0 && theta>=0 && xi>=0 && abs(rho)<1 &&
                    Double.isFinite(v0+kappa+theta+xi),"HESTON_PARAMETERS");
        }
        public double integrated(double t) { return theta*t-(v0-theta)*expm1(-kappa*t)/kappa; }
        public boolean feller() { return 2*kappa*theta>=xi*xi; }
    }
    public record Jump(double intensity,double mean,double sd) {
        public Jump {
            require(intensity>=0 && sd>=0 && Double.isFinite(intensity+abs(mean)+sd)
                    && Double.isFinite(exp(mean+.5*sd*sd)),"JUMP_PARAMETERS");
        }
        public double compensator() { return expm1(mean+.5*sd*sd); }
    }
    public record Kou(double intensity,double up,double etaUp,double etaDown) {
        public Kou {
            require(intensity>=0 && up>=0 && up<=1 && etaUp>1 && etaDown>0
                    && Double.isFinite(intensity+etaUp+etaDown),"KOU_FIRST_MOMENT");
        }
        public double compensator() { return up/(etaUp-1)-(1-up)/(etaDown+1); }
    }
    public record Sabr(double alpha,double beta,double rho,double nu,double maxAbsLogK,double maxNuRootT) {
        public Sabr {
            require(alpha>0 && beta>=0 && beta<=1 && abs(rho)<1 && nu>=0 && maxAbsLogK>0 && maxNuRootT>0
                    && Double.isFinite(alpha+nu+maxAbsLogK+maxNuRootT),"SABR_PARAMETERS");
        }
    }
    public record Parameters(double sigma,Heston heston,Jump jump,Kou kou,Sabr sabr) {
        public Parameters { require(sigma>=0 && Double.isFinite(sigma),"DIFFUSION_VOL"); }

        /** Retain exactly the active law. Zero in an unused coordinate is a cache-key convention. */
        public Parameters forFamily(Family f) {
            boolean stochasticVariance=switch(f) {
                case HESTON,HESTON_MC,BATES,BATES_MC -> true;
                default -> false;
            };
            boolean lognormalJump=switch(f) {
                case BATES,BATES_MC,MERTON,MERTON_MC -> true;
                default -> false;
            };
            boolean doubleExponential=f==Family.KOU || f==Family.KOU_MC;
            require(!stochasticVariance || heston!=null,"MISSING_HESTON");
            require(!lognormalJump || jump!=null,"MISSING_JUMP");
            require(!doubleExponential || kou!=null,"MISSING_KOU");
            require(f!=Family.SABR || sabr!=null,"MISSING_SABR");
            return new Parameters(stochasticVariance || f==Family.SABR?0:sigma,stochasticVariance?heston:null,
                    lognormalJump?jump:null,doubleExponential?kou:null,f==Family.SABR?sabr:null);
        }
    }
    public record Budget(int steps,int panels,double cutoff,double precision,int poissonTerms,double poissonError) {
        public Budget {
            require(steps>=2 && steps<=8192 && panels>=8 && panels%4==0 && panels<=65536 &&
                    cutoff>0 && precision>0 && Double.isFinite(cutoff+precision) && poissonTerms>=2 &&
                    poissonTerms<=10000 && poissonError>=1e-15 && poissonError<1,"MODEL_BUDGET");
        }
    }
    public record Value(double price,double error,int terms,String diagnostic) {
        public Value { require(Double.isFinite(price) && Double.isFinite(error),"NUMERICAL_DOMAIN"); }
    }
    static void require(boolean ok,String why) { if(!ok) throw new IllegalArgumentException(why); }
    static double carry(Input i) { return i.model()==BLACK_76?0:i.rate()-i.yield(); }
    public static double forward(Input i) { return i.underlying()*exp(carry(i)*i.time()); }
    public static double analytic(Input i,double sigma) { return BlackScholesFormula.prepare(i).price(sigma); }
    public static Value evaluate(Family family,Input i,Parameters p,Budget b) {
        if(i.time()==0) return new Value(analytic(i,0),0,0,"EXPIRY");
        return switch(family) {
            case ANALYTIC -> new Value(analytic(i,p.sigma),0,0,"CONDITIONAL_VOL");
            case CRR -> {
                double fine=tree(i,p.sigma,b.steps),coarse=tree(i,p.sigma,b.steps/2);
                yield new Value(fine,abs(fine-coarse),b.steps,"STEP_DIFFERENCE");
            }
            case SABR -> new Value(analytic(i,smile(forward(i),i.strike(),i.time(),p.sabr)),0,0,"HAGAN_ASYMPTOTIC");
            case MERTON -> mixture(i,p.sigma,p.jump,b);
            case HESTON,BATES,KOU -> Transform.price(family,i,p,b);
            default -> throw new IllegalArgumentException("SIMULATION_REQUIRED");
        };
    }
    public static double tree(Input i,double sigma,int n) {
        require(n>=1 && n<=8192 && Double.isFinite(sigma) && sigma>=0,"TREE_DOMAIN");
        if(sigma==0 || i.time()==0) return analytic(i,0);
        double dt=i.time()/n,h=sigma*sqrt(dt),p=expm1(carry(i)*dt+h)/expm1(2*h);
        require(p>=0 && p<=1,"TREE_PROBABILITY");
        double[] v=new double[n+1];
        double discount=exp(-i.rate()*dt);
        for(int j=0;j<=n;j++) {
            double x=i.underlying()*exp((2*j-n)*h);
            require(x>0 && Double.isFinite(x),"TREE_RANGE");
            v[j]=max(i.call()?x-i.strike():i.strike()-x,0);
        }
        for(int k=n;k>0;k--) for(int j=0;j<k;j++)
            v[j]=discount*((1-p)*v[j]+p*v[j+1]);
        require(Double.isFinite(v[0]),"TREE_VALUE");
        return v[0];
    }
    public static double smile(double f,double k,double t,Sabr s) {
        require(s!=null && f>0 && k>0 && t>=0,"SABR_INPUT");
        double y=log(f/k),h=1-s.beta,a=s.alpha*exp(-.5*h*(log(f)+log(k))),n=s.nu,r=s.rho;
        require(abs(y)<=s.maxAbsLogK && n*sqrt(t)<=s.maxNuRootT,"SABR_SUPPORT");
        double z=n*y/a,b=h*y;
        double ratio;
        if(abs(z)<1e-5) ratio=1-.5*r*z+(2-3*r*r)*z*z/12;
        else {
            double root=hypot(z-r,sqrt((1-r)*(1+r)));
            double x=z>=r ? log((root+z-r)/(1-r)):-log((root-z+r)/(1+r));
            ratio=z/x;
        }
        double vol=a*ratio*(1+t*(h*h*a*a/24+r*s.beta*n*a/4+(2-3*r*r)*n*n/24))
                /(1+b*b/24+b*b*b*b/1920);
        require(vol>0 && Double.isFinite(vol),"SABR_VOL");
        return vol;
    }

    // Sum strike and underlying under their own Poisson measures. This avoids exp(n*mean) overflow.
    static Value mixture(Input i,double sigma,Jump j,Budget b) {
        require(j!=null,"MISSING_JUMP");
        if(j.intensity==0 || j.sd==0 && j.mean==0) return new Value(analytic(i,sigma),0,1,"NO_JUMPS");
        double t=i.time(),f=forward(i),k=i.strike(),d=exp(-t*i.rate()),m=j.intensity*t,
                tilt=j.mean+j.sd*j.sd/2,mt=m*exp(tilt),sign=i.call()?1:-1;
        require(mt>0 && max(m,mt)<b.poissonTerms,"POISSON_BUDGET");
        double logA=log(m),logB=log(mt),factorial=0,price=0;
        for(int n=0;n<b.poissonTerms;n++) {
            if(n>0) factorial+=log(n);
            double w=exp(-m+n*logA-factorial),v=exp(-mt+n*logB-factorial);
            double sd=sqrt(sigma*sigma*t+n*j.sd*j.sd);
            double logRatio=log(f/k)-m*j.compensator()+n*tilt;
            if(sd==0) price+=max(sign*(f*v-k*w),0);
            else price+=sign*(f*v*cdf(sign*(logRatio/sd+sd/2))-k*w*cdf(sign*(logRatio/sd-sd/2)));
            if(n+1>max(m,mt)) {
                double ta=w*m/(n+1-m),tb=v*mt/(n+1-mt);
                if(max(ta,tb)<=b.poissonError)
                    return new Value(d*price,d*(k*ta+f*tb),n+1,"OMITTED_PAYOFF_BOUND");
            }
        }
        throw new IllegalArgumentException("POISSON_TRUNCATION");
    }
}
