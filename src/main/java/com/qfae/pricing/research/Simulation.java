package com.qfae.pricing.research;

import java.util.*;
import java.util.concurrent.*;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;
import static com.qfae.pricing.research.Models.*;
import static java.lang.Math.*;

/** Common normalized martingale across strikes and expiries. Each logical stream yields paired observations.
 * Physical task count never changes the streams or the order of the reduction. */
public final class Simulation {
    private Simulation() {}
    public record Settings(long seed,int samples,int steps,int streams,int threads,boolean antithetic,
                           boolean control,double critical) {
        public Settings {
            require(samples>=4 && steps>=1 && steps<=4096 && streams>=1 && streams<=samples/2 && streams<=256 &&
                    threads>=1 && threads<=streams && threads<=16 && (long)samples*steps<=100_000_000 &&
                    critical>0 && Double.isFinite(critical),"PATH_BUDGET");
        }
    }
    public record Contract(Input input,double units) {}
    public record Cash(double years,double amount) {}
    public record Estimate(double price,double error,double low,double high,double rawMean,
                           double terminalRatio,double ratioError,int samples,int paths,int steps,String method) {}
    private static final class Stats {
        int n;
        double mean,m2,raw,f,f2;
        void add(double v,double x,double y) {
            double d=v-mean,e=y-f;
            mean+=d/++n; m2+=d*(v-mean); raw+=(x-raw)/n;
            f+=e/n; f2+=e*(y-f);
        }
        void merge(Stats b) {
            double w=b.n/(double)(n+b.n),d=b.mean-mean,e=b.f-f;
            m2+=b.m2+n*w*d*d; f2+=b.f2+n*w*e*e;
            mean+=w*d; f+=w*e; raw+=w*(b.raw-raw); n+=b.n;
        }
    }
    private record Pay(double forward,double strike,double multiplier,double orientation) {}
    private record Step(double dt,double root,List<Pay> pay,double dividend) {}
    public static Estimate simulate(List<Contract> contracts,Family family,Parameters p,Settings cfg,List<Cash> cash) {
        require(!contracts.isEmpty() && contracts.size()<=256 && cash.size()<=256,"PATH_INPUT");
        var h=switch(family) { case HESTON_MC,BATES_MC -> p.heston(); default -> null; };
        var j=switch(family) { case MERTON_MC,BATES_MC -> p.jump(); default -> null; };
        var k=family==Family.KOU_MC?p.kou():null;
        require(switch(family) {
            case GBM_MC -> true;
            case HESTON_MC -> h!=null;
            case MERTON_MC -> j!=null;
            case BATES_MC -> h!=null && j!=null;
            case KOU_MC -> k!=null && k.etaUp()>2;
            default -> false;
        },"SIMULATION_LAW_OR_SECOND_MOMENT");
        var times=new TreeMap<Double,List<Pay>>();
        for(var leg:contracts) {
            var i=leg.input;
            require(i.time()>0 && Double.isFinite(leg.units),"PATH_EXPIRY");
            times.computeIfAbsent(i.time(),t->new ArrayList<>()).add(new Pay(forward(i),i.strike(),
                    leg.units*exp(-i.rate()*i.time()),i.call()?1:-1));
        }
        double last=times.lastKey(),lambda=j!=null?j.intensity():k==null?0:k.intensity();
        require(lambda*last<=256,"PATH_JUMP_BUDGET");
        var drops=new HashMap<Double,Double>();
        for(var c:cash) {
            var i=contracts.getFirst().input;
            require(contracts.size()==1 && i.model()!=BLACK_76 && i.yield()==0 && family==Family.GBM_MC &&
                    !cfg.control && c.years>0 && c.years<last && c.amount>0 &&
                    Double.isFinite(c.amount),"CASH_DIVIDEND_COORDINATE");
            drops.merge(c.years,c.amount/(i.underlying()*exp(i.rate()*c.years)),Double::sum);
            times.computeIfAbsent(c.years,t->List.of());
        }
        var steps=new ArrayList<Step>();
        double prev=0;
        for(var e:times.entrySet()) {
            double dt=(e.getKey()-prev)/cfg.steps;
            for(int n=1;n<=cfg.steps;n++) steps.add(new Step(dt,sqrt(dt),
                    n==cfg.steps?e.getValue():List.of(),n==cfg.steps?drops.getOrDefault(e.getKey(),0d):0));
            prev=e.getKey();
        }
        require((long)steps.size()*cfg.samples<=100_000_000,"PATH_GRID");
        var total=new Stats();
        if(cfg.threads==1) {
            for(int s=0;s<cfg.streams;s++) total.merge(stream(s,cfg,p,h,j,k,steps,lambda));
        } else try(var pool=Executors.newFixedThreadPool(cfg.threads)) {
            var jobs=new ArrayList<Future<Stats>>();
            for(int s=0;s<cfg.streams;s++) {
                int index=s;
                jobs.add(pool.submit(()->stream(index,cfg,p,h,j,k,steps,lambda)));
            }
            for(var job:jobs) total.merge(job.get());
        } catch(InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("SIMULATION_INTERRUPTED",e);
        } catch(ExecutionException e) { throw new IllegalArgumentException("SIMULATION_FAILED",e.getCause()); }
        double divisor=total.n*(double)(total.n-1),se=sqrt(total.m2/divisor),margin=cfg.critical*se;
        require(Double.isFinite(total.mean+margin+total.raw+total.f+total.f2),"PATH_NUMERIC");
        return new Estimate(total.mean,se,total.mean-margin,total.mean+margin,total.raw,total.f,sqrt(total.f2/divisor),
                total.n,total.n*(cfg.antithetic?2:1),steps.size(),h!=null?"FULL_TRUNCATION_LOG_EULER":
                cash.isEmpty()?"EXACT_INCREMENTS":"CAPPED_CASH_DROP");
    }
    private static Stats stream(int index,Settings c,Parameters p,Heston h,Jump jump,Kou kou,List<Step> grid,double lambda) {
        var rng=new Random(c.seed+0x9e3779b97f4a7c15L*index);
        double compensation=jump!=null?jump.compensator():kou==null?0:kou.compensator();
        var stats=new Stats();
        int paths=c.antithetic?2:1;
        double[] x=new double[paths],v=new double[paths];
        int count=c.samples/c.streams+(index<c.samples%c.streams?1:0);
        for(int n=0;n<count;n++) {
            Arrays.fill(x,1); Arrays.fill(v,h==null?p.sigma()*p.sigma():h.v0());
            double sum=0,control=0;
            for(var step:grid) {
                double z=rng.nextGaussian(),y=h==null?0:rng.nextGaussian();
                double shifts=-lambda*compensation*step.dt;
                if(lambda>0) {
                    double arrival=0;
                    for(int events=0;(arrival-=log1p(-rng.nextDouble()))<lambda*step.dt;events++) {
                        require(events<4096,"JUMP_EVENT_BUDGET");
                        if(jump!=null) shifts+=jump.mean()+jump.sd()*rng.nextGaussian();
                        else shifts+=rng.nextDouble()<kou.up()?-log1p(-rng.nextDouble())/kou.etaUp()
                                :log1p(-rng.nextDouble())/kou.etaDown();
                    }
                }
                for(int m=0;m<paths;m++) {
                    double a=max(0,v[m]),dw=(m==0?1:-1)*sqrt(a)*step.root;
                    x[m]=max(0,x[m]*exp(shifts-.5*a*step.dt+dw*z)-step.dividend);
                    if(h!=null) v[m]+=h.kappa()*(h.theta()-a)*step.dt+
                            h.xi()*dw*(h.rho()*z+sqrt(1-h.rho()*h.rho())*y);
                    for(var leg:step.pay) {
                        sum+=leg.multiplier*max(0,leg.orientation*(leg.forward*x[m]-leg.strike));
                        if(c.control) control+=.5*leg.orientation*leg.multiplier*leg.forward*(x[m]-1);
                    }
                }
            }
            stats.add((sum-control)/paths,sum/paths,paths==1?x[0]:(x[0]+x[1])*.5);
        }
        return stats;
    }
}
