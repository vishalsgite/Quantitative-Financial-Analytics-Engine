package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.pricing.research.Simulation;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;

import static com.qfae.pricing.research.Models.*;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;
import static java.lang.Math.*;

/** Compare conditional option legs on the existing dated path, preserving its financing, entries and final cash. */
final class ResearchPortfolio {
    private ResearchPortfolio() {}
    record Leg(String order,double modelPrice,double pnl,Double delta,Double gamma) {}
    record Path(Family model,String name,String status,List<Leg> activeOptions,Double beforeFees,
                Double differenceFromBasePath,Double net,Double liquidityNet) {}
    record Joint(Family law,String status,Simulation.Estimate optionPv) {}
    record Analysis(String strategy,UUID source,List<Path> stresses,List<Joint> jointOptionValues,String status) {}
    private static Input input(Input old,double x,double t,double r,double q) {
        return new Input(old.model(),old.call(),x,old.strike(),t,r,old.model()==BLACK_76?0:q);
    }
    // Fixed parameters and sticky model coordinates. h is a numerical bump, not an economic shock.
    private static Leg leg(ResearchStudy engine,Portfolio.Leg l,Input i,Parameters p,Family f) {
        double price=engine.value(f,i,p).price();
        Double delta=null,gamma=null;
        if(f!=Family.CRR) try {
            double x=i.underlying(),bump=x*1e-4;
            double high=engine.value(f,input(i,x+bump,i.time(),i.rate(),i.yield()),p).price();
            double low=engine.value(f,input(i,x-bump,i.time(),i.rate(),i.yield()),p).price();
            delta=(high-low)/(2*bump); gamma=((high-price)+(low-price))/(bump*bump);
        } catch(IllegalArgumentException outside) { /* price can exist at a support boundary */ }
        return new Leg(l.order().id(),price,l.units()*(price-l.entry().doubleValue()),delta,gamma);
    }
    static Parameters shifted(Family family,Parameters law,double delta) {
        var p=law.forFamily(family);
        if(delta==0) return p;
        var h=p.heston();
        if(h!=null) {
            double v=sqrt(h.v0())+delta;
            if(v<0) throw new IllegalArgumentException("INVALID_INITIAL_VARIANCE");
            return new Parameters(0,new Heston(v*v,h.kappa(),h.theta(),h.xi(),h.rho()),p.jump(),null,null);
        }
        var s=p.sabr();
        if(s!=null) {
            if(law.sigma()==0) throw new IllegalArgumentException("SABR_REFERENCE_SCALE");
            var shifted=new Sabr(s.alpha()*(1+delta/law.sigma()),s.beta(),s.rho(),s.nu(),s.maxAbsLogK(),s.maxNuRootT());
            return new Parameters(0,null,null,null,shifted);
        }
        return new Parameters(p.sigma()+delta,null,p.jump(),p.kou(),null);
    }
    private static Path value(ResearchStudy engine,PortfolioStudy.Cut c,Family f,PortfolioScenarios.Path path,
                              PortfolioScenarios.Result original) {
        String name=path==null?"CURRENT":path.name();
        try {
            if(original!=null && original.beforeFees()==null) throw new IllegalArgumentException(original.status());
            var moves=new HashMap<String,PortfolioScenarios.Move>();
            if(original!=null) for(var m:original.moves()) moves.put(m.order(),m);
            var rows=new ArrayList<Leg>();
            var base=original==null?c.ledger().beforeFees():original.beforeFees();
            double before=base.doubleValue();
            BigDecimal fees=c.ledger().incurred();
            var plan=engine.portfolios.request().costs();
            for(var mark:c.positions()) {
                var l=mark.leg();
                if(mark.bar()==null) continue;
                var m=moves.get(l.order().id());
                boolean settle=m!=null && m.settlement()!=null;
                BigDecimal unit=settle?m.settlement():m==null?mark.market():BigDecimal.valueOf(m.price());
                if(!l.future() && !settle) {
                    var source=engine.legs.get(mark.bar());
                    if(source==null || source.input()==null) throw new IllegalArgumentException("NO_PRICING_INPUT");
                    var i=source.input();
                    var p=engine.settings.law();
                    if(m!=null) {
                        var twist=path.twists().getOrDefault(l.expiry(),new PortfolioScenarios.Term(0,0,0,0));
                        i=input(i,m.coordinate(),m.remaining(),i.rate()+path.rate()+twist.rate(),
                                i.yield()+path.dividend()+twist.yield());
                        // A full law replacement is absolute. Otherwise transport the observed annualized IV change once.
                        p=engine.settings.overrides().get(name);
                        if(p==null) p=shifted(f,engine.settings.law(),m.volatility()-mark.sigma());
                    }
                    var model=leg(engine,l,i,p,f);
                    rows.add(model);
                    before+=model.pnl-(m==null?mark.openPnl():m.pnl()).doubleValue();
                    unit=BigDecimal.valueOf(model.modelPrice);
                }
                if(fees!=null && original!=null) {
                    var bill=plan.charge(l,settle?PortfolioCosts.Event.SETTLE:PortfolioCosts.Event.EXIT,
                            unit,settle?l.expiry():original.horizon(),engine.job.knowledge());
                    fees=bill==null?null:fees.add(bill.total());
                }
            }
            Double net=fees==null?null:before-fees.doubleValue();
            Double liquid=net!=null && original!=null && original.liquidityAdjusted()!=null?
                    net+original.liquidityAdjusted().subtract(original.net()).doubleValue():null;
            return new Path(f,name,original==null?"MODEL_MARK":original.status(),List.copyOf(rows),before,
                    before-base.doubleValue(),net,liquid);
        } catch(ArithmeticException | IllegalArgumentException e) {
            return new Path(f,name,e.getMessage(),List.of(),null,null,null,null);
        }
    }
    static List<Analysis> at(ResearchStudy engine,Instant at) {
        if(engine.portfolios==null || engine.settings.stress().isEmpty()) return List.of();
        var out=new ArrayList<Analysis>();
        var paths=engine.portfolios.request().scenarios();
        for(var cut:engine.portfolios.results()) if(cut.at().equals(at) && cut.ledger()!=null && cut.stress()!=null) {
            // The source cut owns all realized cash, settlement publications and fees.
            boolean settled="SETTLED".equals(cut.status());
            if(settled || cut.stress().scenarios().size()!=paths.size()) {
                out.add(new Analysis(cut.strategy(),cut.revision(),List.of(),List.of(),
                        settled?"SETTLED":"INCOMPLETE_SCENARIOS"));
                continue;
            }
            var rows=new ArrayList<Path>();
            for(var f:engine.settings.stress()) {
                rows.add(value(engine,cut,f,null,null));
                for(int j=0;j<paths.size();j++) rows.add(value(engine,cut,f,paths.get(j),cut.stress().scenarios().get(j)));
            }
            var joint=new ArrayList<Joint>();
            var contracts=new ArrayList<Simulation.Contract>();
            boolean missing=false;
            for(var m:cut.positions()) if(m.bar()!=null && !m.leg().future()) {
                var option=engine.legs.get(m.bar());
                if(option==null) { missing=true; break; }
                contracts.add(new Simulation.Contract(option.input(),m.leg().units()));
            }
            for(var f:engine.settings.families()) if(ResearchStudy.stochastic(f)) {
                try {
                    if(missing || contracts.isEmpty()) throw new IllegalArgumentException("INCOMPLETE_OPTION_SET");
                    joint.add(new Joint(f,"SHARED_Q_OPTION_SUBSET",engine.simulate(f,contracts,List.of())));
                } catch(IllegalArgumentException e) { joint.add(new Joint(f,e.getMessage(),null)); }
            }
            out.add(new Analysis(cut.strategy(),cut.revision(),List.copyOf(rows),List.copyOf(joint),cut.status()));
        }
        return List.copyOf(out);
    }
}
