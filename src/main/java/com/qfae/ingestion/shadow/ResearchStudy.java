package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.research.*;
import com.qfae.volatility.implied.SmileCalibration;
import java.time.*;
import java.util.*;
import static java.lang.Math.*;
import static com.qfae.ingestion.shadow.HistoryAnalytics.Bucket;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.pricing.research.Models.*;

/** Optional, request-scoped private research. No model is fitted or promoted on quote arrival. */
final class ResearchStudy {
    private static final org.slf4j.Logger LOG=org.slf4j.LoggerFactory.getLogger(ResearchStudy.class);
    record Limits(int observations,int work,int bytes,int cache) {
        Limits { check(observations>=1 && observations<=4096 && cache>=1 && cache<=100000 && work>=1 && work<=500_000_000 &&
                bytes>=1 && bytes<=8_000_000,"RESEARCH_LIMITS"); }
    }
    record Dividend(UUID underlying,Instant ex,Instant known,double amount,String evidence) {
        Dividend { check(underlying!=null && ex!=null && known!=null && amount>0 && Double.isFinite(amount)
                && Portfolio.label(evidence),"DIVIDEND_EVIDENCE"); }
    }
    record Validation(UUID instrument,double step,int panels) {
        Validation {
            check(instrument!=null && step>0 && step<.1 && panels>=16 && panels<=2048 && panels%2==0,"GENERATOR_POLICY");
        }
    }
    record Verification(UUID bar,Family family,String status,GeneratorCheck.Residual coarse,GeneratorCheck.Residual fine) {}
    record Request(String version,Instant known,List<Instant> cuts,List<UUID> instruments,List<Family> families,
                   Parameters law,Budget budget,Simulation.Settings mc,Calibration.Policy fitting,
                   Distribution.Policy recovery,List<UUID> monitor,Extremes.Policy extremes,
                   List<Reaction.Release> releases,List<Reaction.Expectation> expectations,
                   List<Dividend> cash,List<Family> stress,Map<String,Parameters> overrides,Validation validation,Limits limits,
                   @JsonInclude(JsonInclude.Include.NON_NULL) AdaptiveStudy.Policy adaptive) {
        Request(String version,Instant known,List<Instant> cuts,List<UUID> instruments,List<Family> families,
                   Parameters law,Budget budget,Simulation.Settings mc,Calibration.Policy fitting,
                   Distribution.Policy recovery,List<UUID> monitor,Extremes.Policy extremes,
                   List<Reaction.Release> releases,List<Reaction.Expectation> expectations,
                   List<Dividend> cash,List<Family> stress,Map<String,Parameters> overrides,Validation validation,Limits limits) {
            this(version,known,cuts,instruments,families,law,budget,mc,fitting,recovery,monitor,extremes,
                    releases,expectations,cash,stress,overrides,validation,limits,null);
        }

        Request {
            cuts=List.copyOf(cuts); families=List.copyOf(families); instruments=List.copyOf(instruments);
            releases=List.copyOf(releases); expectations=List.copyOf(expectations); monitor=List.copyOf(monitor);
            cash=List.copyOf(cash); stress=List.copyOf(stress);
            overrides=Collections.unmodifiableMap(new TreeMap<>(overrides));
            check(Portfolio.label(version) && known!=null && !cuts.isEmpty() && cuts.size()<=256 &&
                    new ArrayList<>(new TreeSet<>(cuts)).equals(cuts) && limits!=null &&
                    !families.isEmpty() && distinct(families) && law!=null && budget!=null &&
                    instruments.size()<=limits.observations && distinct(instruments) && distinct(monitor) &&
                    monitor.size()<=64 && (monitor.isEmpty() || extremes!=null) && releases.size()<=64 &&
                    expectations.size()<=256 && cash.size()<=64 && overrides.size()<=512 &&
                    !overrides.containsValue(null) && distinct(stress) && families.containsAll(stress) &&
                    stress.stream().noneMatch(ResearchStudy::stochastic) &&
                    (families.stream().noneMatch(ResearchStudy::stochastic) && cash.isEmpty() || mc!=null),
                    "RESEARCH_POLICY");
            for(var f:families) switch(f) {
                case MERTON,MERTON_MC -> check(law.jump()!=null,"MISSING_JUMP");
                case HESTON,HESTON_MC -> check(law.heston()!=null,"MISSING_HESTON");
                case BATES,BATES_MC -> check(law.heston()!=null && law.jump()!=null,"MISSING_BATES");
                case KOU,KOU_MC -> check(law.kou()!=null,"MISSING_KOU");
                case SABR -> check(law.sabr()!=null,"MISSING_SABR");
                default -> { }
            }
            check(cash.stream().map(Dividend::evidence).distinct().count()==cash.size(),"DUPLICATE_DIVIDEND");
            check(releases.stream().map(Reaction.Release::id).distinct().count()==releases.size(),"RELEASE_ID");
        }
        private static boolean distinct(List<?> x) { return x.stream().distinct().count()==x.size(); }
    }
    record Comparison(String model,String status,Double price,Double residual,Double ticks,Double volResidual,
                      Double vegaScaled,Double spreadUnits,Boolean inside,Double numerical,int work,
                      Simulation.Estimate simulation) {}
    record Row(UUID bar,UUID instrument,UUID coordinate,Instant expiry,Input input,double close,double tick,Double iv,
               Double bid,Double ask,String quoteEvidence,String group,List<Comparison> estimates) {}
    record Score(String model,int valued,int excluded,Double mae,Double rmse,Double meanTicks,Double meanIvError,
                 Double meanVegaScaled,int paired,Double within) {}
    record CalibrationRun(String family,String partition,Instant expiry,Calibration.Fit fit) {}
    record Cut(UUID logical,UUID revision,Instant at,String status,String surface,List<Row> observations,
               List<Score> comparison,List<ShapeChecks.Diagnostic> shape,List<CalibrationRun> calibrations,List<Distribution.Law> densities,
               List<Distribution.Local> local,List<ResearchPortfolio.Analysis> packages,
               Reaction.Panel market,List<Verification> checks,Map<String,String> exclusions,
               @JsonInclude(JsonInclude.Include.NON_NULL) AdaptiveStudy.Decision decision) {}
    record Report(String formula,String measure,UUID datasetRevision,Instant knowledge,String policy,
                  Request settings,List<Cut> cuts,long charged,int cached,int evaluations) {}
    private record Cache(Family family,Input input,Parameters law) {}
    private final Map<Cache,Value> prices=new HashMap<>();
    private final Map<UUID,Bucket> byId=new HashMap<>();
    private final Map<Instant,List<HistoryPricing.Chain>> chains=new TreeMap<>();
    private final Map<Instant,String> regimes=new HashMap<>();
    private final Map<String,Instant> ends=new HashMap<>();
    private final Map<Instant,SurfaceHistory.Cut> fits=new HashMap<>();
    final Map<UUID,HistoryPricing.Leg> legs=new HashMap<>();
    final Request settings;
    final HistoryBatch job;
    final PortfolioStudy.Report portfolios;
    private final String policy;
    private final AdaptiveStudy adaptive;
    private final Map<String,long[]> times=new TreeMap<>();
    private final SurfaceHistory.Index quotes;
    private final Reaction reactions;
    private final BrentImpliedVolatilitySolver solver;
    private long work;
    private int count,hits;
    private String exhausted;

    private String formula() {
        if(settings.adaptive()!=null) return "model-study-v4";
        return settings.monitor().isEmpty() ? "model-study-v2" : "model-study-v3";
    }

    private ResearchStudy(HistoryBatch j,List<Bucket> bars,List<HistoryPricing.Chain> pricing,MarketTape.Report tape,
                          AdvancedVolatility.Report advanced,PortfolioStudy.Report portfolios) {
        job=j; settings=j.research(); this.portfolios=portfolios;
        policy=CutIdentity.hash(formula(),settings,job.policy(),job.references().generation());
        check((settings.stress.isEmpty() && settings.overrides.isEmpty()) ||
                portfolios!=null && portfolios.request().scenarios().stream().map(PortfolioScenarios.Path::name)
                        .toList().containsAll(settings.overrides.keySet()),"PORTFOLIO_PATH_REFERENCE");
        for(var b:bars) if(job.policy().pricingFrame().equals(b.frame())) byId.put(b.id(),b);
        for(var chain:pricing) {
            chains.computeIfAbsent(chain.end(),k->new ArrayList<>()).add(chain);
            for(var leg:chain.options()) legs.put(leg.bar(),leg);
        }
        if(advanced!=null && advanced.frame().equals(j.policy().pricingFrame()))
            for(var c:advanced.surfaces()) if(c.fit()!=null && c.fit().valid()) fits.put(c.at(),c);
        if(advanced!=null && advanced.frame().equals(j.policy().pricingFrame())) for(var x:advanced.path())
            if(x.regime()!=null) regimes.put(x.at(),x.regime().regime()+"/"+x.sample().jump().status());
        for(var day:j.references().sessions()) if(!day.knownAt().isAfter(job.knowledge()))
            ends.put(day.segment()+"/"+day.from(),day.to());
        quotes=job.advanced()==null?null:new SurfaceHistory.Index(tape,job.advanced());
        reactions=new Reaction(this,byId.values(),advanced,quotes);
        adaptive=settings.adaptive()==null?null:new AdaptiveStudy(job,byId,advanced);
        var p=job.policy();
        solver=new BrentImpliedVolatilitySolver(p.iterations(),p.tolerance(),p.volMin(),p.volMax(),p.volRadius());
    }
    static Report replay(HistoryBatch job,List<Bucket> bars,List<HistoryPricing.Chain> chains,MarketTape.Report tape,
                         AdvancedVolatility.Report advanced,PortfolioStudy.Report portfolios) {
        if(job.research()==null) return null;
        var e=new ResearchStudy(job,bars,chains,tape,advanced,portfolios);
        var results=new ArrayList<Cut>();
        long bytes=HistoryWorker.bytes(e.settings).length;
        for(var t:e.settings.cuts) {
            var c=e.at(t);
            e.requireBudget();
            bytes+=HistoryWorker.bytes(c).length;
            check(bytes<=e.settings.limits.bytes,"MODEL_OUTPUT_LIMIT");
            results.add(c);
        }
        var report=new Report(e.formula(),"CONDITIONAL_Q_AND_SEPARATE_DESCRIPTIVE/"+job.view(),
                job.revisionId(),job.knowledge(),e.policy,e.settings,List.copyOf(results),e.work,e.hits,e.prices.size());
        check(HistoryWorker.bytes(report).length<=e.settings.limits.bytes,"MODEL_OUTPUT_LIMIT");
        // Wall time is diagnostic. Never put it into a financial identity or deterministic replay payload.
        e.times.forEach((family,cost)->LOG.info("history study={} family={} invocations={} elapsedNs={}",
                e.policy,family,cost[0],cost[1]));
        return report;
    }
    // Family-level numerical abstention can catch an exception. Budget failure
    // is job-wide: retain its first cause through to the command quarantine.
    private void requireBudget() {
        if (exhausted != null) throw new IllegalArgumentException(exhausted);
    }
    void debit(long cost) {
        requireBudget();
        if(cost<0 || cost>settings.limits.work-work) {
            exhausted="MODEL_WORK_LIMIT";
            throw new IllegalArgumentException(exhausted);
        }
        work+=cost;
    }
    static boolean stochastic(Family f) { return f.name().endsWith("_MC"); }
    private long cost(Family f) { return cost(settings,f); }
    static long fitUnits(Calibration.Policy p) { return p.starts()*(1L+7L*p.iterations())+8; }

    static long cost(Request request,Family f) {
        if(stochastic(f)) {
            var mc=request.mc;
            return (mc.antithetic()?2L:1)*mc.samples()*(1L+mc.steps());
        }
        var b=request.budget;
        return switch(f) {
            case HESTON,BATES,KOU -> 2L*b.panels()+1;
            case CRR -> 1L*b.steps()*b.steps();
            case MERTON -> b.poissonTerms();
            default -> 1;
        };
    }
    Value value(Family f,Input i,Parameters p) {
        p=p.forFamily(f);
        var key=new Cache(f,i,p);
        var prior=prices.get(key);
        if(prior!=null) { hits++; return prior; }
        debit(cost(f));
        var v=evaluate(f,i,p,settings.budget);
        if(prices.size()>=settings.limits.cache) {
            exhausted="MODEL_CACHE_LIMIT";
            throw new IllegalArgumentException(exhausted);
        }
        prices.put(key,v);
        return v;
    }
    Simulation.Estimate simulate(Family f,List<Simulation.Contract> contracts,List<Simulation.Cash> dividends) {
        var mc=settings.mc;
        long t=contracts.stream().map(a->a.input().time()).distinct().count()+dividends.size();
        debit((mc.antithetic()?2L:1)*mc.samples()*(t*mc.steps()+contracts.size()));
        return Simulation.simulate(contracts,f,settings.law.forFamily(f),mc,dividends);
    }
    private static Comparison failed(String model,String reason) {
        return new Comparison(model,reason,null,null,null,null,null,null,null,null,0,null);
    }
    private Comparison compare(String name,Calibration.Datum d,Double iv,Value v,Simulation.Estimate mc) {
        double e=v.price()-d.close();
        var inv=solver.solve(d.input(),v.price());
        boolean quote=d.bid()!=null && d.ask()>d.bid();
        return new Comparison(name,v.diagnostic(),v.price(),e,e/d.tick(),
                inv.isSuccess() && iv!=null?inv.impliedVolatility()-iv:null,
                d.vega()>0?abs(e)/d.vega():null,quote?e/(d.ask()-d.bid()):null,
                quote?v.price()>=d.bid() && v.price()<=d.ask():null,v.error(),v.terms(),mc);
    }
    private void record(String method,long start) {
        var sample=times.computeIfAbsent(method,k->new long[2]);
        sample[0]++;
        sample[1]+=System.nanoTime()-start;
    }
    private Comparison model(Family family,Calibration.Datum d,Double iv,List<Simulation.Cash> dividends,Parameters law) {
        String name=dividends.isEmpty()?family.name():"CASH_GBM_MC";
        long started=adaptive==null?0:System.nanoTime();
        try {
            Simulation.Estimate mc=null;
            Value v;
            if(stochastic(family)) {
                mc=simulate(family,List.of(new Simulation.Contract(d.input(),1)),dividends);
                v=new Value(mc.price(),mc.error(),mc.paths(),mc.method());
            } else v=value(family,d.input(),law);
            return compare(name,d,iv,v,mc);
        } catch(IllegalArgumentException | ArithmeticException e) { return failed(name,e.getMessage()); }
        finally { if(adaptive!=null) record(name,started); }
    }
    private void fit(boolean h,Instant at,Instant expiry,List<Calibration.Datum> data,String split,List<CalibrationRun> out) {
        var p=settings.fitting;
        var train=new ArrayList<Calibration.Datum>();
        var test=new ArrayList<Calibration.Datum>();
        var strikes=data.stream().map(d->d.input().strike()).distinct().sorted().toList();
        double far=data.stream().mapToDouble(d->d.input().time()).max().orElse(0);
        for(var d:data) {
            boolean held=switch(split) {
                case "STRIKE" -> d.input().strike()==strikes.get(strikes.size()/2);
                case "MATURITY" -> d.input().time()==far;
                default -> false;
            };
            (held?test:train).add(d);
        }
        var family=h?Family.HESTON:Family.SABR;
        debit((long)data.size()*fitUnits(p)*cost(family));
        // Keep held strike and tenor audits on the original independent starts.
        var seed=adaptive!=null && split.equals("FULL")?adaptive.seed(family,expiry,at):settings.law;
        long started=adaptive==null?0:System.nanoTime();
        out.add(new CalibrationRun(h?"HESTON":"SABR",split,expiry,
                Calibration.fit(h,seed,settings.budget,p,train,test)));
        if(adaptive!=null) record(h?"FIT_HESTON":"FIT_SABR",started);
    }
    private void verify(List<Verification> out,UUID bar,Input i) {
        var v=settings.validation;
        for(var family:List.of(Family.ANALYTIC,Family.HESTON,Family.MERTON)) {
            if(!settings.families.contains(family)) continue;
            debit(cost(family)*(family==Family.MERTON?2L*(v.panels+6):26));
            try {
                var coarse=GeneratorCheck.test(i,family,settings.law,settings.budget,v.step,v.panels);
                var fine=GeneratorCheck.test(i,family,settings.law,settings.budget,v.step/2,v.panels);
                out.add(new Verification(bar,family,abs(fine.residual())<=abs(coarse.residual())?
                        "REFINING":"STEP_SENSITIVE",coarse,fine));
            } catch(IllegalArgumentException | ArithmeticException e) {
                out.add(new Verification(bar,family,e.getMessage(),null,null));
            }
        }
    }
    private Cut at(Instant at) {
        var logical=CutIdentity.id(job.series(),"model-cut",at,job.policy().pricingFrame());
        var excluded=new TreeMap<String,String>();
        var surface=fits.get(at);
        if(adaptive!=null) adaptive.begin(at,chains.getOrDefault(at,List.of()),surface);
        String restriction=adaptive==null?null:adaptive.restriction();
        if(restriction!=null) {
            surface=null;
            excluded.put("SELECTION",restriction);
        }
        var slices=new TreeMap<Instant,SmileCalibration.Curve>();
        var densities=new ArrayList<Distribution.Law>();
        var local=new ArrayList<Distribution.Local>();
        var observations=new ArrayList<Row>();
        var checks=new ArrayList<Verification>();
        var calibrated=new ArrayList<CalibrationRun>();
        var pooled=new ArrayList<Calibration.Datum>();
        var seen=new HashSet<UUID>();
        String reference=null;
        if(surface!=null) {
            reference=CutIdentity.hash("surface-fit-v1",at,surface.lineage(),job.advanced().fit(),surface.fit());
            for(var c:surface.fit().curves()) slices.put(c.data().expiry(),c);
        }
        boolean authorized=!settings.known.isAfter(at) && !settings.known.isAfter(job.knowledge());
        SmileCalibration.Curve previous=null;
        boolean allowed=authorized && restriction==null;
        if(allowed) for(var chain:chains.getOrDefault(at,List.of())) {
            var c=slices.get(chain.expiry());
            if(chain.options().isEmpty()) { excluded.put(chain.expiry().toString(),chain.status()); previous=null; continue; }
            if(c!=null && settings.recovery!=null && c.ssvi().valid()) {
                var ticks=chain.options().stream().map(l->byId.get(l.bar()).contract().tickSize()).distinct().toList();
                if(ticks.size()!=1 || ticks.getFirst()==null) {
                    excluded.put("DENSITY/"+chain.expiry(),"INCONSISTENT_TICK");
                    previous=null;
                } else {
                    double tick=ticks.getFirst().doubleValue();
                    var p=settings.recovery;
                    densities.add(Distribution.law(c.data(),c.ssvi().parameters(),tick,p));
                    if(previous!=null) {
                        debit(5L*p.steps()*p.cells());
                        local.add(Distribution.local(previous.data(),previous.ssvi().parameters(),c.data(),c.ssvi().parameters(),p));
                    }
                    previous=c;
                }
            } else previous=null;
            var sample=new ArrayList<Calibration.Datum>();
            for(var l:chain.options()) {
                var b=byId.get(l.bar());
                var id=b.contract().canonicalId();
                if(!settings.instruments.isEmpty() && !settings.instruments.contains(id)) continue;
                check(++count<=settings.limits.observations,"MODEL_OBSERVATION_LIMIT");
                seen.add(id);
                if(b.contract().tickSize()==null || !b.usable() || l.input()==null) {
                    excluded.put(id.toString(),"UNQUALIFIED_INPUT"); continue;
                }
                var i=l.input();
                if(settings.validation!=null && id.equals(settings.validation.instrument)) verify(checks,b.id(),i);
                double tick=b.contract().tickSize().doubleValue(),market=b.close().doubleValue();
                Double iv=l.iv().isSuccess()?l.iv().impliedVolatility():null;
                var point=quotes==null?null:quotes.get(b);
                if(point!=null && point.known().isAfter(job.knowledge())) point=null;
                Double bid=point==null?null:point.band().bestBid().doubleValue();
                Double ask=point==null?null:point.band().bestAsk().doubleValue();
                var d=new Calibration.Datum(i,market,tick,iv==null?0:BlackScholesFormula.prepare(i).vega(iv),bid,ask);
                if(iv!=null && iv>0) sample.add(d);
                var list=new ArrayList<Comparison>();
                for(var f:settings.families) {
                    var law=adaptive==null?settings.law:adaptive.parameters(f,chain.expiry(),at);
                    list.add(law==null?failed(f.name(),adaptive.reason(f)):model(f,d,iv,List.of(),law));
                }
                if(!settings.cash.isEmpty()) {
                    var drops=new ArrayList<Simulation.Cash>();
                    boolean pending=false;
                    for(var a:settings.cash) if(a.underlying.equals(b.contract().underlyingId()) &&
                            a.ex.isAfter(at) && !a.ex.isAfter(chain.expiry())) {
                        if(a.known.isAfter(at) || a.ex.equals(chain.expiry())) pending=true;
                        else drops.add(new Simulation.Cash(HistoryPricing.years(at,a.ex),a.amount));
                    }
                    if(pending || drops.isEmpty()) list.add(failed("CASH_GBM_MC","NO_QUALIFIED_CASH"));
                    else list.add(model(Family.GBM_MC,d,iv,drops,settings.law));
                }
                if(c!=null) for(boolean joint:new boolean[]{false,true}) {
                    var fit=joint?c.ssvi():c.svi();
                    String name=joint?"SSVI":"SVI";
                    double k=l.logMoneyness();
                    if(!fit.valid() || k<c.data().nodes().getFirst().k() || k>c.data().nodes().getLast().k()) {
                        list.add(failed(name,"FIT_OR_SUPPORT")); continue;
                    }
                    double price=analytic(i,sqrt(fit.parameters().at(k)/i.time()));
                    list.add(compare(name,d,iv,new Value(price,0,fit.iterations(),"FITTED_COMPARISON"),null));
                }
                double dist=(forward(i)-i.strike())*(i.call()?1:-1);
                var sessionEnd=ends.get(b.contract().segment()+"/"+b.session());
                boolean released=settings.releases.stream().anyMatch(e->!e.approved().isAfter(at) &&
                        !e.publication().isBefore(b.session()));
                String group=(abs(dist)<=tick?"AT_FORWARD":dist>0?"ITM":"OTM")+"/"+(bid==null?"CLOSE":"BOOK")+
                        "/"+(b.start().equals(b.session())?"OPEN":at.equals(sessionEnd)?"CLOSE":"INTERIOR")+
                        "/"+(b.expiry().equals(sessionEnd)?"EXPIRY":"NONFINAL")+
                        "/"+(released?"RELEASE_KNOWN":"NO_RELEASE_EVIDENCE")+"/"+
                        (adaptive==null?regimes.getOrDefault(at,"UNCLASSIFIED"):adaptive.classification());
                if(adaptive!=null) group=adaptive.group(l,group);
                observations.add(new Row(l.bar(),id,i.model()==com.qfae.pricing.model.PricingModelType.BLACK_76?
                        chain.future():chain.spot(),chain.expiry(),i,market,tick,iv,bid,ask,
                        point==null?null:point.id(),group,List.copyOf(list)));
            }
            if(settings.fitting!=null && !sample.isEmpty()) {
                if(settings.families.contains(Family.SABR) && (adaptive==null || adaptive.fitDue(Family.SABR))) for(String split:List.of("FULL","STRIKE"))
                    fit(false,at,chain.expiry(),sample,split,calibrated);
                pooled.addAll(sample);
            }
        }
        if(allowed && !pooled.isEmpty() && settings.families.contains(Family.HESTON)
                && (adaptive==null || adaptive.fitDue(Family.HESTON)))
            for(String split:List.of("FULL","STRIKE","MATURITY")) fit(true,at,null,pooled,split,calibrated);
        if(allowed && settings.validation!=null && checks.isEmpty())
            excluded.put("GENERATOR","NO_MATCHING_VALIDATION_INPUT");
        if(allowed) for(var id:settings.instruments) if(!seen.contains(id)) excluded.put(id.toString(),"NO_CHAIN");
        var packages=allowed?ResearchPortfolio.at(this,at):List.<ResearchPortfolio.Analysis>of();
        var panel=allowed?reactions.at(at,chains.getOrDefault(at,List.of())):null;
        String status=!authorized?"PARAMETERS_NOT_AVAILABLE":restriction!=null?"WITHHELD":observations.isEmpty()?"NO_ELIGIBLE_OPTIONS":"RESEARCH_ONLY";
        var revision=CutIdentity.id(logical,policy,job.revisionId(),job.cause(),job.knowledge(),reference,status,
                observations,calibrated,densities,local,packages,panel,checks,excluded);
        var shape=ShapeChecks.of(observations,settings.budget.precision());
        var decision=adaptive==null?null:adaptive.decide(at,observations,shape,calibrated,policy,authorized);
        if(decision!=null) revision=CutIdentity.id(revision,decision);
        return new Cut(logical,revision,at,status,reference,List.copyOf(observations),scores(observations),shape,
                List.copyOf(calibrated),List.copyOf(densities),List.copyOf(local),packages,panel,List.copyOf(checks),excluded,decision);
    }
    private static List<Score> scores(List<Row> rows) {
        var grouped=new TreeMap<String,List<Comparison>>();
        for(var r:rows) for(var c:r.estimates) grouped.computeIfAbsent(c.model,k->new ArrayList<>()).add(c);
        var out=new ArrayList<Score>();
        grouped.forEach((key,values)->{
            double abs=0,sq=0,tick=0,vol=0,weighted=0;
            int n=0,paired=0,inside=0,iv=0,v=0;
            for(var c:values) if(c.price!=null) {
                n++; abs+=abs(c.residual); sq+=c.residual*c.residual; tick+=abs(c.ticks);
                if(c.volResidual!=null) { vol+=abs(c.volResidual); iv++; }
                if(c.vegaScaled!=null) { weighted+=c.vegaScaled; v++; }
                if(c.inside!=null) { paired++; if(c.inside) inside++; }
            }
            out.add(new Score(key,n,rows.size()-n,n>0?abs/n:null,n>0?sqrt(sq/n):null,
                    n>0?tick/n:null,iv>0?vol/iv:null,v>0?weighted/v:null,paired,paired>0?(double)inside/paired:null));
        });
        return List.copyOf(out);
    }
}
