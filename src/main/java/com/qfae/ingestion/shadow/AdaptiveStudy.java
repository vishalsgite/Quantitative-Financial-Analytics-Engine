package com.qfae.ingestion.shadow;

import com.qfae.pricing.research.Calibration;
import java.time.*;
import java.util.*;
import static java.lang.Math.*;
import static com.qfae.pricing.research.Models.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.ResearchStudy.*;

/**
 * Revision-local historical close study. The current cut contributes to subsequent comparisons
 * only. Neither the incumbent nor a calibration can cross a missing prefix, job or authority.
 */
final class AdaptiveStudy {
    private static final String BASE="ANALYTIC";
    enum Limit { HALT, AUCTION, REOPENING_UNCONFIRMED, SUSPECT_FEED, PROVIDER_CHANGE, TERMS_CHANGE, CONFLICT }
    record Restriction(Instant from, Instant until, Instant known, Limit reason, String evidence) {
        Restriction {
            check(from!=null && until!=null && from.isBefore(until) && known!=null && reason!=null
                    && Portfolio.label(evidence),"SELECTION_RESTRICTION");
        }
    }
    // The original approval binds these dates, evidence identifiers and laws together. No fitted
    // parameters may come from a later market window or be inferred from a current premium.
    record Law(String evidence, Instant trainedThrough, Instant validUntil) {
        Law {
            check(Portfolio.label(evidence) && trainedThrough!=null && validUntil!=null
                    && trainedThrough.isBefore(validUntil),"PARAMETER_EVIDENCE");
        }
    }
    record Policy(String version, Map<Family,Law> independent, List<Restriction> restrictions,
                  int minPopulation, int historyCuts, int persistence, int maxFamilyWork, double minImprovement,
                  double switchingCost, double maxError, double maxDisagreement, double maxNumerical,
                  double maxSpreadTicks, boolean requireBook, double wingLogK, long nearExpiryMs,
                  long refitMs, long fitLifetimeMs, double maxHeldRmse, double maxInfluence) {
        Policy {
            independent=Collections.unmodifiableMap(new TreeMap<>(independent));
            restrictions=List.copyOf(restrictions);
            check("adaptive-close-v1".equals(version) && restrictions.size()<=256 && minPopulation>=2 &&
                    minPopulation<=4096 && maxFamilyWork>0 && historyCuts>=1 && historyCuts<=256 && persistence>=2 && persistence<=256
                    && minImprovement>=0 && switchingCost>=0 && maxError>0 && maxDisagreement>0
                    && maxNumerical>0 && maxSpreadTicks>0 && wingLogK>0 && nearExpiryMs>0 && refitMs>0
                    && fitLifetimeMs>0 && maxHeldRmse>0 && maxInfluence>0 &&
                    Double.isFinite(minImprovement+switchingCost+maxError+maxDisagreement+maxNumerical+
                            maxSpreadTicks+wingLogK+maxHeldRmse+maxInfluence),"SELECTION_POLICY");
            check(!independent.containsValue(null),"PARAMETER_EVIDENCE");
        }
    }
    record Regime(String level, String motion, String jump, int cluster, int persistence, boolean illiquid,
                  Map<Instant,String> atm, List<String> signals, String restriction, String data, String support) {}
    record Validation(String parameter, String applicability, String eligibility, int observations,
                      Double rmse, Double worstGroup, Double maxError) {}
    record Schedule(long priceBound, long fitBound, String valuation, String fitting, Map<Instant,Instant> warmStart) {}
    record Decision(String version, String question, String availability, Instant economicCut, Instant asKnown,
                    Instant scoredThrough, String method, String reason, String previousMethod, String challenger,
                    int streak, Regime regime, ModelComparison.Table scores, ModelComparison.Table applicable,
                    Map<String,Validation> candidates, int required, Map<UUID,String> unavailable,
                    Double maxDisagreement, String calibration, Map<String,Schedule> schedule,
                    String evidence, UUID predecessor, UUID revision) {}

    private record FitKey(Family family, Instant expiry) {}
    private record Fitted(Instant at, Parameters parameters) {}
    private record Period(Instant at, Map<String,ModelComparison.Column> scores) {}
    private record Loss(int n, double rmse, double worstGroup, double largest) {}
    private final Policy policy;
    private final HistoryBatch job;
    private final Request request;
    private final Map<UUID,HistoryAnalytics.Bucket> bars;
    private final Map<Instant,AdvancedVolatility.Path> paths=new HashMap<>();
    private final Map<String,NavigableSet<Instant>> calendar;
    private final Map<Instant,Set<UUID>> roster=new HashMap<>();
    private Set<UUID> required;
    private final Set<Instant> contaminated=new HashSet<>();
    private int quarantineWindows;
    private final Map<FitKey,Fitted> fits=new HashMap<>();
    private final Deque<Period> prior=new ArrayDeque<>();
    private Instant lastFit;
    private Decision previous;
    private Regime regime;
    private String scope;
    private boolean refit;
    private final Map<Family,Schedule> scheduling=new EnumMap<>(Family.class);
    private final Map<String,String> reasons=new TreeMap<>(), parameters=new TreeMap<>();
    private final Map<String,Set<String>> hashes=new TreeMap<>();

    AdaptiveStudy(HistoryBatch job, Map<UUID,HistoryAnalytics.Bucket> bars, AdvancedVolatility.Report advanced) {
        this.job=job;
        this.bars=bars;
        calendar=AdvancedVolatility.calendar(job);
        request=job.research();
        // A constituent with no proof pages yields no bucket at all. Inventory the approved
        // session pins before looking at surviving prices, including truncated final periods.
        var cuts=new TreeSet<>(request.cuts());
        var width=CanonicalObservation.Candle.nominalSeconds(job.policy().pricingFrame());
        for(var slice:job.slices()) {
            var pin=slice.pin();
            if(pin.contract().product()!=CanonicalObservation.Product.OPTION) continue;
            for(var at:cuts.subSet(pin.opening(),false,pin.closing(),true)) {
                var offset=Duration.between(pin.opening(),at);
                if(at.equals(pin.closing()) || offset.getNano()==0 && offset.getSeconds()%width==0)
                    roster.computeIfAbsent(at,k->new TreeSet<>()).add(pin.contract().canonicalId());
            }
        }
        policy=request.adaptive();
        check(request.families().contains(Family.ANALYTIC) && request.families().containsAll(policy.independent.keySet())
                && policy.independent.values().stream().noneMatch(l->l.trainedThrough.isAfter(request.known())),
                "SELECTION_PARAMETERS");
        // Requested cuts can be sparse. A restriction in the observed prefix matters even if
        // the caller never asked for a valuation during the interruption.
        if(advanced!=null && advanced.frame().equals(job.policy().pricingFrame())) {
            int remaining=0;
            for(var path:advanced.path()) {
                paths.put(path.at(),path);
                if(restriction(bars.get(path.bar()).start(),path.at())!=null)
                    remaining=2*job.advanced().rules().window()+1;
                if(remaining>0) {
                    contaminated.add(path.at());
                    remaining--;
                }
            }
        }
    }

    private String restriction(Instant start, Instant at) {
        for(var r:policy.restrictions) if(!r.known.isAfter(job.knowledge())
                && r.from.isBefore(at) && r.until.isAfter(start)) return r.reason.name();
        return null;
    }

    String restriction() { return regime.restriction; }
    String classification() { return regime.level+"/"+regime.jump; }

    void begin(Instant at, List<HistoryPricing.Chain> chains, SurfaceHistory.Cut surface) {
        reasons.clear();
        parameters.clear();
        hashes.clear();
        var path=paths.get(at);
        var state=path==null?null:path.regime();
        var start=path==null?at:bars.get(path.bar()).start();
        var changes=new TreeMap<Instant,String>();
        if(surface!=null) for(var m:surface.movements()) if(m.atm()!=null)
            changes.put(m.expiry(),m.atm().state());
        if(path==null && !chains.isEmpty() && bars.containsKey(chains.getFirst().spot()))
            start=bars.get(chains.getFirst().spot()).start();
        String restricted=restriction(start,at);
        var old=previous==null?null:paths.get(previous.economicCut);
        boolean linked=old!=null && path!=null && AdvancedVolatility.adjacent(bars.get(path.bar()),bars.get(old.bar()),calendar);
        var source=new TreeMap<UUID,String>();
        boolean complete=!chains.isEmpty();
        for(var c:chains) {
            if(c.options().isEmpty()) { complete=false; continue; }
            for(var leg:c.options()) {
                var b=bars.get(leg.bar());
                if(!request.instruments().isEmpty() && !request.instruments().contains(b.contract().canonicalId())) continue;
                linked&=b.previousClose()!=null;
                var coord=bars.get(leg.input().model()==com.qfae.pricing.model.PricingModelType.BLACK_76?
                        c.future():c.spot());
                linked&=coord.previousClose()!=null;
                source.put(b.contract().canonicalId(),CutIdentity.hash(b.source(),b.contract(),b.expiry(),
                        coord.contract(),coord.source(),leg.input().model()));
            }
        }
        required=request.instruments().isEmpty()?roster.getOrDefault(at,Set.of()):new TreeSet<>(request.instruments());
        complete&=!source.isEmpty() && source.keySet().equals(required);
        String newScope=CutIdentity.hash(source);
        var signals=new TreeSet<String>();
        if(path!=null && path.overnight()!=null) signals.add("OVERNIGHT_COMPONENT");
        if(path!=null && bars.get(path.bar()).start().equals(bars.get(path.bar()).session())) signals.add("SESSION_OPEN");
        if(path!=null && request.releases().stream().anyMatch(e->!e.approved().isAfter(at)
                && !e.publication().isBefore(bars.get(path.bar()).session()))) signals.add("APPROVED_EVENT_WINDOW");
        if(chains.stream().anyMatch(c->c.expiry().isAfter(at) && elapsed(at,c.expiry())<=policy.nearExpiryMs))
            signals.add("NEAR_EXPIRY");
        // A restriction cannot add positive market evidence. Do not carry its returns
        // into the next regime or use it as a signal to turn on a jump model.
        if(restricted!=null || !complete || previous!=null && (!linked || !newScope.equals(scope)))
            quarantineWindows=job.advanced()==null?1:2*job.advanced().rules().window()+1;
        if(quarantineWindows>0 || contaminated.contains(at)) {
            signals.add("DISCONTINUITY_WARMUP");
            if(quarantineWindows>0) quarantineWindows--;
            state=null;
            changes.clear();
        }
        var jump=state==null?null:path.sample().jump();
        if(state!=null) {
            if(state.jumpDominated()) signals.add("JUMP_VARIATION_DOMINANT");
            if(jump.cluster()>1) signals.add("REPEATED_JUMP");
            if(path.realized().persistence()>=policy.persistence) signals.add("PERSISTENT_"+path.realized().state());
            for(var move:changes.values()) signals.add("ATM_IV_"+move);
            if(surface!=null) for(var m:surface.movements()) {
                if(m.slope()!=null) signals.add("SKEW_"+m.slope().state());
                if(m.curvature()!=null) signals.add("CURVATURE_"+m.curvature().state());
            }
        }
        regime=new Regime(state==null?"UNKNOWN":state.regime(),state==null?"UNKNOWN":path.realized().state(),
                jump==null?"UNKNOWN":jump.status(),jump==null?0:jump.cluster(),state==null?0:state.persistence(),
                path!=null && path.regime()!=null && path.regime().illiquid(),changes,List.copyOf(signals),restricted,
                !complete?"INCOMPLETE_CHAIN":path==null?"NO_ALIGNED_VARIATION":path.status(),newScope);
        if(previous==null || !linked || !newScope.equals(scope) || restricted!=null || !complete ||
                previous.regime.restriction!=null || previous.regime.illiquid) reset();
        // Model performance is local to the regime. A discontinuity never earns persistence.
        if(previous!=null && (!previous.regime.level.equals(regime.level) ||
                !previous.regime.jump.equals(regime.jump))) reset();
        scope=newScope;
        refit=request.fitting()!=null && restricted==null && complete && !regime.illiquid &&
                !signals.contains("DISCONTINUITY_WARMUP") && (lastFit==null || elapsed(lastFit,at)>=policy.refitMs);
        if(refit) lastFit=at;
        scheduling.clear();
        // Worst-case uncached work is a deterministic admission control. The existing
        // command-wide debit, cache and payload limits remain hard failure boundaries.
        for(var f:request.families()) {
            long price=ResearchStudy.cost(request,f)*required.size();
            String excluded=exclusion(f);
            if(excluded==null && price>policy.maxFamilyWork) excluded="FAMILY_WORK_LIMIT";
            boolean fitFamily=f==Family.SABR || f==Family.HESTON;
            long fit=request.fitting()!=null && fitFamily?
                    price*(f==Family.HESTON?3:2)*ResearchStudy.fitUnits(request.fitting()):0;
            String status=!fitFamily || request.fitting()==null?"NOT_REQUESTED":
                    excluded!=null?excluded:!refit?"CADENCE":
                    fit+price>policy.maxFamilyWork?"FIT_WORK_LIMIT":"SCHEDULED";
            scheduling.put(f,new Schedule(price,fit,excluded==null?"ADMITTED":excluded,status,new TreeMap<>()));
        }
    }

    private static long elapsed(Instant from, Instant to) {
        var duration=Duration.between(from,to);
        return duration.getSeconds()>=Long.MAX_VALUE/1000?Long.MAX_VALUE:duration.toMillis();
    }

    private void reset() {
        fits.clear();
        prior.clear();
        lastFit=null;
    }

    String group(HistoryPricing.Leg leg, String existing) {
        String wing=abs(leg.logMoneyness())>=policy.wingLogK?"WING":"BODY";
        String tenor=leg.input().time()*365*86400000<=policy.nearExpiryMs?"NEAR":"DEFERRED";
        return existing+"/"+wing+"/"+tenor;
    }

    boolean fitDue(Family f) { return scheduling.get(f).fitting.equals("SCHEDULED"); }

    Parameters seed(Family family, Instant expiry, Instant at) {
        var priorFit=fits.get(new FitKey(family,expiry));
        if(priorFit==null || !priorFit.at.isBefore(at) || elapsed(priorFit.at,at)>=policy.fitLifetimeMs)
            return request.law();
        // The joint fit is keyed by its valuation time. Single-expiry fits use actual maturity.
        scheduling.get(family).warmStart.put(expiry==null?at:expiry,priorFit.at);
        return priorFit.parameters;
    }

    private boolean volatility() {
        return switch(regime.level) {
            case "ELEVATED","EXTREME" -> true;
            default -> Set.of("SURGE","CRUSH","EXPANSION","CONTRACTION").contains(regime.motion)
                    || regime.atm.values().stream().anyMatch(v->"CRUSH".equals(v) || "SURGE".equals(v));
        };
    }

    // Independent numerical verification and simulation are not candidate valuation laws.
    private static boolean diagnostic(Family family) {
        return family==Family.CRR || stochastic(family);
    }

    private String exclusion(Family family) {
        if(regime.restriction!=null) return regime.restriction;
        if(regime.illiquid) return "LIQUIDITY_DROUGHT";
        if(regime.data.equals("INCOMPLETE_CHAIN")) return regime.data;
        if(family==Family.ANALYTIC || diagnostic(family)) return null;
        if(regime.level.equals("UNKNOWN")) return "INSUFFICIENT_REGIME";
        boolean jump=regime.cluster>0;
        return switch(family) {
            case HESTON -> volatility()?null:"NO_VARIANCE_SIGNAL";
            case MERTON,KOU -> jump?null:"NO_JUMP_SIGNAL";
            case BATES -> jump && volatility()?null:"NO_JOINT_SIGNAL";
            case SABR -> null;
            default -> "QUESTION_MISMATCH";
        };
    }

    Parameters parameters(Family family, Instant expiry, Instant at) {
        String status=scheduling.get(family).valuation;
        String reason="ADMITTED".equals(status)?null:status;
        Parameters result=null;
        if(reason==null && diagnostic(family)) return request.law();
        var proof=policy.independent.get(family);
        if(reason==null && request.fitting()!=null && (family==Family.SABR || family==Family.HESTON)) {
            var fitted=fits.get(new FitKey(family,family==Family.SABR?expiry:null));
            if(fitted==null || !fitted.at.isBefore(at)) reason="CALIBRATION_UNAVAILABLE";
            else if(elapsed(fitted.at,at)>=policy.fitLifetimeMs) reason="STALE_CALIBRATION";
            else result=fitted.parameters;
        } else if(reason==null) {
            if(proof==null) reason="NO_INDEPENDENT_LAW";
            else if(!proof.trainedThrough.isBefore(at) || !request.known().isBefore(at)) reason="IN_SAMPLE";
            else if(!at.isBefore(proof.validUntil)) reason="STALE_PARAMETERS";
            else result=request.law().forFamily(family);
        }
        if(reason!=null) reasons.putIfAbsent(family.name(),reason);
        else hashes.computeIfAbsent(family.name(),k->new TreeSet<>()).add(CutIdentity.hash(expiry,result,proof));
        return result;
    }
    String reason(Family f) { return reasons.get(f.name()); }

    private void retain(List<CalibrationRun> runs, Instant at) {
        if(!refit) return;
        fits.clear();
        var grouped=new HashMap<FitKey,Map<String,Calibration.Fit>>();
        for(var run:runs) {
            var key=new FitKey(Family.valueOf(run.family()),run.expiry());
            grouped.computeIfAbsent(key,k->new HashMap<>()).put(run.partition(),run.fit());
        }
        grouped.forEach((key,parts)->{
            var full=parts.get("FULL");
            boolean h=key.family==Family.HESTON;
            if(full==null || !parts.containsKey("STRIKE") || h && !parts.containsKey("MATURITY")) return;
            for(var fit:parts.values()) if(!"LOCAL_FIT".equals(fit.status()) || fit.influence()==null ||
                    !(fit.influence()<=policy.maxInfluence) || fit.held()>0 &&
                    (fit.heldRmse()==null || !(fit.heldRmse()<=policy.maxHeldRmse))) return;
            var p=full.parameters();
            var s=request.law().sabr();
            var fitted=h?new Parameters(0,new Heston(p.get(0),p.get(1),p.get(2),p.get(3),p.get(4)),null,null,null):
                    new Parameters(0,null,null,null,new Sabr(p.get(0),p.get(1),p.get(2),p.get(3),s.maxAbsLogK(),s.maxNuRootT()));
            fits.put(key,new Fitted(at,fitted));
        });
    }

    private String financial(ModelComparison.Column col, ShapeChecks.Diagnostic shape, int size) {
        if(col.own().n()!=size || size==0) return "PARTIAL_SUPPORT";
        if(col.own().maxNumerical()==null || col.own().maxNumerical()>policy.maxNumerical)
            return "NUMERICAL_LIMIT";
        if(shape==null || shape.prices()!=size || shape.bounds()>0 || shape.invalidVerticals()>0 ||
                shape.invalidButterflies()>0 || shape.decreasingVariance()>0 ||
                shape.worstParity()!=null && shape.worstParity()>request.budget().precision()) return "SHAPE_FAILURE";
        return null;
    }

    private Loss loss(String name) {
        int n=0;
        double rms=0, worst=0, largest=0;
        for(var p:prior) {
            var c=p.scores.get(name);
            if(c==null) return null;
            var e=c.own();
            int total=n+e.n();
            rms=hypot(rms*sqrt((double)n/total),e.rmse()*sqrt((double)e.n()/total));
            n=total;
            largest=max(largest,e.maxError());
            for(var group:c.byGroup().values()) worst=max(worst,group.rmse());
        }
        return n==0?null:new Loss(n,rms,worst,largest);
    }

    private record Choice(String method, String reason, String challenger, int streak) {}

    private Choice choose(Map<String,Loss> qualified, String blocked) {
        if(blocked!=null) return new Choice(null,blocked,null,0);
        if(prior.size()<policy.historyCuts || !qualified.containsKey(BASE))
            return new Choice(BASE,"BASELINE_FALLBACK_INSUFFICIENT_HISTORY",null,0);
        var baseline=qualified.get(BASE);
        if(baseline.largest>policy.maxError) return new Choice(null,"HOLDOUT_ERROR",null,0);
        String old=previous.method;
        if(old==null || !qualified.containsKey(old) || qualified.get(old).largest>policy.maxError ||
                qualified.get(old).worstGroup>baseline.worstGroup ||
                qualified.get(old).largest>baseline.largest) old=BASE;
        var pool=new ArrayList<String>();
        for(var entry:qualified.entrySet()) {
            var loss=entry.getValue();
            if(loss.largest<=policy.maxError && loss.worstGroup<=baseline.worstGroup &&
                    loss.largest<=baseline.largest) pool.add(entry.getKey());
        }
        pool.sort(Comparator.<String>comparingDouble(k->qualified.get(k).rmse).thenComparing(Comparator.naturalOrder()));
        if(pool.size()==1) return new Choice(BASE,"BASELINE_FALLBACK_NO_SUPPORTED_CHALLENGER",null,0);
        String best=pool.getFirst();
        double margin=qualified.get(pool.get(1)).rmse-qualified.get(best).rmse;
        if(margin<=policy.minImprovement)
            return new Choice(old,"INCONCLUSIVE_RETAIN_VALID_METHOD",null,0);
        if(old.equals(best)) return new Choice(old,"SUPPORTED_INCUMBENT",null,0);
        double improvement=qualified.get(old).rmse-qualified.get(best).rmse;
        // A dense ATM cohort must not compensate for a materially worse wing or right.
        for(var period:prior) {
            var incumbent=period.scores.get(old).byGroup();
            for(var e:period.scores.get(best).byGroup().entrySet()) {
                if(e.getValue().rmse()>incumbent.get(e.getKey()).rmse()+policy.minImprovement)
                    return new Choice(old,"PARTITION_DEGRADATION",null,0);
            }
        }
        if(improvement<=policy.minImprovement+policy.switchingCost)
            return new Choice(old,"INSUFFICIENT_IMPROVEMENT",null,0);
        int count=best.equals(previous.challenger)?previous.streak+1:1;
        if(count<policy.persistence) return new Choice(old,"PERSISTENCE_PENDING",best,count);
        return new Choice(best,"PERSISTENT_HOLDOUT_IMPROVEMENT",null,0);
    }

    Decision decide(Instant at, List<Row> rows, List<ShapeChecks.Diagnostic> checks,
                    List<CalibrationRun> runs, String provenance, boolean authorized) {
        var names=new TreeSet<String>();
        for(var f:request.families()) names.add(f.name());
        for(var row:rows) for(var v:row.estimates()) names.add(v.model());
        var target=CutIdentity.hash("pinned-close",job.series(),job.view(),job.revisionId(),job.knowledge(),
                job.references().generation(),job.policy());
        var table=ModelComparison.evaluate(at,target,rows,names);
        // Supply a second common support table for the actual valuation question. An inapplicable
        // solver, same-cut surface reconstruction or disabled family must not erase its population.
        var applicable=hashes.isEmpty()?null:ModelComparison.evaluate(at,target,rows,hashes.keySet());
        var missing=new TreeMap<UUID,String>();
        String absent=!authorized?"PARAMETERS_NOT_AVAILABLE":
                regime.restriction!=null?regime.restriction:"NO_QUALIFIED_MARK";
        for(var instrument:required) missing.put(instrument,absent);
        for(var row:rows) missing.remove(row.instrument());
        var shapes=new HashMap<String,ShapeChecks.Diagnostic>();
        for(var check:checks) shapes.put(check.family(),check);
        var available=new TreeMap<String,ModelComparison.Column>();
        var qualified=new TreeMap<String,Loss>();
        var candidates=new TreeMap<String,Validation>();
        hashes.forEach((k,set)->parameters.put(k,CutIdentity.hash(k,set)));
        for(String name:names) {
            var col=table.models().get(name);
            boolean diagnostic=!hashes.containsKey(name) && !reasons.containsKey(name);
            String problem=rows.isEmpty()?absent:diagnostic?"DIAGNOSTIC_ONLY":reasons.get(name);
            if(problem==null) problem=financial(col,shapes.get(name),rows.size());
            var loss=loss(name);
            if(problem==null) {
                available.put(name,col);
                if(loss!=null && loss.n>=policy.minPopulation) qualified.put(name,loss);
            }
            String evidence=problem!=null?problem:!qualified.containsKey(name)?"INSUFFICIENT_HISTORY":
                    loss.largest>policy.maxError?"HOLDOUT_ERROR":"FULL_SUPPORT";
            candidates.put(name,new Validation(parameters.get(name),problem==null?"VALUED":problem,evidence,
                    loss==null?0:loss.n,loss==null?null:loss.rmse,loss==null?null:loss.worstGroup,
                    loss==null?null:loss.largest));
        }
        Double disagreement=null;
        boolean wide=false, unsupported=false, incomplete=false;
        for(var row:rows) {
            unsupported|=row.iv()==null;
            incomplete|=row.bid()==null || row.ask()==null;
            wide|=row.ask()!=null && row.bid()!=null &&
                    (row.ask()<=row.bid() || row.ask()-row.bid()>policy.maxSpreadTicks*row.tick());
            var range=row.estimates().stream().filter(c->available.containsKey(c.model()))
                    .mapToDouble(Comparison::price).summaryStatistics();
            if(range.getCount()>1) disagreement=max(disagreement==null?0:disagreement,range.getMax()-range.getMin());
        }
        String block=!authorized?"PARAMETERS_NOT_AVAILABLE":regime.restriction!=null?regime.restriction:
                regime.data.equals("INCOMPLETE_CHAIN") || rows.isEmpty() || !missing.isEmpty()?"INCOMPLETE_CHAIN":
                regime.illiquid?"LIQUIDITY_DROUGHT":wide?"SPREAD_LIMIT":
                policy.requireBook && incomplete?"BOOK_UNAVAILABLE":unsupported?"UNQUALIFIED_MARK":
                !available.containsKey(BASE)?"NO_VALID_BASELINE":
                disagreement!=null && disagreement>policy.maxDisagreement?"MODEL_DISAGREEMENT":null;
        Choice result=choose(qualified,block);
        var through=prior.isEmpty()?null:prior.getLast().at;
        var schedule=new TreeMap<String,Schedule>();
        scheduling.forEach((family,timing)->schedule.put(family.name(),timing));
        if(block==null) {
            prior.addLast(new Period(at,available));
            if(prior.size()>policy.historyCuts) prior.removeFirst();
            retain(runs,at);
        } else reset();
        String scheduling=request.fitting()==null?"SUPPLIED_LAWS":block!=null?"INVALIDATED":
                !refit?"CADENCE":runs.isEmpty()?"NO_APPLICABLE_FIT":fits.isEmpty()?"FIT_UNAVAILABLE":"VALIDATED_FOR_LATER_CUT";
        String evidence=CutIdentity.hash(policy.version,provenance,job.revisionId(),job.predecessor(),job.cause(),
                job.knowledge(),at,scope,table,applicable,missing,candidates,through,regime,scheduling,schedule,result);
        var last=previous==null?null:previous.revision;
        previous=new Decision(policy.version,"CONDITIONAL_EUROPEAN_CLOSE",result.method==null?"WITHHELD":
                "PRIVATE_REPLAY_ONLY",at,job.knowledge(),through,result.method,result.reason,
                previous==null?null:previous.method,result.challenger,result.streak,regime,
                table,applicable,candidates,required.size(),missing,disagreement,scheduling,schedule,
                evidence,last,CutIdentity.id(last,evidence));
        return previous;
    }
}
