package com.qfae.ingestion.shadow;

import com.qfae.pricing.service.PremiumAttribution;
import com.qfae.volatility.implied.PointInTimeIvHistory;
import com.qfae.volatility.implied.SmileCalibration;
import java.time.*;
import java.util.*;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.HistoryAnalytics.Bucket;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.Variation.*;
import static com.qfae.volatility.realized.LogReturnCalculator.logRatio;

/** Isolated revision-local history. A request never mutates the streaming IV store. */
final class AdvancedVolatility {
    private AdvancedVolatility() {}
    enum Premium { CLOSE, PAIRED_BOOK }
    record Request(String version,String frame,Rules rules,SmileCalibration.Policy fit,Premium premium,
                   long cadenceMs,double materialChange,int maxFits,long maxAgeMs,long maxSkewMs,
                   UUID vixId,List<CanonicalObservation> vix,double divergence) {
        Request {
            vix=List.copyOf(vix);
            check(!version.isBlank() && rules!=null && premium!=null && cadenceMs>0 && materialChange>0
                    && Double.isFinite(materialChange) && maxFits>=1 && maxFits<=512 && maxAgeMs>0
                    && maxSkewMs>=0 && (vix.isEmpty() || vixId!=null) && divergence>0 && Double.isFinite(divergence),
                    "ADVANCED_POLICY");
        }
    }
    record Season(String field,String cohort,UUID instrument,double value,Stats previousSessions) {}
    record Path(UUID bar,Instant at,String status,Double logReturn,Double overnight,Double intraday,Measure sample,
                Move realized,State regime,List<Season> seasonal) {}
    record Contract(UUID option,UUID bar,Instant at,Instant expiry,double strike,Side right,double iv,Move dynamics,
                    PremiumAttribution.Change attribution) {}
    record Context(UUID observation,Instant at,double points,double annualVolatility,double integrated30d,
                   Move dynamics,Double openChange,Double niftyLogReturn,Double returnProduct,
                   Double minus30dIv,Double minus30dRv,int persistence) {}
    record Spread(Instant at,Instant expiry,double years,double proxyVariance,Double trailingVariance,
                  Double impliedLessTrailing,Double annualDifference,String expectationStatus) {}
    record Report(String formula,String policy,String frame,List<Path> path,List<Contract> contracts,
                  List<SurfaceHistory.Cut> surfaces,List<Spread> spreads,List<Context> context,
                  String vixStatus,String evaluationReference) {}

    static Report replay(HistoryBatch job,List<Bucket> bars,List<HistoryPricing.Chain> chains,MarketTape.Report liquidity) {
        var request=job.advanced();
        if(request==null) return null;
        var byId=new HashMap<UUID,Bucket>();
        var spot=new TreeMap<Instant,Bucket>();
        for(var b:bars) {
            byId.put(b.id(),b);
            if(b.frame().equals(request.frame) && b.contract().product()==Product.SPOT)
                check(spot.put(b.end(),b)==null,"AMBIGUOUS_SPOT");
        }
        var book=new SurfaceHistory.Index(liquidity,request);
        var inputs=new TreeMap<Instant,List<HistoryPricing.Chain>>();
        for(var chain:chains) inputs.computeIfAbsent(chain.end(),t->new ArrayList<>()).add(chain);
        var surface=request.fit==null ? List.<SurfaceHistory.Cut>of() :
                SurfaceHistory.fit(job,request,inputs,byId,book);
        var spreads=new ArrayList<Spread>();
        var series=new ArrayList<Contract>();
        var seasons=new Seasons(request.rules);
        var profiles=new HashMap<Instant,List<Season>>();
        var maturityDays=new HashSet<LocalDate>();
        for(var e:job.references().entries()) if(e.binding().product()==Product.OPTION && !e.knownAt().isAfter(job.knowledge()))
            maturityDays.add(e.binding().expiry());
        for(var b:bars) if(b.frame().equals(request.frame) && b.contract().product()!=Product.SPOT && b.usable()) {
            var group=cohort(b,job,request,maturityDays);
            var out=profiles.computeIfAbsent(b.end(),k->new ArrayList<>());
            if(b.volume()!=null) seasons.add(out,b,group,"VOLUME",b.volume().doubleValue());
            if(b.oiChange()!=null) seasons.add(out,b,group,"OI_CHANGE",b.oiChange().doubleValue());
            var point=book.get(b);
            if(point!=null) {
                var key=group+":"+book.source(b);
                var s=point.band().snapshot();
                seasons.add(out,b,key,"SPREAD_BP",s.spreadBps().doubleValue());
                seasons.add(out,b,key,"DISPLAYED",(double)s.bids().displayed()+s.asks().displayed());
                if(point.intensity()!=null) seasons.add(out,b,key,"QUOTE_RATE",point.intensity().quotes());
            }
        }
        var previous=new HashMap<UUID,HistoryPricing.Leg>();
        var trackers=new HashMap<UUID,Tracker>();
        for(var chain:chains) for(var leg:chain.options()) {
            var b=byId.get(leg.bar());
            UUID id=b.contract().canonicalId();
            var old=previous.get(id);
            if(!leg.iv().isSuccess()) {
                previous.remove(id);
                trackers.remove(id);
                continue;
            }
            boolean compatible=old!=null && b.same(byId.get(old.bar())) && b.previousClose()!=null
                    && old.input().model()==leg.input().model() && (b.start().equals(byId.get(old.bar()).end())
                    || b.frame().equals("ONE_DAY") && b.previousClose().equals(byId.get(old.bar()).close()));
            if(!compatible) trackers.remove(id);
            double value=leg.iv().impliedVolatility();
            var move=trackers.computeIfAbsent(id,k->new Tracker(request.rules)).add(b.end(),value);
            var changes=compatible ? PremiumAttribution.change(old.input(),old.iv().impliedVolatility(),leg.input(),value) : null;
            series.add(new Contract(id,b.id(),b.end(),b.expiry(),leg.strike().doubleValue(),leg.side(),value,move,changes));
            if(move.change()!=null && b.frame().equals(request.frame))
                seasons.add(profiles.computeIfAbsent(b.end(),k->new ArrayList<>()),b,
                        cohort(b,job,request,maturityDays),"IV_CHANGE",move.change());
            previous.put(id,leg);
        }
        var path=variation(spot,job,request,seasons,profiles,maturityDays,book);
        var constant=new HashMap<Instant,Double>();
        for(var cut:surface) if(cut.fit()!=null && cut.fit().valid()) {
            if(cut.fit().constantIv()!=null) constant.put(cut.at(),cut.fit().constantIv());
            for(var curve:cut.fit().curves()) {
                var d=curve.data();
                Double rv=trailing(spot,cut.at(),Duration.between(cut.at(),d.expiry()));
                double w=curve.shape().theta();
                spreads.add(new Spread(cut.at(),d.expiry(),d.years(),w,rv,rv==null ? null : w-rv,
                        rv==null ? null : (w-rv)/d.years(),"NO_PHYSICAL_OR_MODEL_FREE_PAIR"));
            }
        }
        var vix=context(job,request,spot,constant);
        return new Report("advanced-variation-v1",CutIdentity.hash(request,job.policy()),request.frame,path,
                series,surface,spreads,vix,vix.isEmpty() ? "NO_QUALIFIED_CONTEXT" : "CONTEXT_ONLY",
                "chains[].evaluationOnly (matched integrated variance, excluded from histories and fits)");
    }

    private static String cohort(Bucket b,HistoryBatch job,Request r,Set<LocalDate> expiryDays) {
        long bucket=Duration.between(b.session(),b.start()).toSeconds()/r.rules.seasonSeconds();
        boolean expiry=expiryDays.contains(b.session().atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate());
        long span=job.references().sessions().stream().filter(s->s.from().equals(b.session())
                && s.segment().equals(b.contract().segment()) && !s.knownAt().isAfter(job.knowledge()))
                .mapToLong(s->Duration.between(s.from(),s.to()).toSeconds()).findFirst().orElse(-1);
        return CutIdentity.hash(b.contract(),b.source(),b.frame(),expiry,bucket,span,b.origin().mode());
    }
    private static final class Seasons {
        final Map<String,NavigableMap<Instant,double[]>> samples=new HashMap<>();
        final Rules rules;
        Seasons(Rules rules) { this.rules=rules; }
        void add(List<Season> output,Bucket b,String group,String field,double value) {
            var key=group+"/"+field;
            var v=samples.computeIfAbsent(key,k->new TreeMap<>());
            var past=v.headMap(b.session(),false).values().stream().map(x->x[0]/x[1]).toList();
            output.add(new Season(field,key,b.contract().canonicalId(),value,describe(value,past,rules.minimum())));
            var sum=v.computeIfAbsent(b.session(),k->new double[2]);
            sum[0]+=value;
            sum[1]++;
            if(v.size()>rules.window()+1) v.pollFirstEntry();
        }
    }

    private static List<Path> variation(NavigableMap<Instant,Bucket> grid,HistoryBatch job,Request request,
                                        Seasons seasons,Map<Instant,List<Season>> profiles,Set<LocalDate> expiry,
                                        SurfaceHistory.Index books) {
        var result=new ArrayList<Path>();
        var samples=new ArrayList<Sample>();
        var widths=new ArrayList<Double>();
        var r=request.rules;
        var tracker=new Tracker(r);
        State state=null;
        Jump previous=null;
        boolean daily=request.frame.equals("ONE_DAY");
        Bucket old=null;
        for(var b:grid.values()) {
            var seasonal=profiles.computeIfAbsent(b.end(),k->new ArrayList<>());
            double duration=Positioning.seconds(b.start(),b.end());
            boolean full=daily || duration==Candle.nominalSeconds(request.frame);
            boolean linked=b.same(old) && b.previousClose()!=null && (daily || b.start().equals(old.end())
                    && b.session().equals(old.session()));
            boolean newSession=b.start().equals(b.session());
            if(!linked || !full) {
                samples.clear();
                widths.clear();
                tracker=new Tracker(r);
                previous=null;
                state=null;
            }
            if(!b.usable() || !full || !linked && (daily || !newSession)) {
                String status=!b.usable() ? b.reason() : !full ? "PARTIAL_INTERVAL" : "NO_ADJACENT_CLOSE";
                result.add(new Path(b.id(),b.end(),status,null,null,null,null,null,null,seasonal));
                old=full && b.usable() ? b : null;
                continue;
            }
            double before=linked ? old.close().doubleValue() : b.open().doubleValue();
            double value=logRatio(b.close().doubleValue(),before);
            Double gap=daily ? logRatio(b.open().doubleValue(),before) : null;
            double intra=logRatio(b.close().doubleValue(),b.open().doubleValue());
            samples.add(new Sample(b.end(),value,daily ? Positioning.seconds(old.end(),b.end()) : duration));
            widths.add(duration);
            if(samples.size()>r.window()) { samples.removeFirst(); widths.removeFirst(); }
            boolean regular=widths.stream().allMatch(x->x==duration) && (!daily || old!=null
                    && duration==Positioning.seconds(old.start(),old.end()));
            var measure=measure(samples,r,regular ? job.policy().annualPeriods().get(request.frame) : null,previous);
            var move=tracker.add(b.end(),measure.volatility());
            state=regime(b.end(),move,measure,books.drought(b.end()),state,r);
            previous=measure.jump();
            seasons.add(seasonal,b,cohort(b,job,request,expiry),"REALIZED",measure.volatility());
            result.add(new Path(b.id(),b.end(),linked ? "CLOSE_TO_CLOSE" : "OPEN_TO_CLOSE",
                    value,gap,intra,measure,move,state,seasonal));
            old=b;
        }
        return result;
    }
    static Double trailing(NavigableMap<Instant,Bucket> grid,Instant at,Duration horizon) {
        var prior=grid.get(at.minus(horizon));
        if(prior==null || !prior.usable() || horizon.isNegative() || horizon.isZero()) return null;
        double sum=0;
        for(var b:grid.subMap(prior.end(),false,at,true).values()) {
            if(!b.same(prior) || b.previousClose()==null || !b.frame().equals("ONE_DAY") && !b.start().equals(prior.end()))
                return null;
            double r=logRatio(b.close().doubleValue(),prior.close().doubleValue());
            sum+=r*r;
            prior=b;
        }
        return prior.end().equals(at) ? sum : null;
    }

    private static List<Context> context(HistoryBatch job,Request r,NavigableMap<Instant,Bucket> grid,
                                         Map<Instant,Double> constant) {
        if(r.vix.isEmpty()) return List.of();
        var unique=new HashMap<UUID,CanonicalObservation>();
        for(var o:r.vix) {
            if(o.clocks().knownAt().isAfter(job.knowledge()) || o.clocks().marketAt().isAfter(job.market())) continue;
            check(o.instrument().canonicalId().equals(r.vixId) && !o.instrument().canonicalId().equals(
                    job.references().entries().getFirst().binding().underlyingId())
                    && "kite".equals(o.instrument().provider()) && o.quality().historicallyKnown()
                    && o.quality().reason()==Reason.ACCEPTED && o.quality().eligible() && !o.quality().partial()
                    && o.source().instrumentToken()==o.instrument().providerToken()
                    && o.clocks().source()==TimestampSource.EXCHANGE_WIRE
                    && o.clocks().marketAt().equals(o.clocks().exchangeAt())
                    && !o.clocks().knownAt().isBefore(o.clocks().marketAt())
                    && !ProviderFields.kite(o).isEmpty(),"UNQUALIFIED_VIX");
            var existing=unique.putIfAbsent(o.id(),o);
            check(existing==null || existing.equals(o),"CONFLICTING_VIX");
        }
        var indexed=new TreeMap<Instant,CanonicalObservation>();
        for(var o:unique.values()) check(indexed.put(o.clocks().marketAt(),o)==null,"AMBIGUOUS_VIX");
        var out=new ArrayList<Context>();
        var tracker=new Tracker(r.rules);
        CanonicalObservation old=null;
        double opening=0;
        int streak=0;
        double lastGap=0;
        var horizon=Duration.ofDays(30);
        var target=HistoryPricing.years(Instant.EPOCH,Instant.EPOCH.plus(horizon));
        for(var b:grid.values()) {
            var candidate=indexed.floorEntry(b.end());
            if(candidate==null || !b.usable()) { old=null; continue; }
            var o=candidate.getValue();
            var observed=PointInTimeIvHistory.observedVix(new ShardHistory(List.of(o)),r.vixId,
                    job.references().generation(),b.end(),job.knowledge(),Duration.ofMillis(Math.min(r.maxAgeMs,r.maxSkewMs)));
            if(observed==null || candidate.getKey().isBefore(b.session())) { old=null; continue; }
            if(old!=null && old.id().equals(o.id())) continue;
            if(old==null || !ChainCutAnalytics.comparable(old,o) || b.previousClose()==null) {
                tracker=new Tracker(r.rules);
                streak=0;
                opening=observed.indexPoints();
            }
            double v=observed.annualVolatility();
            var change=tracker.add(o.clocks().marketAt(),observed.indexPoints());
            Double ret=b.previousClose()==null ? null : logRatio(b.close().doubleValue(),b.previousClose().doubleValue());
            Double iv=r.fit!=null && Math.abs(r.fit.targetYears()-target)<1e-12 ? constant.get(b.end()) : null;
            Double rv=trailing(grid,b.end(),horizon);
            Double gap=iv==null ? null : v-iv;
            if(gap==null || Math.abs(gap)<r.divergence) streak=0;
            else streak=streak>0 && gap*lastGap>0 ? streak+1 : 1;
            if(gap!=null) lastGap=gap;
            out.add(new Context(o.id(),b.end(),observed.indexPoints(),v,v*v*target,change,
                    observed.indexPoints()-opening,ret,ret==null || change.relative()==null ? null : ret*change.relative(),
                    gap,rv==null ? null : v-Math.sqrt(rv/target),streak));
            old=o;
        }
        return out;
    }
}
