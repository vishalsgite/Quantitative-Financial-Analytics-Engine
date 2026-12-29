package com.qfae.ingestion.shadow;

import java.math.*;
import java.time.*;
import java.util.*;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.HistoryAnalytics.Bucket;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.volatility.realized.LogReturnCalculator.logRatio;
import static java.math.MathContext.DECIMAL128;

/** Descriptive measurements. A change in aggregate outstanding interest cannot identify either counterparty. */
final class Positioning {
    static final String VERSION="positioning-v1";
    record Rules(String version,long maxGapSeconds,long maxPriceAgeSeconds,long maxOiAgeSeconds,
                 BigDecimal minPoints, BigDecimal minTicks, long minRawOi, BigDecimal minUnits) {
        Rules {
            check(!version.isBlank() && maxGapSeconds>0 && maxPriceAgeSeconds>=0 && maxOiAgeSeconds>=0
                    && minPoints.signum()>=0 && minTicks.signum()>=0 && minRawOi>=0 && minUnits.signum()>=0,
                    "POSITION_THRESHOLDS");
        }
    }
    record Config(Rules rules,String frame,int window,int minSamples,int topK,double minShare,double threshold,
                  BigDecimal lower,BigDecimal upper,BigDecimal atmDistance,Map<Instant,String> cycles,
                  List<ChainCut.QuantityEvidence> volumeUnits,boolean strictVolumeBound,
                  boolean sameTimeOfDay,boolean matchExpiryDay,long maturityBandSeconds) {
        Config {
            check(rules!=null && Candle.nominalSeconds(frame)>0 && window>=minSamples && minSamples>=2
                    && window<=4096 && topK>0 && minShare>0 && minShare<=1 && threshold>1 && Double.isFinite(threshold)
                    && lower.signum()>0 && lower.compareTo(upper)<=0 && atmDistance.signum()>0
                    && maturityBandSeconds>=0 && cycles.values().stream().allMatch(v->Set.of("WEEK","MONTH").contains(v)),
                    "POSITION_POLICY");
            cycles=Map.copyOf(cycles);
            volumeUnits=List.copyOf(volumeUnits);
        }
    }

    record Fields(String oi,String volume,String iv) {}
    record Mark(UUID id, Binding contract, Instant expiry, String source, Instant session, Instant cut, Instant known,
                Instant priceAt, BigDecimal price, Instant oiAt, Long rawOi, Integer oiMultiplier,
                Long rawInterval, BigDecimal interval, BigDecimal cumulative, String volumeStatus, Double iv,Fields fields) {
        Mark(UUID id,Binding contract,Instant expiry,String source,Instant session,Instant cut,Instant known,
             Instant priceAt,BigDecimal price,Instant oiAt,Long rawOi,Integer oiMultiplier,Long rawInterval,
             BigDecimal interval,BigDecimal cumulative,String volumeStatus,Double iv) {
            this(id,contract,expiry,source,session,cut,known,priceAt,price,oiAt,rawOi,oiMultiplier,
                    rawInterval,interval,cumulative,volumeStatus,iv,new Fields(CutIdentity.hash(oiMultiplier),source,source));
        }
        boolean sameOi(Mark other) {
            return other!=null && Objects.equals(oiMultiplier,other.oiMultiplier)
                    && fields.oi.equals(other.fields.oi);
        }
        BigDecimal units() { return scale(rawOi,oiMultiplier); }
        BigDecimal contracts() {
            if(units()==null || contract.lotSize()==null) return null;
            var q=units().divideAndRemainder(BigDecimal.valueOf(contract.lotSize()));
            return q[1].signum()==0 ? q[0] : null;
        }
        boolean compatible(Mark old,Rules p) {
            return old!=null && source.equals(old.source) && contract.equals(old.contract)
                    && Objects.equals(expiry,old.expiry)
                    && !old.known.isAfter(known) && advances(old.cut,cut,p);
        }
    }
    record Move(String classification,UUID baseline,BigDecimal points,Double percent,Double logReturn,
                BigDecimal ticks,Long rawChange,BigDecimal unitsChange,Double oiPercent,Double seconds,
                Double unitsPerSecond,Double ivChange) {}
    record Stats(int n,Double mean,Double sampleSd,Double z,Double median,Double mad,Double robustZ,
                 Double percentile,Double relative,boolean abnormal) {}
    record Activity(Double turnover,Double netShare,Double absoluteShare,String accounting,String regime,
                    Double volumeAcceleration,Stats intervalStats,double intervalSeconds) {}
    record Instrument(Mark mark,BigDecimal units,BigDecimal contracts,Move movement,Double acceleration,
                      BigDecimal rollingChange,BigDecimal sessionChange,List<UUID> baselines,Stats oiStats,
                      Stats changeStats,Double standardizedLogMove,Activity activity,
                      BigDecimal underlyingChange,BigDecimal spotMinusStrike,double years) {}
    record Report(String formula,String policyHash,String frame,String quantityBasis,List<Cut> cuts) {}
    record Membership(List<UUID> listed,List<UUID> expired,List<UUID> enteredCoverage,
                      List<UUID> lostCoverage,List<UUID> remapped) {}
    record Cut(Instant at,Instant known,UUID spot,List<Instrument> instruments,List<PositionChain.Expiry> chains,
               PositionChain.Migration expiryFlow,PositionFutures.Strip futures,Membership membership) {}

    static BigDecimal scale(Long quantity,Integer multiplier) {
        if(quantity==null || multiplier==null) return null;
        check(quantity>=0 && multiplier>0,"NEGATIVE_QUANTITY");
        return BigDecimal.valueOf(quantity).multiply(BigDecimal.valueOf(multiplier));
    }
    static BigDecimal sub(BigDecimal x,BigDecimal y) { return x==null || y==null ? null : x.subtract(y); }
    static Double difference(Double x,Double y) { return x==null || y==null ? null : x-y; }
    static Double ratio(BigDecimal x,BigDecimal y) {
        if(x==null || y==null || y.signum()<=0) return null;
        double d=x.divide(y,DECIMAL128).doubleValue();
        return Double.isFinite(d) ? d : null;
    }
    static Double pct(BigDecimal change,BigDecimal denominator) {
        return ratio(change==null ? null : change.movePointRight(2),denominator);
    }
    static double seconds(Instant earlier,Instant later) {
        var t=Duration.between(earlier,later);
        return t.getSeconds()+t.getNano()*1e-9;
    }
    static boolean advances(Instant before,Instant now,Rules rules) {
        return before!=null && now!=null && before.isBefore(now) && seconds(before,now)<=rules.maxGapSeconds;
    }
    static Double acceleration(Double earlier,Double current,Double first,Double second) {
        return earlier==null || current==null || first==null || second==null || first<=0 || second<=0
                ? null : 2*(current-earlier)/(first+second);
    }
    static boolean fresh(Instant field,Instant cut,long age) {
        return field!=null && !field.isAfter(cut) && seconds(field,cut)<=age;
    }

    static Move movement(Mark old,Mark b,Rules p) {
        boolean linked=b.compatible(old,p);
        boolean oi=linked && b.sameOi(old) && b.rawOi!=null && old.rawOi!=null && advances(old.oiAt,b.oiAt,p)
                && fresh(b.oiAt,b.cut,p.maxOiAgeSeconds) && fresh(old.oiAt,old.cut,p.maxOiAgeSeconds);
        boolean price=linked && b.price!=null && old.price!=null && advances(old.priceAt,b.priceAt,p)
                && fresh(b.priceAt,b.cut,p.maxPriceAgeSeconds) && fresh(old.priceAt,old.cut,p.maxPriceAgeSeconds);
        BigDecimal dx=price ? b.price.subtract(old.price) : null;
        var tick=b.contract.tickSize();
        BigDecimal ticks=price && tick!=null && tick.signum()>0 ? dx.divide(tick,DECIMAL128) : null;
        Long raw=oi ? Math.subtractExact(b.rawOi,old.rawOi) : null;
        BigDecimal units=oi ? sub(b.units(),old.units()) : null;
        Double elapsed=oi ? seconds(old.oiAt,b.oiAt) : null;
        String label;
        if(!linked) label=old==null ? "NO_PREDECESSOR" : "INCOMPATIBLE_BASELINE";
        else if(b.rawOi==null || old.rawOi==null) label="MISSING_OI";
        else if(!b.sameOi(old)) label="INCOMPATIBLE_BASELINE";
        else if(!oi) label="STALE_OR_NONADVANCING_OI";
        else if(old.price==null || b.price==null) label="MISSING_PRICE";
        else if(!price) label="STALE_OR_NONADVANCING_PRICE";
        else if(dx.signum()==0) label=raw==0 ? "BOTH_FLAT" : "FLAT_PRICE";
        else if(raw==0) label="FLAT_OI";
        else if(p.minTicks.signum()>0 && ticks==null || p.minUnits.signum()>0 && units==null) label="UNIT_UNAVAILABLE";
        else if(dx.abs().compareTo(p.minPoints)<0 || Math.abs(raw)<p.minRawOi
                || ticks!=null && ticks.abs().compareTo(p.minTicks)<0 || units!=null && units.abs().compareTo(p.minUnits)<0)
            label="BELOW_THRESHOLD";
        else label=raw>0 ? dx.signum()>0 ? "LONG_BUILDUP_PROXY" : "SHORT_BUILDUP_PROXY"
                : dx.signum()>0 ? "SHORT_COVERING_PROXY" : "LONG_UNWINDING_PROXY";
        return new Move(label,linked ? old.id : null,dx,price ? pct(dx,old.price) : null,
                price && b.price.signum()>0 && old.price.signum()>0 ? logRatio(b.price.doubleValue(),old.price.doubleValue()) : null,
                ticks,raw,units,oi ? pct(BigDecimal.valueOf(raw),BigDecimal.valueOf(old.rawOi)) : null,
                elapsed,units==null ? null : units.doubleValue()/elapsed,linked && b.fields.iv.equals(old.fields.iv) ? difference(b.iv,old.iv) : null);
    }

    static Move live(ChainCut cut,CanonicalObservation old,CanonicalObservation now) {
        var rules=cut.carry().positionRules();
        if(rules==null || now==null || !now.quality().eligible() || !"kite".equals(now.instrument().provider())) return null;
        var current=observed(cut,now,cut.marketCut());
        var prior=old==null || !old.quality().eligible() || !ChainCutAnalytics.comparable(old,now)
                || !old.clocks().marketAt().atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate().equals(
                now.clocks().marketAt().atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate())
                ? null : observed(cut,old,old.clocks().marketAt());
        return current==null ? null : movement(prior,current,rules);
    }
    private static Mark observed(ChainCut cut,CanonicalObservation o,Instant end) {
        var t=o.clocks();
        if(t.knownAt()==null || t.knownAt().isAfter(cut.knowledgeCut()) || t.marketAt().isAfter(end)) return null;
        var quote=(Quote)o.body();
        var b=o.instrument();
        var proof=cut.quantityEvidence();
        Integer scale=proof!=null && proof.appliesAt(t.marketAt(),cut.knowledgeCut()) ? proof.verifiedMultiplier(b) : null;
        return new Mark(o.id(),b,cut.expiry(),cut.generation(),null,end,t.knownAt(),t.lastTradeAt(),quote.lastPrice(),
                t.marketAt(),quote.openInterest(),scale,null,null,null,null,null);
    }

    private static double median(List<Double> sorted) {
        int i=sorted.size()/2;
        return sorted.size()%2==0 ? (sorted.get(i-1)+sorted.get(i))/2 : sorted.get(i);
    }
    static Stats stats(Double x,List<Double> prior,Config p) {
        var values=prior.stream().filter(Objects::nonNull).sorted().toList();
        int n=values.size();
        if(n<p.minSamples || x==null) return new Stats(n,null,null,null,null,null,null,null,null,false);
        double mean=values.stream().mapToDouble(d->d).average().orElseThrow();
        double sd=Math.sqrt(values.stream().mapToDouble(d->(d-mean)*(d-mean)).sum()/(n-1));
        double median=median(values),mad=median(values.stream().map(d->Math.abs(d-median)).sorted().toList());
        Double z=sd==0 ? null : (x-mean)/sd;
        Double robust=mad==0 ? null : .6744897501960817*(x-median)/mad;
        double rank=values.stream().mapToDouble(d->d<x ? 1 : d.equals(x) ? .5 : 0).sum()/n;
        return new Stats(n,mean,sd,z,median,mad,robust,rank,mean>0 ? x/mean : null,
                z!=null && Math.abs(z)>=p.threshold || robust!=null && Math.abs(robust)>=p.threshold);
    }

    private static ChainCut.QuantityEvidence evidence(Bucket b,List<ChainCut.QuantityEvidence> candidates,Instant known) {
        ChainCut.QuantityEvidence proof=null;
        for(var e:candidates) if(e.appliesAt(b.start(),known) && e.appliesAt(b.end().minusNanos(1),known)
                && e.verifiedMultiplier(b.contract())!=null) {
            if(proof!=null) return null;
            proof=e;
        }
        return proof;
    }
    private static Mark observe(HistoryBatch job,Bucket b,Config p,Double iv,Mark last) {
        var oi=evidence(b,job.policy().units(),job.knowledge());
        var vol=evidence(b,p.volumeUnits,job.knowledge());
        String cohort=CutIdentity.hash(b.source(),b.frame(),p.rules.version);
        var fields=new Fields(CutIdentity.hash(oi),CutIdentity.hash(vol,b.origin().mode()),
                CutIdentity.hash(job.policy().model(),job.policy().rate(),job.policy().dividend()));
        boolean continuous=last!=null && cohort.equals(last.source) && last.cut.equals(b.start())
                && last.session.equals(b.session()) && b.contract().equals(last.contract)
                && fields.volume.equals(last.fields.volume);
        Integer factor=oi==null ? null : oi.verifiedMultiplier(b.contract());
        Integer size=vol==null ? null : vol.verifiedMultiplier(b.contract());
        boolean counterBreak=b.origin().mode()==HistoryBatch.Volume.SESSION_COUNTER
                && !b.start().equals(b.session()) && !continuous;
        BigDecimal volume=counterBreak ? null : scale(b.volume(),size);
        BigDecimal total=scale(b.counter(),size);
        if(b.counter()==null && volume!=null) {
            if(b.start().equals(b.session())) total=volume;
            else if(continuous && last.cumulative!=null) total=last.cumulative.add(volume);
        }
        return new Mark(b.id(),b.contract(),b.expiry(),cohort,b.session(),b.end(),job.knowledge(),b.end(),b.close(),
                b.end(),b.oi(),factor,b.volume(),volume,total,counterBreak ? "COUNTER_BASELINE" : b.volumeStatus(),iv,fields);
    }

    private static boolean match(Mark b,Mark a,Config p) {
        if(!a.cut.isBefore(b.cut) || a.known.isAfter(b.known)) return false;
        if(p.sameTimeOfDay && !Duration.between(a.session,a.cut).equals(Duration.between(b.session,b.cut))) return false;
        if(p.matchExpiryDay && expiryDay(a)!=expiryDay(b)) return false;
        return p.maturityBandSeconds==0 || Duration.between(a.cut,a.expiry).toSeconds()/p.maturityBandSeconds
                ==Duration.between(b.cut,b.expiry).toSeconds()/p.maturityBandSeconds;
    }
    private static boolean expiryDay(Mark b) {
        return b.contract.expiry().equals(b.cut.atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate());
    }

    private static Double number(BigDecimal n) { return n==null ? null : n.doubleValue(); }
    private static Activity activity(Mark b,Move move,List<Instrument> prior,Instrument old,Config p) {
        var stats=stats(number(b.interval),prior.stream().map(i->number(i.mark.interval)).toList(),p);
        var ratio=ratio(b.interval,b.units());
        BigDecimal change=move.unitsChange;
        boolean comparable=old!=null && (p.frame.equals("ONE_DAY") || b.session.equals(old.mark.session))
                && b.interval!=null && change!=null;
        Double net=comparable ? ratio(change,b.interval) : null;
        String accounting=!comparable ? "UNALIGNED" : change.abs().compareTo(b.interval)<=0 ? "WITHIN"
                : p.strictVolumeBound ? "BOUND_BREACH" : "CHECK_CLOCKS_AND_UNITS";
        Double acceleration=null;
        if(old!=null && b.session.equals(old.mark.session) && b.interval!=null && old.mark.interval!=null
                && b.fields.volume.equals(old.mark.fields.volume)) {
            double dt=seconds(old.mark.cut,b.cut);
            double width=old.activity.intervalSeconds;
            if(width>0 && dt>0)
                acceleration=acceleration(old.mark.interval.doubleValue()/width,b.interval.doubleValue()/dt,width,dt);
        }
        String regime=net==null || stats.relative==null ? "INSUFFICIENT"
                : stats.relative>=p.threshold && Math.abs(net)<=p.minShare ? "HIGH_VOLUME_LOW_NET"
                : stats.relative<=1/p.threshold && Math.abs(net)>p.minShare ? "HIGH_NET_LOW_VOLUME" : "ORDINARY";
        return new Activity(ratio,net,net==null ? null : Math.abs(net),accounting,regime,acceleration,stats,
                b.session==null ? 0 : seconds(old==null || !b.session.equals(old.mark.session) ? b.session : old.mark.cut,b.cut));
    }

    private static List<Instrument> suffix(List<Instrument> history,Mark b,boolean volume) {
        int start=history.size();
        while(start>0) {
            Mark a=history.get(start-1).mark;
            if(volume ? !a.fields.volume.equals(b.fields.volume) || a.interval==null : !b.sameOi(a) || a.units()==null)
                break;
            start--;
        }
        return history.subList(start,history.size());
    }

    static Instrument instrument(Mark b,List<Instrument> history,List<Instrument> fitted,Mark opening,Bucket spot,Config p) {
        var old=history.isEmpty() ? null : history.getLast();
        var move=movement(old==null ? null : old.mark,b,p.rules);
        if(move.baseline==null) { history.clear(); old=null; }
        var previous=old==null ? null : old.movement;
        Double accel=previous==null ? null : acceleration(previous.unitsPerSecond,move.unitsPerSecond,
                previous.seconds,move.seconds);
        var prior=fitted.stream().filter(i->match(b,i.mark,p)).toList();
        var oiRows=suffix(prior,b,false);
        var rolling=suffix(history,b,false);
        var oi=stats(number(b.units()),oiRows.stream().map(i->number(i.units)).toList(),p);
        var change=stats(number(move.unitsChange),oiRows.stream().map(i->number(i.movement.unitsChange)).toList(),p);
        var log=stats(move.logReturn,prior.stream().map(i->i.movement.logReturn).toList(),p);
        var activity=activity(b,move,suffix(prior,b,true),old,p);
        var references=new LinkedHashSet<UUID>();
        history.forEach(i->references.add(i.mark.id));
        prior.forEach(i->references.add(i.mark.id));
        if(opening!=null) references.add(opening.id);
        boolean aligned=spot!=null && spot.usable() && spot.end().equals(b.cut);
        return new Instrument(b,b.units(),b.contracts(),move,accel,
                rolling.isEmpty()?null:sub(b.units(),rolling.getFirst().units),
                opening==null?null:sub(b.units(),opening.units()),List.copyOf(references),oi,change,
                log.sampleSd==null || log.sampleSd==0 ? null : move.logReturn/log.sampleSd,activity,
                aligned && old!=null ? sub(spot.close(),spot.previousClose()) : null,
                aligned ? sub(spot.close(),b.contract.strike()) : null,HistoryPricing.years(b.cut,b.expiry));
    }

    static Report history(HistoryBatch job,List<Bucket> bars,List<HistoryPricing.Chain> pricing) {
        var cfg=job.policy().positioning();
        if(cfg==null) return null;
        var grid=new TreeMap<Instant,List<Bucket>>();
        var iv=new HashMap<UUID,Double>();
        for(var b:bars) if(b.frame().equals(cfg.frame)) grid.computeIfAbsent(b.end(),t->new ArrayList<>()).add(b);
        for(var chain:pricing) for(var leg:chain.options()) if(leg.iv().isSuccess()) iv.put(leg.bar(),leg.iv().impliedVolatility());
        var prior=new HashMap<UUID,List<Instrument>>();
        var anchors=new HashMap<UUID,Mark>();
        var comparable=new HashMap<UUID,Map<Duration,List<Instrument>>>();
        var output=new ArrayList<Cut>();
        var priorCuts=new ArrayList<Cut>();
        for(var entry:grid.entrySet()) {
            var end=entry.getKey();
            var rows=entry.getValue();
            Bucket spot=rows.stream().filter(b->b.contract().product()==Product.SPOT && b.usable()).findFirst().orElse(null);
            var instruments=new ArrayList<Instrument>();
            var seen=new HashSet<UUID>();
            for(var b:rows) {
                if(b.contract().product()==Product.SPOT || !b.end().isBefore(b.expiry())) continue;
                var id=b.contract().canonicalId();
                check(seen.add(id),"DUPLICATE_POSITION");
                var series=prior.computeIfAbsent(id,k->new ArrayList<>());
                if(!b.usable() || !series.isEmpty() && (b.previousClose()==null || !cfg.frame.equals("ONE_DAY")
                        && !series.getLast().mark.cut.equals(b.start()))) series.clear();
                var mark=observe(job,b,cfg,iv.get(b.id()),series.isEmpty()?null:series.getLast().mark);
                var opening=anchors.get(id);
                if(opening!=null && (!opening.session.equals(b.session()) || series.isEmpty()
                        || !opening.source.equals(mark.source) || !mark.sameOi(opening) || mark.units()==null)) {
                    opening=null;
                    anchors.remove(id);
                }
                if(opening==null && b.start().equals(b.session()) && mark.units()!=null && b.usable()) anchors.put(id,mark);
                var byTime=comparable.computeIfAbsent(id,key->new HashMap<>());
                if(!byTime.isEmpty() && (!b.usable()
                        || series.isEmpty() && !b.start().equals(b.session()))) byTime.clear();
                var fitted=cfg.sameTimeOfDay ? byTime.computeIfAbsent(Duration.between(b.session(),end),key->new ArrayList<>()) : series;
                if(!fitted.isEmpty() && !mark.compatible(fitted.getLast().mark,cfg.rules)) fitted.clear();
                var value=instrument(mark,series,fitted,opening,spot!=null && spot.samePeriod(b) ? spot : null,cfg);
                if(fitted!=series && b.usable()) {
                    fitted.add(value);
                    if(fitted.size()>cfg.window) fitted.removeFirst();
                }
                instruments.add(value);
                if(!b.usable()) series.clear();
                else {
                    series.add(value);
                    if(series.size()>cfg.window) series.removeFirst();
                }
            }
            prior.keySet().retainAll(seen);
            comparable.keySet().retainAll(seen);
            anchors.keySet().retainAll(seen);
            var expected=job.references().entries().stream().filter(e->e.binding().product()!=Product.SPOT
                    && "kite".equals(e.binding().provider()) && !e.knownAt().isAfter(job.knowledge())
                    && !e.effectiveFrom().isAfter(end.minusNanos(1)) && end.isBefore(e.expiresAt())
                    && (e.effectiveTo()==null || !e.effectiveTo().isBefore(end))).toList();
            if(spot!=null && rows.stream().anyMatch(b->b.usable() && !b.samePeriod(spot))) priorCuts.clear();
            var usable=spot!=null && rows.stream().filter(b->b.usable() && (b.expiry()==null || b.expiry().isAfter(end)))
                    .allMatch(b->b.samePeriod(spot)) ? spot : null;
            var futures=PositionFutures.strip(job,end,usable,instruments,expected,priorCuts);
            var chains=PositionChain.chains(cfg,end,usable,instruments,expected,priorCuts,futures);
            var flow=PositionChain.migration(chains,priorCuts);
            var changes=membership(end,instruments,priorCuts,expected);
            var cut=new Cut(end,job.knowledge(),usable==null ? null : usable.id(),instruments,chains,flow,futures,changes);
            output.add(cut);
            priorCuts.add(cut);
            if(priorCuts.size()>cfg.window) priorCuts.removeFirst();
        }
        return new Report(VERSION,CutIdentity.hash(cfg,job.policy().units()),cfg.frame,"UNDERLYING_UNITS",output);
    }

    private static Membership membership(Instant end,List<Instrument> rows,List<Cut> history,
                                         List<ReferenceSnapshot.Entry> expected) {
        if(history.isEmpty()) return null;
        var prior=history.getLast();
        var before=new TreeMap<UUID,Mark>();
        var after=new TreeMap<UUID,Mark>();
        for(var x:prior.instruments) before.put(x.mark.contract.canonicalId(),x.mark);
        for(var x:rows) after.put(x.mark.contract.canonicalId(),x.mark);
        var listed=new ArrayList<UUID>();
        var expired=new ArrayList<UUID>();
        var lost=new ArrayList<UUID>();
        var entered=new ArrayList<UUID>();
        var remapped=new ArrayList<UUID>();
        for(var id:before.keySet()) {
            var b=before.get(id);
            var a=after.get(id);
            if(!b.expiry.isAfter(end)) expired.add(id);
            else if(a!=null && (!b.contract.equals(a.contract) || !b.source.equals(a.source))) remapped.add(id);
            else if(b.units()!=null && (a==null || a.units()==null)) lost.add(id);
        }
        for(var id:after.keySet()) if(after.get(id).units()!=null && (!before.containsKey(id) || before.get(id).units()==null)) {
            if(expected.stream().anyMatch(e->e.binding().canonicalId().equals(id) && e.effectiveFrom().isAfter(prior.at)))
                listed.add(id);
            else entered.add(id);
        }
        return new Membership(listed,expired,entered,lost,remapped);
    }

    record LivePairs(String unitReference,Instant start,Instant end,BigDecimal calls,BigDecimal puts,
                     Double pcr,Double previousPcr,Double velocity,BigDecimal callChange,BigDecimal putChange) {}

    /** One certified option maturity. Do not borrow another route's or expiry's baseline. */
    static LivePairs matched(ChainCut cut,List<ChainCutAnalytics.Leg> legs,Map<UUID,CanonicalObservation> options,
                             Map<UUID,CanonicalObservation> baselines) {
        var proof=cut.quantityEvidence();
        if(proof==null || cut.carry().positionRules()==null || legs.isEmpty()) return null;
        Instant from=null,to=null;
        var seen=new TreeMap<BigDecimal,EnumSet<Side>>();
        var calls=BigDecimal.ZERO;
        var puts=BigDecimal.ZERO;
        var dc=BigDecimal.ZERO;
        var dp=BigDecimal.ZERO;
        for(var leg:legs) {
            var row=options.get(leg.contract());
            var old=baselines.get(leg.contract());
            var move=leg.changes()==null ? null : leg.changes().positioning();
            if(row==null || old==null || move==null || move.unitsChange()==null
                    || !old.id().equals(move.baseline()) || !row.instrument().equals(old.instrument())) return null;
            if(from==null) { from=old.clocks().marketAt(); to=row.clocks().marketAt(); }
            if(!from.equals(old.clocks().marketAt()) || !to.equals(row.clocks().marketAt())) return null;
            var binding=row.instrument();
            if(!seen.computeIfAbsent(binding.strike(),k->EnumSet.noneOf(Side.class)).add(binding.side())) return null;
            var units=scale(((Quote)row.body()).openInterest(),proof.verifiedMultiplier(binding));
            if(units==null) return null;
            if(binding.side()==Side.CE) { calls=calls.add(units); dc=dc.add(move.unitsChange()); }
            else { puts=puts.add(units); dp=dp.add(move.unitsChange()); }
        }
        if(seen.values().stream().anyMatch(x->x.size()!=2)) return null;
        Double now=ratio(puts,calls),old=ratio(puts.subtract(dp),calls.subtract(dc));
        return new LivePairs(CutIdentity.hash(proof),from,to,calls,puts,now,old,
                now==null || old==null ? null : (now-old)/seconds(from,to),dc,dp);
    }
}
