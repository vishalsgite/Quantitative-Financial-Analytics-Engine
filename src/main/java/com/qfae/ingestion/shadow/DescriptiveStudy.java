package com.qfae.ingestion.shadow;

import com.qfae.ingestion.shadow.CanonicalObservation.Candle;
import com.qfae.pricing.blackscholes.Sensitivities.Risk;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryAnalytics.Bucket;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.CanonicalObservation.Product;
import static java.lang.Math.*;

/** Optional private history extension. Inputs reference the immutable bars and native series in the same revision. */
final class DescriptiveStudy {
    enum Family { TECHNICAL, PROFILE, DISTRIBUTION, ALERTS, PAIRS, ECONOMETRICS, ASYNCHRONOUS }
    enum Field { CLOSE, RETURN, RANGE, VOLUME, OI, OI_CHANGE, GAP, VOLATILITY, IV, BASIS, BASIS_CONVERGENCE,
        SYNTHETIC_FORWARD, PARITY, SKEW, VIX, GAMMA, CONCENTRATION, SPREAD, IMBALANCE, DEPTH, OFI, IMPACT,
        SEASONAL_VOLUME_RATIO, PRICE_VOLUME, PRICE_OI, VWAP_DISTANCE, CORRELATION, PEAK_LAG }
    record Ref(UUID instrument,Field field) {
        Ref { check(instrument!=null && field!=null,"PAIR_SERIES"); }
    }
    record Pair(Ref x,Ref y,Ref control,boolean commonPrice) {
        Pair {
            check(x!=null && y!=null && !x.equals(y) && !x.equals(control) && !y.equals(control)
                    && (!commonPrice || x.field==Field.CLOSE && y.field==Field.CLOSE),"INVALID_PAIR");
        }
    }
    record Limits(int instruments,int pairs,int observations,int evaluations,long operations,int bytes) {
        Limits {
            check(instruments>0 && instruments<=128 && pairs>=0 && pairs<=128 && observations>=3 && observations<=16384
                    && evaluations>0 && evaluations<=4096 && operations>=1 && operations<=50000000 &&
                    bytes>=1024 && bytes<=8000000,"ANALYTICS_LIMIT");
        }
    }
    record Cohorts(String version,Instant known,Map<Instant,String> sessionTypes,Double spreadBoundaryBps) {
        Cohorts {
            sessionTypes=Map.copyOf(sessionTypes);
            check(!version.isBlank() && known!=null && sessionTypes.size()<=1024
                    && sessionTypes.values().stream().noneMatch(String::isBlank)
                    && (spreadBoundaryBps==null || spreadBoundaryBps>0 && Double.isFinite(spreadBoundaryBps)),"COHORT_POLICY");
        }
        String spread(Double bps) {
            return spreadBoundaryBps==null?"ALL":bps==null?"NO_BOOK":bps<=spreadBoundaryBps?"TIGHT":"WIDE";
        }
    }
    record Request(String version,List<Family> families,List<UUID> instruments,List<String> frames,List<Pair> pairs,
                   int window,int minimum,int cadence,int lag,double decay,java.math.BigDecimal tail,double threshold,
                   boolean seasonal,Technicals.Settings indicators,PriceProfile.Policy profile,
                   AsyncStudy.Clock clock,Econometrics.Policy tests,Limits limits,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   Cohorts cohorts) {
        Request {
            SampleStats.probability(tail);
            instruments=List.copyOf(instruments); frames=List.copyOf(frames); families=List.copyOf(families);
            pairs=List.copyOf(pairs);
            for(var values:List.of(instruments,frames,families,pairs))
                check(new HashSet<>(values).size()==values.size(),"DUPLICATE_SELECTION");
            check(!version.isBlank() && !frames.isEmpty() && !families.isEmpty() && !instruments.isEmpty()
                    && instruments.size()<=limits.instruments && pairs.size()<=limits.pairs &&
                    minimum>=3 && window>=minimum && window<=min(limits.observations,4096) &&
                    cadence>=1 && lag>=0 && lag<=min(window-1,128) && decay>0 && decay<1 && threshold>0 && Double.isFinite(threshold) && indicators!=null &&
                    profile!=null && clock!=null && tests!=null,"STUDY_POLICY");
            for(var pair:pairs) check(instruments.contains(pair.x.instrument) && instruments.contains(pair.y.instrument)
                    && (pair.control==null || instruments.contains(pair.control.instrument)),"PAIR_OUTSIDE_SELECTION");
            check(!families.contains(Family.ECONOMETRICS) || families.contains(Family.PAIRS),"PAIR_REQUIRED");
        }
        boolean enabled(Family f) { return families.contains(f); }
    }
    record Interval(UUID bar,String status,UUID start,Map<Field,Double> observations,Technicals.Result technical,
                    SampleStats.Distribution distribution,List<SampleStats.Alert> alerts) {}
    record Relation(int pair,String frame,Instant end,String status,int matched,UUID first,UUID last,
                    Relationships.Report rolling,Relationships.Report expanding,Econometrics.Study tests,
                    List<SampleStats.Alert> alerts) {}
    record NativePair(int pair,AsyncStudy.Report result) {}
    record NativeAlert(UUID instrument,Instant open,String observation,Instant at,String source,List<SampleStats.Alert> alerts) {}
    record EvaluationOnly(UUID first,UUID last,double adverse,double favourable) {}
    record Report(String formula,String policy,Request request,Instant market,Instant knowledge,List<UUID> missing,
                  List<Interval> intervals,List<PriceProfile.Panel> profiles,List<Relation> relationships,
                  List<NativePair> asynchronous,List<NativeAlert> nativeAlerts,List<EvaluationOnly> evaluationOnly,long operations) {}
    private record Key(UUID id,String frame) {}
    private record Session(UUID id,Instant open) {}
    private record Observation(Bucket bar,UUID start,Map<Field,Double> values) {}
    private final Request r;
    private final HistoryBatch job;
    private final Map<String,NavigableSet<Instant>> calendar;
    private final Map<Session,Bucket> daily=new HashMap<>();
    private final Map<Session,MarketTape.Series> lanes=new HashMap<>();
    private final Map<Key,NavigableMap<Instant,Observation>> data=new LinkedHashMap<>();
    private final Map<UUID,Map<Field,Double>> additional=new HashMap<>();
    private final List<Interval> intervals=new ArrayList<>();
    private final List<PriceProfile.Panel> profiles=new ArrayList<>();
    private final List<Relation> relationships=new ArrayList<>();
    private final List<NativePair> nativePairs=new ArrayList<>();
    private final List<NativeAlert> nativeAlerts=new ArrayList<>();
    private final List<EvaluationOnly> evaluations=new ArrayList<>();
    private final List<UUID> missing=new ArrayList<>();
    private long work;
    private int calls,serialized;

    private DescriptiveStudy(HistoryBatch job) {
        this.job=job; r=job.analytics(); calendar=AdvancedVolatility.calendar(job);
        check(r.cohorts==null || !r.cohorts.known.isAfter(job.knowledge()),"COHORT_NOT_KNOWN");
    }
    private void charge(long units) {
        work=Math.addExact(work,units);
        check(work<=r.limits.operations,"STUDY_WORK_LIMIT");
    }
    private <T> void emit(List<T> target,T row) {
        check(++calls<=r.limits.evaluations,"STUDY_EVALUATIONS");
        serialized+=HistoryWorker.bytes(row).length+1;
        check(serialized<=r.limits.bytes,"STUDY_BYTES");
        target.add(row);
    }
    static Report replay(HistoryBatch job,List<Bucket> bars,List<HistoryPricing.Chain> pricing,MarketTape.Report tape,
                         AdvancedVolatility.Report advanced,ExposureHistory.Report exposure) {
        if(job.analytics()==null) return null;
        var d=new DescriptiveStudy(job);
        return d.build(bars,pricing,tape,advanced,exposure);
    }
    private Map<Field,Double> more(UUID id) {
        return additional.computeIfAbsent(id,z->new EnumMap<>(Field.class));
    }
    private Report build(List<Bucket> bars,List<HistoryPricing.Chain> pricing,MarketTape.Report tape,
                         AdvancedVolatility.Report advanced,ExposureHistory.Report exposure) {
        Map<Key,List<Bucket>> ordered=new LinkedHashMap<>();
        Map<Instant,Map<Instant,Double>> skew=new HashMap<>();
        if(advanced!=null) for(var cut:advanced.surfaces()) if(cut.fit()!=null && cut.fit().valid())
            for(var c:cut.fit().curves()) if(c.shape()!=null)
                skew.computeIfAbsent(cut.at(),z->new HashMap<>()).put(c.data().expiry(),c.shape().slope());
        Map<Instant,Double> vix=new HashMap<>();
        if(advanced!=null) for(var v:advanced.context()) vix.put(v.at(),v.points());
        int rows=0;
        for(var b:bars) {
            var id=b.contract().canonicalId();
            if(!r.instruments.contains(id)) continue;
            if(b.frame().equals("ONE_DAY")) daily.put(new Session(id,b.session()),b);
            if(!r.frames.contains(b.frame())) continue;
            check(++rows<=r.limits.observations,"OBSERVATION_LIMIT");
            ordered.computeIfAbsent(new Key(id,b.frame()),z->new ArrayList<>()).add(b);
            if(b.contract().product()==Product.SPOT && vix.containsKey(b.end())) more(b.id()).put(Field.VIX,vix.get(b.end()));
            var slope=skew.get(b.end());
            if(slope!=null && b.expiry()!=null && slope.containsKey(b.expiry())) more(b.id()).put(Field.SKEW,slope.get(b.expiry()));
        }
        for(var chain:pricing) {
            if(chain.basis()!=null && chain.future()!=null) more(chain.future()).put(Field.BASIS,chain.basis().doubleValue());
            var parity=new TreeMap<java.math.BigDecimal,HistoryPricing.Parity>();
            for(var entry:chain.parity()) parity.put(entry.strike(),entry);
            for(var leg:chain.options()) {
                if(leg.iv()!=null && leg.iv().isSuccess()) more(leg.bar()).put(Field.IV,leg.iv().impliedVolatility());
                var p=parity.get(leg.strike());
                if(p!=null) {
                    more(leg.bar()).put(Field.PARITY,p.minusCarry());
                    more(leg.bar()).put(Field.SYNTHETIC_FORWARD,p.closeImpliedForward());
                }
            }
        }
        if(exposure!=null) for(var c:exposure.cuts()) if("QUALIFIED".equals(c.status())) for(var pos:c.positions()) {
            more(pos.bar()).put(Field.GAMMA,pos.oiTimesGreek().get(Risk.GAMMA));
            var dist=c.distribution().get(Risk.GAMMA);
            if(dist!=null && dist.hhi()!=null) more(pos.bar()).put(Field.CONCENTRATION,dist.hhi());
        }
        if(tape!=null) for(var s:tape.series()) if(r.instruments.contains(s.source().target().canonicalId())) {
            lanes.put(new Session(s.source().target().canonicalId(),s.open()),s);
            rows+=s.points().size()+s.trades().classified().size();
            check(rows<=r.limits.observations,"OBSERVATION_LIMIT");
        }
        for(var id:r.instruments) {
            boolean present=false;
            for(var frame:r.frames) {
                var key=new Key(id,frame);
                if(ordered.containsKey(key)) { single(key,ordered.get(key)); present=true; }
            }
            if(!present) missing.add(id);
        }
        if(tape!=null && (r.enabled(Family.PROFILE) || r.enabled(Family.ALERTS))) tradeProfiles();
        for(int i=0;i<r.pairs.size();i++) {
            var p=r.pairs.get(i);
            if(r.enabled(Family.PAIRS)) for(var frame:r.frames) pair(i,p,frame);
            if(r.enabled(Family.ASYNCHRONOUS) && p.x.field==Field.CLOSE && p.y.field==Field.CLOSE) nativePair(i,p);
        }
        var report=new Report("descriptive-v2",CutIdentity.hash(r),r,job.market(),job.knowledge(),List.copyOf(missing),
                List.copyOf(intervals),List.copyOf(profiles),List.copyOf(relationships),List.copyOf(nativePairs),List.copyOf(nativeAlerts),
                List.copyOf(evaluations),work);
        check(HistoryWorker.bytes(report).length<=r.limits.bytes,"STUDY_BYTES");
        return report;
    }

    private static Technicals.Bar prices(Bucket b) {
        return new Technicals.Bar(b.open().doubleValue(),b.high().doubleValue(),b.low().doubleValue(),b.close().doubleValue(),
                b.volume()==null || b.contract().product()==Product.SPOT?null:b.volume().doubleValue());
    }
    private Bucket yesterday(Bucket b) {
        var days=calendar.get(b.contract().segment());
        var d=days==null?null:daily.get(new Session(b.contract().canonicalId(),days.lower(b.session())));
        return d!=null && d.usable() && d.source().equals(b.source()) && d.contract().equals(b.contract())
                && Objects.equals(d.expiry(),b.expiry())?d:null;
    }
    private void enrich(Bucket b,Map<Field,Double> v) {
        var lane=lanes.get(new Session(b.contract().canonicalId(),b.session()));
        if(lane==null || !lane.source().target().equals(b.contract())) return;
        var points=lane.points();
        int l=0,h=points.size();
        while(l<h) {
            int m=(l+h)>>>1;
            if(points.get(m).at().isAfter(b.end())) h=m; else l=m+1;
        }
        if(l==0) return;
        var x=points.get(l-1);
        if(!x.valid() || x.expires()!=null && !b.end().isBefore(x.expires()) || x.at().isBefore(b.start())
                || MarketTape.late(x.bidAt(),b.end(),min(r.clock.ageMs(),job.tape().rules().ageMs()))
                || MarketTape.late(x.askAt(),b.end(),min(r.clock.ageMs(),job.tape().rules().ageMs()))) return;
        var book=x.band().snapshot();
        v.put(Field.SPREAD,book.spreadBps().doubleValue());
        v.put(Field.IMBALANCE,x.extra().topImbalance());
        v.put(Field.DEPTH,(double)book.bids().displayed()+book.asks().displayed());
        if(x.flow()!=null) v.put(Field.OFI,x.flow().best());
        if(x.extra().ask().fullSweepCost()!=null) v.put(Field.IMPACT,x.extra().ask().fullSweepCost());
    }
    private static double[] tail(List<Double> history,int n) {
        double[] a=new double[n];
        for(int i=0;i<n;i++) a[i]=history.get(history.size()-n+i);
        return a;
    }
    private final class Monitor {
        final Map<Field,List<Double>> history=new EnumMap<>(Field.class);
        final Map<Field,SampleStats.Alert> alerts=new EnumMap<>(Field.class);
        List<SampleStats.Alert> add(Map<Field,Double> values) {
            if(!r.enabled(Family.ALERTS) && !r.seasonal) return List.of();
            history.keySet().retainAll(values.keySet());
            alerts.keySet().retainAll(values.keySet());
            for(var e:values.entrySet()) {
                var field=e.getKey();
                if(field==Field.CLOSE) continue;
                var prior=history.computeIfAbsent(field,k->new ArrayList<>());
                int count=min(prior.size(),r.window);
                if(count>=r.minimum) {
                    charge(count*4L);
                    var old=alerts.get(field);
                    alerts.put(field,SampleStats.alert(field.name(),e.getValue(),tail(prior,count),r.threshold,
                            r.decay,old==null||!old.state().equals(e.getValue()>old.median()?"HIGH":"LOW")?0:old.duration()));
                }
                prior.add(e.getValue());
            }
            return List.copyOf(alerts.values());
        }
    }
    private void single(Key key,List<Bucket> rows) {
        var series=new TreeMap<Instant,Observation>();
        data.put(key,series);
        Bucket prior=null,start=null;
        Technicals engine=null;
        Technicals.Opening opening=null;
        Monitor monitor=null;
        var seasons=new HashMap<List<?>,Monitor>();
        var returns=new ArrayList<Double>();
        var weights=new ArrayList<Double>();
        var visits=new ArrayList<PriceProfile.Visit>();
        var priorProfile=new HashMap<Instant,PriceProfile.Shape>();
        boolean dailyFrame=key.frame.equals("ONE_DAY");
        var closes=new HashMap<Instant,Instant>();
        for(var slice:job.slices()) if(slice.pin().contract().canonicalId().equals(key.id))
            closes.put(slice.pin().opening(),slice.pin().closing());
        double high=0,low=0;
        for(int i=0;i<rows.size();i++) {
            var b=rows.get(i);
            boolean last=i+1==rows.size() || !AdvancedVolatility.adjacent(rows.get(i+1),b,calendar);
            if(!b.usable() || b.close().doubleValue()>1e50 || b.low().doubleValue()<1e-50 || b.high().doubleValue()>1e50) {
                emit(intervals,new Interval(b.id(),b.usable()?"PRICE_DOMAIN":b.reason(),null,Map.of(),null,null,List.of()));
                prior=null; seasons.clear(); continue;
            }
            boolean linked=AdvancedVolatility.adjacent(b,prior,calendar);
            var yesterday=yesterday(b);
            boolean volumeChange=linked && prior.origin().mode()!=b.origin().mode();
            if(volumeChange) {
                engine.resetVolume();
                weights.clear();
                monitor.history.remove(Field.VOLUME);
                monitor.alerts.remove(Field.VOLUME);
            }
            if(!linked) {
                if(dailyFrame || yesterday==null || prior==null || !prior.session().equals(yesterday.session())
                        || !b.start().equals(b.session())) seasons.clear();
                prior=null;
                start=b;
                engine=new Technicals(r.indicators,dailyFrame||yesterday==null||!b.start().equals(b.session())?null:prices(yesterday));
                returns.clear(); weights.clear(); visits.clear(); monitor=new Monitor();
                high=b.high().doubleValue(); low=b.low().doubleValue();
            }
            var price=prices(b);
            var ta=engine.step(price);
            if(!dailyFrame) {
                if(opening==null || !opening.matches(b)) opening=new Technicals.Opening(b,r.indicators.opening());
                ta=opening.apply(b,ta,closes.get(b.session()));
            }
            charge(32L+6L*r.indicators.period()+3L*r.indicators.slow());
            high=max(high,price.h()); low=min(low,price.l());
            var v=new EnumMap<Field,Double>(Field.class);
            v.putAll(additional.getOrDefault(b.id(),Map.of()));
            v.put(Field.CLOSE,price.c()); v.put(Field.RANGE,ta.action().range());
            if(yesterday!=null && b.start().equals(b.session())) v.put(Field.GAP,price.o()/yesterday.close().doubleValue()-1);
            if(price.volume()!=null) v.put(Field.VOLUME,price.volume());
            if(b.contract().product()!=Product.SPOT && b.oi()!=null) {
                v.put(Field.OI,b.oi().doubleValue());
                if(linked && b.oiChange()!=null) v.put(Field.OI_CHANGE,b.oiChange().doubleValue());
            }
            enrich(b,v);
            if(linked) {
                double change=ta.action().logReturn();
                returns.add(change); weights.add(price.volume()==null?Double.NaN:price.volume());
                v.put(Field.RETURN,change); v.put(Field.VOLATILITY,abs(change));
                var prev=series.lastEntry().getValue().values;
                if(v.containsKey(Field.BASIS) && prev.containsKey(Field.BASIS))
                    v.put(Field.BASIS_CONVERGENCE,abs(prev.get(Field.BASIS))-abs(v.get(Field.BASIS)));
                if(v.containsKey(Field.OI_CHANGE)) v.put(Field.PRICE_OI,change*v.get(Field.OI_CHANGE));
                if(!volumeChange && v.containsKey(Field.VOLUME) && prev.containsKey(Field.VOLUME))
                    v.put(Field.PRICE_VOLUME,change*(v.get(Field.VOLUME)-prev.get(Field.VOLUME)));
            }
            check(v.values().stream().allMatch(a->a!=null && Double.isFinite(a)),"STUDY_VALUE");
            series.put(b.end(),new Observation(b,start.id(),v));
            long length=Duration.between(b.start(),b.end()).toSeconds();
            boolean partial=!dailyFrame && length!=Candle.nominalSeconds(key.frame);
            var current=monitor;
            if(r.seasonal) {
                var close=closes.get(b.session());
                String type=r.cohorts==null?"SCHEDULE":r.cohorts.sessionTypes.getOrDefault(b.session(),"UNCLASSIFIED/"+b.session());
                String spread=r.cohorts==null?"ALL":r.cohorts.spread(v.get(Field.SPREAD));
                var cohort=List.of(type,spread,Duration.between(b.session(),b.start()),length,Duration.between(b.session(),close),
                        b.session().atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalTime(),b.origin().mode(),b.contract().expiry()!=null &&
                        b.contract().expiry().equals(b.session().atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate()));
                current=seasons.computeIfAbsent(cohort,k->new Monitor());
            }
            var alerts=partial?List.<SampleStats.Alert>of():current.add(v);
            if(r.seasonal) for(var alert:alerts)
                if(alert.field().equals("VOLUME") && alert.center()>0)
                    v.put(Field.SEASONAL_VOLUME_RATIO,alert.value()/alert.center());
            if(!r.enabled(Family.ALERTS)) alerts=List.of();
            if(last || ta.samples()%r.cadence==0) {
                int n=min(returns.size(),r.window);
                SampleStats.Distribution distribution=null;
                if(r.enabled(Family.DISTRIBUTION) && n>=r.minimum && !partial) {
                    var w=weights.size()>=n?tail(weights,n):null;
                    distribution=SampleStats.describe(tail(returns,n),w!=null && Arrays.stream(w).allMatch(Double::isFinite)?w:null,r.tail);
                    charge(n*4L);
                }
                emit(intervals,new Interval(b.id(),partial?"PARTIAL_INTERVAL":n<r.minimum?"WARM_UP":"MEASURED",
                        start.id(),Collections.unmodifiableMap(v),r.enabled(Family.TECHNICAL)?ta:null,distribution,alerts));
                if(last) emit(evaluations,new EvaluationOnly(start.id(),b.id(),low/start.open().doubleValue()-1,
                        high/start.open().doubleValue()-1));
            }
            if(!dailyFrame && r.enabled(Family.PROFILE) && b.contract().tickSize()!=null &&
                    b.contract().tickSize().signum()>0 && start.start().equals(b.session())) {
                visits.add(new PriceProfile.Visit(b.start(),b.end(),b.low(),b.high(),b.open(),b.close(),
                        price.volume()==null?null:b.volume()));
                if(last) {
                    var close=closes.get(b.session());
                    var profile=new PriceProfile(r.profile,b.contract().tickSize(),b.session(),close,false);
                    var panel=profile.panel(key.id,key.frame,visits,b.end(),yesterday==null?null:priorProfile.get(yesterday.session()));
                    emit(profiles,panel);
                    if(close.equals(b.end())) priorProfile.put(b.session(),panel.session().time());
                    charge(4L*r.profile.maxVisits());
                }
            }
            prior=b;
        }
    }
    private void tradeProfiles() {
        for(var lane:job.tape().lanes()) {
            var b=lane.source().target();
            var s=lanes.get(new Session(b.canonicalId(),lane.open()));
            if(s==null) continue;
            if(r.enabled(Family.ALERTS)) {
                Monitor monitor=new Monitor();
                int segment=-1;
                String spread=null;
                for(var x:s.points()) {
                    if(!x.valid()) continue;
                    var snap=x.band().snapshot();
                    var condition=r.cohorts==null?"ALL":r.cohorts.spread(snap.spreadBps().doubleValue());
                    if(x.segment()!=segment || !condition.equals(spread)) {
                        segment=x.segment(); spread=condition; monitor=new Monitor();
                    }
                    var v=new EnumMap<Field,Double>(Field.class);
                    v.put(Field.DEPTH,(double)snap.bids().displayed()+snap.asks().displayed());
                    v.put(Field.SPREAD,snap.spreadBps().doubleValue());
                    v.put(Field.IMBALANCE,x.extra().topImbalance());
                    if(x.flow()!=null) v.put(Field.OFI,x.flow().best());
                    if(x.extra().ask().fullSweepCost()!=null) v.put(Field.IMPACT,x.extra().ask().fullSweepCost());
                    var alerts=monitor.add(v);
                    if(!alerts.isEmpty()) emit(nativeAlerts,new NativeAlert(b.canonicalId(),lane.open(),x.id(),x.at(),
                            "SNAPSHOT",alerts));
                }
            }
            if(!lane.complete() || !Set.of("COMPLETE_NATIVE","CLASSIFICATION_PROXY").contains(s.trades().status()))
                continue;
            var seen=new TreeMap<Long,PriceProfile.Visit>();
            for(var t:lane.prints()) if(!t.known().isAfter(job.knowledge()) && !t.at().isAfter(job.market()))
                seen.put(t.sequence(),new PriceProfile.Visit(t.at(),t.at(),t.price(),t.price(),t.price(),t.price(),t.units()));
            if(r.enabled(Family.ALERTS)) {
                var monitor=new Monitor();
                double cash=0,units=0;
                for(var item:seen.entrySet()) {
                    var v=item.getValue();
                    units+=v.units();
                    cash+=v.units()*v.close().doubleValue();
                    var alerts=monitor.add(Map.of(Field.VWAP_DISTANCE,v.close().doubleValue()-cash/units));
                    if(!alerts.isEmpty()) emit(nativeAlerts,new NativeAlert(b.canonicalId(),lane.open(),
                            item.getKey().toString(),v.at(),"TRADE_SEQUENCE",alerts));
                }
            }
            if(!r.enabled(Family.PROFILE)) continue;
            var profile=new PriceProfile(r.profile,b.tickSize(),lane.open(),lane.close(),true);
            emit(profiles,profile.panel(b.canonicalId(),"EXECUTIONS",List.copyOf(seen.values()),lane.close(),null));
            charge(4L*seen.size());
        }
    }

    private boolean fits(Observation a,Observation b) {
        return a!=null && b!=null && a.bar.samePeriod(b.bar) && (a.bar.frame().equals("ONE_DAY") ||
                Duration.between(a.bar.start(),a.bar.end()).equals(Duration.ofSeconds(Candle.nominalSeconds(a.bar.frame()))));
    }
    private static String basis(Observation sample,Ref ref) {
        return ref.field==Field.VOLUME || ref.field==Field.PRICE_VOLUME ? sample.bar.origin().mode().name() : "";
    }
    private void pair(int index,Pair p,String frame) {
        var a=data.get(new Key(p.x.instrument,frame));
        var b=data.get(new Key(p.y.instrument,frame));
        var c=p.control==null?null:data.get(new Key(p.control.instrument,frame));
        if(a==null || b==null || p.control!=null && c==null) {
            emit(relationships,new Relation(index,frame,job.market(),"MISSING_SERIES",0,null,null,null,null,null,List.of()));
            return;
        }
        var times=new TreeSet<>(a.keySet());
        times.addAll(b.keySet());
        if(c!=null) times.addAll(c.keySet());
        var x=new ArrayList<Double>();
        var y=new ArrayList<Double>();
        var z=new ArrayList<Double>();
        var monitor=new Monitor();
        var ids=new ArrayList<UUID>();
        Relationships.Report previous=null;
        List<Object> prior=null;
        for(var end:times) {
            var left=a.get(end);
            var right=b.get(end);
            var third=c==null?null:c.get(end);
            boolean valid=fits(left,right) && left.values.containsKey(p.x.field) && right.values.containsKey(p.y.field)
                    && (c==null || fits(left,third) && third.values.containsKey(p.control.field));
            List<Object> starts=valid?List.of(left.start,right.start,third==null?left.start:third.start,
                    basis(left,p.x),basis(right,p.y),third==null?"":basis(third,p.control)):null;
            if(!valid || !starts.equals(prior)) {
                x.clear(); y.clear(); z.clear(); ids.clear();
                previous=null; monitor=new Monitor();
            }
            prior=starts;
            if(valid) {
                x.add(left.values.get(p.x.field)); y.add(right.values.get(p.y.field));
                if(third!=null) z.add(third.values.get(p.control.field));
                ids.add(left.bar.id());
            }
            int n=x.size();
            if(!end.equals(times.last()) && (n<r.minimum || n%r.cadence!=0)) continue;
            if(n<r.minimum) {
                emit(relationships,new Relation(index,frame,end,valid?"WARM_UP":"MISSING_OR_UNALIGNED",n,
                        null,null,null,null,null,List.of()));
                continue;
            }
            charge((long)n*(64+8*r.lag));
            int span=min(r.window,n);
            var xx=tail(x,span);
            var yy=tail(y,span);
            var rolling=Relationships.compute(xx,yy,c==null?null:tail(z,span),r.lag,r.minimum,r.decay,
                    previous!=null && previous.n()==span?previous:null);
            var expanded=span==n?null:Relationships.compute(tail(x,n),tail(y,n),c==null?null:tail(z,n),
                    r.lag,r.minimum,r.decay,null);
            Econometrics.Study tests=null;
            if(r.enabled(Family.ECONOMETRICS) && p.x.field==Field.CLOSE && p.y.field==Field.CLOSE) {
                var u=left.bar.contract();
                var v=right.bar.contract();
                boolean same=p.commonPrice && u.product()!=Product.OPTION && v.product()!=Product.OPTION
                        && u.product()!=v.product() && u.underlyingId().equals(v.underlyingId());
                charge((long)span*(12*r.tests.lags()*r.tests.lags()+8*r.tests.bandwidth()+32));
                tests=Econometrics.compute(xx,yy,r.tests,same);
            }
            var metrics=new EnumMap<Field,Double>(Field.class);
            if(span==r.window && rolling.pearson()!=null) metrics.put(Field.CORRELATION,rolling.pearson());
            if(span==r.window && rolling.peak()!=null) metrics.put(Field.PEAK_LAG,rolling.peak().doubleValue());
            emit(relationships,new Relation(index,frame,end,rolling.status(),n,ids.getFirst(),ids.getLast(),
                    rolling,expanded,tests,monitor.add(metrics)));
            previous=rolling;
        }
    }
    private void nativePair(int index,Pair p) {
        boolean found=false;
        for(var key:lanes.keySet().stream().filter(k->k.id.equals(p.x.instrument))
                .sorted(Comparator.comparing(Session::open)).toList()) {
            var a=lanes.get(key);
            var b=lanes.get(new Session(p.y.instrument,key.open));
            if(b==null || a.source().provider()!=b.source().provider()) continue;
            found=true;
            charge((a.points().size()+b.points().size())*(10L+2*r.lag)+2L*r.clock.maxSteps());
            var x=AsyncStudy.samples(a,r.clock,r.limits.observations,job.tape().rules().ageMs());
            var y=AsyncStudy.samples(b,r.clock,r.limits.observations,job.tape().rules().ageMs());
            emit(nativePairs,new NativePair(index,AsyncStudy.measure(key.open,x,y,r.clock,r.lag)));
        }
        if(!found) emit(nativePairs,new NativePair(index,new AsyncStudy.Report(null,0,0,"NO_MATCHING_TAPE",List.of(),List.of())));
    }
}
