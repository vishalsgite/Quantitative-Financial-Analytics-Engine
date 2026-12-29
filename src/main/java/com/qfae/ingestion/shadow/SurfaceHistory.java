package com.qfae.ingestion.shadow;

import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.volatility.implied.SmileCalibration;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;
import static com.qfae.ingestion.shadow.AdvancedVolatility.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.Side;
import static com.qfae.ingestion.shadow.HistoryAnalytics.Bucket;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.MarketTape.late;
import static com.qfae.volatility.implied.SmileCalibration.*;

/** Comparable forward surfaces are fitted only on requested valuation cuts. */
final class SurfaceHistory {
    private SurfaceHistory() {}
    record Motion(Instant expiry,Variation.Move atm,Variation.Move slope,Variation.Move curvature,
                  Variation.Move leftWing,Variation.Move rightWing,Variation.Move callDelta,Variation.Move putDelta,
                  Double deformation) {}
    record Cut(Instant at,String status,String lineage,Surface fit,List<Motion> movements,Variation.Move constant) {}

    static final class Index {
        private final Map<UUID,NavigableMap<Instant,MarketTape.Point>> quotes=new HashMap<>();
        private final Map<UUID,NavigableMap<Instant,String>> sources=new HashMap<>();
        private final Set<Instant> drought=new HashSet<>();
        private final long age;
        Index(MarketTape.Report tape,Request request) {
            age=Math.min(request.maxAgeMs(),request.maxSkewMs());
            if(tape==null) return;
            for(var lane:tape.series()) {
                var id=lane.source().target().canonicalId();
                var series=quotes.computeIfAbsent(id,k->new TreeMap<>());
                var labels=sources.computeIfAbsent(id,k->new TreeMap<>());
                String key=CutIdentity.hash(lane.source().provider(),lane.source().generation(),lane.source().master(),
                        lane.source().origin(),lane.source().mapping(),lane.source().instance(),lane.status());
                for(var x:lane.points()) {
                    series.put(x.at(),x);
                    labels.put(x.at(),key);
                    if(x.recovery()!=null && x.recovery().state().equals("DROUGHT")) drought.add(x.at());
                }
            }
        }
        boolean drought(Instant end) { return drought.contains(end); }
        String source(Bucket b) { return sources.get(b.contract().canonicalId()).floorEntry(b.end()).getValue(); }
        MarketTape.Point get(Bucket b) {
            var series=quotes.get(b.contract().canonicalId());
            if(series==null) return null;
            var found=series.floorEntry(b.end());
            if(found==null || found.getKey().isBefore(b.session())) return null;
            var p=found.getValue();
            if(!p.valid() || p.expires()!=null && !p.expires().isAfter(b.end())
                    || late(p.bidAt(),b.end(),age) || late(p.askAt(),b.end(),age)) return null;
            return p;
        }
    }

    private static Double variance(BrentImpliedVolatilitySolver solver,HistoryPricing.Leg leg,double price,double tick) {
        var iv=solver.solveMarket(leg.input(),price,tick);
        return iv.isSuccess() && iv.impliedVolatility()>0 ?
                leg.input().time()*iv.impliedVolatility()*iv.impliedVolatility() : null;
    }

    private static Slice slice(HistoryPricing.Chain chain,Map<UUID,Bucket> bars,Index book,Request r,
                               BrentImpliedVolatilitySolver solver,Set<String> lineage) {
        if(chain.options().isEmpty()) return null;
        var first=chain.options().getFirst().input();
        double forward=first.model()==PricingModelType.BLACK_76 ? first.underlying() : chain.carryForward();
        double discount=Math.exp(-first.rate()*first.time());
        var pairs=new TreeMap<BigDecimal,Map<Side,HistoryPricing.Leg>>();
        for(var leg:chain.options()) {
            var pair=pairs.computeIfAbsent(leg.strike(),k->new EnumMap<>(Side.class));
            check(pair.put(leg.side(),leg)==null,"DUPLICATE_STRIKE_SIDE");
        }
        var nodes=new ArrayList<Node>();
        var low=new double[pairs.size()];
        var high=new double[pairs.size()];
        var target=new double[pairs.size()];
        Double tick=null;
        boolean quoted=r.premium()==Premium.PAIRED_BOOK;
        String bookSource=null;
        var key=CutIdentity.hash(first.model(),r.premium(),bars.get(chain.spot()).source());
        lineage.add(key);
        for(var entry:pairs.entrySet()) {
            double strike=entry.getKey().doubleValue();
            var pair=entry.getValue();
            var leg=pair.get(strike>=forward ? Side.CE : Side.PE);
            if(leg==null || pair.size()!=2) continue;
            var b=bars.get(leg.bar());
            Double value=leg.totalVariance(),bid=null,ask=null;
            String evidence=leg.bar().toString();
            if(quoted) {
                var ce=bars.get(pair.get(Side.CE).bar());
                var pe=bars.get(pair.get(Side.PE).bar());
                var call=book.get(ce);
                var put=book.get(pe);
                if(call==null || put==null || !book.source(ce).equals(book.source(pe))
                        || ce.contract().tickSize().compareTo(pe.contract().tickSize())!=0) continue;
                if(bookSource!=null && !bookSource.equals(book.source(ce))) return null;
                bookSource=book.source(ce);
                double step=b.contract().tickSize().doubleValue();
                if(tick!=null && tick!=step) continue;
                tick=step;
                var otm=strike>=forward ? call.band() : put.band();
                bid=variance(solver,leg,otm.bestBid().doubleValue(),tick);
                ask=variance(solver,leg,otm.bestAsk().doubleValue(),tick);
                value=variance(solver,leg,otm.snapshot().mid().doubleValue(),tick);
                if(bid==null || ask==null || value==null || value<bid || value>ask) continue;
                int j=nodes.size();
                double shift=discount*(forward-strike);
                low[j]=Math.max(Math.max(call.band().bestBid().doubleValue(),put.band().bestBid().doubleValue()+shift),
                        Math.max(0,shift));
                high[j]=Math.min(Math.min(call.band().bestAsk().doubleValue(),put.band().bestAsk().doubleValue()+shift),
                        discount*forward);
                target[j]=(call.mid()+put.mid()+shift)/2;
                lineage.add(book.source(ce));
                evidence=CutIdentity.hash(ce.id(),pe.id(),call.id(),put.id(),call.bidId(),call.askId(),put.bidId(),put.askId());
            }
            if(value==null || value<=0) continue;
            lineage.add(CutIdentity.hash(b.contract(),b.source(),b.expiry()));
            nodes.add(new Node(strike,Math.log(strike/forward),value,bid,ask,null,evidence));
        }
        if(quoted && nodes.size()>=r.fit().minStrikes()) {
            int n=nodes.size();
            var projection=SmileCalibration.project(nodes,Arrays.copyOf(low,n),Arrays.copyOf(high,n),
                    Arrays.copyOf(target,n),forward,discount,first.time(),tick,solver,r.fit());
            if(projection.isEmpty()) return null;
            nodes=new ArrayList<>(projection);
        }
        return new Slice(chain.expiry(),first.time(),forward,discount,CutIdentity.hash(key,bookSource),
                nodes,pairs.size()-nodes.size());
    }

    private static final class Track {
        private final Map<String,Variation.Tracker> trackers=new HashMap<>();
        private final Variation.Rules rules;
        Track(Variation.Rules rules) { this.rules=rules; }
        Variation.Move add(String field,Instant at,Double value) {
            if(value==null) { trackers.remove(field); return null; }
            return trackers.computeIfAbsent(field,k->new Variation.Tracker(rules)).add(at,value);
        }
        Motion record(Instant at,Curve c,double wing) {
            var h=c.shape();
            var model=c.ssvi().parameters();
            var d=c.data();
            String key=d.expiry().toString();
            var atm=add(key,at,h.atm());
            var left=add(key+"-",at,d.nodes().getFirst().k()<=-wing ? Math.sqrt(model.at(-wing)/d.years()) : null);
            var right=add(key+"+",at,d.nodes().getLast().k()>=wing ? Math.sqrt(model.at(wing)/d.years()) : null);
            Double deformation=null;
            if(atm.change()!=null && left!=null && left.change()!=null && right!=null && right.change()!=null)
                deformation=Math.hypot(left.change()-atm.change(),right.change()-atm.change());
            return new Motion(d.expiry(),atm,add(key+"s",at,h.slope()),add(key+"c",at,h.curvature()),left,right,
                    add(key+"C",at,h.callDeltaIv()),add(key+"P",at,h.putDeltaIv()),deformation);
        }
    }

    static List<Cut> fit(HistoryBatch job,Request r,NavigableMap<Instant,List<HistoryPricing.Chain>> inputs,
                         Map<UUID,Bucket> bars,Index book) {
        var out=new ArrayList<Cut>();
        var p=job.policy();
        var solver=new BrentImpliedVolatilitySolver(p.iterations(),p.tolerance(),p.volMin(),p.volMax(),p.volRadius());
        int attempts=0;
        Cut previous=null;
        Track track=new Track(r.rules());
        for(var item:inputs.entrySet()) {
            var at=item.getKey();
            var slices=new ArrayList<Slice>();
            var lineage=new TreeSet<String>();
            boolean missing=false;
            for(var chain:item.getValue()) {
                if(!at.isBefore(chain.expiry())) continue;
                var s=slice(chain,bars,book,r,solver,lineage);
                if(s==null || s.nodes().size()<r.fit().minStrikes()) missing=true;
                else slices.add(s);
            }
            String key=CutIdentity.hash(job.policy().rate(),job.policy().dividend(),lineage);
            var spot=item.getValue().getFirst().spot();
            if(previous!=null && (!key.equals(previous.lineage) || spot==null || bars.get(spot).previousClose()==null)) {
                previous=null;
                track=new Track(r.rules());
            }
            String reason=missing ? "UNQUALIFIED_OR_SPARSE" : slices.size()<r.fit().minMaturities()
                    ? "MATURITY_COVERAGE" : attempts>=r.maxFits() ? "FIT_BUDGET" : null;
            if(reason==null && previous!=null && at.isBefore(previous.at.plusMillis(r.cadenceMs()))
                    && !material(slices,previous.fit,r.materialChange())) reason="CADENCE";
            if(reason!=null) {
                out.add(new Cut(at,reason,key,null,List.of(),null));
                if(!reason.equals("CADENCE")) { previous=null; track=new Track(r.rules()); }
                continue;
            }
            attempts++;
            var fit=SmileCalibration.calibrate(slices,r.fit(),previous==null ? null : previous.fit);
            var movements=new ArrayList<Motion>();
            if(fit.valid()) for(var c:fit.curves()) movements.add(track.record(at,c,r.fit().wing()));
            var cut=new Cut(at,fit.status(),key,fit,List.copyOf(movements),
                    fit.valid() ? track.add("constant",at,fit.constantIv()) : null);
            out.add(cut);
            previous=fit.valid() ? cut : null;
            if(previous==null) track=new Track(r.rules());
        }
        return List.copyOf(out);
    }

    private static boolean material(List<Slice> current,Surface old,double threshold) {
        if(current.size()!=old.curves().size()) return true;
        for(int i=0;i<current.size();i++) {
            var before=old.curves().get(i).data().nodes();
            var after=current.get(i).nodes();
            if(before.size()!=after.size()) return true;
            for(int k=0;k<before.size();k++) if(Math.abs(before.get(k).w()-after.get(k).w())>=threshold) return true;
        }
        return false;
    }
}
