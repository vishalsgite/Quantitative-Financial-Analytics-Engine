package com.qfae.ingestion.shadow;

import java.time.*;
import java.math.BigDecimal;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryAnalytics.Bucket;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.volatility.realized.LogReturnCalculator.logRatio;
import static java.lang.Math.*;

/** No news acquisition. Release clocks and independent variance expectations are approved capture evidence. */
final class Reaction {
    record Release(UUID id,String gmieRevision,Instant publication,Instant received,Instant approved,
                   int before,int after,double muted) {
        Release {
            check(id!=null && Portfolio.label(gmieRevision) && !publication.isAfter(received) && !received.isAfter(approved)
                    && before>0 && after>0 && before+after<=4096 && before<=4096 && after<=4096 &&
                    muted>=0 && Double.isFinite(muted),"GMIE_EVIDENCE");
        }
    }
    record Expectation(UUID underlying,Instant at,Instant expiry,String calendar,String frame,String convention,
                       Instant known,String physicalSource,String neutralSource,double physical,double neutral) {
        Expectation {
            check(underlying!=null && at.isBefore(expiry) && Portfolio.label(calendar) && Portfolio.label(frame)
                    && Portfolio.label(physicalSource) && Portfolio.label(neutralSource) &&
                    !physicalSource.equals(neutralSource) && known!=null && physical>=0 && neutral>=0 &&
                    Double.isFinite(physical+neutral) && "INTEGRATED_LOG_QV".equals(convention),"EXPECTATION");
        }
    }
    record Premium(Instant expiry,String status,Double physical,Double riskNeutral,Double expectedSpread) {}
    record Window(UUID event,UUID instrument,String state,Instant availableAfter,UUID pre,UUID anchor,UUID end,
                  Double prior,Double immediate,Double subsequent,Double low,Double high,Double varianceRateShift,
                  Double ivChange,Double skewChange,Double termChange,Double spreadChange,Double depthChange,
                  BigDecimal intervalVolumeUnits,BigDecimal oiChangeUnits) {}
    record Track(UUID instrument,String status,List<UUID> observations,Double overnight,Extremes.Sample tests,
                 List<String> evidence) {}
    record Coincidence(UUID left,UUID right,int paired,int coJumps,int jointLosses,Double conditionalLoss) {}
    record Panel(List<Track> tracks,List<Coincidence> joint,List<Window> evaluationOnly,List<Premium> expectations) {}
    private final Map<UUID,NavigableMap<Instant,Bucket>> grids=new HashMap<>();
    private final Map<Instant,SurfaceHistory.Cut> fits=new HashMap<>();
    private final Map<String,NavigableSet<Instant>> calendar;
    private final ResearchStudy engine;
    private final SurfaceHistory.Index quotes;
    private final ResearchStudy.Request settings;
    private final HistoryBatch job;
    private final Map<UUID,Bucket> byId=new HashMap<>();
    Reaction(ResearchStudy study,Collection<Bucket> bars,AdvancedVolatility.Report advanced,SurfaceHistory.Index quotes) {
        engine=study; settings=study.settings; job=study.job; this.quotes=quotes;
        calendar=AdvancedVolatility.calendar(job);
        for(var b:bars) {
            byId.put(b.id(),b);
            grids.computeIfAbsent(b.contract().canonicalId(),x->new TreeMap<>()).put(b.end(),b);
        }
        if(advanced!=null && advanced.frame().equals(job.policy().pricingFrame()))
            for(var c:advanced.surfaces()) if(c.fit()!=null && c.fit().valid()) fits.put(c.at(),c);
    }
    private boolean complete(Bucket b) {
        return b!=null && b.usable() && b.close().signum()>0 && b.open().signum()>0 &&
                (b.frame().equals("ONE_DAY") || Duration.between(b.start(),b.end()).equals(Duration.ofSeconds(Candle.nominalSeconds(b.frame()))));
    }
    private MarketTape.Point point(Bucket b) {
        if(quotes==null) return null;
        var v=quotes.get(b);
        return v!=null && !v.known().isAfter(job.knowledge())?v:null;
    }
    private static double depth(MarketTape.Point p) {
        var s=p.band().snapshot();
        return (double)s.bids().displayed()+s.asks().displayed();
    }
    private Track track(UUID id,NavigableMap<Instant,Bucket> grid,Instant at) {
        var b=grid.get(at);
        if(!complete(b)) return new Track(id,b!=null && !b.usable()?b.reason():"MISSING_OR_PARTIAL",
                List.of(),null,null,List.of("NO_CONTINUITY"));
        var rules=settings.extremes();
        var current=b;
        var rows=new ArrayList<UUID>();
        var values=new ArrayList<Double>();
        var tags=new ArrayList<String>();
        boolean daily=b.frame().equals("ONE_DAY");
        Double overnight=null;
        if(daily) {
            var before=grid.lowerEntry(at);
            if(before!=null && AdvancedVolatility.adjacent(b,before.getValue(),calendar))
                overnight=logRatio(b.open().doubleValue(),before.getValue().close().doubleValue());
            return new Track(id,"DAILY_GAP_ONLY",List.of(b.id()),overnight,null,List.of("INTRADAY_TEST_UNAVAILABLE"));
        }
        while(values.size()<rules.lookback()) {
            var entry=grid.lowerEntry(current.end());
            var prev=entry==null?null:entry.getValue();
            boolean first=current.start().equals(current.session());
            if(!first && (!complete(prev) || !AdvancedVolatility.adjacent(current,prev,calendar))) {
                tags.add("INTERRUPTED_BASELINE"); break;
            }
            rows.add(current.id());
            values.add(logRatio(current.close().doubleValue(),(first?current.open():prev.close()).doubleValue()));
            if(first) break;
            current=prev;
        }
        Collections.reverse(rows); Collections.reverse(values);
        var now=point(b);
        if(now==null) tags.add("NO_QUALIFIED_BOOK");
        else {
            var prior=grid.lowerEntry(at);
            var old=prior==null?null:point(prior.getValue());
            if(old!=null && old.segment()==now.segment() && AdvancedVolatility.adjacent(b,prior.getValue(),calendar)) {
                if(now.band().snapshot().spreadBps().compareTo(old.band().snapshot().spreadBps())>0) tags.add("WIDER_SPREAD");
                if(depth(now)<depth(old)) tags.add("DEPTH_REDUCTION");
            } else tags.add("NO_BOOK_BASELINE");
        }
        if(b.expiry()!=null && !b.expiry().isBefore(b.start()) && !b.expiry().isAfter(b.end())) tags.add("EXPIRY");
        engine.debit((long)values.size()*(rules.bootstrap()*2+rules.local()+1));
        var sample=values.isEmpty()?null:Extremes.measure(values.stream().mapToDouble(x->x).toArray(),rules);
        return new Track(id,sample==null?"NO_RETURNS":sample.status(),List.copyOf(rows),null,sample,List.copyOf(tags));
    }
    private Double iv(Bucket b) {
        var l=engine.legs.get(b.id());
        return l!=null && l.iv().isSuccess()?l.iv().impliedVolatility():null;
    }
    private static Double difference(Double a,Double b) { return a==null || b==null?null:b-a; }
    private Double surface(Bucket a,Bucket b,boolean skew) {
        var p=fits.get(a.end()); var q=fits.get(b.end());
        if(p==null || q==null || !p.lineage().equals(q.lineage())) return null;
        var x=p.fit().curves(); var y=q.fit().curves();
        if(x.size()<2 || x.size()!=y.size()) return null;
        for(int i=0;i<x.size();i++) if(!x.get(i).data().expiry().equals(y.get(i).data().expiry()) ||
                x.get(i).shape()==null || y.get(i).shape()==null) return null;
        return skew?y.getFirst().shape().slope()-x.getFirst().shape().slope():
                (y.get(1).shape().atm()-y.getFirst().shape().atm())-(x.get(1).shape().atm()-x.getFirst().shape().atm());
    }
    private Window event(Release e,UUID id,NavigableMap<Instant,Bucket> grid,Instant at) {
        var a=grid.get(e.publication);
        var unavailable=new Window(e.id,id,"INCOMPLETE_OR_UNALIGNED",null,null,null,null,null,null,null,null,null,null,
                null,null,null,null,null,null,null);
        if(!complete(a)) return unavailable;
        var path=new ArrayList<Bucket>();
        for(var b:grid.headMap(e.publication,true).descendingMap().values()) {
            path.add(b);
            if(path.size()==e.before+1) break;
        }
        if(path.size()!=e.before+1) return unavailable;
        Collections.reverse(path);
        for(var b:grid.subMap(e.publication,false,at,true).values()) {
            path.add(b);
            if(path.size()==e.before+e.after+1) break;
        }
        if(path.size()!=e.before+e.after+1) return unavailable;
        var first=path.getFirst(); var last=path.getLast();
        double pre=0,post=0,lo=0,hi=0;
        boolean derivative=a.contract().product()!=Product.SPOT;
        var config=job.policy().positioning();
        var vol=derivative && config!=null?Positioning.evidence(a,config.volumeUnits(),job.knowledge()):null;
        var oi=derivative?Positioning.evidence(a,job.policy().units(),job.knowledge()):null;
        BigDecimal volume=vol==null?null:BigDecimal.ZERO;
        for(int i=1;i<path.size();i++) {
            var b=path.get(i); var prev=path.get(i-1);
            if(!complete(b) || !complete(prev) || !AdvancedVolatility.adjacent(b,prev,calendar)) return unavailable;
            double r=logRatio(b.close().doubleValue(),prev.close().doubleValue());
            if(i<=e.before) pre+=r*r;
            else {
                post+=r*r;
                lo=min(lo,logRatio(b.low().doubleValue(),a.close().doubleValue()));
                hi=max(hi,logRatio(b.high().doubleValue(),a.close().doubleValue()));
                if(volume!=null && b.volume()!=null && a.origin().mode()==b.origin().mode() &&
                        vol.equals(Positioning.evidence(b,config.volumeUnits(),job.knowledge())))
                    volume=volume.add(BigDecimal.valueOf(b.volume()).multiply(BigDecimal.valueOf(vol.verifiedMultiplier(b.contract()))));
                else volume=null;
                if(oi!=null && !oi.equals(Positioning.evidence(b,job.policy().units(),job.knowledge()))) oi=null;
            }
        }
        var p=point(a); var q=point(last);
        boolean linked=p!=null && q!=null && q.segment()==p.segment() && a.session().equals(last.session());
        double immediate=logRatio(path.get(e.before+1).close().doubleValue(),a.close().doubleValue());
        double change=logRatio(last.close().doubleValue(),a.close().doubleValue());
        String state=abs(change)<=e.muted?"MUTED":abs(immediate)<=e.muted?"DELAYED":immediate*change<0?"REVERSAL":"SAME_DIRECTION";
        return new Window(e.id,id,state,last.end().isAfter(e.approved)?last.end():e.approved,first.id(),a.id(),last.id(),
                logRatio(a.close().doubleValue(),first.close().doubleValue()),immediate,change,lo,hi,post/e.after-pre/e.before,
                difference(iv(a),iv(last)),surface(a,last,true),surface(a,last,false),
                linked?q.band().snapshot().spreadBps().doubleValue()-p.band().snapshot().spreadBps().doubleValue():null,
                linked?depth(q)-depth(p):null,volume,
                oi!=null && last.oi()!=null && a.oi()!=null?BigDecimal.valueOf(last.oi()).subtract(BigDecimal.valueOf(a.oi()))
                        .multiply(BigDecimal.valueOf(oi.verifiedMultiplier(a.contract()))):null);
    }
    private Coincidence joint(Track a,Track b) {
        if(a.tests==null || b.tests==null) return null;
        var times=new HashSet<Instant>();
        for(var e:a.tests.candidates()) times.add(byId.get(a.observations.get(e.offset())).end());
        var other=new HashSet<Instant>();
        for(var e:b.tests.candidates()) other.add(byId.get(b.observations.get(e.offset())).end());
        var right=grids.get(b.instrument);
        int together=0,n=0,left=0,both=0;
        var ids=new HashSet<>(b.observations);
        for(var id:a.observations) {
            var x=byId.get(id); var y=right.get(x.end());
            if(!x.samePeriod(y) || !ids.contains(y.id())) continue;
            n++;
            if(times.contains(x.end()) && other.contains(x.end())) together++;
            if(loss(x)) { left++; if(loss(y)) both++; }
        }
        return new Coincidence(a.instrument,b.instrument,n,together,both,
                left>=settings.extremes().clusters()?both/(double)left:null);
    }
    private boolean loss(Bucket b) {
        var p=b.start().equals(b.session())?b.open():b.previousClose();
        return logRatio(p.doubleValue(),b.close().doubleValue())>settings.extremes().threshold();
    }
    Panel at(Instant at,List<HistoryPricing.Chain> chains) {
        var tracks=new ArrayList<Track>();
        var joint=new ArrayList<Coincidence>();
        var windows=new ArrayList<Window>();
        for(var id:settings.monitor()) {
            var grid=grids.getOrDefault(id,Collections.emptyNavigableMap());
            var next=track(id,grid,at);
            for(var prev:tracks) {
                engine.debit(next.observations.size()+prev.observations.size());
                var pair=joint(prev,next);
                if(pair!=null) joint.add(pair);
            }
            tracks.add(next);
            for(var e:settings.releases()) if(!e.approved.isAfter(at) && !e.approved.isAfter(job.knowledge())) {
                engine.debit(e.before+e.after);
                windows.add(event(e,id,grid,at));
            }
        }
        var premiums=new ArrayList<Premium>();
        for(var c:chains) {
            var spot=byId.get(c.spot());
            var pairs=settings.expectations().stream().filter(e->spot!=null && spot.usable() && !c.options().isEmpty() &&
                    e.underlying.equals(spot.contract().underlyingId()) && e.at.equals(at) && e.expiry.equals(c.expiry()) &&
                    e.frame.equals(spot.frame()) && e.calendar.equals(job.policy().convention()) &&
                    !e.known.isAfter(at) && !e.known.isAfter(job.knowledge())).toList();
            if(pairs.size()!=1) premiums.add(new Premium(c.expiry(),pairs.isEmpty()?"PAIR_UNAVAILABLE":"AMBIGUOUS",null,null,null));
            else {
                var e=pairs.getFirst();
                premiums.add(new Premium(c.expiry(),"SUPPLIED_Q_MINUS_P",e.physical,e.neutral,e.neutral-e.physical));
            }
        }
        return new Panel(List.copyOf(tracks),List.copyOf(joint),List.copyOf(windows),List.copyOf(premiums));
    }
}
