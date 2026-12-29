package com.qfae.ingestion.shadow;

import com.qfae.volatility.realized.LogReturnCalculator;
import com.qfae.volatility.realized.PointInTimeVolatility;
import com.qfae.volatility.realized.PointInTimeVolatility.*;
import java.math.BigDecimal;
import java.time.*;
import java.util.*;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.HistoryBatch.*;
import static com.qfae.volatility.realized.LogReturnCalculator.logRatio;

/** One bounded, immutable revision. A missing bucket breaks both economic baselines. */
final class HistoryAnalytics {
    private HistoryAnalytics() {}
    // The parent capture pins the dataset revision. Only directly consumed evidence
    // participates in the semantic revision, never the previous revision's entire graph.
    record Origin(UUID logical,UUID dataset,UUID revision,long constituent,long snapshot,
                  Volume mode,UUID previous,Long baseline,String evidence) {}
    record Bucket(Binding contract, Instant expiry, String source, String frame, Instant session,
                  Instant start, Instant end, int expected, int present, UUID id, List<UUID> records,
                  String reason, BigDecimal open, BigDecimal high, BigDecimal low, BigDecimal close,
                  Long volume, Long counter, Long oi, BigDecimal previousClose, Long oiChange,
                  String volumeStatus,Origin origin) {
        boolean usable() { return reason==null; }
        boolean samePeriod(Bucket other) {
            return other!=null && usable() && other.usable() && source.equals(other.source)
                    && start.equals(other.start) && end.equals(other.end)
                    && contract.provider().equals(other.contract.provider())
                    && contract.underlyingId().equals(other.contract.underlyingId());
        }
        boolean same(Bucket prior) {
            return prior!=null && usable() && prior.usable() && source.equals(prior.source)
                    && contract.equals(prior.contract) && Objects.equals(expiry,prior.expiry)
                    && frame.equals(prior.frame);
        }
    }
    record Split(Instant end,double overnight,double intraday,double overnightSquare,
                 double intradaySquare,double cross,double closeSquare) {}
    record Measurement(double variance,double volatility,Double annualVariance,Double annualVolatility) {}
    record Window(UUID instrument,String frame,String status,List<UUID> members,Double periods,
                  Measurement closeToClose,Measurement parkinson,Measurement garmanKlass,
                  Measurement rogersSatchell,Measurement yangZhang,Double realizedVariance,
                  Double realizedVolatility,List<Split> decomposition) {}
    record Reconstruction(List<Bucket> bars,List<Window> windows,List<Relative> relative,
                          List<HistoryPricing.Chain> chains,Map<Long,String> withheld,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                          Positioning.Report positioning,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                          MarketTape.Report liquidity,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                          AdvancedVolatility.Report volatility,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                          ExposureHistory.Report exposure,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                          ExchangeStudy.Report exchange,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                          DescriptiveStudy.Report analytics,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    PortfolioStudy.Report portfolio,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    ResearchStudy.Report research) {}

    static Reconstruction rebuild(HistoryBatch job,List<Checked> inputs) {
        var bars=new ArrayList<Bucket>();
        var windows=new ArrayList<Window>();
        var missing=new TreeMap<Long,String>();
        var ids=new HashSet<UUID>();
        var days=new TreeSet<Instant>();
        var groups=new TreeMap<UUID,List<Checked>>();
        for(var x:inputs) {
            var p=x.slice().pin();
            days.add(p.opening());
            groups.computeIfAbsent(p.contract().canonicalId(),k->new ArrayList<>()).add(x);
            for(var s:x.samples()) check(ids.add(s.bar().recordId()),"DUPLICATE_ARCHIVE_ID");
            if(x.reason()!=null) missing.put(x.slice().constituent(),x.reason());
        }
        for(var group:groups.values()) {
            group.sort(Comparator.comparing(x->x.slice().pin().opening()));
            for(var frame:job.policy().frames()) {
                List<Bucket> series=new ArrayList<>();
                Instant priorDay=null;
                for(var x:group) {
                    var pin=x.slice().pin();
                    long width=Candle.nominalSeconds(frame);
                    long base=FixedHistoryEvidence.minutes(pin.interval(),pin.contract().provider())*60L;
                    boolean daily=frame.equals("ONE_DAY");
                    if(!daily && width%base!=0 || x.samples().isEmpty()) {
                        if(!daily && width%base!=0) missing.put(x.slice().constituent(),"INCOMPATIBLE_"+frame);
                        priorDay=null;
                        series.clear();
                        continue;
                    }
                    if(!daily || !Objects.equals(priorDay,days.lower(pin.opening()))) series.clear();
                    aggregate(job,x,frame,width,base,series,bars);
                    if(!daily) windows.add(window(job,series));
                    priorDay=pin.opening();
                }
                if(frame.equals("ONE_DAY") && !series.isEmpty()) windows.add(window(job,series));
            }
        }
        var relative=job.relative(new ReferenceSnapshot(job.references()));
        var pricing=HistoryPricing.price(job,bars);
        var liquidity=MarketTape.replay(job,bars);
        var advanced=AdvancedVolatility.replay(job,bars,pricing,liquidity);
        var exposure=ExposureHistory.replay(job,bars,pricing,advanced,liquidity);
        var exchange=ExchangeStudy.replay(job,bars,pricing,advanced);
        var portfolios=PortfolioStudy.replay(job,bars,pricing,liquidity,advanced,exchange);
        return new Reconstruction(bars,windows,relative,pricing,missing,Positioning.history(job,bars,pricing),
                liquidity,advanced,exposure,
                exchange,DescriptiveStudy.replay(job,bars,pricing,liquidity,advanced,exposure),
                portfolios,ResearchStudy.replay(job,bars,pricing,liquidity,advanced,portfolios));
    }

    private static void aggregate(HistoryBatch job,Checked x,String frame,long width,long base,List<Bucket> series,List<Bucket> out) {
        var pin=x.slice().pin();
        String source=CutIdentity.hash(pin.generation(),pin.master(),pin.calendar(),x.slice().feedGeneration(),
                pin.interval());
        var rows=new HashMap<Instant,Sample>();
        for(var row:x.samples()) check(rows.put(row.bar().start(),row)==null,"DUPLICATE_SLOT");
        Long counter=0L;
        for(var start=pin.opening();start.isBefore(pin.closing());start=start.plusSeconds(width)) {
            var end=start.plusSeconds(width);
            if(end.isAfter(pin.closing())) end=pin.closing();
            int expected=0;
            var records=new ArrayList<UUID>();
            Long baseline=counter;
            var lineage=new ArrayList<String>();
            BigDecimal open=null,high=null,low=null,close=null;
            String reason=null,volumeStatus="INTERVAL";
            Long oi=null;
            long sum=0;
            boolean cumulative=x.slice().volume()==Volume.SESSION_COUNTER;
            for(var at=start;at.isBefore(end);at=at.plusSeconds(base)) {
                expected++;
                var sample=rows.get(at);
                lineage.add(sample==null ? "MISSING_SLOT" : CutIdentity.hash(sample.bar().recordId(),
                        sample.bar().digest(),sample.reason()));
                if(sample==null || sample.reason()!=null) {
                    reason=sample==null ? "MISSING_SLOT" : sample.reason();
                    counter=null;
                    continue;
                }
                var b=sample.bar();
                records.add(b.recordId());
                if(b.low().signum()<=0 || !Double.isFinite(b.high().doubleValue()) || b.low().doubleValue()<=0)
                    reason="NON_POSITIVE_OR_NON_FINITE";
                if(open==null) open=b.open();
                high=high==null ? b.high() : high.max(b.high());
                low=low==null ? b.low() : low.min(b.low());
                close=b.close();
                oi=b.openInterest();
                if(cumulative) {
                    if(counter==null || b.volume()<counter) volumeStatus="RESET_OR_GAP";
                    else sum=Math.addExact(sum,b.volume()-counter);
                    counter=b.volume();
                } else sum=Math.addExact(sum,b.volume());
            }
            if(reason!=null) {
                open=high=low=close=null;
                oi=null;
                volumeStatus="INCOMPLETE";
            }
            Bucket prior=series.isEmpty() ? null : series.getLast();
            Instant expiry=x.samples().getFirst().expires();
            boolean matched=reason==null && prior!=null && prior.usable() && source.equals(prior.source)
                    && pin.contract().equals(prior.contract) && Objects.equals(expiry,prior.expiry);
            var c=pin.contract();
            var logical=CutIdentity.id("bucket-slot-v2",c.canonicalId(),c.underlyingId(),c.product(),c.specVersion(),
                    c.side(),c.strike(),expiry,frame,start,end);
            var origin=new Origin(logical,UUID.fromString(job.revision().get("researchDatasetId").asText()),
                    job.revisionId(),x.slice().constituent(),x.slice().snapshot(),x.slice().volume(),
                    matched ? prior.origin.logical : null,cumulative ? baseline : null,CutIdentity.hash(lineage));
            var id=CutIdentity.id("history-bucket-v2",logical,source,c,origin.dataset,origin.mode,origin.evidence,
                    origin.previous,origin.baseline,matched ? prior.close : null,matched && oi!=null ? prior.oi : null,
                    expected,records.size(),reason,volumeStatus,open,high,low,close,oi,sum,cumulative ? counter : null);
            var bucket=new Bucket(pin.contract(),expiry,source,frame,pin.opening(),start,end,expected,records.size(),id,
                    List.copyOf(records),reason,open,high,low,close,volumeStatus.equals("INTERVAL") ? sum : null,
                    cumulative ? counter : null,oi,matched ? prior.close : null,
                    matched && prior.oi!=null && oi!=null ? oi-prior.oi : null,volumeStatus,origin);
            series.add(bucket);
            out.add(bucket);
        }
    }

    static Window window(HistoryBatch job,List<Bucket> all) {
        var rows=all.subList(Math.max(0,all.size()-job.policy().lookback()),all.size());
        var first=rows.getFirst();
        var binding=first.contract;
        boolean daily=first.frame.equals("ONE_DAY");
        var times=rows.stream().map(b->new Slot(b.start,b.end,b.session.toString())).toList();
        var request=new Request(binding.canonicalId(),binding.provider(),job.references().generation(),
                job.revisionId().toString(),first.id.toString(),first.frame,
                daily ? Basis.SUCCESSIVE_TRADING_SESSIONS : Basis.ADJACENT_INTRADAY,
                job.market(),job.knowledge(),1,times);
        var pins=new ArrayList<PinnedBar>();
        for(var b:rows) if(b.usable() && b.same(first) && b.volume!=null)
            pins.add(new PinnedBar(b.contract,b.id,new LogReturnCalculator.OhlcBarObservation(
                    binding.providerToken(),daily ? "1d" : b.frame,b.start,b.end,b.open,b.high,b.low,b.close,b.volume,true,false)));
        var result=new PointInTimeVolatility().pinned(request,pins);
        var members=rows.stream().map(Bucket::id).toList();
        boolean uniform=rows.stream().map(b->Duration.between(b.start,b.end)).distinct().count()==1;
        Double scale=uniform && result.status()==Status.COMPLETE ? job.policy().annualPeriods().get(first.frame) : null;
        var split=new ArrayList<Split>();
        Double rv=result.intradayRealizedVariance();
        if(rows.size()>=2 && pins.size()==rows.size()) {
            double squares=0;
            for(int i=1;i<rows.size();i++) {
                var b=rows.get(i);
                double prev=rows.get(i-1).close.doubleValue();
                double r=logRatio(b.close.doubleValue(),prev);
                squares+=r*r;
                if(daily) {
                    double o=logRatio(b.open.doubleValue(),prev), d=logRatio(b.close.doubleValue(),b.open.doubleValue());
                    split.add(new Split(b.end,o,d,o*o,d*d,2*o*d,r*r));
                }
            }
            if(rv==null) rv=squares;
        }
        return new Window(binding.canonicalId(),first.frame,result.status().name(),members,scale,
                measure(result.closeToClose(),scale),measure(result.parkinson(),scale),
                measure(result.garmanKlass(),scale),measure(result.rogersSatchell(),scale),
                measure(result.yangZhang(),scale),rv,rv==null ? null : Math.sqrt(rv),split);
    }

    private static Measurement measure(Estimate raw,Double periods) {
        if(raw==null) return null;
        Double scaled=periods==null ? null : raw.annualVariance()*periods;
        check(scaled==null || Double.isFinite(scaled),"INVALID_ANNUALIZATION");
        return new Measurement(raw.annualVariance(),raw.annualVolatility(),scaled,scaled==null ? null : Math.sqrt(scaled));
    }
}
