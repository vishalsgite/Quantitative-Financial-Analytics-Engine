package com.qfae.ingestion.shadow;

import java.math.*;
import java.time.*;
import java.util.*;
import java.util.function.Supplier;
import static com.qfae.ingestion.shadow.HistoryBatch.check;

/** Optional private reconciliation. Approved inputs and comparison targets have different roles. */
final class ExchangeStudy {
    private ExchangeStudy() {}
    enum Venue { NSE, BSE }
    enum Authority { INDEX_PROVIDER, EXCHANGE, CLEARING, RATE, SYNTHETIC, BROKER }
    enum Kind { INDEX, VIX, INDEX_FUTURE, STOCK_FUTURE, INDEX_OPTION, STOCK_OPTION }
    enum Method { NIFTY_FLOAT, BSE_FLOAT, INDIA_VIX, FUTURE_VWAP, ILLIQUID_CARRY, INDEX_CLOSE,
        INDEX_CTS, STOCK_CTS, OPTION_CLOSE, THEORY_BASE, EXCEPTION }
    record Proof(String id,Authority source,Instant from,Instant until,Instant published,Instant received,
                 Instant approved,boolean permitted,boolean withdrawn) {
        Proof {
            check(!id.isBlank() && source!=null && from.isBefore(until) && !received.isBefore(published)
                    && !approved.isBefore(received),"INVALID_REFERENCE");
        }
        boolean effective(Instant at,Instant known) {
            return !at.isBefore(from) && at.isBefore(until) && !approved.isAfter(known);
        }
    }
    record Rule(Venue venue,String segment,Kind kind,String issuer,String version,String citation,
                String replaces,Settlement.Purpose purpose,Method method,Proof proof,int places,RoundingMode rounding,double tolerance) {
        Rule {
            check(venue!=null && !segment.isBlank() && kind!=null && !issuer.isBlank() && !version.isBlank()
                    && !citation.isBlank() && method!=null && proof!=null && places>=0 && places<=12
                    && rounding!=null && rounding!=RoundingMode.UNNECESSARY && tolerance>=0
                    && Double.isFinite(tolerance),"METHODOLOGY_POLICY");
        }
        BigDecimal round(BigDecimal x) { return x.setScale(places,rounding); }
    }
    record Published(String target,Instant at,BigDecimal value,Proof proof,String supersedes) {}
    record Session(String calendar,LocalDate date,Instant open,Instant continuousEnd,Instant close,
                   String type,boolean halted,Proof proof) {}
    record Frame(String id,Venue venue,Instant at,Session session,IndexReplay.Basket basket,
                 IndiaVix.Strip options,List<Settlement.Contract> contracts,List<Published> published) {
        Frame {
            contracts=List.copyOf(contracts);
            published=List.copyOf(published);
            check(!id.isBlank() && at!=null && session!=null && venue!=null && contracts.size()<=256
                    && published.size()<=260,"EXCHANGE_CUT");
        }
    }
    record Request(String version,UUID underlying,long maxAgeMs,long comparisonSkewMs,int maxItems,int maxBytes,
                   List<Rule> rules,List<Frame> frames) {
        Request {
            rules=List.copyOf(rules);
            frames=List.copyOf(frames);
            check(!version.isBlank() && underlying!=null && maxAgeMs>=0 && comparisonSkewMs>=0
                    && maxItems>0 && maxItems<=65536 && maxBytes>0 && !frames.isEmpty() && frames.size()<=512
                    && !rules.isEmpty() && rules.size()<=256,"EXCHANGE_POLICY");
            long count=0;
            var seen=new HashSet<String>();
            for(var f:frames) {
                check(seen.add(f.id),"DUPLICATE_CUT");
                count+=f.contracts.size()+f.published.size()+1;
                if(f.basket!=null) count+=f.basket.size();
                if(f.options!=null) count+=f.options.size();
            }
            check(count<=maxItems,"EXCHANGE_POPULATION");
        }
    }
    record Difference(String status,String target,String source,BigDecimal published,BigDecimal independent,
                      Double signed,Double absolute,Double relative,Double basisPoints,Double ticks,
                      Long clockMs,double tolerance,Boolean within,String cause) {}
    record Statistics(int expected,int compared,int excluded,double coverage,Double mae,Double median,
                      Double rmse,Double max,Double p50Relative,Double p95Relative,Double within) {}
    record Outcome<T>(String status,String method,T result,Difference comparison) {}
    record Cut(String id,Venue venue,Instant at,String lineage,Outcome<IndexReplay.Result> index,
               Outcome<IndiaVix.Result> vix,Map<String,Outcome<Settlement.Result>> contracts) {}
    record Report(String formula,String policy,List<Cut> cuts,Map<String,Statistics> statistics) {}

    static class Unavailable extends RuntimeException {
        Unavailable(String reason) { super(reason); }
    }
    static void need(boolean condition,String why) { if(!condition) throw new Unavailable(why); }
    static BigDecimal positive(BigDecimal x,String reason) {
        need(x!=null && x.signum()>0 && Double.isFinite(x.doubleValue()),reason);
        return x;
    }
    static final class Context {
        final HistoryBatch job;
        final Request request;
        final Frame frame;
        final Instant at,known;
        final List<HistoryPricing.Chain> chains;
        final List<HistoryAnalytics.Bucket> bars;
        final AdvancedVolatility.Report volatility;
        Context(HistoryBatch job,Frame frame,List<HistoryPricing.Chain> chains,List<HistoryAnalytics.Bucket> bars,
                AdvancedVolatility.Report volatility) {
            this.job=job;
            request=job.exchange();
            this.frame=frame;
            at=frame.at;
            known=job.knowledge();
            this.chains=chains;
            this.bars=bars;
            this.volatility=volatility;
        }
        void proof(Proof proof,Authority source) {
            need(proof!=null && proof.effective(at,known),"UNKNOWN_OR_EXPIRED_REFERENCE");
            need(proof.permitted && !proof.withdrawn && (proof.source==source
                    || proof.source==Authority.SYNTHETIC && job.view()==HistoryBatch.View.SYNTHETIC_REPLAY),
                    "AUTHORITY_OR_WITHDRAWAL");
        }
        void clock(Instant event,Proof proof,Authority source) {
            proof(proof,source);
            need(event!=null && !event.isAfter(at) && !proof.published.isBefore(event),"CLOCK_OR_PUBLICATION");
            need(Duration.between(event,at).compareTo(Duration.ofMillis(request.maxAgeMs))<=0,"STALE_INPUT");
        }
        Rule select(Kind kind,String segment,Authority authority) {
            return select(kind,segment,authority,null);
        }
        Rule select(Kind kind,String segment,Authority authority,Settlement.Purpose purpose) {
            var session=frame.session;
            proof(session.proof,Authority.EXCHANGE);
            need(!session.calendar.isBlank() && !session.type.isBlank() && !session.halted && !at.isAfter(job.market())
                    && !at.isBefore(session.open) && !at.isAfter(session.close) && session.open.isBefore(session.continuousEnd)
                    && !session.close.isBefore(session.continuousEnd)
                    && session.date.equals(at.atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate()),"SESSION_UNAVAILABLE");
            var candidates=new TreeMap<String,Rule>();
            var removed=new HashSet<String>();
            for(var rule:request.rules) if(rule.venue==frame.venue && rule.kind==kind && rule.segment.equals(segment)
                    && rule.purpose==purpose && rule.proof.effective(at,known)) {
                need(candidates.put(rule.version,rule)==null,"DUPLICATE_RULE");
                if(rule.replaces!=null) removed.add(rule.replaces);
            }
            for(var next:candidates.values()) if(next.replaces!=null) {
                var prior=candidates.get(next.replaces);
                need(!next.replaces.equals(next.version) && (prior==null
                        || next.proof.published.isAfter(prior.proof.published)),"SUPERSESSION_ORDER");
            }
            candidates.keySet().removeAll(removed);
            need(candidates.size()==1,candidates.isEmpty() ? "NO_EFFECTIVE_RULE" : "AMBIGUOUS_RULE");
            var r=candidates.firstEntry().getValue();
            proof(r.proof,authority);
            return r;
        }
        // Keep the original capture intact. A correction can retire only the same economic print.
        List<Published> targets(String target) {
            var eligible=frame.published.stream().filter(p->p.target.equals(target) && p.proof!=null
                    && p.proof.effective(at,known)).toList();
            var byId=new HashMap<String,Published>();
            var retired=new HashSet<String>();
            for(var row:eligible) if(byId.put(row.proof.id,row)!=null) return eligible;
            for(var row:eligible) if(row.supersedes!=null) {
                var before=byId.get(row.supersedes);
                if(before!=null && (!row.at.equals(before.at)
                        || !row.proof.published.isAfter(before.proof.published))) return eligible;
                retired.add(row.supersedes);
            }
            return eligible.stream().filter(p->!retired.contains(p.proof.id)).toList();
        }
        Difference compare(String target,BigDecimal value,Rule rule,BigDecimal tick,Authority authority,
                           String excluded) {
            double tol=rule.tolerance;
            var list=targets(target);
            if(list.size()!=1 || value==null || excluded!=null)
                return new Difference(excluded!=null ? excluded : value==null ? "NO_CALCULATION"
                        : list.isEmpty() ? "NO_TARGET" : "AMBIGUOUS_TARGET",target,null,null,value,
                        null,null,null,null,null,null,tol,null,null);
            var p=list.getFirst();
            long lag=Duration.between(at,p.at).toMillis();
            try {
                proof(p.proof,authority);
                boolean finalClose=target.equals("INDEX") && frame.basket!=null
                        && frame.basket.phase()==IndexReplay.Phase.CLOSE;
                if(finalClose || rule.purpose==Settlement.Purpose.FINAL || rule.purpose==Settlement.Purpose.DAILY
                        || rule.method==Method.OPTION_CLOSE)
                    need(!p.at.isBefore(finalClose ? frame.session.close : at),"PREMATURE_FINAL_TARGET");
                need(p.value!=null && p.value.signum()>=0 && !p.at.isAfter(at) && !p.proof.published.isBefore(p.at)
                        && Duration.between(p.at,at).compareTo(Duration.ofMillis(request.comparisonSkewMs))<=0,"TARGET_TIMING");
            } catch(Unavailable denied) {
                return new Difference(denied.getMessage(),target,p.proof.id,null,value,null,null,null,null,null,
                        lag,tol,null,null);
            }
            double d=value.subtract(p.value).doubleValue();
            Double rel=p.value.signum()==0 ? null : d/p.value.doubleValue();
            need(Double.isFinite(d) && (rel==null || Double.isFinite(rel*10000)),"COMPARISON_RANGE");
            return new Difference("COMPARED",target,p.proof.id,p.value,value,d,Math.abs(d),rel,rel==null ? null : rel*10000,
                    tick==null ? null : d/tick.doubleValue(),lag,tol,Math.abs(d)<=tol,
                    d==0 ? "MATCH" : lag!=0 ? "TIMING_MISMATCH" : p.supersedes!=null ? "OFFICIAL_CORRECTION"
                    : rule.round(value).compareTo(p.value)==0 ? "ROUNDING" : "UNKNOWN");
        }
    }

    static <T> Outcome<T> attempt(Supplier<Outcome<T>> work) {
        try { return work.get(); }
        catch(Unavailable bad) { return new Outcome<>(bad.getMessage(),null,null,null); }
        catch(ArithmeticException bad) { return new Outcome<>("NUMERICAL_RANGE",null,null,null); }
    }
    private static Statistics statistics(List<Difference> rows) {
        var valid=rows.stream().filter(x->x!=null && x.absolute!=null).toList();
        var values=valid.stream().map(Difference::absolute).sorted().toList();
        var relative=valid.stream().filter(x->x.relative!=null).map(x->Math.abs(x.relative)).sorted().toList();
        int n=valid.size(),total=rows.size();
        if(n==0) return new Statistics(total,0,total,0,null,null,null,null,null,null,null);
        double norm=0;
        for(double v:values) norm=Math.hypot(norm,v);
        return new Statistics(total,n,total-n,n/(double)total,values.stream().mapToDouble(d->d/n).sum(),
                Variation.median(values),norm/Math.sqrt(n),values.getLast(),
                relative.isEmpty()?null:Variation.median(relative),
                relative.isEmpty()?null:relative.get((int)Math.ceil(.95*relative.size())-1),
                valid.stream().filter(d->d.within).count()/(double)n);
    }
    static Report replay(HistoryBatch job,List<HistoryAnalytics.Bucket> bars,List<HistoryPricing.Chain> chains,
                         AdvancedVolatility.Report advanced) {
        var r=job.exchange();
        if(r==null) return null;
        var ordered=r.frames.stream().sorted(Comparator.comparing(Frame::at).thenComparing(Frame::id)).toList();
        var out=new ArrayList<Cut>();
        var previous=new HashMap<String,IndexReplay.Result>();
        var values=new TreeMap<String,List<Difference>>();
        IndiaVix.Prior previousVix=null;
        int bytes=0;
        for(var f:ordered) {
            check(f.venue==Venue.NSE || job.view()==HistoryBatch.View.SYNTHETIC_REPLAY,"BSE_OFFLINE_ONLY");
            var ctx=new Context(job,f,chains,bars,advanced);
            var lane=f.basket==null ? "" : f.venue+"/"+f.basket.index()+"/"+f.basket.phase();
            var old=previous.get(lane);
            var index=f.basket==null ? null : attempt(()->IndexReplay.compute(ctx,old));
            var last=previousVix;
            var vix=f.options==null ? null : attempt(()->IndiaVix.compute(ctx,last));
            if(vix!=null) previousVix=vix.result==null ? null : new IndiaVix.Prior(f.id,f.at,f.session.date,
                    f.options.calendar().id(),vix.method,vix.result);
            String key=f.venue+"/";
            if(index!=null) {
                previous.put(lane,index.result);
                values.computeIfAbsent(key+"INDEX/"+f.basket.phase(),k->new ArrayList<>()).add(index.comparison);
            }
            if(vix!=null) values.computeIfAbsent(key+"VIX",k->new ArrayList<>()).add(vix.comparison);
            var contracts=new TreeMap<String,Outcome<Settlement.Result>>();
            for(var c:f.contracts) {
                check(c.id()!=null && !c.id().isBlank() && !Set.of("INDEX","VIX").contains(c.id()),"TARGET_NAME");
                var result=attempt(()->Settlement.compute(ctx,c,index));
                check(contracts.put(c.id(),result)==null,"DUPLICATE_SETTLEMENT");
                values.computeIfAbsent(key+c.kind()+"/"+c.purpose(),k->new ArrayList<>()).add(result.comparison);
            }
            var cut=new Cut(f.id,f.venue,f.at,CutIdentity.hash(f,r.version,r.rules),index,vix,contracts);
            bytes=Math.addExact(bytes,HistoryWorker.bytes(cut).length);
            check(bytes<=r.maxBytes,"EXCHANGE_OUTPUT_LIMIT");
            out.add(cut);
        }
        var stats=new TreeMap<String,Statistics>();
        values.forEach((key,rows)->stats.put(key,statistics(rows)));
        return new Report("exchange-study-v1",CutIdentity.hash(r),out,stats);
    }
}
