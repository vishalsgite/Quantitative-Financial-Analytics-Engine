package com.qfae.ingestion.shadow;

import java.math.*;
import java.time.*;
import java.util.*;
import static java.math.MathContext.DECIMAL128;
import static java.math.BigDecimal.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;

/** Price-return index. Holdings and all changes come from the same dated, approved edition. */
final class IndexReplay {
    private IndexReplay() {}
    enum Phase { OPEN, INTRADAY, CLOSE, SETTLEMENT }
    enum Action { SPLIT, REVERSE, BONUS, RIGHTS, ORDINARY, SPECIAL, ISSUE, BUYBACK, MERGER, DEMERGER,
        SPIN_OFF, SUSPEND, DELIST, REPLACEMENT, IWF, REBALANCE, EXCEPTION }
    record Event(Action action,Instant announced,Instant exDate,LocalDate recordDate,BigDecimal ratio,
                 BigDecimal cash,BigDecimal reference,String decision,Proof proof) {}
    record Member(UUID instrument,String security,String sector,String mapping,long shares,BigDecimal iwf,
                  Proof terms,MarketEvidence.Price price,Event action) {}
    record Basket(UUID index,String benchmark,String segment,String edition,Phase phase,Proof inventory,List<UUID> roster,
                  List<Member> members,BigDecimal divisor,Proof divisorProof,String inferFrom,Map<UUID,Event> removals,
                  int topK) {
        Basket {
            roster=List.copyOf(roster);
            members=List.copyOf(members);
            removals=Map.copyOf(removals);
            check(!benchmark.isBlank() && !edition.isBlank() && phase!=null && !roster.isEmpty()
                    && roster.size()<=512 && members.size()<=512 && topK>0,"BASKET_SIZE");
        }
        long size() {
            return members.size()+members.stream().filter(x->x.price!=null && x.price.auction()!=null)
                    .mapToLong(x->x.price.auction().levels().size()).sum();
        }
    }
    record Row(UUID instrument,String security,String sector,String mapping,long shares,BigDecimal iwf,BigDecimal price,
               BigDecimal capital,BigDecimal weight,BigDecimal priorWeight,BigDecimal priceReturn,
               BigDecimal points,BigDecimal migration,BigDecimal mechanical) {}
    record Breadth(int advances,int declines,int unchanged,BigDecimal weighted,double dispersion,
                   BigDecimal positive,BigDecimal negative,BigDecimal net,List<UUID> top) {}
    record Result(String frame,String benchmark,String edition,Instant at,Phase phase,BigDecimal capital,
                  BigDecimal divisor,String basis,BigDecimal implied,BigDecimal value,BigDecimal rounded,
                  String prior,List<Row> rows,Map<String,BigDecimal> sectors,Map<String,BigDecimal> sectorWeights,
                  BigDecimal sectorHhi,BigDecimal hhi,BigDecimal effective,Breadth breadth,
                  Map<String,BigDecimal> mechanical,BigDecimal divisorEffect,BigDecimal reconciliationResidual,
                  BigDecimal continuityDivisor,BigDecimal minusHistorySpot) {}

    private static BigDecimal cap(BigDecimal p,long shares,BigDecimal iwf) {
        return p.multiply(valueOf(shares)).multiply(iwf);
    }
    private static BigDecimal hhi(Collection<BigDecimal> weights) {
        return weights.stream().map(w->w.multiply(w,DECIMAL128)).reduce(ZERO,BigDecimal::add);
    }
    private static void event(Context ctx,Event e,Instant prior) {
        need(e!=null && e.action!=null && e.exDate!=null && !e.exDate.isAfter(ctx.at) && e.exDate.isAfter(prior)
                && e.proof!=null && !e.announced.isAfter(e.exDate) && !e.proof.published().isBefore(e.announced),"ACTION_TIME");
        ctx.proof(e.proof,Authority.INDEX_PROVIDER);
    }
    private static BigDecimal reference(Context ctx,Member b,Row old,Instant prior) {
        Event e=b.action;
        if(e==null) {
            need(old!=null && old.shares==b.shares && old.iwf.compareTo(b.iwf)==0
                    && old.mapping.equals(b.mapping) && old.security.equals(b.security),"UNEXPLAINED_MEMBERSHIP_OR_TERMS");
            return old.price;
        }
        event(ctx,e,prior);
        if(old==null) {
            need(Set.of(Action.REBALANCE,Action.REPLACEMENT,Action.MERGER,Action.SPIN_OFF,Action.DEMERGER,
                    Action.EXCEPTION).contains(e.action) && e.decision!=null && !e.decision.isBlank(),"ADDITION_DECISION");
            return positive(e.reference,"ENTRY_REFERENCE");
        }
        var p=old.price;
        return switch(e.action) {
            case SPLIT,REVERSE,BONUS -> {
                var factor=positive(e.ratio,"FACTOR");
                need(valueOf(old.shares).multiply(factor).compareTo(valueOf(b.shares))==0
                        && old.iwf.compareTo(b.iwf)==0 && (e.action==Action.REVERSE
                        ? factor.compareTo(ONE)<0 : factor.compareTo(ONE)>0),"SPLIT_TERMS");
                yield p.divide(factor,DECIMAL128);
            }
            case RIGHTS -> {
                var r=positive(e.ratio,"RIGHTS_RATIO");
                need(valueOf(old.shares).multiply(ONE.add(r)).compareTo(valueOf(b.shares))==0,"RIGHTS_SHARES");
                yield p.add(positive(e.cash,"SUBSCRIPTION").multiply(r)).divide(ONE.add(r),DECIMAL128);
            }
            case SPECIAL,ORDINARY -> {
                need(old.shares==b.shares && old.iwf.compareTo(b.iwf)==0,"DIVIDEND_TERMS");
                yield e.action==Action.ORDINARY ? p : positive(p.subtract(positive(e.cash,"DIVIDEND")),"EX_PRICE");
            }
            case ISSUE,BUYBACK -> {
                need(e.action==Action.ISSUE ? b.shares>old.shares : b.shares<old.shares,"SHARE_CHANGE");
                yield p;
            }
            case IWF -> { need(b.shares==old.shares && b.iwf.compareTo(old.iwf)!=0,"IWF_CHANGE"); yield p; }
            default -> {
                need(e.decision!=null && !e.decision.isBlank(),"PROVIDER_DECISION");
                yield positive(e.reference,"EXPLICIT_REFERENCE");
            }
        };
    }

    static Outcome<Result> compute(Context ctx,Result prior) {
        var basket=ctx.frame.basket();
        var rule=ctx.select(Kind.INDEX,basket.segment,Authority.INDEX_PROVIDER);
        boolean nse=ctx.frame.venue()==Venue.NSE;
        need(rule.method()==(nse ? Method.NIFTY_FLOAT : Method.BSE_FLOAT),"INDEX_ADAPTER");
        need(nse ? ctx.request.underlying().equals(basket.index)
                : !ctx.request.underlying().equals(basket.index) && ctx.job.view()==HistoryBatch.View.SYNTHETIC_REPLAY,
                "COMPARISON_ONLY");
        ctx.proof(basket.inventory,Authority.INDEX_PROVIDER);
        if(prior!=null && (!prior.benchmark.equals(basket.benchmark) || !prior.at.isBefore(ctx.at)
                || prior.phase==Phase.SETTLEMENT || basket.phase==Phase.SETTLEMENT)) prior=null;
        var old=new TreeMap<UUID,Row>();
        if(prior!=null) for(var row:prior.rows) old.put(row.instrument,row);
        var names=new TreeMap<UUID,Member>();
        var symbols=new HashSet<String>();
        for(var m:basket.members) {
            need(names.put(m.instrument,m)==null && symbols.add(m.security) && !m.mapping.isBlank()
                    && !m.sector.isBlank() && !m.security.isBlank(),"MAPPING_OR_SECTOR");
            ctx.proof(m.terms,Authority.INDEX_PROVIDER);
            need(m.shares>0 && positive(m.iwf,"IWF").compareTo(ONE)<=0 && m.price!=null,"MEMBER_TERMS");
        }
        need(basket.roster.size()==names.size() && names.keySet().equals(new HashSet<>(basket.roster)),"MISSING_MEMBER");
        var prices=new TreeMap<UUID,BigDecimal>();
        BigDecimal total=ZERO;
        for(var m:names.values()) {
            var p=m.price.resolve(ctx,m.security,basket.phase);
            prices.put(m.instrument,p);
            total=total.add(cap(p,m.shares,m.iwf));
        }
        BigDecimal divisor=basket.divisor;
        String basis="SUPPLIED";
        if(basket.inferFrom!=null) {
            need(prior!=null && prior.frame.equals(basket.inferFrom) && prior.implied!=null
                    && prior.edition.equals(basket.edition) && divisor==null && old.keySet().equals(names.keySet())
                    && basket.removals.isEmpty() && names.values().stream().allMatch(m->{
                        Row a=old.get(m.instrument);
                        return m.action==null && m.shares==a.shares && m.iwf.compareTo(a.iwf)==0
                                && m.mapping.equals(a.mapping) && m.security.equals(a.security);
                    }),"CIRCULAR_OR_STALE_DIVISOR");
            divisor=prior.implied;
            basis="PRIOR_IMPLIED";
        } else if(divisor!=null) {
            ctx.proof(basket.divisorProof,Authority.INDEX_PROVIDER);
            positive(divisor,"DIVISOR");
        }
        BigDecimal implied=null;
        var targets=ctx.targets("INDEX");
        if(divisor!=null && basket.divisorProof!=null)
            need(ctx.frame.published().stream().noneMatch(t->"INDEX".equals(t.target()) && t.proof()!=null
                    && t.proof().effective(ctx.at,ctx.known) && t.proof().id().equals(basket.divisorProof.id())),"CIRCULAR_DIVISOR");
        if(targets.size()==1 && ctx.at.equals(targets.getFirst().at())) {
            var mark=targets.getFirst();
            try {
                ctx.clock(mark.at(),mark.proof(),Authority.INDEX_PROVIDER);
                implied=total.divide(positive(mark.value(),"INVALID_TARGET"),DECIMAL128);
            } catch(Unavailable invalid) { implied=null; }
        }
        var rows=new ArrayList<Row>();
        var changes=new TreeMap<String,BigDecimal>();
        var sectors=new TreeMap<String,BigDecimal>();
        var sectorWeights=new TreeMap<String,BigDecimal>();
        BigDecimal positive=ZERO,negative=ZERO,weighted=ZERO,baseCapital=ZERO;
        int up=0,down=0,unchanged=0;
        boolean linked=prior!=null && prior.value!=null && divisor!=null;
        for(var b:names.values()) {
            var a=old.remove(b.instrument);
            if(!linked && b.action!=null) event(ctx,b.action,Instant.MIN);
            var p=prices.get(b.instrument);
            var capital=cap(p,b.shares,b.iwf);
            var weight=capital.divide(total,DECIMAL128);
            BigDecimal movement=null,ret=null,effect=null,migration=null;
            if(linked) {
                var ref=reference(ctx,b,a,prior.at);
                var start=cap(ref,b.shares,b.iwf);
                baseCapital=baseCapital.add(start);
                effect=start.subtract(a==null ? ZERO : a.capital).divide(divisor,DECIMAL128);
                if(b.action!=null) changes.merge(b.action.action.name(),effect,BigDecimal::add);
                movement=capital.subtract(start).divide(divisor,DECIMAL128);
                ret=p.subtract(ref).divide(ref,DECIMAL128);
                if(a!=null && a.points!=null) migration=movement.subtract(a.points);
                if(ret.signum()>0) { up++; positive=positive.add(movement); }
                else if(ret.signum()<0) { down++; negative=negative.add(movement); }
                else unchanged++;
                weighted=weighted.add(start.multiply(valueOf(ret.signum())));
                sectors.merge(b.sector,movement,BigDecimal::add);
            }
            sectorWeights.merge(b.sector,weight,BigDecimal::add);
            rows.add(new Row(b.instrument,b.security,b.sector,b.mapping,b.shares,b.iwf,p,capital,weight,a==null ? null : a.weight,
                    ret,movement,migration,effect));
        }
        var value=divisor==null ? null : total.divide(divisor,DECIMAL128);
        Breadth breadth=null;
        BigDecimal residual=null,mechanical=null,continuity=null;
        if(linked) {
            need(basket.removals.keySet().equals(old.keySet()),"REMOVAL_INVENTORY");
            for(var a:old.values()) {
                var e=basket.removals.get(a.instrument);
                event(ctx,e,prior.at);
                need(e.decision!=null && !e.decision.isBlank() && Set.of(Action.REBALANCE,Action.DELIST,Action.MERGER,
                        Action.REPLACEMENT,Action.DEMERGER,Action.SPIN_OFF,Action.EXCEPTION,Action.SUSPEND)
                        .contains(e.action),"REMOVAL_DECISION");
                changes.merge("REMOVAL_"+e.action,a.capital.negate().divide(divisor,DECIMAL128),BigDecimal::add);
            }
            var top=rows.stream().sorted(Comparator.comparing((Row row)->row.points.abs()).reversed())
                    .limit(basket.topK).map(Row::instrument).toList();
            double mean=rows.stream().mapToDouble(row->row.priceReturn.doubleValue()).average().orElseThrow();
            double variance=rows.stream().mapToDouble(row->Math.pow(row.priceReturn.doubleValue()-mean,2)).average().orElseThrow();
            need(Double.isFinite(variance),"DISPERSION_RANGE");
            var net=positive.add(negative);
            breadth=new Breadth(up,down,unchanged,weighted.divide(baseCapital,DECIMAL128),Math.sqrt(variance),
                    positive,negative,net,top);
            mechanical=prior.capital.divide(divisor,DECIMAL128).subtract(prior.value);
            continuity=baseCapital.divide(prior.value,DECIMAL128);
            residual=value.subtract(prior.value).subtract(net).subtract(mechanical);
            for(var change:changes.values()) residual=residual.subtract(change);
        }
        var spot=ctx.bars.stream().filter(b->nse && b.contract().canonicalId().equals(ctx.request.underlying())
                && b.frame().equals(ctx.job.policy().pricingFrame()) && b.end().equals(ctx.at) && b.usable())
                .findFirst().orElse(null);
        var result=new Result(ctx.frame.id(),basket.benchmark,basket.edition,ctx.at,basket.phase,total,divisor,
                divisor==null ? "NO_DIVISOR" : basis,implied,value,value==null ? null : rule.round(value),
                linked ? prior.frame : null,rows,sectors,sectorWeights,hhi(sectorWeights.values()),
                hhi(rows.stream().map(Row::weight).toList()),ONE.divide(hhi(rows.stream().map(Row::weight).toList()),DECIMAL128),
                breadth,changes,mechanical,residual,continuity,spot==null || value==null ? null : value.subtract(spot.close()));
        String status=value==null ? "CAPITAL_ONLY" : linked && divisor.subtract(continuity).abs()
                .multiply(prior.value).divide(divisor,DECIMAL128).compareTo(valueOf(rule.tolerance()))>0
                ? "CONTINUITY_DIFFERENCE" : basis;
        // A later frame can still contain the exact print used to calibrate its divisor.
        boolean reused=basket.inferFrom!=null && targets.size()==1 && !targets.getFirst().at().isAfter(prior.at);
        return new Outcome<>(status,rule.version(),result,ctx.compare("INDEX",value,rule,null,Authority.INDEX_PROVIDER,
                reused ? "REUSED_DIVISOR_TARGET" : null));
    }
}
