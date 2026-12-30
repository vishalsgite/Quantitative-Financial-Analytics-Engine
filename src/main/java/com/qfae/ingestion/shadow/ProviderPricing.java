package com.qfae.ingestion.shadow;

import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.DatedCarry;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;

/** A point sample of approved exchange-clock last prices. Never a candle, execution or continuity bridge. */
final class ProviderPricing {
    private ProviderPricing() {}
    record Price(String method,UUID instrument,Instant expiry,String option,String spot,String future,
                 String bookStatus,String status,BigDecimal premium,HistoryPricing.Mark mark) {}

    static List<Price> calculate(HistoryBatch job,MbdcFields.Request request,List<Decision> fields) {
        if(request==null || fields.isEmpty() || job.withdraw()) return List.of();
        var prices=new LinkedHashMap<UUID,Decision>();
        var books=new HashMap<UUID,Decision>();
        var unpriced=new HashSet<UUID>();
        for(int i=0;i<fields.size();i++) {
            var d=fields.get(i);
            if(d.group()!=Group.PRICE && d.group()!=Group.BOOK) continue;
            var byId=d.group()==Group.PRICE?prices:books;
            HistoryBatch.check(byId.put(d.target().canonicalId(),d)==null,"AMBIGUOUS_FIELD_UNIT");
            if(d.group()==Group.PRICE && !"INR".equals(request.lanes().get(i).unit()))
                unpriced.add(d.target().canonicalId());
        }
        var refs=new ReferenceSnapshot(job.references());
        var futures=new HashMap<Instant,List<Decision>>();
        for(var d:prices.values()) if(d.target().product()==Product.FUTURE && d.qualified())
            futures.computeIfAbsent(expiry(refs,d),key->new ArrayList<>()).add(d);
        var marks=new ArrayList<Price>();
        for(var d:prices.values()) {
            var b=d.target();
            if(b.product()!=Product.OPTION) continue;
            var spot=prices.get(b.underlyingId());
            var expiry=expiry(refs,d);
            var same=futures.getOrDefault(expiry,List.of());
            var future=same.size()==1?same.getFirst():null;
            var policy=job.policy();
            boolean fixed=policy.model()==BLACK_76;
            String status=null;
            HistoryPricing.Mark mark=null;
            BigDecimal premium=d.qualified()?number(d):null;
            if(policy.pricingFrame()==null) status="NO_PRICING_POLICY";
            else if(!d.qualified()) status=d.reason();
            else if(expiry==null || !expiry.isAfter(job.market())) status="EXPIRY_UNAVAILABLE";
            else if(spot==null || spot.target().product()!=Product.SPOT || !spot.qualified()) status="NO_SPOT";
            else if(fixed && future==null) status="EXACT_FUTURE_REQUIRED";
            else if(unpriced.contains(b.canonicalId()) || unpriced.contains(b.underlyingId())
                    || fixed && unpriced.contains(future.target().canonicalId())) status="PRICE_UNIT";
            else if(!aligned(d,spot) || fixed && (!aligned(d,future) || !aligned(spot,future)))
                status="INCOMPATIBLE_PRICE_CUT";
            else {
                try {
                    var rates=DatedCarry.resolve(policy.rate(),policy.dividend(),policy.currency(),
                            job.market(),expiry,job.market());
                    var solver=new BrentImpliedVolatilitySolver(policy.iterations(),policy.tolerance(),
                            policy.volMin(),policy.volMax(),policy.volRadius());
                    mark=HistoryPricing.invert(policy,solver,b,number(fixed?future:spot).doubleValue(),
                            HistoryPricing.years(job.market(),expiry),rates.rateContinuous(),rates.yieldContinuous(),premium);
                    status=mark.iv().isSuccess()?"INVERTED":"IV_UNAVAILABLE";
                } catch(IllegalArgumentException | ArithmeticException failure) {
                    status="CARRY_OR_INPUT_UNAVAILABLE";
                }
            }
            var book=books.get(b.canonicalId());
            String bookStatus=book==null?"NOT_REQUESTED":!book.qualified()?book.reason()
                    :d.qualified() && paired(d.selected().fact(),book.selected().fact())?"SAME_PACKET":"DISJOINT";
            marks.add(new Price("exchange-last-private-v1",b.canonicalId(),expiry,d.id(),spot==null?null:spot.id(),
                    !fixed || future==null?null:future.id(),bookStatus,status,premium,mark));
        }
        return List.copyOf(marks);
    }

    private static BigDecimal number(Decision d) { return d.selected().fact().fields().get("PRICE"); }

    static boolean paired(Fact a,Fact b) {
        return a.source().equals(b.source()) && a.position().equals(b.position()) && a.at().equals(b.at())
                && a.delivery().equals(b.delivery());
    }

    static boolean aligned(Decision a,Decision b) {
        if(!a.qualified() || !b.qualified() || a.selected().grant()==null || b.selected().grant()==null
                || !a.target().underlyingId().equals(b.target().underlyingId()) || !a.target().exchange().equals(b.target().exchange())
                || !a.policy().equals(b.policy()) || a.mode()!=b.mode()
                || !a.marketCut().equals(b.marketCut()) || !a.knowledgeCut().equals(b.knowledgeCut())) return false;
        Fact x=a.selected().fact(), y=b.selected().fact();
        ProviderFields.Source l=x.source(), r=y.source();
        if(x.clock()!=Clock.EXCHANGE || y.clock()!=Clock.EXCHANGE || !x.at().equals(y.at())
                || !x.continuous() || !y.continuous() || !l.session().equals(r.session()) || !l.reference().equals(r.reference())
                || l.origin()!=Origin.MBDC_ANALYTICAL || r.origin()!=Origin.MBDC_ANALYTICAL) return false;
        return l.provider()!=r.provider()?a.mode()==Mode.HYBRID:
                l.master().equals(r.master()) && l.instance().equals(r.instance()) && l.generation().equals(r.generation());
    }

    private static Instant expiry(ReferenceSnapshot refs,Decision d) {
        if(!d.qualified()) return null;
        var b=d.target();
        var r=refs.resolve(b.canonicalId(),b.provider(),b.providerToken(),d.selected().fact().at(),
                d.marketCut().minusNanos(1),d.knowledgeCut());
        return b.equals(r.binding()) && r.reason()==Reason.ACCEPTED?r.expiresAt():null;
    }
}
