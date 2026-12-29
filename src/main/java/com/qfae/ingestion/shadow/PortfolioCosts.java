package com.qfae.ingestion.shadow;

import java.math.*;
import java.time.Instant;
import java.util.*;
import static com.qfae.ingestion.shadow.Portfolio.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static java.math.BigDecimal.*;

/** Explicit hypothetical INR plan. One original order per leg on each charged event, before netting. */
final class PortfolioCosts {
    enum Event { ENTRY, EXIT, SETTLE }
    enum Side { BUY, SELL, BOTH }
    enum Product { OPTION, FUTURE, BOTH }
    enum Base { ORDER, TURNOVER, EXERCISE_VALUE, TAXABLE_FEES }
    enum Component { BROKERAGE, STT, EXCHANGE, SEBI, GST, STAMP, CLEARING, EXERCISE, OTHER }
    record Rule(Component name,Event event,Product product,Side side,Base base,BigDecimal rate,
                BigDecimal cap,boolean taxable,int decimals,RoundingMode rounding) {
        Rule {
            amount(rate);
            if(cap!=null) amount(cap);
            check(name!=null && event!=null && product!=null && side!=null && base!=null && rate.signum()>=0
                    && (cap==null || cap.signum()>=0) && decimals>=-1 && decimals<=12
                    && rounding!=null && rounding!=RoundingMode.UNNECESSARY
                    && (base!=Base.TAXABLE_FEES || !taxable)
                    && (base!=Base.EXERCISE_VALUE || event==Event.SETTLE && product==Product.OPTION)
                    && !(base==Base.TURNOVER && event==Event.SETTLE && product!=Product.FUTURE),"FEE_RULE");
        }
        boolean applies(Leg l,Event e) {
            boolean buy=e==Event.ENTRY?l.units()>0:l.units()<0;
            return event==e && (side==Side.BOTH || buy==(side==Side.BUY))
                    && (product==Product.BOTH || l.future()==(product==Product.FUTURE));
        }
    }
    record Plan(String version,String assumption,Instant from,Instant until,Instant known,boolean complete,List<Rule> rules) {
        Plan {
            rules=List.copyOf(rules);
            check(label(version) && label(assumption) && from.isBefore(until) && known!=null &&
                    rules.size()<=32 && new HashSet<>(rules).size()==rules.size(),"FEE_PLAN");
        }
        boolean available(Instant at,Instant cut) {
            return complete && !known.isAfter(cut) && !at.isBefore(from) && at.isBefore(until);
        }
        boolean affineSettlement(Leg leg) {
            return rules.stream().filter(r->r.applies(leg,Event.SETTLE))
                    .noneMatch(r->r.base!=Base.ORDER && (r.cap!=null || r.decimals!=-1));
        }
        Bill charge(Leg l,Event event,BigDecimal price,Instant at,Instant knowledge) {
            if(!available(at,knowledge)) return null;
            var totals=new EnumMap<Component,BigDecimal>(Component.class);
            BigDecimal taxable=ZERO,total=ZERO;
            for(int pass=0;pass<2;pass++) for(var r:rules) {
                if(!r.applies(l,event) || (r.base==Base.TAXABLE_FEES)!=(pass==1)) continue;
                var base=switch(r.base) {
                    case ORDER -> ONE;
                    case TURNOVER -> price.multiply(l.q().abs());
                    case EXERCISE_VALUE -> l.intrinsic(price).multiply(l.q().abs());
                    case TAXABLE_FEES -> taxable;
                };
                var fee=base.multiply(r.rate);
                if(r.cap!=null) fee=fee.min(r.cap);
                if(r.decimals>=0) fee=fee.setScale(r.decimals,r.rounding);
                if(r.taxable) taxable=taxable.add(fee);
                total=total.add(fee);
                totals.merge(r.name,fee,BigDecimal::add);
            }
            return new Bill(total,Collections.unmodifiableMap(totals));
        }
    }
    record Bill(BigDecimal total,Map<Component,BigDecimal> components) {}
}
