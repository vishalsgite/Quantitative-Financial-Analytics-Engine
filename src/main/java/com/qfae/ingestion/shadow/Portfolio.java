package com.qfae.ingestion.shadow;

import java.math.*;
import java.time.Instant;
import java.util.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static java.math.BigDecimal.*;

/** A definition is a hypothetical allocation, never an account, holding or open interest. */
final class Portfolio {
    private Portfolio() {}
    enum Unit { LOTS, CONTRACTS, UNDERLYING_UNITS }
    enum Template {
        CALL("C",1), PUT("P",1), FUTURE("F",1),
        BULL_CALL("CC",1,-1), BEAR_PUT("PP",-1,1),
        STRADDLE("CP",1,1), STRANGLE("PC",1,1), GUTS("CP",1,1),
        STRIP("CP",1,2), STRAP("CP",2,1),
        CALL_BUTTERFLY("CCC",1,-2,1), PUT_BUTTERFLY("PPP",1,-2,1),
        IRON_BUTTERFLY("PPCC",1,-1,-1,1),
        CALL_CONDOR("CCCC",1,-1,-1,1), PUT_CONDOR("PPPP",1,-1,-1,1), IRON_CONDOR("PPCC",1,-1,-1,1),
        CALL_CALENDAR("CC",-1,1), PUT_CALENDAR("PP",-1,1), DOUBLE_CALENDAR("PPCC",-1,1,-1,1),
        CALL_DIAGONAL("CC",-1,1), PUT_DIAGONAL("PP",-1,1), DOUBLE_DIAGONAL("PPCC",-1,1,-1,1),
        CALL_RATIO("CC",1,-2), PUT_RATIO("PP",-2,1),
        SYNTHETIC_FORWARD("CP",1,-1), SYNTHETIC_CALL("FP",1,1), SYNTHETIC_PUT("FC",-1,1),
        CONVERSION("FPC",1,1,-1), BOX("CPCP",1,-1,-1,1), RISK_REVERSAL("PC",-1,1),
        PROTECTIVE_PUT("FP",1,1), PROTECTIVE_CALL("FC",-1,1), COLLAR("FPC",1,1,-1),
        CUSTOM("");
        final String rights;
        private final int[] ratios;
        Template(String rights,int... ratios) { this.rights=rights; this.ratios=ratios; }
        int ratio(int i) { return ratios[i]; }
        boolean timed() { return name().endsWith("CALENDAR") || name().endsWith("DIAGONAL"); }
        // Signed base sizes are in underlying units after applying each leg's dated terms.
        void validate(List<Leg> legs) {
            if(this==CUSTOM) return;
            check(legs.size()==ratios.length,"TEMPLATE_SIZE");
            var first=legs.getFirst();
            var strikes=new ArrayList<BigDecimal>();
            for(int i=0;i<legs.size();i++) {
                var l=legs.get(i);
                char right=l.future()?'F':l.terms.side()==Side.CE?'C':'P';
                check(rights.charAt(i)==right && l.units*ratios[0]==first.units*ratios[i],"TEMPLATE_RATIO_OR_RIGHT");
                if(!l.future()) strikes.add(l.terms.strike());
                if(!timed()) check(first.expiry.equals(l.expiry),"COMMON_EXPIRY");
                else {
                    check(l.expiry.equals(legs.get(i%2).expiry) && first.expiry.isBefore(legs.get(1).expiry),"TERM_ORDER");
                    if(i%2==1) check((strikes.get(i-1).compareTo(strikes.get(i))==0)==name().endsWith("CALENDAR"),"TERM_STRIKE");
                }
            }
            if(timed()) {
                if(legs.size()==4) for(int i=0;i<2;i++) check(strikes.get(i).compareTo(strikes.get(i+2))<0,"DOUBLE_ORDER");
                return;
            }
            for(int i=1;i<strikes.size();i++) {
                boolean equal=switch(this) {
                    case STRADDLE, STRAP, STRIP, SYNTHETIC_FORWARD, CONVERSION -> true;
                    case IRON_BUTTERFLY -> i==2;
                    case BOX -> i%2==1;
                    default -> false;
                };
                check(strikes.get(i-1).compareTo(strikes.get(i))==(equal?0:-1),"STRIKE_ORDER");
            }
            if(this==SYNTHETIC_CALL || this==SYNTHETIC_PUT)
                check(first.entry().compareTo(strikes.getFirst())==0,"STRIKE_CASH_LEG_REQUIRED");
        }
    }
    record Order(String id,UUID instrument,String specification,int lot,long quantity,Unit unit,
                 BigDecimal entry,Instant entered,String source,Instant known) {
        Order {
            check(label(id) && instrument!=null && label(specification) && lot>0 && quantity!=0 && unit!=null
                    && label(source) && !known.isBefore(entered),"HYPOTHETICAL_ORDER");
            amount(entry);
            check(entry.signum()>=0,"NEGATIVE_ENTRY");
        }
        long units() { return unit==Unit.UNDERLYING_UNITS?quantity:Math.multiplyExact(quantity,lot); }
        Order resize(long size) {
            return new Order(id,instrument,specification,lot,size,Unit.UNDERLYING_UNITS,entry,entered,source,known);
        }
    }
    static List<Order> expand(Template template,List<Order> inputs,long signedBaseUnits) {
        check(template!=Template.CUSTOM && inputs.size()==template.rights.length(),"TEMPLATE");
        var expanded=new ArrayList<Order>();
        for(int i=0;i<inputs.size();i++) expanded.add(inputs.get(i).resize(Math.multiplyExact(signedBaseUnits,template.ratio(i))));
        return List.copyOf(expanded);
    }
    record Definition(String id,String version,Instant known,Template template,List<Order> orders,
                      BigDecimal cashInr,BigDecimal financingInr) {
        Definition {
            orders=List.copyOf(orders);
            amount(cashInr); amount(financingInr);
            check(label(id) && label(version) && known!=null && template!=null && !orders.isEmpty()
                    && orders.stream().map(Order::id).distinct().count()==orders.size(),"PORTFOLIO_DEFINITION");
        }
    }
    static boolean label(String x) { return x!=null && !x.isBlank() && x.length()<=128; }
    static void amount(BigDecimal x) {
        check(x!=null && x.precision()<=28 && x.scale()>=-12 && x.scale()<=16,"AMOUNT_DOMAIN");
    }
    record Leg(Order order,Binding terms,Instant expiry,long units) {
        Leg {
            check(terms.canonicalId().equals(order.instrument) && terms.specVersion().equals(order.specification)
                    && terms.lotSize()!=null && terms.lotSize()==order.lot && terms.tickSize()!=null && terms.tickSize().signum()>0
                    && order.entered.isBefore(expiry) && units==order.units() && units>=-1000000000L && units<=1000000000L
                    && (terms.product()==Product.FUTURE && order.entry.signum()>0 ||
                    terms.product()==Product.OPTION && terms.side()!=null && terms.strike().signum()>0),"CONTRACT_TERMS");
        }
        boolean future() { return terms.product()==Product.FUTURE; }
        boolean call() { return terms.side()==Side.CE; }
        BigDecimal entry() { return order.entry; }
        BigDecimal q() { return valueOf(units); }
        BigDecimal intrinsic(BigDecimal level) {
            if(future()) return level.subtract(entry());
            return (call()?level.subtract(terms.strike()):terms.strike().subtract(level)).max(ZERO);
        }
        BigDecimal pnl(BigDecimal mark) { return q().multiply(mark.subtract(entry())); }
        BigDecimal entryFlow() { return future()?ZERO:entry().multiply(q()).negate(); }
        BigDecimal terminal(BigDecimal level) { return intrinsic(level).multiply(q()).add(entryFlow()); }
    }
}
