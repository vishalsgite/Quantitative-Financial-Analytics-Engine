package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.ReferenceSnapshot.*;
import static com.qfae.ingestion.shadow.ChainCut.*;
import static org.junit.jupiter.api.Assertions.*;

/** Synthetic split-session, holiday, replacement, counter and quantity controls. */
public class TermsProbe {
    static final Instant START=Instant.parse("2026-12-30T03:45:00Z");
    static final Instant CLOSE=START.plusSeconds(375*60), END=START.plusSeconds(390*60);
    static final Instant SPECIAL=START.plusSeconds(2*86400);
    static final Binding S=new Binding(id(0),id(0),"kite",1,"NSE","INDICES","SYN",Product.SPOT,null,null,null,null,null,"index");
    static Binding option(int n,int strike,int lot,long token,String tick,int days){
        return new Binding(id(n),id(0),"kite",token,"NSE","NFO","SAME",Product.OPTION,
                LocalDate.of(2026,12,30).plusDays(days),BigDecimal.valueOf(strike),Side.CE,
                new BigDecimal(tick),lot,"spec-"+n);
    }
    static Positioning.Mark mark(Binding b,Instant at,Instant known,Instant expiry,int price,QuantityEvidence q) {
        var multiplier=q.appliesAt(at,known)?q.verifiedMultiplier(b):null;
        return new Positioning.Mark(id(price),b,expiry,"synthetic",START,at,known,at,BigDecimal.valueOf(price),
                at,100L,multiplier,null,null,null,null,null);
    }
    public static void main(String...args){
        var one=option(1,25000,50,7,"0.05",0);
        var next=option(2,25050,65,7,"0.10",7);
        var far=option(3,25100,65,8,"0.05",7);
        var entries=List.of(new Entry(S,START,null,START,null),new Entry(one,START,SPECIAL,START,CLOSE),
                new Entry(next,SPECIAL,null,SPECIAL.plusSeconds(1),SPECIAL.plusSeconds(5*86400)),
                new Entry(far,START,null,START,SPECIAL.plusSeconds(5*86400)));
        var sessions=List.of(new Session("NSE","INDICES",START,CLOSE,START),new Session("NSE","NFO",START,END,START),
                new Session("NSE","NFO",SPECIAL,SPECIAL.plusSeconds(3600),SPECIAL));
        var ref=new ReferenceSnapshot(new Manifest("s1",entries,sessions));
        for(Binding b:List.of(S,one,far)){
            int accepted=0;
            for(int i=0;i<390;i++){
                var at=START.plusSeconds(i*60);
                var result=ref.resolve(b.canonicalId(),"kite",b.providerToken(),at,at.plusSeconds(60).minusNanos(1),END);
                if(i<375 || b==far){assertEquals(Reason.ACCEPTED,result.reason());accepted++;}
                else assertEquals(b==S?Reason.OUTSIDE_SESSION:Reason.EXPIRED,result.reason());
            }
            System.out.println("R1 "+b.specVersion()+" admitted="+accepted+" excluded="+(390-accepted));
        }
        assertEquals(Reason.EXPIRED,ref.resolve(id(1),"kite",7,START.plusSeconds(86400),SPECIAL).reason());
        assertEquals(Reason.MISSING_REFERENCE,ref.resolve(null,"kite",7,SPECIAL,SPECIAL).reason());
        assertEquals(Reason.MISSING_REFERENCE,ref.resolve(id(1),"kite",7,SPECIAL,SPECIAL.plusSeconds(1)).reason());
        for(int i=0;i<=60;i++)assertEquals(i<60?Reason.ACCEPTED:Reason.OUTSIDE_SESSION,
                ref.resolve(null,"kite",7,SPECIAL.plusSeconds(i*60),SPECIAL.plusSeconds(3600)).reason());
        var a=ref.resolve(null,"kite",7,CLOSE.minusNanos(1),SPECIAL.plusSeconds(1));
        var b=ref.resolve(null,"kite",7,SPECIAL,SPECIAL.plusSeconds(1));
        assertEquals(one,a.binding());assertEquals(next,b.binding());
        for(Resolution row:List.of(a,b)){
            var terms=row.binding();
            var before=terms.equals(one);
            var at=before?START:SPECIAL.plusSeconds(1);
            assertEquals(before?"0.05":"0.10",terms.tickSize().toPlainString());
            for(var unit:Portfolio.Unit.values()){
                var qty=unit==Portfolio.Unit.UNDERLYING_UNITS?130:2;
                var order=new Portfolio.Order("example",terms.canonicalId(),terms.specVersion(),terms.lotSize(),qty,unit,
                        BigDecimal.valueOf(100),at,"DECLARED_HYPOTHETICAL",at);
                assertEquals(qty==130?130:(before?100:130),new Portfolio.Leg(order,terms,row.expiresAt(),order.units()).units());
            }
        }
        var proof=new QuantityEvidence("kite",next.specVersion(),"dated",QuantityUnit.CONTRACTS,SPECIAL,SPECIAL.plusSeconds(3600),SPECIAL.plusSeconds(3));
        var unknown=new QuantityEvidence("kite",next.specVersion(),"dated",null,SPECIAL,SPECIAL.plusSeconds(3600),SPECIAL.plusSeconds(1));
        var t=SPECIAL.plusSeconds(1);
        var before=mark(next,t,t,b.expiresAt(),110,proof);
        assertNull(before.units());
        assertNull(mark(next,t,t.plusSeconds(2),b.expiresAt(),110,unknown).units());
        var ok=mark(next,t,t.plusSeconds(2),b.expiresAt(),110,proof);
        assertEquals(100L,ok.rawOi());assertEquals(6500,ok.units().longValueExact());
        assertNull(proof.verifiedMultiplier(one));assertNull(before.units());
        assertNull(mark(next,t,t,b.expiresAt(),110,proof).units());
        var old=mark(one,CLOSE.minusNanos(1),CLOSE,a.expiresAt(),100,proof);
        var transition=Positioning.movement(old,ok,PositioningTest.RULES);
        assertNull(transition.logReturn());assertNull(transition.unitsChange());assertNull(transition.points());
        System.out.println("R1 holiday expiry EXPIRED, special minutes=60, same symbol/token remap fenced, lots/contracts=100/130 underlying=130/130 rawOI=100 lateProof=null->6500->asKnownNull crossRollReturn=null");
    }
}
