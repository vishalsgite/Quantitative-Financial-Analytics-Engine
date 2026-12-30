package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;

import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.ingestion.shadow.ProviderPolicyTest.*;
import static com.qfae.ingestion.shadow.QuotedChainTest.T;
import static org.junit.jupiter.api.Assertions.*;

class DelayedPriceTest {
    static final Instant CUT = T.plusSeconds(5);
    static final Group PRICE = Group.PRICE;
    static final List<Attestation> GRANTS = List.of(ok(D,PRICE),ok(K,PRICE));
    static final Fact INITIAL = quote(D,1,0,0,100);
    static final Fact LATE = quote(D,2,-1,0,99);
    static final Fact NEXT = quote(D,3,1,1,102);

    private static Fact quote(Source source,int pos,int economic,int delivery,int price) {
        var received = CUT.plusSeconds(delivery);
        return new Fact(source,PRICE,new Position(pos,0,0),"frame-"+pos,Clock.EXCHANGE,
                CUT.plusSeconds(economic),received,received,null,Map.of("PRICE",BigDecimal.valueOf(price)),
                0,List.of(),List.of(),true,null);
    }

    private static Decision select(int seconds,Decision prior,Fact... events) {
        var at = CUT.plusSeconds(seconds);
        return policy(Mode.HYBRID).select(B,PRICE,Use.PRIVATE_ANALYSIS,at,at,List.of(events),GRANTS,prior);
    }

    @Test void latestExchangePriceSurvivesDelayInAnyBatchOrDeliveryOrder() {
        var first = select(0,null,INITIAL);
        var held = select(0,first,LATE);
        assertEquals(INITIAL,held.selected().fact());
        assertEquals("RETAINED",held.transition());
        assertNull(held.change());
        assertEquals(new Candidate(LATE,"LATE_PRICE",null),held.reviewed().getLast());
        assertEquals(held,select(0,first,INITIAL,LATE,LATE));
        assertEquals(held,select(0,held,LATE));
        var recovered = select(1,parse(bytes(held),Decision.class),NEXT);
        assertEquals(NEXT,recovered.selected().fact());
        assertEquals(BigDecimal.valueOf(2),recovered.change());
        var history = select(1,null,INITIAL,LATE,NEXT);
        assertEquals(NEXT,history.selected().fact());
        for (var order : List.of(List.of(INITIAL,LATE,NEXT),List.of(LATE,INITIAL,NEXT),
                List.of(LATE,NEXT,INITIAL),List.of(INITIAL,NEXT,LATE),List.of(NEXT,LATE,INITIAL),
                List.of(NEXT,INITIAL,LATE))) {
            assertEquals(history,select(1,null,order.toArray(Fact[]::new)));
            for (int split=1;split<3;split++) {
                var head = select(1,null,order.subList(0,split).toArray(Fact[]::new));
                var result = select(1,head,order.subList(split,3).toArray(Fact[]::new));
                assertEquals(NEXT,result.selected().fact());
            }
        }
        var reordered = select(0,select(0,null,LATE),INITIAL);
        assertEquals(INITIAL,reordered.selected().fact());
        assertEquals(INITIAL,select(0,null,INITIAL,LATE,NEXT).selected().fact());
        assertEquals(LATE,policy(Mode.HYBRID).select(B,PRICE,Use.PRIVATE_ANALYSIS,CUT.minusSeconds(1),CUT,
                List.of(INITIAL,LATE,NEXT),GRANTS,null).selected().fact());
    }

    @Test void delayedDeliveryNeverRenewsFreshnessOrBypassesAuthority() {
        var first = select(0,null,INITIAL);
        var stale = select(3,first,LATE);
        assertFalse(stale.qualified());
        assertEquals("STALE",stale.reason());
        assertEquals(INITIAL,stale.lastAccepted());
        var deny = new Attestation("stop",D,PRICE,"test-03",Status.REVOKED,CUT,CUT.plusSeconds(5),CUT,null);
        var policy = policy(Mode.HYBRID);
        var denied = policy.select(B,PRICE,Use.PRIVATE_ANALYSIS,CUT,CUT,List.of(LATE),List.of(deny),first);
        assertFalse(denied.qualified());
        assertEquals("REVOKED",denied.reason());
        assertFalse(select(0,denied,LATE).qualified());
        var secondary = quote(K,4,0,0,101);
        var fallback = policy.select(B,PRICE,Use.PRIVATE_ANALYSIS,CUT,CUT,List.of(LATE,secondary),
                List.of(deny,ok(K,PRICE)),first);
        assertEquals(secondary,fallback.selected().fact());
        assertNull(fallback.change());
        assertEquals("SOURCE_RESET",fallback.transition());
        var fresh = quote(D,5,1,1,103);
        var restore = new Attestation("restored",D,PRICE,"test-03",Status.QUALIFIED,CUT.plusSeconds(1),
                CUT.plusSeconds(9),CUT.plusSeconds(1),deny.id());
        var now = CUT.plusSeconds(1);
        assertFalse(policy.select(B,PRICE,Use.PRIVATE_ANALYSIS,now,now,List.of(INITIAL,LATE),
                List.of(deny,restore),first).qualified());
        assertEquals(fresh,policy.select(B,PRICE,Use.PRIVATE_ANALYSIS,now,now,List.of(fresh),
                List.of(deny,restore),fallback).selected().fact());
    }

    @Test void chronologyConflictsAndGapsAreNotDelayedQuotes() {
        var first = select(0,null,INITIAL);
        assertEquals("CLOCK_REGRESSION",select(0,first,quote(D,2,-1,-1,99)).reason());
        assertEquals("CONFLICT",select(0,first,quote(D,1,0,0,98)).reason());
        assertEquals("CONFLICT",select(1,null,LATE,quote(D,2,-1,0,98),NEXT).reason());
        assertEquals(101,select(0,first,quote(D,2,0,0,101)).selected().fact().fields().get("PRICE").intValueExact());
        for (String issue : Arrays.asList(null,"WITHDRAWN","CORRECTION")) {
            var broken = new Fact(D,PRICE,LATE.position(),LATE.delivery(),LATE.clock(),LATE.at(),LATE.receipt(),
                    LATE.known(),null,LATE.fields(),0,List.of(),List.of(),false,issue);
            assertFalse(select(0,first,broken).qualified());
            assertFalse(select(1,null,INITIAL,broken,NEXT).qualified());
        }
        var another = source(Provider.DHAN,new UUID(22,2),B);
        var replacement = quote(another,1,-1,0,99);
        assertEquals("AMBIGUOUS_SOURCE",select(0,null,INITIAL,replacement).reason());
        var restarted = policy(Mode.HYBRID).select(B,PRICE,Use.PRIVATE_ANALYSIS,CUT,CUT,List.of(replacement),
                List.of(ok(another,PRICE)),first);
        assertEquals("SOURCE_RESET",restarted.transition());
        assertNull(restarted.change());
        assertFalse(select(0,first,fact(D,Group.OI,2,5,0),fact(K,Group.VOLUME,3,5,100)).qualified());
    }
}
