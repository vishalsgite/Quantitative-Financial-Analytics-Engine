package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.Product;
import static com.qfae.ingestion.shadow.QuotedChainTest.*;
import static org.junit.jupiter.api.Assertions.*;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;

class ProviderPolicyTest {
    static final CanonicalObservation.Binding B = tick(1,BigDecimal.valueOf(26000),BigDecimal.TEN,
            BigDecimal.TEN,T,AutomaticPricingTest.EXP).instrument();
    static final UUID MASTER = new UUID(21,1);
    static final UUID GEN = new UUID(22,1);

    static ProviderPolicy policy(Mode mode) {
        List<Rule> rules = new ArrayList<>();
        for (var kind : Product.values()) for (var group : Group.values()) {
            int depth = group == Group.BOOK ? 5 : 0;
            var dhan = new Choice(Provider.DHAN,"FULL",Duration.ofSeconds(2),depth);
            var kite = new Choice(Provider.KITE,"KITE_V3",Duration.ofSeconds(3),depth);
            var list = mode == Mode.KITE_ONLY ? List.of(kite) : mode == Mode.DHAN_ONLY ? List.of(dhan)
                    : group == Group.OI ? List.of(kite,dhan) : List.of(dhan,kite);
            rules.add(new Rule(kind,null,group,list));
        }
        return new ProviderPolicy("test-03",mode,"gen",T.atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate(),90,rules);
    }

    static Source source(Provider p, UUID generation, CanonicalObservation.Binding b) {
        return new Source(p,Origin.SYNTHETIC_QUALIFICATION,p == Provider.KITE ? "KITE_V3" : "FULL",b,
                b.canonicalId(),b.segment(),b.providerToken(),MASTER,b.specVersion(),generation,
                T.atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate(),"synthetic/" + p,"gen");
    }
    static Fact fact(Source s, Group g, int frame, int second, int value) {
        Instant t = T.plusSeconds(second);
        return new Fact(s,g,new Position(frame,0,0),"test-"+s.provider()+"-"+frame,Clock.EXCHANGE,t,t,t,null,
                Map.of(g.name(),BigDecimal.valueOf(value)),0,List.of(),List.of(),true,null);
    }
    static Attestation ok(Source s,Group g) {
        return new Attestation("permit-"+s.generation(),s,g,"test-03",Status.QUALIFIED,T,T.plusSeconds(20),T,null);
    }
    private static Decision at(Group g, int time, List<Fact> inputs, List<Attestation> permits, Decision prior) {
        return policy(Mode.HYBRID).select(B,g,Use.PRIVATE_ANALYSIS,T.plusSeconds(time),T.plusSeconds(time),
                inputs,permits,prior);
    }
    static final Source D = source(Provider.DHAN,GEN,B);
    static final Source K = source(Provider.KITE,GEN,B);

    @Test void independentClocksAndPriorityNeverSumProviders() {
        var inputs = List.of(fact(D,Group.PRICE,1,1,101),fact(K,Group.PRICE,1,1,99),
                fact(K,Group.OI,2,0,80),fact(D,Group.OI,3,2,0),fact(D,Group.PRICE,4,5,199));
        var grants = List.of(ok(D,Group.PRICE),ok(K,Group.PRICE),ok(D,Group.OI),ok(K,Group.OI));
        var price = at(Group.PRICE,2,inputs,grants,null);
        var oi = at(Group.OI,2,inputs,grants,null);
        assertEquals(D,price.selected().fact().source());
        assertEquals(K,oi.selected().fact().source());
        assertEquals(BigDecimal.valueOf(2),price.firstMinusSecond());
        assertEquals(BigDecimal.valueOf(80),oi.firstMinusSecond());
        assertEquals(T,oi.selected().fact().at());
        assertEquals("FALLBACK",at(Group.OI,4,inputs,grants,oi).reason());
        assertEquals(BigDecimal.ZERO,at(Group.OI,4,inputs,grants,oi).selected().fact().fields().get("OI"));
        assertFalse(at(Group.OI,5,inputs,grants,oi).qualified());
        assertTrue(at(Group.PRICE,5,inputs,grants,price).qualified());
        assertFalse(at(Group.VOLUME,2,inputs,grants,null).qualified());
        assertFalse(at(Group.TRADE,2,inputs,grants,null).qualified());
        assertFalse(at(Group.PRICE,9,inputs,grants,price).qualified());
        assertFalse(at(Group.PRICE,0,inputs,grants,null).qualified());
        assertEquals(price,at(Group.PRICE,2,inputs.reversed(),grants.reversed(),null));
    }

    @Test void denialSurvivesReconnectAndRequiresSpecificRestoration() throws Exception {
        var group = Group.PRICE;
        var denial = new Attestation("806",D,group,"test-03",Status.DENIED_806,T.plusSeconds(2),
                T.plusSeconds(4),T.plusSeconds(2),null);
        var after = source(Provider.DHAN,new UUID(22,2),B);
        var permits = List.of(ok(D,group),ok(K,group),denial,ok(after,group));
        var ticks = List.of(fact(D,group,1,1,100),fact(K,group,1,1,111));
        var initial = at(group,1,ticks,permits,null);
        var changed = at(group,2,ticks,permits,initial);
        assertEquals(K,changed.selected().fact().source());
        assertEquals("DENIED_806",changed.reviewed().getFirst().reason());
        assertEquals("SOURCE_RESET",changed.transition());
        assertNull(changed.change());
        var fresh = List.of(fact(after,group,1,5,101));
        var withdrawn = at(group,5,fresh,permits,changed);
        assertEquals("WITHDRAW",withdrawn.transition());
        assertFalse(withdrawn.qualified());
        var restored = new Attestation("approved",after,group,"test-03",Status.QUALIFIED,T.plusSeconds(5),
                T.plusSeconds(10),T.plusSeconds(6),"806");
        var p = List.of(denial,restored);
        assertFalse(at(group,5,fresh,p,changed).qualified());
        var recovered = at(group,6,fresh,p,withdrawn);
        assertEquals("RECOVERED",recovered.transition());
        var mapper = ShadowFoundationTest.JSON;
        var cold = mapper.readValue(mapper.writeValueAsBytes(withdrawn),Decision.class);
        assertEquals(recovered,at(group,6,fresh,p,cold));
        assertEquals(recovered,at(group,6,fresh,p,recovered));
        assertFalse(at(group,6,fresh,List.of(),null).qualified());
        assertFalse(at(group,6,fresh,List.of(new Attestation("expired",after,group,"test-03",
                Status.QUALIFIED,T,T.plusSeconds(6),T,null)),null).qualified());
    }

    @Test void sourceChangesConflictsOutOfOrderAndResetsAreBounded() {
        for (var g : List.of(Group.PRICE,Group.OI,Group.VOLUME)) {
            var a = fact(D,g,1,1,15);
            var grants = List.of(ok(D,g),ok(K,g));
            var start = at(g,1,List.of(a,a),grants,null);
            assertTrue(start.qualified());
            var b = fact(D,g,2,1,17);
            assertEquals(BigDecimal.valueOf(2),at(g,1,List.of(b,a),grants,start).change());
            assertEquals("CONFLICT",at(g,1,List.of(a,fact(D,g,1,1,16)),grants,null).reason());
            assertEquals("CLOCK_REGRESSION",at(g,1,List.of(a,fact(D,g,2,0,18)),grants,null).reason());
            var switched = at(g,2,List.of(fact(K,g,5,2,30)),grants,start);
            assertEquals("SOURCE_RESET",switched.transition());
            assertNull(switched.change());
            assertNull(at(g,3,List.of(fact(D,g,2,3,101)),grants,switched).change());
            var lower = at(g,2,List.of(fact(D,g,3,2,5)),grants,start);
            if (g == Group.VOLUME) {
                assertNull(lower.change());
                assertEquals("COUNTER_RESET",lower.transition());
            } else assertEquals(BigDecimal.TEN.negate(),lower.change());
            var late = List.of(fact(D,g,1,0,19));
            var withdrawn = at(g,2,late,grants,start);
            assertFalse(withdrawn.qualified());
            assertEquals(withdrawn,at(g,2,late,grants,withdrawn));
            assertFalse(at(g,3,List.of(fact(D,g,1,1,19)),grants,withdrawn).qualified());
            var disconnect = new Attestation("disconnect",D,g,"test-03",Status.DISCONNECTED,T,T.plusSeconds(10),
                    T.plusSeconds(1),null);
            assertFalse(at(g,1,List.of(a),List.of(ok(D,g),disconnect),null).qualified());
        }
    }

    @Test void configurationDoesNotGrantPermissionsOrOverrideRestrictions() throws Exception {
        var j = ShadowConfiguration.codec(ShadowFoundationTest.JSON);
        for (var mode : Mode.values()) {
            var p = j.readValue(j.writeValueAsBytes(policy(mode)),ProviderPolicy.class);
            var inputs = List.of(fact(D,Group.PRICE,0,0,100),fact(K,Group.PRICE,0,0,200));
            var grants = List.of(ok(D,Group.PRICE),ok(K,Group.PRICE));
            var pick = p.select(B,Group.PRICE,Use.PRIVATE_ANALYSIS,T,T,inputs,grants,null);
            assertEquals(mode != Mode.REFERENCE_COMPARISON,pick.qualified());
            if (pick.qualified()) assertEquals(mode == Mode.KITE_ONLY ? K : D,pick.selected().fact().source());
            assertFalse(p.select(B,Group.PRICE,Use.PRIVATE_ANALYSIS,T,T,inputs,List.of(),null).qualified());
            var retained = new Source(Provider.DHAN,Origin.DHAN_REFERENCE,"FULL",B,B.canonicalId(),B.segment(),1,
                    MASTER,"1",GEN,D.session(),"real","gen");
            assertFalse(p.select(B,Group.PRICE,Use.PRIVATE_ANALYSIS,T,T,
                    List.of(fact(retained,Group.PRICE,0,0,12)),grants,null).qualified());
            assertThrows(IllegalArgumentException.class,() -> ok(retained,Group.PRICE));
        }
        assertThrows(IllegalArgumentException.class,() -> new Choice(Provider.KITE,"KITE_V3",Duration.ofSeconds(1),20));
        assertThrows(IllegalArgumentException.class,() -> new Choice(Provider.DHAN,"FULL",Duration.ofSeconds(1),21));
        var p = policy(Mode.HYBRID);
        assertThrows(IllegalArgumentException.class,() -> new ProviderPolicy(p.version(),p.mode(),p.reference(),
                p.session(),p.maxInputs(),List.of(p.rules().getFirst(),p.rules().getFirst())));
        var exp = T.plusSeconds(50);
        var manifest = new ReferenceSnapshot.Manifest("gen",List.of(new ReferenceSnapshot.Entry(B,T,exp,T,exp)),
                List.of());
        var optionOnly = new ProviderPolicy(p.version(),p.mode(),p.reference(),p.session(),90,
                p.rules().stream().filter(r -> r.product()==B.product()).toList());
        optionOnly.validate(manifest,true);
        assertThrows(IllegalArgumentException.class,() -> optionOnly.validate(
                new ReferenceSnapshot.Manifest("unknown",manifest.entries(),List.of()),true));
        var empty = new ReferenceSnapshot.Manifest("gen",List.of(),List.of());
        assertThrows(IllegalArgumentException.class,() -> p.validate(empty,true));
        assertThrows(IllegalArgumentException.class,() -> policy(Mode.DHAN_ONLY).validate(empty,true));
    }
}
