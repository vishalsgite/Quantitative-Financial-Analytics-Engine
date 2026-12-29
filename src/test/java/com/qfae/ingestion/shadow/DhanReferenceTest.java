package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class DhanReferenceTest {
    @Test void economicLinkPreservesBothProviderIdentitiesAndTheOiClock() throws Exception {
        var canonical=UUID.randomUUID();
        var local=UUID.randomUUID();
        var generation=UUID.randomUUID();
        var master=UUID.randomUUID();
        var receipt=java.time.Instant.parse("2026-12-08T04:00:00Z");
        var envelope = new ObjectMapper().readTree("""
           {"decisionId":7,"replay":false,"currentPriceEligible":false,"decision":{
           "schema":1,"purpose":"CURRENT_REFERENCE","policy":"test","gateway":2,"token":1026,"calendar":"dated",
           "continuity":"UNPROVEN","analyticsEligible":false,"candleEligible":false,"session":"2026-12-08",
           "contract":{"instrument":{"canonicalInstrumentId":"%1$s","instrumentClass":"OPTION","underlying":"NIFTY",
               "lotSize":65,"expiryDate":"2026-12-15","strikePrice":25000,"tickSize":0.05,"optionType":"PE"}},
           "dhanSession":{"source":"%2$s","roster":"%3$s"},
           "dhanBinding":{"canonical":"%4$s","key":{"segment":"NSE_FNO","securityId":21},
              "instrument":{"segment":"NSE_FNO","instrumentClass":"OPTION","underlying":"NIFTY","lotSize":65,
              "expiryDate":"2026-12-15","strikePrice":25000.00,"tickSize":0.05,"optionType":"PE"}},
           "selection":{"selected":{"OI":{"source":"DHAN","unit":"PROVIDER_SNAPSHOT_UNITS","clock":"RECEIPT_ONLY",
               "expiresAt":"2026-12-08T04:00:15Z","scope":{"provider":"DHAN","role":"LIVE","canonical":"%4$s",
               "session":"2026-12-08","master":"%3$s","generation":"%2$s","segment":"NSE_FNO","securityId":21},
               "delivery":{"provider":"DHAN","generation":"%2$s"},
               "clocks":{"knownAt":"2026-12-08T04:00:01Z","receipt":"2026-12-08T04:00:00Z",
               "lastTrade":"2026-12-08T03:59:00Z"},"fields":{"OI":{"number":0}}}}}}}
           """.formatted(canonical,generation,master,local));
        var decision=HybridReference.decode(envelope,canonical,1026,"test",receipt.plusSeconds(2));
        assertEquals(local,decision.groups().get("OI").sourceCanonical());
        assertFalse(decision.current("OI",receipt.plusSeconds(1)));
        assertTrue(decision.current("OI",receipt.plusSeconds(14)));
        assertFalse(decision.current("OI",receipt.plusSeconds(15)));
        assertFalse(decision.current("PRICE",receipt.plusSeconds(2)));
        assertFalse(decision.analyticsEligible());
        ((ObjectNode)envelope.at("/decision/contract/instrument")).put("exchange","NFO").put("segment","NFO-OPT");
        ((ObjectNode)envelope.at("/decision/selection/selected/OI/delivery"))
                .put("frame",2).put("packet",1).put("component",0);
        var b = new CanonicalObservation.Binding(canonical,new UUID(1,2),"kite",1026,"NFO","NFO-OPT","fixture",
                CanonicalObservation.Product.OPTION,java.time.LocalDate.parse("2026-12-15"),
                java.math.BigDecimal.valueOf(25000),CanonicalObservation.Side.PE,new java.math.BigDecimal("0.05"),65,"test");
        var ref = HybridReference.decode(envelope,canonical,1026,"test",receipt.plusSeconds(2));
        var fact = ProviderFields.hybrid(ref,b,"dated").getFirst();
        assertEquals(local,fact.source().nativeId());
        assertEquals(receipt,fact.at());
        assertFalse(fact.continuous());
        assertEquals(0,fact.fields().get("OI").signum());
        ((ObjectNode)envelope.at("/decision/selection/selected/OI")).put("unit","INR");
        var bad = HybridReference.decode(envelope,canonical,1026,"test",receipt.plusSeconds(2));
        assertThrows(IllegalArgumentException.class,() -> ProviderFields.hybrid(bad,b,"dated"));
        ((ObjectNode)envelope.at("/decision/dhanBinding/instrument")).put("optionType","CE");
        assertThrows(IllegalArgumentException.class,()->HybridReference.decode(envelope,canonical,1026,"test",receipt));
    }

    @Test void specialistSideIdentityWideQuantitiesAndPartialDepthNeverAcquireAuthority() throws Exception {
        String key = UUID.randomUUID().toString(), source = UUID.randomUUID().toString();
        for (int cap : new int[]{20,200}) {
            var n = (ObjectNode) new ObjectMapper().readTree("""
                {"provider":"DHAN","schema":1,"analyticsEligible":false,"observations":[],"tradingDate":"2026-12-08",
                 "product":"DEPTH_%d_ASK","delivery":"%s/0/0","sourceId":"%s","master":"%s",
                 "binding":{"canonical":"%s","version":101,"key":{"segment":"NSE_FNO","securityId":73}},
                 "receipt":"2026-12-08T04:00:00Z","data":{"side":"ASK","capacity":%d,
                 "staleAt":"2026-12-08T04:00:10Z",
                 "levels":[{"rank":1,"quantity":4294967295,"price":201.25,"orders":354}]}}
                """.formatted(cap,source,source,UUID.randomUUID(),key,cap));
            var r = DhanReference.decode(n,1,key);
            assertFalse(r.analyticsEligible());
            assertNull(r.oi());
            assertNull(r.price());
            var s = r.sides().getFirst();
            assertTrue(s.partial());
            assertEquals(cap,s.requested());
            assertEquals(4294967295L,s.levels().getFirst().units());
            assertEquals(354,s.levels().getFirst().orders());
            var ask = new DhanReference.Captured(r,r.receipt());
            var later = n.deepCopy().put("product","DEPTH_"+cap+"_BID").put("delivery",source+"/1/0")
                    .put("receipt",r.receipt().plusSeconds(1).toString());
            var side=(ObjectNode) later.get("data");
            side.put("side","BID").put("staleAt",r.receipt().plusSeconds(11).toString());
            ((ObjectNode)side.at("/levels/0")).put("price",201);
            var b=DhanReference.decode(later,1,key);
            var bid=new DhanReference.Captured(b,b.receipt());
            later.put("delivery",source+"/2/0").put("receipt",r.receipt().plusSeconds(2).toString());
            side.putArray("levels");
            var empty=DhanReference.decode(later,1,key);
            var cleared=new DhanReference.Captured(empty,empty.receipt());
            var items=java.util.List.of(cleared,ask,bid,ask);
            var skew=java.time.Duration.ofSeconds(1);
            var early=DhanReference.specialist(items,r.source(),cap,b.receipt(),skew);
            assertEquals(bid,early.bid());
            assertTrue(early.withinSkew());
            var late=DhanReference.specialist(items,r.source(),cap,empty.receipt(),skew);
            assertEquals(cleared,late.bid());
            assertFalse(late.withinSkew());
            assertFalse(late.analyticsEligible());
            assertNull(DhanReference.specialist(items,r.source(),cap,s.staleAt(),skew).ask());
            assertThrows(IllegalArgumentException.class,
                    () -> DhanReference.specialist(items,UUID.randomUUID(),cap,s.staleAt(),skew));
            assertThrows(IllegalArgumentException.class,()->DhanReference.decode(n,1,source));
            ((ObjectNode)n.path("data")).put("side","BID");
            assertThrows(IllegalArgumentException.class,()->DhanReference.decode(n,1,key));
            ((ObjectNode)n.path("data")).put("side","ASK");
            ((ObjectNode)n.at("/data/levels/0")).put("quantity",4294967296L);
            assertThrows(IllegalArgumentException.class,()->DhanReference.decode(n,1,key));
        }
    }
}
