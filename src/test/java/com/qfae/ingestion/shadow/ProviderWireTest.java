package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.JSON;
import static com.qfae.ingestion.shadow.SpecialistSessionTest.*;
import static org.junit.jupiter.api.Assertions.*;

class ProviderWireTest {
    /** Dhan NativeWire.live emits two components under the component-zero packet key. */
    static ObjectNode split(boolean previous) {
        var doc = side(true,1).put("product",previous ? "REFERENCE" : "DEPTH")
                .put("delivery","v1:DHAN:"+SOURCE+":8:0:0");
        doc.putObject("data").put("code",previous ? 6 : 3);
        var array = doc.putArray("observations");
        for (int i=0;i<2;i++) {
            var o = array.addObject().put("kind",previous ? i==0?"PREVIOUS_CLOSE":"PREVIOUS_OI"
                    : i==0?"DEPTH":"LAST_PRICE");
            o.putObject("scope").put("role","LIVE").put("provider","DHAN").put("canonical",KEY)
                    .put("generation",SOURCE.toString()).put("master",doc.get("master").asText())
                    .put("segment","NSE_FNO").put("securityId",101).put("session","2026-12-08");
            o.putObject("delivery").put("generation",SOURCE.toString()).put("provider","DHAN")
                    .put("frame",8).put("packet",0).put("component",i);
            o.putObject("clocks").put("receipt",doc.get("receipt").asText()).put("knownAt",doc.get("receipt").asText());
            var f = o.putObject("fields");
            if (previous || i == 1) f.putObject(previous ? i==0?"PRIOR_CLOSE":"PRIOR_OI":"PRICE")
                    .put("type","number").put("number",previous ? i==0?100:0:101);
            else for (var key : List.of("BIDS","ASKS")) f.putObject(key).put("type","side")
                    .putArray("levels").addObject().put("quantity",2).put("orderCount",1)
                    .put("price",key.equals("BIDS") ? 100 : 102);
        }
        return doc;
    }

    @Test void bothComponentsStayLinkedAndPriorZeroNeverBecomesCurrent() {
        for (boolean previous : List.of(true,false)) {
            var doc = split(previous);
            var ref = DhanReference.decode(doc,1,KEY);
            assertFalse(ref.analyticsEligible());
            assertNull(ref.oi());
            assertNull(ref.lastTrade());
            var evidence = ProviderFields.evidence(ref,BigDecimal.ONE,new ChainCutAnalytics.Display(BigDecimal.TEN,1));
            if (previous) {
                assertEquals(BigDecimal.ZERO,evidence.fields().get("PRIOR_OI"));
                assertEquals(BigDecimal.valueOf(100),evidence.fields().get("PRIOR_CLOSE"));
                assertEquals("PREVIOUS_REFERENCE",evidence.clocks().get("PRIOR_OI"));
                assertNull(ref.price());
                assertTrue(ref.sides().isEmpty());
            } else {
                assertEquals(2,ref.sides().size());
                assertEquals(BigDecimal.valueOf(101),ref.price());
                assertEquals(101,evidence.display().mid().intValueExact());
                assertEquals("PARTIAL",evidence.bookQuality());
            }
            for (String field : List.of("packet","component","frame")) {
                var corrupted = doc.deepCopy();
                ((ObjectNode)corrupted.at("/observations/1/delivery")).put(field,7);
                assertThrows(IllegalArgumentException.class,() -> DhanReference.decode(corrupted,1,KEY));
            }
            var promoted = doc.deepCopy().put("analyticsEligible",true);
            assertThrows(IllegalArgumentException.class,() -> DhanReference.decode(promoted,1,KEY));
            doc.withArray("observations").remove(0);
            assertThrows(IllegalArgumentException.class,() -> DhanReference.decode(doc,1,KEY));
        }
    }

    @Test void fullNativeDepthAndEveryShorterPrefixPreserveIndependentKnowledge() {
        var ask = capture(side(false,200));
        var bid = capture(side(true,200));
        var at = END.minusMillis(300);
        var late = new DhanReference.Captured(ask.observation(),at.plusNanos(1));
        var items = List.of(bid,bid,late);
        var early = DhanReference.specialist(items,SOURCE,200,at,at,Duration.ZERO);
        assertFalse(early.withinSkew());
        assertTrue(DhanReference.bands(early,BigDecimal.ONE,BigDecimal.TEN,MAX).isEmpty());
        var pair = DhanReference.specialist(items,SOURCE,200,at,at.plusNanos(1),Duration.ZERO);
        var bands = DhanReference.bands(pair,BigDecimal.ONE,BigDecimal.TEN,MAX*200+1);
        assertEquals(List.of(5,20,200),bands.stream().map(DisplayedBook.Band::viewDepth).toList());
        for (var band : bands) {
            assertEquals(200,band.nativeDepth());
            assertEquals(band.viewDepth()!=200,band.derived());
            assertEquals(2,band.spread().intValueExact());
            assertEquals(band.viewDepth()*MAX,band.askCumulative().getLast());
            assertEquals(band.askCumulative(),band.bidCumulative());
            assertEquals(1+(200-band.viewDepth())*MAX,band.snapshot().bids().unfilled());
        }
        assertEquals(858993459000L,bands.getLast().snapshot().asks().displayed());
        var b = bid.observation().sides().getFirst().levels();
        var a = ask.observation().sides().getFirst().levels();
        assertEquals("CROSSED",DisplayedBook.quality(200,a.subList(0,1),b.subList(0,1)));
        var reversed = new java.util.ArrayList<>(b);
        reversed.set(199,b.get(198));
        assertTrue(DisplayedBook.bands(200,reversed,a,BigDecimal.ONE,BigDecimal.TEN,1).isEmpty());
    }

    @Test void zeroAndMissingRemainDistinctAndControlIsNotAQuote() {
        var doc = split(true);
        var first = (ObjectNode)doc.at("/observations/0");
        first.put("kind","OI_ONLY").putObject("fields").putObject("OI").put("type","number").put("number",0);
        doc.withArray("observations").remove(1);
        doc.put("product","OI_ONLY");
        var d = DhanReference.decode(doc,1,KEY);
        assertEquals(0L,d.oi());
        assertNull(d.price());
        assertNull(d.volume());
        assertEquals("RECEIPT_ONLY",ProviderFields.evidence(d,null,null).clocks().get("OI"));
        doc.putArray("observations");
        doc.put("product","DISCONNECT").putObject("data").put("reason",806);
        assertEquals("DENIED_806",ProviderFields.evidence(DhanReference.decode(doc,1,KEY),null,null).disposition());
    }

    @Test void specialistAndReferenceLinkRequireBothClocksAndExactMapping() {
        var bid = capture(side(true,20));
        var ask = capture(side(false,20));
        var b = ProviderPolicyTest.B;
        var at = bid.captured();
        var link = new ProviderFields.Link(bid.observation().canonical(),bid.observation().master(),2,SOURCE,
                "NSE","NSE_FNO",101,"ROOT",b,at.minusSeconds(2),END,at);
        var policy = ProviderPolicyTest.policy(ProviderPolicy.Mode.DHAN_ONLY);
        assertTrue(ProviderFields.specialist(List.of(bid),link,200,at,at,Duration.ZERO,policy).isEmpty());
        var fact = ProviderFields.specialist(List.of(ask,bid),link,200,at,at,Duration.ZERO,policy).orElseThrow();
        assertEquals(END,fact.expires());
        assertEquals(20,fact.bids().size());
        assertEquals(200,fact.depth());
        assertFalse(fact.continuous());
        var doc = split(true);
        ((ObjectNode)doc.get("binding")).putObject("instrument").put("exchange","NSE").put("segment","NSE_FNO")
                .put("underlying","ROOT").put("instrumentClass","OPTION").put("optionType",b.side().name())
                .put("expiryDate",b.expiry().toString()).put("strikePrice",b.strike())
                .put("lotSize",b.lotSize()).put("tickSize",b.tickSize());
        var d = DhanReference.decode(doc,1,KEY);
        var plan = new SourceLedger.Plan(policy,new ChainCutAnalytics.Display(BigDecimal.ONE,1),List.of(link));
        var review = ProviderFields.referenceDecisions(d,doc,at,plan);
        assertEquals("REFERENCE_ONLY",review.status());
        assertEquals(2,review.groups().size());
        assertTrue(review.groups().stream().noneMatch(ProviderPolicy.Decision::qualified));
        assertEquals("NO_DATED_LINK",ProviderFields.referenceDecisions(d,doc,at.minusNanos(1),plan).status());
        assertEquals("AMBIGUOUS_LINK",ProviderFields.referenceDecisions(d,doc,at,new SourceLedger.Plan(
                policy,plan.display(),List.of(link,link))).status());
        ((ObjectNode)doc.at("/binding/instrument")).put("strikePrice",b.strike().add(BigDecimal.ONE));
        assertEquals("NO_DATED_LINK",ProviderFields.referenceDecisions(d,doc,at,plan).status());
    }
}
