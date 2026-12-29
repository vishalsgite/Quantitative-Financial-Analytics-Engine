package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.ProviderPolicyTest.*;
import static com.qfae.ingestion.shadow.QuotedChainTest.T;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ProviderHistoryTest {
    @Test void fixedMappedOptionBarsStayDistinctFromRollingOrLiveData() {
        var open = T.minusSeconds(900);
        var close = open.plusSeconds(22500);
        var day = Instant.parse("2026-12-14T18:30:00Z");
        var received = day.plusSeconds(2*86400);
        for (var provider : List.of("kite","dhan")) for (var interval : List.of("1m","1d")) {
            boolean daily = interval.equals("1d");
            var start = daily ? day : T;
            var end = start.plusSeconds(daily ? 86400 : 60);
            var b = new Binding(B.canonicalId(),B.underlyingId(),provider,B.providerToken(),B.exchange(),B.segment(),
                    "synthetic-option",B.product(),B.expiry(),B.strike(),B.side(),B.tickSize(),B.lotSize(),"approved");
            var spot = new Binding(b.underlyingId(),b.underlyingId(),provider,21,"NSE","INDICES","synthetic-index",
                    Product.SPOT,null,null,null,null,null,"approved");
            var ref = new ReferenceSnapshot(new ReferenceSnapshot.Manifest("ref",
                    List.of(new ReferenceSnapshot.Entry(b,day,null,day,AutomaticPricingTest.EXP),
                            new ReferenceSnapshot.Entry(spot,day,null,day,null)),
                    List.of(new ReferenceSnapshot.Session(b.exchange(),b.segment(),open,close,day))));
            var pin = new FixedHistoryEvidence.Pin(b,MASTER,"ref","session",interval,open,close,day);
            ObjectNode row = ShadowFoundationTest.JSON.createObjectNode().put("schemaVersion",2)
                    .put("recordId",new UUID(22,5).toString()).put("sourceJobId",new UUID(22,6).toString())
                    .put("sourceChunkId",new UUID(22,7).toString()).put("archiveSequence",1)
                    .put("sourceSystem","S1-HISTORICAL-BACKFILL").put("provider",provider.toUpperCase())
                    .put("canonicalInstrumentId",b.canonicalId().toString()).put("providerInstrumentToken",b.providerToken())
                    .put("exchange",b.exchange()).put("segment",b.segment()).put("tradingSymbol",b.symbol())
                    .put("interval",interval).put("bucketStartTime",start.toString()).put("bucketEndTime",end.toString())
                    .put("open","103.1").put("high",105).put("low",100).put("close",104)
                    .put("volume",55).put("openInterest",0).put("ingestedAt",end.plusSeconds(2).toString())
                    .put("knownAt",end.plusSeconds(1).toString());
            var bar = FixedHistoryEvidence.read(row,pin,ref,received,received);
            assertEquals(0L,bar.openInterest());
            assertEquals(1,bar.sequence());
            assertFalse(bar.availableAt(received.minusNanos(1)));
            assertTrue(bar.availableAt(received));
            assertFalse(bar.analyticsEligible());
            var previous = row.deepCopy().put("schemaVersion",1).put("archiveSequence",0)
                    .putNull("knownAt").putNull("openInterest");
            var old = FixedHistoryEvidence.read(previous,pin,ref,received,received);
            assertFalse(old.availableAt(received));
            assertNull(old.openInterest());
            for (var bad : List.of(row.deepCopy().put("high",99),row.deepCopy().put("openInterest",-1),
                    row.deepCopy().put("bucketEndTime",end.minusNanos(1).toString()),
                    row.deepCopy().put("providerInstrumentToken",21),row.deepCopy().put("knownAt",day.toString()),
                    row.deepCopy().put("tradingSymbol","other"),row.deepCopy().put("interval","ATM+1")))
                assertThrows(IllegalArgumentException.class,() -> FixedHistoryEvidence.read(bad,pin,ref,received,received));
        }
    }
}
