package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.ingestion.config.KafkaTopicSubscriptionConfig;
import com.qfae.ingestion.deserializer.CandleBarDeserializer;
import com.qfae.ingestion.deserializer.CandleCorrectionDeserializer;
import com.qfae.ingestion.deserializer.MarketEventEnvelopeDeserializer;
import com.qfae.ingestion.deserializer.NormalizedTickDeserializer;
import com.qfae.ingestion.model.IncomingMarketEvent.UpstreamTimestampSource;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.junit.jupiter.api.Assertions.*;

class ProviderEvidenceTest {
    @Test void correctionRequiresActualContractBucketAndAvailability() throws Exception {
        var v = fixture("frozen-candle.json");
        var p = JSON.createObjectNode().put("correctionId", UUID.randomUUID().toString())
                .put("appliedAt","2026-12-10T04:16:10Z").put("instrumentToken",201)
                .put("bucketStartTime","2026-12-10T04:15:00Z").put("timeFrame","ONE_MINUTE");
        p.set("originalCandle",v);
        p.set("correctedCandle",v.deepCopy().put("close",102));
        var reader = new CandleCorrectionDeserializer(new CandleBarDeserializer());
        assertTrue(reader.deserialize(p,201).valid());
        assertFalse(reader.deserialize(p,202).valid());
        assertFalse(reader.deserialize(p.deepCopy().put("bucketStartTime","2026-12-10T04:16:00Z"),201).valid());
        assertFalse(reader.deserialize(p.deepCopy().put("timeFrame","FIVE_MINUTE"),201).valid());
        p.remove("appliedAt");
        assertFalse(reader.deserialize(p,201).valid());
    }

    static MarketEventEnvelopeDeserializer legacy() {
        var bar = new CandleBarDeserializer();
        return new MarketEventEnvelopeDeserializer(JSON, new NormalizedTickDeserializer(), bar,
                new CandleCorrectionDeserializer(bar), new KafkaTopicSubscriptionConfig(null));
    }
    private static MbdcObservationDecoder.Result read(ObjectNode node) throws Exception {
        return new MbdcObservationDecoder(JSON, references()).decode(
                new MbdcObservationDecoder.Input(TICKS, 0, 1, SPOT.toString(), NOW.toEpochMilli()),
                JSON.writeValueAsBytes(node), NOW);
    }

    @Test void aliasesClocksAndConflicts() throws Exception {
        var original = fixture("frozen-normalized-tick.json");
        var meta = (ObjectNode) original.path("metadata");
        var payload = (ObjectNode) original.path("payload");
        var parser = legacy();
        for (String time : List.of("EXCHANGE_WIRE","LAST_TRADED_FALLBACK","INGRESS_FALLBACK","CLAMPED_SKEW","MISSING")) {
            payload.put("timestampSource",time).put("lastTradedTimestamp",payload.path("exchangeTimestamp").asText());
            var decoded = parser.deserializeEnvelope(original.toString(),TICKS,0,1,SPOT.toString(),null);
            assertTrue(decoded.valid(), time);
            assertEquals("synthetic-test", decoded.event().metadata().publisherInstanceId());
            assertEquals(UpstreamTimestampSource.valueOf(time), decoded.event().tickPayload().timestampSource());
            var shadow = read(original).observation();
            assertEquals(time, shadow.clocks().source().name());
            assertEquals(time.equals("EXCHANGE_WIRE"), shadow.quality().eligible());
        }
        meta.put("publisherId","other");
        assertFalse(parser.deserializeEnvelope(original.toString(),TICKS,0,1,SPOT.toString(),null).valid());
        assertNotNull(read(original).disposition());
        meta.remove("sourceInstanceId");
        assertEquals("other", read(original).observation().source().instanceId());
        assertEquals("other", parser.deserializeEnvelope(original.toString(),TICKS,0,1,SPOT.toString(),null)
                .event().metadata().publisherInstanceId());
        payload.put("timestampSource","FUTURE_V3");
        assertFalse(parser.deserializeEnvelope(original.toString(),TICKS,0,1,SPOT.toString(),null).valid());
        assertEquals(CanonicalObservation.Reason.CLOCK_UNVERIFIED, read(original).disposition().reason());
    }

    @Test void noLegacyTruncationZeroManufactureOrFractionalCounters() throws Exception {
        var decoder = new NormalizedTickDeserializer();
        var original = (ObjectNode) fixture("frozen-normalized-tick.json").path("payload");
        for (String bad : List.of("wide","fraction","negative","missing","absent","six","null")) {
            var payload = original.deepCopy();
            var bids = (ArrayNode) payload.at("/marketDepth/bids");
            var level = (ObjectNode)bids.get(0);
            switch (bad) {
                case "wide" -> level.put("quantity",4294967295L);
                case "fraction" -> payload.put("openInterest",11.8);
                case "negative" -> level.put("orderCount",-1);
                case "missing" -> level.remove("price");
                case "absent" -> level.remove("quantity");
                case "six" -> { while (bids.size()<6) bids.add(level.deepCopy()); }
                case "null" -> bids.addNull();
            }
            assertFalse(decoder.deserialize(payload, 101).valid(),bad);
        }
        var candle = new CandleBarDeserializer();
        for (String name : List.of("volume","tickCount","generatedAt","isClosed","isSynthetic")) {
            var bar = fixture("frozen-candle.json");
            assertNotNull(bar.remove(name));
            assertFalse(candle.deserialize(bar, bar.path("instrumentToken").asLong(),"1m").valid(),name);
        }
    }

    @Test void masterAndDeliveryBoundCounterReset() throws Exception {
        var tick = fixture("frozen-normalized-tick.json");
        var wire = ((ObjectNode)tick.path("payload")).putObject("wireObservation")
                .put("protocol","KITE_V3").put("masterVersion",UUID.randomUUID().toString()).put("packetIndex",0);
        wire.putObject("fields").put("packetLength",32).put("divisorPowerOfTen",2).put("indexChangeRaw",-10)
                .put("close",98.75);
        var delivery = wire.putObject("delivery").put("provider","KITE").put("generation",UUID.randomUUID().toString())
                .put("frame",1).put("packet",0).put("component",0);
        var first = read(tick).observation();
        assertEquals(-10, first.source().wire().indexChangeRaw());
        assertEquals("98.75", first.source().wire().close().toPlainString());
        delivery.put("frame",2);
        assertTrue(ChainCutAnalytics.comparable(first,read(tick).observation()));
        delivery.put("generation",UUID.randomUUID().toString());
        assertFalse(ChainCutAnalytics.comparable(first,read(tick).observation()));
        delivery.put("provider","DHAN");
        assertNotNull(read(tick).disposition());
    }
}
