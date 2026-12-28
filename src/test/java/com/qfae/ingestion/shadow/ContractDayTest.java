package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ContractDayTest {
    static final LocalDate DATE = LocalDate.parse("2026-12-08");
    static final Instant OPEN = Instant.parse("2026-12-08T03:45:00Z");
    static final Instant CLOSE = OPEN.plusSeconds(375*60);
    static final Instant LATER = OPEN.plusSeconds(390*60);
    static final Instant INITIAL = OPEN.minusSeconds(120);
    static final UUID NEXT = new UUID(2, 6);

    static Binding contract(UUID id, Product type, LocalDate expiry) {
        return new Binding(id, type == Product.SPOT ? id : SPOT, "kite", id.equals(CALL) ? 201L : (id.getLeastSignificantBits() & Long.MAX_VALUE),
                "NSE", type == Product.SPOT ? "INDEX" : "NFO", id.toString(), type, expiry,
                type == Product.OPTION ? new BigDecimal("25000.00") : null,
                type == Product.OPTION ? Side.CE : null, new BigDecimal(".05"), 1, "dated");
    }

    static ContractDay day(Binding binding, Instant close, Instant received, ContractDay.ExceptionWindow... intervals) {
        return new ContractDay(received, received, new ContractDay.Schedule(binding.canonicalId(),binding.providerToken(),
                binding.expiry(),binding.product()==Product.SPOT ? "INDEX" : binding.product().name(),"r1",
                new ContractDay.Hours(DATE,true), OPEN, close, null, null, "NOT_APPLICABLE",null,null,null,List.of(intervals)));
    }

    @Test void individualDeadlinesAreNotValuationExpiryAndRevisedBreaksFenceTheBaseline() {
        var spot = contract(SPOT,Product.SPOT,null);
        var entries = new ArrayList<ReferenceSnapshot.Entry>();
        var days = new ArrayList<ContractDay>();
        var expiry = DATE.plusDays(7);
        var later = contract(NEXT,Product.FUTURE,expiry);
        var members = List.of(spot,contract(CALL,Product.OPTION,DATE),contract(PUT,Product.OPTION,expiry),
                contract(OTHER,Product.FUTURE,DATE),later,contract(new UUID(10,20),Product.SPOT,null));
        for(var b:members) {
            boolean near = b.expiry() == null || DATE.equals(b.expiry());
            var valuationExpiry = b.expiry() == null ? null : near ? LATER.plusSeconds(60) : LATER.plusSeconds(604800);
            entries.add(new ReferenceSnapshot.Entry(b, INITIAL,null,INITIAL,valuationExpiry));
            days.add(day(b,near ? CLOSE : LATER,INITIAL));
        }
        var noticeAt = OPEN.plusSeconds(240);
        var pause = new ContractDay.ExceptionWindow(UUID.randomUUID(),"RESUME",OPEN.plusSeconds(60),OPEN.plusSeconds(180),noticeAt);
        days.add(day(later,LATER,noticeAt,pause));
        var reference = new ReferenceSnapshot(new ReferenceSnapshot.Manifest("dated",entries,List.of(),days));
        for(var b : members) {
            boolean near = b.expiry() == null || DATE.equals(b.expiry());
            var close = near ? CLOSE : LATER;
            int bars = 0;
            for(int minute = 0; minute < 390; minute++) {
                var at=OPEN.plusSeconds(60L*minute);
                if(reference.resolve(b.canonicalId(),"kite",b.providerToken(),at,at.plusSeconds(59),at).reason()==Reason.ACCEPTED)
                    bars++;
            }
            assertEquals(near?375:390,bars);
            for(var at:List.of(OPEN.minusSeconds(1),OPEN,CLOSE.minusSeconds(1),CLOSE,CLOSE.plusSeconds(1),
                    CLOSE.plusSeconds(300),LATER.minusSeconds(1),LATER,LATER.plusSeconds(18000))) {
                assertEquals(!at.isBefore(OPEN) && at.isBefore(close),
                        reference.resolve(b.canonicalId(),"kite",b.providerToken(),at,at).reason()==Reason.ACCEPTED,b.symbol()+at);
            }
        }
        assertTrue(reference.sameSession(later,OPEN,OPEN.plusSeconds(200),noticeAt.minusNanos(1)));
        assertFalse(reference.sameSession(later,OPEN,OPEN.plusSeconds(200),noticeAt));
        assertFalse(reference.sameSession(later,OPEN.plusSeconds(60),OPEN.plusSeconds(60),noticeAt));
        assertTrue(reference.sameSession(later,OPEN.plusSeconds(180),OPEN.plusSeconds(181),noticeAt));
        assertFalse(reference.sameSession(later,OPEN.plusSeconds(86400),OPEN.plusSeconds(86400),LATER.plusSeconds(86400)));
    }

    @Test void verifyHtfAndCorrectedFrameFromActualOpening() throws Exception {
        var option = contract(CALL, Product.OPTION, DATE);
        var refs = new ReferenceSnapshot(new ReferenceSnapshot.Manifest("dated",List.of(
                new ReferenceSnapshot.Entry(contract(SPOT,Product.SPOT,null),INITIAL,null,INITIAL,null),
                new ReferenceSnapshot.Entry(option,INITIAL,null,INITIAL,CLOSE)), List.of(),List.of(day(option,CLOSE,INITIAL))));
        var reader = new MbdcObservationDecoder(JSON,refs);
        for(var item : Map.of("THREE_MINUTE",180,"TEN_MINUTE",600,"THIRTY_MINUTE",1800,
                "ONE_HOUR",3600,"ONE_DAY",22500).entrySet()) {
            var end=OPEN.plusSeconds(item.getValue());
            var bar=fixture("frozen-candle.json").put("timeFrame",item.getKey()).put("bucketStartTime",OPEN.toString())
                    .put("bucketEndTime",end.toString()).put("generatedAt",end.plusSeconds(1).toString());
            var msg=(ObjectNode)JSON.readTree(envelope("CANDLE_HIGHER_TIMEFRAME",bar,bar,0,null));
            ((ObjectNode)msg.get("metadata")).put("timestamp",CLOSE.plusSeconds(2).toString());
            var input=new MbdcObservationDecoder.Input("marketdata.candles.htf",0,1,CALL.toString(),CLOSE.toEpochMilli());
            var first=reader.decode(input,JSON.writeValueAsBytes(msg),CLOSE.plusSeconds(3));
            assertNull(first.disposition(),item.getKey());
            assertTrue(first.observation().quality().eligible(),item.getKey());
            ObjectNode payload=(ObjectNode)msg.path("payload");
            payload.put("bucketStartTime", OPEN.plusSeconds(60).toString()).put("bucketEndTime",end.plusSeconds(60).toString())
                    .put("generatedAt",end.plusSeconds(61).toString());
            ((ObjectNode)msg.get("metadata")).put("timestamp",CLOSE.plusSeconds(62).toString());
            var changed=reader.decode(input,JSON.writeValueAsBytes(msg),CLOSE.plusSeconds(63));
            assertFalse(changed.observation().quality().eligible());
        }
    }
}
