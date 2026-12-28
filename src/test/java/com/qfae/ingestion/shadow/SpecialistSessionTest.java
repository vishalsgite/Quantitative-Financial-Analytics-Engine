package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.JSON;
import static org.junit.jupiter.api.Assertions.*;

class SpecialistSessionTest {
    static final UUID SOURCE=new UUID(1,2);
    static final String KEY=new UUID(3,4).toString();
    static final Instant END=Instant.parse("2026-12-08T18:30:00Z");
    static final long MAX=4294967295L;
    static ObjectNode side(boolean bid,int n) {
        var data=JSON.createObjectNode().put("provider","DHAN").put("schema",1).put("analyticsEligible",false)
                .put("tradingDate","2026-12-08").put("product","DEPTH_200_"+(bid?"BID":"ASK"))
                .put("sourceId",SOURCE.toString()).put("delivery",SOURCE+"/1/"+(bid?1:2))
                .put("master",new UUID(5,6).toString()).put("receipt",END.minusMillis(300).toString());
        data.putArray("observations");
        data.putObject("binding").put("canonical",KEY).put("version",2).putObject("key")
                .put("segment","NSE_FNO").put("securityId",101);
        var levels=data.putObject("data").put("capacity",200).put("side",bid?"BID":"ASK")
                .put("staleAt",END.plusSeconds(2).toString()).putArray("levels");
        for (int i=1;i<=n;i++) levels.addObject().put("quantity",MAX).put("orders",23).put("rank",i)
                .put("price",25000+(bid?-1:1)*i);
        return data;
    }

    static DhanReference.Captured capture(ObjectNode input) {
        var d=DhanReference.decode(input,1,KEY);
        return new DhanReference.Captured(d,d.receipt());
    }

    @Test void providerTtlCannotBridgeATradingDate() {
        var items=List.of(capture(side(true,200)),capture(side(false,200)));
        assertTrue(DhanReference.specialist(items,SOURCE,200,END.minusNanos(1),Duration.ZERO).withinSkew());
        var after=DhanReference.specialist(items,SOURCE,200,END,Duration.ZERO);
        assertNull(after.bid(),"prior trading date cannot become a current bid");
        assertNull(after.ask());
        assertFalse(after.withinSkew());
    }

    @Test void maximumBookArithmeticAndIndependentRankControls() {
        var b=capture(side(true,200)).observation().sides().getFirst().levels();
        var a=capture(side(false,200)).observation().sides().getFirst().levels();
        var depth=DisplayedBook.measure(200,b,a,BigDecimal.ONE,BigDecimal.valueOf(100),MAX*200+1);
        assertEquals(858993459000L,depth.bids().displayed());
        assertEquals(1,depth.asks().unfilled());
        assertEquals(25100.5,depth.asks().vwap().doubleValue());
        assertEquals(25000,depth.microprice().doubleValue());
        assertEquals(0,depth.imbalance().doubleValue());
        assertEquals(0,depth.inverseRankImbalance().doubleValue());
        assertEquals(.005,depth.asks().concentration().doubleValue(),1e-15);
        assertEquals(.8,depth.spreadBps().doubleValue(),1e-15);
        assertEquals(1,depth.asks().meanGapTicks().doubleValue());
        assertEquals(1000.0/MAX,depth.asks().ticksPerThousandUnits().doubleValue(),1e-20);
        assertEquals(0,DisplayedBook.change(b,a,b,a,200).sum().signum());
        for (long n:new long[]{0,2147483647L,2147483648L,MAX}) {
            var raw=side(true,1);
            raw.withObject("/data/levels/0").put("quantity",n);
            assertEquals(n,capture(raw).observation().sides().getFirst().levels().getFirst().units());
        }
        for(String name:List.of("quantity","rank","orders")) {
            var raw=side(true,2);
            raw.withObject("/data/levels/1").put(name,-1);
            assertThrows(IllegalArgumentException.class,()->capture(raw));
            raw.withObject("/data/levels/1").remove(name);
            assertThrows(IllegalArgumentException.class,()->capture(raw));
        }
        var duplicate=side(true,2);
        duplicate.withObject("/data/levels/1").put("rank",1);
        assertThrows(IllegalArgumentException.class,()->capture(duplicate));
        var duplicatePrice=List.of(b.getFirst(),new DisplayedBook.Level(2,b.getFirst().price(),2,1));
        assertThrows(IllegalArgumentException.class,()->DisplayedBook.measure(200,duplicatePrice,a,
                BigDecimal.ONE,BigDecimal.ONE,5));
    }
}
