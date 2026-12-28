package com.qfae.ingestion.shadow;

import com.qfae.instrument.client.MarketDataHistoricalCandleClient;
import com.sun.net.httpserver.HttpServer;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static org.junit.jupiter.api.Assertions.*;

class RollingEvidenceTest {
    @Test void pageSnapshotAndIndependentlyDatedStrikeAuthority() throws Exception {
        var from=Instant.parse("2026-01-02T03:45:00Z");
        var to=from.plusSeconds(120);
        var q = new RollingEvidence.Request("s","13","NSE_FNO","OPTIDX","WEEK",1,"ATM+1",Side.CE,1,from,to,1,2);
        var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        var calls=new AtomicInteger();
        server.createContext("/api/v1/historical/rolling-options/data",e -> {
            var query=e.getRequestURI().getRawQuery();
            int n=calls.getAndIncrement();
            int i=n%2;
            String json="""
                    {"resolvedSnapshotId":%d,"truncated":false,
                    "page":{"page":%d,"size":1,"totalElements":2,"totalPages":2,
                    "items":[{"observationTime":"%s","recordId":"row%d","sourceProvider":"DHAN",
                    "rollingSeriesId":"s","datasetCategory":"ATM_RELATIVE_ROLLING_OPTION","schemaVersion":1,
                    "underlyingSecurityId":"13","exchangeSegment":"NSE_FNO","instrumentType":"OPTIDX",
                    "expiryFlag":"WEEK","expiryCode":1,"strikeLabel":"ATM+1","optionType":"CE","intervalMinutes":1,
                    "volume":null,"openInterest":0,"close":102,"actualStrike":%d,"impliedVolatility":14.132,
                    "sourceJobId":"j","sourceChunkId":"c","ingestedAt":"2026-01-03T04:00:00Z"}]}}
                    """.formatted(n==3?102:101,i,from.plusSeconds(i*60L),i,25000+i*50);
            var bytes=json.getBytes(StandardCharsets.UTF_8);
            e.getResponseHeaders().add("Content-Type","application/json");
            e.sendResponseHeaders(query.contains("page="+i)&&query.contains("strike=ATM%2B1")?200:400,bytes.length);
            try(var out=e.getResponseBody()){out.write(bytes);}
        });
        server.start();
        try {
            var client=new MarketDataHistoricalCandleClient("http://127.0.0.1:"+server.getAddress().getPort(),"",3000,5000);
            var rows=client.rolling(q).observations();
            assertEquals(2,rows.size());
            var a=rows.getFirst();
            assertEquals(0L,a.oi());
            assertNull(a.volume());
            assertFalse(a.analyticsEligible());
            var id=UUID.randomUUID();
            var spot=new Binding(id,id,"dhan",13,"NSE","IDX_I","NIFTY",Product.SPOT,null,null,null,null,null,"dated-v1");
            var leg=new Binding(UUID.randomUUID(),id,"dhan",183,"NSE","NSE_FNO","weekly",Product.OPTION,
                    LocalDate.parse("2026-01-06"),new BigDecimal("25000.00"),Side.CE,new BigDecimal(".05"),65,"dated-v1");
            var reference=new ReferenceSnapshot(new ReferenceSnapshot.Manifest("archive-v1",List.of(
                    new ReferenceSnapshot.Entry(spot,from,null,from,null),
                    new ReferenceSnapshot.Entry(leg,from,null,from,Instant.parse("2026-01-06T10:00:00Z"))),
                    List.of(new ReferenceSnapshot.Session("NSE","NSE_FNO",from,to,from))));
            Instant cut=rows.getLast().received().plusSeconds(5);
            for (var item:rows) {
                var pin=new RollingEvidence.Mapping(UUID.randomUUID(),"archive-v1","dated-grant",item.digest(),
                        "13","OPTIDX",leg,from,to,cut);
                if(item==a) assertEquals(leg,item.associate(reference,pin,cut));
                else assertThrows(IllegalArgumentException.class,()->item.associate(reference,pin,cut));
                assertThrows(IllegalArgumentException.class,()->item.associate(reference,pin,cut.minusNanos(1)));
            }
            assertThrows(IllegalStateException.class,()->client.rolling(q));
            assertEquals(4,calls.get());
        } finally {server.stop(0);}
    }

    @Test void nonNullRollingPageAndStableEvidenceDigest() throws Exception {
        var from=Instant.parse("2026-01-02T03:45:00Z");
        var request=new RollingEvidence.Request("r2","13","NSE_FNO","OPTIDX","WEEK",1,"ATM+1",Side.CE,
                1,from,from.plusSeconds(60),1,1);
        var bytes=java.nio.file.Files.readAllBytes(java.nio.file.Path.of("src/test/resources/mbdc/rolling-reference.json"));
        var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        server.createContext("/api/v1/historical/rolling-options/data",e -> {
            e.getResponseHeaders().add("Content-Type","application/json");
            e.sendResponseHeaders(200,bytes.length);
            try(var out=e.getResponseBody()){out.write(bytes);}
        });
        server.start();
        try {
            var client=new MarketDataHistoricalCandleClient("http://127.0.0.1:"+server.getAddress().getPort(),"",3000,5000);
            var item=client.rolling(request).observations().getFirst();
            assertEquals(101,item.snapshot());
            assertEquals(4294967295L,item.volume());
            assertEquals(0L,item.oi());
            assertEquals(Instant.parse("2026-01-03T04:00:00.000000001Z"),item.ingested());
            assertEquals(0,new BigDecimal("25000.00").compareTo(item.actualStrike()));
            assertEquals(new BigDecimal("24950.25"),item.spot());
            assertEquals(new BigDecimal("14.13256789"),item.vendorIv());
            var expected=java.util.Map.of("open","99.05","high","112.10","low","88.00","close","105.05");
            expected.forEach((name,value)->assertEquals(0,new BigDecimal(value).compareTo(item.row().required(name).decimalValue())));
            assertFalse(item.analyticsEligible());
            String original=item.digest();
            ((com.fasterxml.jackson.databind.node.ObjectNode)item.row()).put("actualStrike",26000);
            assertEquals(original,item.digest(),"a reader changed the evidence digest");
            assertEquals(0,item.actualStrike().compareTo(item.row().required("actualStrike").decimalValue()));
        } finally { server.stop(0); }
    }
}
