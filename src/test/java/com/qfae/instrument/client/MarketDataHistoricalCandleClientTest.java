package com.qfae.instrument.client;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.queryParam;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestToUriTemplate;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class MarketDataHistoricalCandleClientTest {

    @Test
    void mapsServiceOneHistoricalCandleFieldsAndSyntheticFlag() {
        RestClient.Builder builder = RestClient.builder().baseUrl("http://market-data");
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        server.expect(requestToUriTemplate(
                        "http://market-data/api/v1/historical/candles/123?from={from}&to={to}&timeFrame=ONE_MINUTE",
                        "2026-01-05T03:45:00Z",
                        "2026-01-05T03:46:00Z"
                ))
                .andExpect(method(HttpMethod.GET))
                .andExpect(queryParam("timeFrame", "ONE_MINUTE"))
                .andRespond(withSuccess("""
                        [{
                          "instrumentToken":123,
                          "bucketStartTime":"2026-01-05T03:45:00Z",
                          "bucketEndTime":"2026-01-05T03:46:00Z",
                          "timeFrame":"ONE_MINUTE",
                          "open":100.0,"high":101.0,"low":99.0,"close":100.5,
                          "volume":500,"openInterest":null,"tickCount":12,
                          "isClosed":true,"isSynthetic":true,"generatedAt":"2026-01-05T03:46:00Z"
                        }]
                        """, MediaType.APPLICATION_JSON));
        MarketDataHistoricalCandleClient client = new MarketDataHistoricalCandleClient(builder.build());

        var candles = client.fetchCandles(
                123L,
                Instant.parse("2026-01-05T03:45:00Z"),
                Instant.parse("2026-01-05T03:46:00Z"),
                "1m"
        );

        assertEquals(1, candles.size());
        assertEquals("1m", candles.getFirst().timeframeCode());
        assertFalse(candles.getFirst().isValidRealTradedBar());
        server.verify();
    }

    @Test
    void tokenOnlyEvidenceCannotGrantAnalyticsAndQualifiedReadRequiresIndependentProof() throws Exception {
        String fixture="""
          [{"instrumentToken":123,"bucketStartTime":"2026-01-05T03:45:00Z","bucketEndTime":"2026-01-05T03:46:00Z",
            "timeFrame":"ONE_MINUTE","open":100.0,"high":101.0,"low":99.0,"close":100.5,"volume":500,
            "openInterest":0,"tickCount":1,"isClosed":true,"isSynthetic":false,"generatedAt":"2026-01-05T03:46:00Z"}]
          """;
        String[] row={fixture};
        var server=com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1",0),0);
        server.createContext("/api/v1/historical/candles/123", x->{
         byte[] bytes=row[0].getBytes(java.nio.charset.StandardCharsets.UTF_8);
         x.getResponseHeaders().set("Content-Type","application/json");
         x.getResponseHeaders().set("X-MBDC-Candle-Scope","UNVERIFIED_V1");
         x.sendResponseHeaders(200,bytes.length);x.getResponseBody().write(bytes);x.close();
        });
        var id = java.util.UUID.randomUUID();
        var proof = java.util.UUID.randomUUID();
        var header = new java.util.concurrent.atomic.AtomicReference<>("LOCAL_INVENTORY_V1");
        server.createContext("/api/v1/historical/qualified-candle", x -> {
            String envelope = """
                {"coverage":"RECOVERED_ORIGINAL","availability":"AVAILABLE","alignment":"FULL",
                "evidence":["%s"],"evidenceAt":"2026-01-05T03:46:01Z","eligibleCandle":%s}
                """.formatted(proof,fixture.strip().substring(1,fixture.strip().length()-1));
            byte[] bytes=envelope.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            x.getResponseHeaders().set("Content-Type","application/json");
            x.getResponseHeaders().set("X-MBDC-Candle-Scope",header.get());
            x.sendResponseHeaders(200,bytes.length);
            x.getResponseBody().write(bytes);
            x.close();
        });
        server.start();
        try {
            var client=new MarketDataHistoricalCandleClient("http://127.0.0.1:"+server.getAddress().getPort(),"",3000,5000);
            var start=Instant.parse("2026-01-05T03:45:00Z");
            var first=client.fetchCandles(123,start,start.plusSeconds(60),"1m").getFirst();
            assertEquals(500,first.volume());
            assertFalse(first.isSynthetic());
            assertFalse(first.isValidRealTradedBar());
            for(var invalid:java.util.List.of(fixture.replace("123","321"),fixture.replace("500,","null,"),
                    fixture.replace("ONE_MINUTE","FIVE_MINUTE"),fixture.replace("500,","500.75,"))) {
                row[0]=invalid;
                org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, () ->
                        client.fetchCandles(123,start,start.plusSeconds(60),"1m"));
            }
            var known=start.plusSeconds(120);
            var qualified=client.qualified(id,123,"1m",start,start.plusSeconds(60),known);
            assertEquals(java.util.List.of(proof),qualified.receipts());
            assertEquals(0L,qualified.candle().openInterest());
            assertEquals("100.5",qualified.candle().close().toPlainString());
            header.set("UNVERIFIED_V1");
            org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, () ->
                    client.qualified(id,123,"1m",start,start.plusSeconds(60),known));
        } finally {
            server.stop(0);
        }
    }
}
