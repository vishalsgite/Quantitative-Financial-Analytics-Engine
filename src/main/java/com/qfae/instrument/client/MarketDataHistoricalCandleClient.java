package com.qfae.instrument.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.ingestion.model.IncomingMarketEvent.CandleBarPayload;
import java.util.UUID;
import com.qfae.ingestion.deserializer.CandleBarDeserializer;
import com.qfae.ingestion.shadow.ContractDay;
import com.qfae.ingestion.shadow.HybridReference;
import java.time.LocalDate;
import com.qfae.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Instant;
import com.qfae.ingestion.shadow.RollingEvidence;
import java.util.List;
import java.util.Map;

@Component
public class MarketDataHistoricalCandleClient {

    private static final Logger log = LoggerFactory.getLogger(MarketDataHistoricalCandleClient.class);
    private static final Map<String, String> SERVICE_1_TIMEFRAMES = Map.of(
            "1m", "ONE_MINUTE",
            "3m", "THREE_MINUTE",
            "5m", "FIVE_MINUTE",
            "10m", "TEN_MINUTE",
            "15m", "FIFTEEN_MINUTE",
            "30m", "THIRTY_MINUTE",
            "60m", "ONE_HOUR",
            "1h", "ONE_HOUR",
            "1d", "ONE_DAY"
    );

    private final RestClient restClient;

    @Autowired
    public MarketDataHistoricalCandleClient(
            @Value("${qfae.upstream.market-data-service.base-url:http://localhost:8080}") String baseUrl,
            @Value("${qfae.upstream.market-data-service.api-token:}") String serviceApiToken,
            @Value("${qfae.upstream.market-data-service.connect-timeout-ms:3000}") int connectTimeoutMs,
            @Value("${qfae.upstream.market-data-service.read-timeout-ms:10000}") int readTimeoutMs
    ) {
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(connectTimeoutMs);
        requestFactory.setReadTimeout(readTimeoutMs);

        RestClient.Builder builder = RestClient.builder()
                .baseUrl(baseUrl)
                .requestFactory(requestFactory);
        if (serviceApiToken != null && !serviceApiToken.isBlank()) {
            builder.defaultHeader("Authorization", "Bearer " + serviceApiToken.trim());
        }
        this.restClient = builder.build();
    }

    public MarketDataHistoricalCandleClient(RestClient restClient) {
        this.restClient = restClient;
    }

    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final CandleBarDeserializer decoder = new CandleBarDeserializer();

    private static JsonNode read(String body) {
        try {
            if (body != null) return JSON.readTree(body);
        } catch (java.io.IOException ignored) {
            // Keep upstream bodies out of diagnostics.
        }
        throw new IllegalStateException("Unreadable historical response");
    }

    private CandleBarPayload decode(JsonNode row, long token, String code, Instant from, Instant to) {
        var result = decoder.deserialize(row,token,code);
        if (!row.path("instrumentToken").isIntegralNumber() || !row.path("timeFrame").isTextual()
                || !result.valid() || !code.equals(result.payload().timeFrameCode())
                || result.payload().bucketStartTime().isBefore(from) || result.payload().bucketEndTime().isAfter(to)) {
            throw new IllegalStateException("Historical contract, period or values incompatible");
        }
        return result.payload();
    }

    /** An explicitly requested bounded scan. Never substitute another snapshot during pagination. */
    public RollingEvidence.Page rolling(RollingEvidence.Request request) {
        var rows = new java.util.ArrayList<RollingEvidence.Observation>();
        var ids = new java.util.HashSet<String>();
        var times = new java.util.HashSet<Instant>();
        RollingEvidence.Page first = null;
        for (int index = 0; ; index++) {
            final int page = index;
            String body = restClient.get().uri(uri -> uri.path("/api/v1/historical/rolling-options/data")
                    .queryParam("provider","DHAN").queryParam("underlyingSecurityId","{uid}")
                    .queryParam("exchangeSegment","{segment}").queryParam("instrumentType","{type}")
                    .queryParam("expiryFlag",request.expiryFlag()).queryParam("expiryCode",request.expiryCode())
                    .queryParam("strike","{label}").queryParam("optionType",request.side())
                    .queryParam("intervalMinutes",request.intervalMinutes()).queryParam("from",request.from())
                    .queryParam("to",request.to()).queryParam("page",page).queryParam("size",request.size())
                    .build(request.underlying(),request.segment(),request.instrument(),request.label()))
                    .retrieve().body(String.class);
            var part = RollingEvidence.page(request,index,read(body),Instant.now());
            if (first == null) first = part;
            if (part.snapshot()!=first.snapshot() || part.total()!=first.total())
                throw new IllegalStateException("Rolling snapshot changed");
            for (var item : part.observations()) {
                if (!ids.add(item.recordId()) || !times.add(item.market()))
                    throw new IllegalStateException("Conflicting rolling coordinates");
                rows.add(item);
            }
            if (rows.size()==first.total()) return new RollingEvidence.Page(first.snapshot(),first.total(),List.copyOf(rows));
        }
    }

    public ContractDay calendar(UUID canonical, long token, LocalDate date, Instant cutoff) {
        var schedule = restClient.get().uri(b -> b.path("/api/v1/calendar/contract/{canonical}")
                .queryParam("token",token).queryParam("date",date).queryParam("cutoff",cutoff).build(canonical))
                .retrieve().body(ContractDay.Schedule.class);
        if (schedule == null || !canonical.equals(schedule.canonical()) || token != schedule.token()
                || !date.equals(schedule.hours().date())) throw new IllegalStateException("Mismatched contract calendar");
        return new ContractDay(cutoff,Instant.now(),schedule);
    }

    /** Explicit read only. The producer may record a new immutable decision for this request. */
    public HybridReference currentReference(UUID canonical, long token, String policy) {
        String result = restClient.post().uri(b -> b.path("/api/v1/hybrid/current/{token}")
                .queryParam("canonical",canonical).build(token)).retrieve().body(String.class);
        return HybridReference.decode(read(result),canonical,token,policy,Instant.now());
    }

    public record LocalCandle(UUID canonical, Instant cutoff, Instant evidenceAt, List<UUID> receipts,
                              String coverage, CandleBarPayload candle) {}

    /** MBDC's qualified read is current local permission at a source cut, never an earlier SQL view. */
    public LocalCandle qualified(UUID canonical, long token, String code, Instant start, Instant end, Instant cutoff) {
        String normalized = CandleBarDeserializer.normalizeTimeFrameCode(code, null);
        String frame = SERVICE_1_TIMEFRAMES.get(normalized);
        if (canonical == null || token <= 0 || frame == null || "ONE_DAY".equals(frame)
                || !start.isBefore(end) || end.isAfter(cutoff)) throw new IllegalArgumentException("Invalid local query");
        var reply = restClient.get().uri(b -> b.path("/api/v1/historical/qualified-candle")
                .queryParam("canonical",canonical).queryParam("provider","KITE").queryParam("frame",frame)
                .queryParam("start",start).queryParam("cutoff",cutoff).build()).retrieve().toEntity(String.class);
        JsonNode body = read(reply.getBody());
        var bar = decode(body.path("eligibleCandle"),token,normalized,start,end);
        String coverage=body.path("coverage").asText();
        Instant at=Instant.parse(body.path("evidenceAt").asText());
        if (!"LOCAL_INVENTORY_V1".equals(reply.getHeaders().getFirst("X-MBDC-Candle-Scope"))
                || !List.of("COMPLETE_LOCAL","RECOVERED_ORIGINAL").contains(coverage)
                || !"AVAILABLE".equals(body.path("availability").asText())
                || !"FULL".equals(body.path("alignment").asText()) || at.isAfter(cutoff)
                || !start.equals(bar.bucketStartTime()) || !end.equals(bar.bucketEndTime())
                || !bar.isClosed() || bar.isSynthetic() || !body.path("evidence").isArray()
                || body.get("evidence").isEmpty())
            throw new IllegalStateException("No qualified candle");
        var receipts = new java.util.LinkedHashSet<UUID>();
        for (var id : body.path("evidence"))
            if (!receipts.add(UUID.fromString(id.textValue()))) throw new IllegalStateException("Duplicate evidence");
        return new LocalCandle(canonical,cutoff,at,List.copyOf(receipts),coverage,bar);
    }

    /** Legacy token-only range. Preserve actual values for inspection, without a grant for analytics. */
    public List<OhlcBarObservation> fetchCandles(
            long instrumentToken,
            Instant from,
            Instant to,
            String timeframeCode
    ) {
        if (instrumentToken <= 0L || from == null || to == null || !to.isAfter(from)) {
            throw new IllegalArgumentException("Positive instrument token and a valid [from, to) range are required");
        }
        String normalizedTimeframe = CandleBarDeserializer.normalizeTimeFrameCode(timeframeCode, "1m");
        String service1Timeframe = SERVICE_1_TIMEFRAMES.get(normalizedTimeframe);
        if (service1Timeframe == null) {
            throw new IllegalArgumentException("Unsupported Service 1 historical candle timeframe: " + timeframeCode);
        }
        try {
            String response = restClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/v1/historical/candles/{instrumentToken}")
                            .queryParam("from", from)
                            .queryParam("to", to)
                            .queryParam("timeFrame", service1Timeframe)
                            .build(instrumentToken))
                    .retrieve()
                    .body(String.class);
            var rows = read(response);
            if (!rows.isArray()) throw new IllegalStateException("Expected historical list");
            var candles = new java.util.ArrayList<OhlcBarObservation>();
            var slots = new java.util.HashSet<Instant>();
            for (var row : rows) {
                var c = decode(row,instrumentToken,normalizedTimeframe,from,to);
                if (!slots.add(c.bucketStartTime())) throw new IllegalStateException("Duplicate chart slot");
                candles.add(new OhlcBarObservation(instrumentToken, normalizedTimeframe, c.bucketStartTime(),
                        c.bucketEndTime(), c.open(), c.high(), c.low(), c.close(), c.volume(),
                        c.isClosed(), c.isSynthetic(), false));
            }
            return List.copyOf(candles);
        } catch (RuntimeException e) {
            log.error("Failed fetching historical candles from Service 1 [token={}, from={}, to={}, timeframe={}]",
                    instrumentToken, from, to, normalizedTimeframe);
            throw new IllegalStateException("Service 1 historical candle request failed", e);
        }
    }
}
