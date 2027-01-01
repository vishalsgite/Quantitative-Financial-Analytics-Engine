package com.qfae.instrument.client;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.qfae.instrument.model.InstrumentMasterVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * REST client adapter for Service 1's InstrumentController endpoints.
 * Used strictly during bootstrap, scheduled master refreshes, and version changes—never on the per-tick hot path.
 */
@Component
public class MarketDataInstrumentClient {

    private static final Logger log = LoggerFactory.getLogger(MarketDataInstrumentClient.class);

    private final RestClient restClient;

    @Autowired
    public MarketDataInstrumentClient(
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

    public MarketDataInstrumentClient(RestClient restClient) {
        this.restClient = restClient;
    }

    public record UpstreamLiveScope(boolean gateway, boolean restricted, String manifestSha256,
                                    String deploymentPolicy) {}

    /** Reads the active gateway's immutable manifest pin once at restricted shadow startup. */
    public UpstreamLiveScope fetchLiveScope() {
        try {
            return restClient.get().uri("/api/v1/subscriptions/live-scope").retrieve().body(UpstreamLiveScope.class);
        } catch (RuntimeException e) {
            throw unavailable("live-scope", e);
        }
    }

    // Spring HTTP exceptions embed query strings and untrusted response bodies.
    // Keep only a constant operation and numeric status across the client boundary.
    private static String status(Exception e) {
        return e instanceof org.springframework.web.client.RestClientResponseException response
                ? Integer.toString(response.getStatusCode().value()) : "UNAVAILABLE";
    }

    private static IllegalStateException unavailable(String operation, Exception e) {
        return new IllegalStateException("Service 1 " + operation + " unavailable, status=" + status(e));
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record UpstreamMasterVersionDto(
            UUID versionId,
            long versionNumber,
            String sourceUrl,
            @JsonAlias("totalInstruments")
            int totalRecords,
            int equityCount,
            @JsonAlias("totalDerivatives")
            int derivativeCount,
            String checksumSha256,
            String status,
            Instant activatedAt,
            Instant createdAt
    ) {
        public InstrumentMasterVersion toDomain() {
            return new InstrumentMasterVersion(
                    versionId,
                    versionNumber,
                    checksumSha256 != null ? checksumSha256 : "UNKNOWN",
                    status != null ? status : "ACTIVE",
                    totalRecords,
                    equityCount,
                    derivativeCount,
                    activatedAt != null ? activatedAt : Instant.now(),
                    createdAt != null ? createdAt : Instant.now(),
                    Instant.now()
            );
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record UpstreamExchangeInstrumentDto(
            long instrumentToken,
            UUID versionId,
            long exchangeToken,
            String tradingSymbol,
            String name,
            BigDecimal lastPrice,
            BigDecimal tickSize,
            int lotSize,
            String instrumentType,
            String segment,
            String exchange,
            boolean isActive
    ) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record UpstreamDerivativeContractDto(
            long instrumentToken,
            UUID versionId,
            String underlying,
            LocalDate expiryDate,
            BigDecimal strikePrice,
            String optionType,
            int lotSize,
            BigDecimal tickSize,
            String contractType,
            String tradingSymbol,
            String exchange
    ) {
        public boolean isOptionContract() {
            return optionType != null && !optionType.isBlank() && strikePrice != null && strikePrice.compareTo(BigDecimal.ZERO) > 0;
        }
    }

    /**
     * Calls GET /api/v1/instruments/master/active
     */
    public Optional<InstrumentMasterVersion> fetchActiveMasterVersion() {
        try {
            UpstreamMasterVersionDto dto = restClient.get()
                    .uri("/api/v1/instruments/master/active")
                    .retrieve()
                    .body(UpstreamMasterVersionDto.class);
            return dto != null && dto.versionId() != null ? Optional.of(dto.toDomain()) : Optional.empty();
        } catch (Exception e) {
            log.error("Service 1 active-master unavailable, status={}", status(e));
            return Optional.empty();
        }
    }

    /**
     * Calls GET /api/v1/instruments/derivatives/expiries?underlying={underlying}
     */
    public List<LocalDate> fetchAvailableExpiries(String underlying) {
        try {
            List<LocalDate> expiries = restClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/v1/instruments/derivatives/expiries")
                            .queryParam("underlying", underlying)
                            .build())
                    .retrieve()
                    .body(new ParameterizedTypeReference<List<LocalDate>>() {});
            return expiries != null ? expiries : Collections.emptyList();
        } catch (Exception e) {
            throw unavailable("expiries", e);
        }
    }

    /**
     * Calls GET /api/v1/instruments/derivatives/chain?underlying={underlying}&expiry={expiry}
     */
    public List<UpstreamDerivativeContractDto> fetchDerivativeChain(String underlying, LocalDate expiry) {
        try {
            List<UpstreamDerivativeContractDto> chain = restClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/v1/instruments/derivatives/chain")
                            .queryParam("underlying", underlying)
                            .queryParamIfPresent("expiry", Optional.ofNullable(expiry))
                            .build())
                    .retrieve()
                    .body(new ParameterizedTypeReference<List<UpstreamDerivativeContractDto>>() {});
            return chain != null ? chain : Collections.emptyList();
        } catch (Exception e) {
            throw unavailable("chain", e);
        }
    }

    /**
     * Calls GET /api/v1/instruments/token/{instrumentToken}
     */
    public Optional<UpstreamExchangeInstrumentDto> fetchInstrumentByToken(long instrumentToken) {
        try {
            UpstreamExchangeInstrumentDto dto = restClient.get()
                    .uri("/api/v1/instruments/token/{instrumentToken}", instrumentToken)
                    .retrieve()
                    .body(UpstreamExchangeInstrumentDto.class);
            return Optional.ofNullable(dto);
        } catch (Exception e) {
            log.debug("Service 1 token unavailable, status={}", status(e));
            return Optional.empty();
        }
    }

    /**
     * Calls GET /api/v1/instruments/symbol/{tradingSymbol}
     */
    public Optional<UpstreamExchangeInstrumentDto> fetchInstrumentBySymbol(String exchange, String tradingSymbol) {
        try {
            UpstreamExchangeInstrumentDto dto = restClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/v1/instruments/symbol/{tradingSymbol}")
                            .queryParamIfPresent("exchange", Optional.ofNullable(exchange))
                            .build(tradingSymbol))
                    .retrieve()
                    .body(UpstreamExchangeInstrumentDto.class);
            return Optional.ofNullable(dto);
        } catch (Exception e) {
            log.debug("Service 1 symbol unavailable, status={}", status(e));
            return Optional.empty();
        }
    }
}
