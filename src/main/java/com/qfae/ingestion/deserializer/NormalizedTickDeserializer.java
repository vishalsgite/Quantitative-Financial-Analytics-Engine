package com.qfae.ingestion.deserializer;

import com.fasterxml.jackson.databind.JsonNode;
import com.qfae.ingestion.model.IncomingMarketEvent.DepthLevelPayload;
import com.qfae.ingestion.model.IncomingMarketEvent.NormalizedTickPayload;
import com.qfae.ingestion.model.IncomingMarketEvent.OrderBookDepthPayload;
import com.qfae.ingestion.model.IncomingMarketEvent.UpstreamTimestampSource;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Deserializes and validates the NormalizedTick payload from Service 1's MarketEventEnvelope.
 * Strictly preserves null semantics for unavailable fields (OI, volume, depth) and unpacks 5-level OrderBookDepth.
 */
@Component
public class NormalizedTickDeserializer {

    public record TickDeserializationOutcome(
            boolean valid,
            NormalizedTickPayload payload,
            String errorMessage
    ) {
        public static TickDeserializationOutcome ok(NormalizedTickPayload payload) {
            return new TickDeserializationOutcome(true, payload, null);
        }

        public static TickDeserializationOutcome invalid(String error) {
            return new TickDeserializationOutcome(false, null, error);
        }
    }

    public TickDeserializationOutcome deserialize(JsonNode payloadNode, long envelopeInstrumentToken) {
        if (payloadNode == null || payloadNode.isNull() || !payloadNode.isObject()) {
            return TickDeserializationOutcome.invalid("Tick payload node is null or not a JSON object");
        }

        try {
            long token = extractLongOrDefault(payloadNode, "instrumentToken", envelopeInstrumentToken);
            if (token <= 0L) {
                return TickDeserializationOutcome.invalid("Invalid non-positive instrumentToken in tick payload: " + token);
            }
            if (envelopeInstrumentToken > 0L && token != envelopeInstrumentToken) {
                return TickDeserializationOutcome.invalid(
                        "Envelope instrumentToken (" + envelopeInstrumentToken + ") does not match payload instrumentToken (" + token + ")"
                );
            }

            BigDecimal lastPrice = extractNullableBigDecimal(payloadNode, "lastPrice");
            if (lastPrice == null || lastPrice.compareTo(BigDecimal.ZERO) < 0) {
                return TickDeserializationOutcome.invalid("Missing or negative lastPrice in tick payload for token=" + token);
            }

            Instant ingressTimestamp = extractNullableInstant(payloadNode, "systemIngressTimestamp");
            Instant exchangeTimestamp = extractNullableInstant(payloadNode, "exchangeTimestamp");
            if (ingressTimestamp == null) {
                return TickDeserializationOutcome.invalid("Missing systemIngressTimestamp in normalized tick payload");
            }

            String rawTsSource = extractNullableText(payloadNode, "timestampSource");
            UpstreamTimestampSource tsSource = rawTsSource != null
                    ? UpstreamTimestampSource.fromString(rawTsSource)
                    : UpstreamTimestampSource.MISSING;
            if (tsSource == UpstreamTimestampSource.EXCHANGE_WIRE && exchangeTimestamp == null) {
                return TickDeserializationOutcome.invalid(
                        "timestampSource is EXCHANGE_WIRE but exchangeTimestamp is missing"
                );
            }

            if (tsSource == UpstreamTimestampSource.UNKNOWN)
                return TickDeserializationOutcome.invalid("Unsupported tick clock");
            if (tsSource == UpstreamTimestampSource.LAST_TRADED_FALLBACK
                    && (exchangeTimestamp == null || !exchangeTimestamp.equals(
                        extractNullableInstant(payloadNode, "lastTradedTimestamp"))))
                return TickDeserializationOutcome.invalid("Unverified last-trade clock");
            Integer lastTradedQuantity = extractNullableInteger(payloadNode, "lastTradedQuantity");
            Long totalVolume = extractNullableLong(payloadNode, "totalVolume");
            BigDecimal averagePrice = extractNullableBigDecimal(payloadNode, "averagePrice");
            Long openInterest = extractNullableLong(payloadNode, "openInterest");
            Long oiDayHigh = extractNullableLong(payloadNode, "oiDayHigh");
            Long oiDayLow = extractNullableLong(payloadNode, "oiDayLow");
            Integer totalBuyQuantity = extractNullableInteger(payloadNode, "totalBuyQuantity");
            Integer totalSellQuantity = extractNullableInteger(payloadNode, "totalSellQuantity");

            // Validate non-negativity when present
            if (totalVolume != null && totalVolume < 0L) {
                return TickDeserializationOutcome.invalid("Negative totalVolume in tick payload: " + totalVolume);
            }
            if (openInterest != null && openInterest < 0L) {
                return TickDeserializationOutcome.invalid("Negative openInterest in tick payload: " + openInterest);
            }

            if (lastTradedQuantity != null && lastTradedQuantity < 0 || totalBuyQuantity != null && totalBuyQuantity < 0
                    || totalSellQuantity != null && totalSellQuantity < 0 || oiDayHigh != null && oiDayHigh < 0
                    || oiDayLow != null && oiDayLow < 0 || averagePrice != null && averagePrice.signum() < 0)
                return TickDeserializationOutcome.invalid("Negative tick evidence");
            OrderBookDepthPayload depthPayload = parseOrderBookDepth(payloadNode.get("marketDepth"));

            NormalizedTickPayload tick = new NormalizedTickPayload(
                    token,
                    ingressTimestamp,
                    lastPrice,
                    lastTradedQuantity,
                    totalVolume,
                    averagePrice,
                    openInterest,
                    oiDayHigh,
                    oiDayLow,
                    exchangeTimestamp,
                    tsSource,
                    depthPayload,
                    totalBuyQuantity,
                    totalSellQuantity
            );

            return TickDeserializationOutcome.ok(tick);

        } catch (Exception e) {
            return TickDeserializationOutcome.invalid("Failed parsing NormalizedTick payload: " + e.getMessage());
        }
    }

    private OrderBookDepthPayload parseOrderBookDepth(JsonNode depthNode) {
        if (depthNode == null || depthNode.isNull()) return null;
        return new OrderBookDepthPayload(parseDepthSide(depthNode.path("bids")), parseDepthSide(depthNode.path("asks")));
    }

    private List<DepthLevelPayload> parseDepthSide(JsonNode side) {
        if (!side.isArray() || side.size() > 5) throw new IllegalArgumentException("Expected a Kite depth side");
        var levels = new ArrayList<DepthLevelPayload>(side.size());
        for (JsonNode row : side) {
            Integer quantity = extractNullableInteger(row, "quantity");
            Integer orders = extractNullableInteger(row, "orderCount");
            BigDecimal price = extractNullableBigDecimal(row, "price");
            if (price == null || quantity == null || orders == null || quantity < 0 || orders < 0
                    || price.signum() < 0 || price.signum() == 0 && (quantity != 0 || orders != 0)) {
                throw new IllegalArgumentException("Invalid or incomplete depth level");
            }
            levels.add(new DepthLevelPayload(quantity, price, orders));
        }
        return levels;
    }

    static long extractLongOrDefault(JsonNode node, String field, long defaultVal) {
        Long value = extractNullableLong(node, field);
        return value == null ? defaultVal : value;
    }

    static Integer extractNullableInteger(JsonNode node, String field) {
        Long value = extractNullableLong(node, field);
        return value == null ? null : Math.toIntExact(value);
    }

    static Long extractNullableLong(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) return null;
        if (child.isIntegralNumber() && child.canConvertToLong()) return child.longValue();
        if (child.isTextual()) return Long.parseLong(child.textValue().trim());
        throw new IllegalArgumentException("Expected an exact integer for " + field);
    }

    static BigDecimal extractNullableBigDecimal(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        if (child.isNumber()) {
            return child.decimalValue();
        }
        String text = child.asText();
        return (text == null || text.isBlank()) ? null : new BigDecimal(text.trim());
    }

    static String extractNullableText(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        String text = child.asText();
        return (text == null || text.isBlank()) ? null : text.trim();
    }

    static Instant extractNullableInstant(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        if (child.isTextual()) {
            String text = child.asText().trim();
            if (text.isEmpty()) {
                return null;
            }
            return Instant.parse(text);
        }
        if (child.isNumber()) {
            // Jackson JavaTimeModule can serialize Instant as epoch seconds (decimal) or epoch millis
            BigDecimal val = child.decimalValue();
            if (val.abs().compareTo(BigDecimal.valueOf(100_000_000_000L)) > 0)
                return Instant.ofEpochMilli(val.longValueExact());
            long seconds = val.toBigInteger().longValueExact();
            long nanos = val.subtract(BigDecimal.valueOf(seconds)).movePointRight(9).longValueExact();
            return Instant.ofEpochSecond(seconds, nanos);
        }
        return null;
    }
}