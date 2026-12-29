package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.time.*;
import java.util.*;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.DhanReference.*;
import static com.qfae.ingestion.shadow.ExchangeSessionCalendar.MARKET_ZONE;

/** Read-only consumer of a fixed HistoricalArchiveRecord. The caller supplies the separately dated pin. */
public final class FixedHistoryEvidence {
    private FixedHistoryEvidence() {}

    public record Pin(Binding contract, UUID master, String generation, String calendar, String interval,
                      Instant opening, Instant closing, Instant known) {
        public Pin {
            require(contract != null && contract.underlyingId() != null && master != null && !generation.isBlank()
                    && !calendar.isBlank() && !interval.isBlank() && known != null && opening.isBefore(closing)
                    && date(opening).equals(date(closing)));
        }
    }
    public record Bar(UUID recordId, int schema, int sequence, String source, UUID job, UUID chunk, Pin pin,
                      Instant start, Instant end, BigDecimal open, BigDecimal high, BigDecimal low,
                      BigDecimal close, long volume, Long openInterest, Instant available, Instant ingested,
                      Instant received, String digest) {
        public boolean analyticsEligible() { return false; }
        public boolean availableAt(Instant knowledge) {
            return available != null && !received.isAfter(knowledge) && !ingested.isAfter(knowledge)
                    && !available.isAfter(knowledge) && !pin.known.isAfter(knowledge);
        }
    }

    public static Bar read(JsonNode row, Pin pin, ReferenceSnapshot reference, Instant received, Instant knowledge) {
        var b = pin.contract;
        var provider = text(row,"provider").toLowerCase(Locale.ROOT);
        var schema = Math.toIntExact(integer(row.path("schemaVersion")));
        require((schema == 1 || schema == 2) && Set.of("dhan","kite").contains(provider)
                && provider.equals(b.provider()) && !received.isAfter(knowledge) && !pin.known.isAfter(knowledge)
                && pin.generation.equals(reference.generation()) && pin.interval.equals(text(row,"interval"))
                && b.canonicalId().equals(id(row,"canonicalInstrumentId"))
                && b.providerToken() == integer(row.path("providerInstrumentToken"))
                && b.exchange().equals(text(row,"exchange")) && b.segment().equals(text(row,"segment"))
                && b.symbol().equals(text(row,"tradingSymbol")));
        Instant start = Instant.parse(text(row,"bucketStartTime"));
        Instant end = Instant.parse(text(row,"bucketEndTime"));
        Instant ingested = Instant.parse(text(row,"ingestedAt"));
        Instant available = row.hasNonNull("knownAt") ? Instant.parse(text(row,"knownAt")) : null;
        require(start.isBefore(end) && !ingested.isBefore(end) && !received.isBefore(ingested)
                && (available == null || !available.isBefore(end) && !available.isAfter(ingested))
                && date(start).equals(date(pin.opening)));
        int minutes = minutes(pin.interval,provider);
        boolean daily = minutes == 1440;
        if (daily) {
            var local = start.atZone(MARKET_ZONE);
            require(!start.isAfter(pin.opening) && !end.isBefore(pin.closing)
                    && (local.plusDays(1).toInstant().equals(end)
                    || provider.equals("dhan") && local.toLocalTime().equals(LocalTime.of(9,15))
                    && date(start).plusDays(1).atStartOfDay(MARKET_ZONE).toInstant().equals(end)));
        } else {
            require(!start.isBefore(pin.opening) && !end.isAfter(pin.closing)
                    && ContractDay.aligned(pin.opening,start,minutes*60L) && (start.plusSeconds(minutes*60L).equals(end)
                    || end.equals(pin.closing) && end.isBefore(start.plusSeconds(minutes*60L))
                    && reference.closesSession(b,start,end,knowledge)));
        }
        var resolved = reference.resolve(b.canonicalId(),provider,b.providerToken(),daily ? pin.opening : start,
                (daily ? pin.closing : end).minusNanos(1),knowledge);
        require(resolved.reason() == Reason.ACCEPTED && b.equals(resolved.binding()));
        var open = price(row,"open");
        var high = price(row,"high");
        var low = price(row,"low");
        var close = price(row,"close");
        require(low.signum() >= 0 && high.compareTo(open.max(close)) >= 0 && low.compareTo(open.min(close)) <= 0);
        int seq = schema == 1 ? 0 : Math.toIntExact(integer(row.path("archiveSequence")));
        require(schema != 1 || !row.hasNonNull("archiveSequence") || integer(row.get("archiveSequence")) == 0);
        return new Bar(id(row,"recordId"),schema,seq,text(row,"sourceSystem"),id(row,"sourceJobId"),
                id(row,"sourceChunkId"),pin,start,end,open,high,low,close,integer(row.path("volume")),
                row.hasNonNull("openInterest") ? integer(row.get("openInterest")) : null,
                available,ingested,received,CutIdentity.hash("fixed-history-evidence-v1",row,pin));
    }

    private static LocalDate date(Instant at) { return at.atZone(MARKET_ZONE).toLocalDate(); }
    private static UUID id(JsonNode row, String name) { return UUID.fromString(text(row,name)); }
    private static BigDecimal price(JsonNode row, String key) {
        var node = row.path(key);
        require(node.isNumber() || node.isTextual());
        return new BigDecimal(node.asText());
    }
    static int minutes(String key, String provider) {
        return switch (key.toLowerCase(Locale.ROOT)) {
            case "day","one_day","1d" -> 1440;
            case "minute","one_minute","1m" -> 1;
            case "three_minute","3minute","3m" -> 3;
            case "five_minute","5minute","5m" -> 5;
            case "ten_minute","10minute","10m" -> 10;
            case "fifteen_minute","15minute","15m" -> 15;
            case "thirty_minute","30minute","30m" -> 30;
            case "sixty_minute","one_hour","60minute","1h" -> 60;
            case "1","5","15","60" -> { require(provider.equals("dhan")); yield Integer.parseInt(key); }
            default -> throw new IllegalArgumentException("Unsupported historical interval");
        };
    }
}
