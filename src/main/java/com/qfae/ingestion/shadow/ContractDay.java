package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static com.qfae.ingestion.shadow.ExchangeSessionCalendar.MARKET_ZONE;

/**
 * An immutable MBDC /calendar/contract response plus the independent retrieval cut.
 * Expiration for valuation still comes from the approved specification.
 */
public record ContractDay(Instant requestedCut, Instant receivedAt, Schedule schedule) {
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Hours(LocalDate date, boolean isTradingDay) {}
    public record ExceptionWindow(UUID event, String action, Instant start, Instant end, Instant knownAt) {}
    public record Schedule(UUID canonical, long token, LocalDate expiryDate, String product, String version,
                           Hours hours, Instant open, Instant close, Instant settlementReferenceStart,
                           Instant settlementReferenceEnd, String auction, Instant auctionEnd, Instant confirmationEnd,
                           Instant uncertainFrom, List<ExceptionWindow> exceptions) {
        public Schedule {
            exceptions = List.copyOf(exceptions);
            if (canonical == null || token <= 0 || version == null || version.isBlank() || product == null
                    || !hours.date.equals(open.atZone(MARKET_ZONE).toLocalDate())
                    || !hours.date.equals(close.atZone(MARKET_ZONE).toLocalDate())
                    || (hours.isTradingDay ? !close.isAfter(open) : !close.equals(open))
                    || expiryDate != null && hours.date.isAfter(expiryDate)) {
                throw new IllegalArgumentException("Invalid upstream contract schedule");
            }
        }
    }

    public ContractDay {
        if (requestedCut.isAfter(receivedAt)) throw new IllegalArgumentException("Invalid calendar knowledge cut");
        for (var e : schedule.exceptions) {
            if (e.event == null || e.action == null || e.start == null || e.knownAt.isAfter(requestedCut)
                    || e.end != null && !e.start.isBefore(e.end)) {
                throw new IllegalArgumentException("Invalid exception evidence");
            }
        }
    }

    boolean matches(CanonicalObservation.Binding b) {
        String type = b.product() == CanonicalObservation.Product.SPOT ? "INDEX" : b.product().name();
        return "kite".equals(b.provider()) && b.providerToken() == schedule.token
                && schedule.canonical.equals(b.canonicalId()) && type.equals(schedule.product)
                && java.util.Objects.equals(b.expiry(), schedule.expiryDate);
    }

    boolean allows(Instant start, Instant through) {
        if (through.isBefore(start) || !schedule.hours.isTradingDay || start.isBefore(schedule.open)
                || !through.isBefore(schedule.close) || schedule.uncertainFrom != null
                    && !through.isBefore(schedule.uncertainFrom)) return false;
        // Even WITHDRAW and UNKNOWN withhold. A RESUME describes the closed past halt.
        return schedule.exceptions.stream().noneMatch(e ->
                !through.isBefore(e.start) && (e.end == null || start.isBefore(e.end)));
    }

    static boolean aligned(Instant opening, Instant start, long seconds) {
        Duration distance = Duration.between(opening, start);
        return !distance.isNegative() && distance.getNano() == 0 && Math.floorMod(distance.getSeconds(), seconds) == 0;
    }
}
