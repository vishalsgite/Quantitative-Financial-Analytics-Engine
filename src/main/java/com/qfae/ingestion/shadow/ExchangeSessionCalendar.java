package com.qfae.ingestion.shadow;

import java.time.ZoneId;

/** Resolves the MBDC calendar segment without changing the instrument or routing venue. */
final class ExchangeSessionCalendar {
    static final ZoneId MARKET_ZONE = ZoneId.of("Asia/Kolkata");
    private static final String DERIVATIVES = "NSE_FNO";
    private static final String CASH = "NSE_EQUITY";

    private ExchangeSessionCalendar() {}

    static String nseDerivatives(String exchange, String segment) {
        return switch (exchange) {
            case "NFO" -> switch (segment) {
                case "NFO-OPT", "NFO-FUT" -> DERIVATIVES;
                default -> null;
            };
            case "NSE" -> switch (segment) {
                case "NFO", "FNO", "NSE_FNO" -> DERIVATIVES;
                default -> null;
            };
            default -> null;
        };
    }

    static String forDailyWindow(CanonicalObservation.Binding binding) {
        if (binding.product() != CanonicalObservation.Product.SPOT) {
            return nseDerivatives(binding.exchange(), binding.segment());
        }
        if (!"NSE".equals(binding.exchange())) return null;
        return switch (binding.segment()) {
            case "EQ", "NSE", "NSE_EQUITY", "INDICES" -> CASH;
            default -> nseDerivatives(binding.exchange(), binding.segment());
        };
    }
}
