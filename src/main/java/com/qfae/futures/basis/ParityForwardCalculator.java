package com.qfae.futures.basis;

import com.qfae.ingestion.shadow.CanonicalObservation.Reason;
import com.qfae.pricing.service.AlignedOptionValuation;
import com.qfae.pricing.service.AlignedOptionValuation.Calibration;
import com.qfae.pricing.service.AlignedOptionValuation.PremiumSource;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Matched European premium parity. The result is implied by quotes, independently of IV. */
public final class ParityForwardCalculator {
    private ParityForwardCalculator() {}

    public record Band(double lower, double upper, double midpoint, Instant expiry, Instant valuation, Instant knowledgeCut,
                       UUID underlying, UUID callSource, UUID putSource, String referenceGeneration) {}

    /** Diagnostic only. The caller supplies one eligible pair per distinct strike of the same cut. */
    public record Estimate(String origin, int strikes, double median, double medianAbsoluteDeviation,
                           double maxLower, double minUpper, boolean commonInterval,
                           Double medianMinusIndependentForward) {}

    public static Estimate estimate(List<Band> pairs, Double independentForward) {
        if (pairs.size() < 3) return null;
        var first = pairs.getFirst();
        var sources = new java.util.HashSet<UUID>();
        for (var b : pairs) {
            if (!first.expiry.equals(b.expiry) || !first.valuation.equals(b.valuation)
                    || !first.knowledgeCut.equals(b.knowledgeCut) || !first.underlying.equals(b.underlying)
                    || !first.referenceGeneration.equals(b.referenceGeneration)
                    || !sources.add(b.callSource) || !sources.add(b.putSource)) return null;
        }
        double center = median(pairs.stream().mapToDouble(Band::midpoint).sorted().toArray());
        double mad = median(pairs.stream().mapToDouble(b -> Math.abs(b.midpoint - center)).sorted().toArray());
        double lower = pairs.stream().mapToDouble(Band::lower).max().orElseThrow();
        double upper = pairs.stream().mapToDouble(Band::upper).min().orElseThrow();
        return new Estimate("PARITY_IMPLIED_MEDIAN",pairs.size(),center,mad,lower,upper,lower <= upper,
                independentForward == null ? null : center - independentForward);
    }

    private static double median(double[] sorted) {
        double a = sorted[(sorted.length - 1) / 2];
        return a + (sorted[sorted.length / 2] - a) / 2;
    }

    public static Band calculate(AlignedOptionValuation.Result call, AlignedOptionValuation.Result put,
                                 Instant knowledgeCut, Duration maxOptionSkew) {
        if (!eligible(call, knowledgeCut) || !eligible(put, knowledgeCut)
                || maxOptionSkew == null || maxOptionSkew.isNegative()) return null;
        var c = call.input();
        var p = put.input();
        var cOption = call.option();
        var pOption = put.option();
        if (!c.call() || p.call() || c.model() != p.model() || !cOption.instrument().underlyingId().equals(pOption.instrument().underlyingId())
                || cOption.instrument().strike().compareTo(pOption.instrument().strike()) != 0
                || !cOption.instrument().provider().equals(pOption.instrument().provider())
                || !cOption.instrument().exchange().equals(pOption.instrument().exchange())
                || !cOption.instrument().segment().equals(pOption.instrument().segment())
                || !call.valuationTime().equals(put.valuationTime()) || !call.terms().expiry().equals(put.terms().expiry())
                || !call.knowledgeCut().equals(put.knowledgeCut())
                || !call.terms().generation().equals(put.terms().generation())
                || !call.terms().rateReference().equals(put.terms().rateReference())
                || !call.formulaVersion().equals(put.formulaVersion()) || !call.context().id().equals(put.context().id())
                || c.rate() != p.rate() || c.strike() != p.strike() || c.time() != p.time()
                || Duration.between(cOption.clocks().marketAt(), pOption.clocks().marketAt()).abs().compareTo(maxOptionSkew) > 0) {
            return null;
        }
        BigDecimal cb = premium(call, PremiumSource.BID), ca = premium(call, PremiumSource.ASK);
        BigDecimal pb = premium(put, PremiumSource.BID), pa = premium(put, PremiumSource.ASK);
        if (cb == null || ca == null || pb == null || pa == null
                || cb.signum() <= 0 || pb.signum() <= 0 || cb.compareTo(ca) > 0 || pb.compareTo(pa) > 0) return null;
        double growth = Math.exp(c.rate() * c.time());
        double lower = Math.fma(cb.subtract(pa).doubleValue(), growth, c.strike());
        double upper = Math.fma(ca.subtract(pb).doubleValue(), growth, c.strike());
        if (!Double.isFinite(lower) || !Double.isFinite(upper) || lower <= 0 || upper < lower) return null;
        return new Band(lower, upper, lower + .5 * (upper - lower), call.terms().expiry(), call.valuationTime(), call.knowledgeCut(),
                cOption.instrument().underlyingId(), cOption.id(), pOption.id(), call.terms().generation());
    }

    private static boolean eligible(AlignedOptionValuation.Result result, Instant known) {
        return result != null && known != null && result.inputQuality() == Reason.ACCEPTED && result.input() != null
                && !result.knowledgeCut().isAfter(known) && !result.terms().knownAt().isAfter(known)
                && !result.option().clocks().knownAt().isAfter(known) && !result.context().clocks().knownAt().isAfter(known);
    }

    private static BigDecimal premium(AlignedOptionValuation.Result result, PremiumSource source) {
        Calibration candidate = result.calibrations().get(source);
        return candidate == null ? null : candidate.observedPremium();
    }
}
