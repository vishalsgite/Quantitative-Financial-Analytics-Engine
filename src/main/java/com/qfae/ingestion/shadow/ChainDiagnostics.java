package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.pricing.service.AlignedOptionValuation.PremiumSource.MID;

import com.qfae.pricing.service.AlignedOptionValuation.Result;
import java.math.BigDecimal;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/** One configured, matched expiry. No inference about direction or dealer inventory. */
final class ChainDiagnostics {
    private static final MathContext MC = MathContext.DECIMAL128;
    private ChainDiagnostics() {}

    record Slice(BigDecimal nearestForwardStrike, List<Pair> pairs, List<Concentration> concentration,
                 List<Exposure> byContract, BigDecimal matchedForwardAtmStraddle) {}
    record Pair(BigDecimal strike, UUID callId, UUID putId, BigDecimal midStraddle, String callSpotMoneyness,
                String callForwardMoneyness) {}
    record Concentration(Side side, BigDecimal totalUnderlyingUnits, BigDecimal hhi, List<BigDecimal> peaks,
                         List<BigDecimal> aboveMinimumShare, BigDecimal minimumShare) {}
    record Exposure(UUID contract, BigDecimal units, BigDecimal deltaNotionalMagnitude,
                    BigDecimal curvaturePerOnePercentMove, BigDecimal vegaPerPoint,
                    BigDecimal absoluteVannaPerPoint, BigDecimal absoluteCharmPerDay,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    String coordinate) {}

    static Slice summarize(ChainCut cut, List<Result> rows, BigDecimal spot, Double forward, BigDecimal threshold) {
        if (rows.isEmpty() || spot == null || forward == null) return null;
        var f = BigDecimal.valueOf(forward);
        var byStrike = new TreeMap<BigDecimal, EnumMap<Side, Result>>();
        var units = new EnumMap<Side,TreeMap<BigDecimal,BigDecimal>>(Side.class);
        var exposures = new ArrayList<Exposure>();
        for (var r : rows) {
            var b = r.option().instrument();
            if (byStrike.computeIfAbsent(b.strike(),k -> new EnumMap<>(Side.class)).put(b.side(),r) != null)
                return null;
            var proof = cut.quantityEvidence();
            var multiplier = proof == null ? null : proof.verifiedMultiplier(b);
            var oi = ((Quote)r.option().body()).openInterest();
            if (multiplier == null || oi == null) continue;
            var count = BigDecimal.valueOf(oi).multiply(BigDecimal.valueOf(multiplier));
            units.computeIfAbsent(b.side(),s -> new TreeMap<>()).put(b.strike(), count);
            var v = r.calibrations().get(MID).marketCalibratedReprice();
            if (v == null || v.greeks() == null) continue;
            var g = v.greeks();
            var coordinate = r.input().model() == com.qfae.pricing.model.PricingModelType.BLACK_76 ? f : spot;
            exposures.add(new Exposure(b.canonicalId(), count, count.multiply(coordinate).multiply(magnitude(g.delta())),
                    count.multiply(coordinate.movePointLeft(2).pow(2)).multiply(magnitude(g.gamma())).divide(BigDecimal.TWO),
                    magnitude(g.vegaPerPoint()).multiply(count), magnitude(g.vannaPerPoint()).multiply(count),
                    magnitude(g.charmPerDay(365)).multiply(count), cut.carry().pricing() == null ? null
                            : r.input().model() == com.qfae.pricing.model.PricingModelType.BLACK_76 ? "FORWARD" : "SPOT"));
        }
        var atm = byStrike.keySet().stream().min(Comparator.comparing((BigDecimal strike) ->
                strike.subtract(f).abs()).thenComparing(BigDecimal::compareTo)).orElseThrow();
        var pairs = new ArrayList<Pair>();
        BigDecimal premium = null;
        for (var entry : byStrike.entrySet()) {
            var call = entry.getValue().get(Side.CE);
            var put = entry.getValue().get(Side.PE);
            if (call == null || put == null) continue;
            var strike = entry.getKey();
            var sum = call.calibrations().get(MID).observedPremium().add(put.calibrations().get(MID).observedPremium());
            if (strike.compareTo(atm) == 0) premium = sum;
            pairs.add(new Pair(strike,call.option().instrument().canonicalId(),put.option().instrument().canonicalId(),
                    sum, callType(strike,spot), callType(strike,f)));
        }
        var concentrations = new ArrayList<Concentration>();
        if (exposures.size() == rows.size()) units.forEach((side,points) -> {
            var total = points.values().stream().reduce(BigDecimal.ZERO,BigDecimal::add);
            if (total.signum() == 0) return;
            var max = points.values().stream().max(BigDecimal::compareTo).orElseThrow();
            var squared = points.values().stream().map(x -> x.pow(2)).reduce(BigDecimal.ZERO,BigDecimal::add);
            concentrations.add(new Concentration(side,total,squared.divide(total.pow(2),MC),atLeast(points,max),
                    threshold == null ? List.of() : atLeast(points,total.multiply(threshold)),threshold));
        });
        return new Slice(atm,List.copyOf(pairs),List.copyOf(concentrations),List.copyOf(exposures),premium);
    }

    private static List<BigDecimal> atLeast(Map<BigDecimal, BigDecimal> sizes, BigDecimal cutoff) {
        return sizes.entrySet().stream().filter(e -> e.getValue().compareTo(cutoff) >= 0).map(Map.Entry::getKey).toList();
    }
    private static BigDecimal magnitude(double x) { return BigDecimal.valueOf(Math.abs(x)); }
    private static String callType(BigDecimal k, BigDecimal value) {
        return k.compareTo(value) < 0 ? "ITM" : k.compareTo(value) > 0 ? "OTM" : "ATM";
    }
}
