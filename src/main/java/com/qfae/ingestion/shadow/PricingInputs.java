package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.pricing.model.PricingModelType.*;
import static com.qfae.pricing.service.AlignedOptionValuation.*;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.pricing.service.AlignedOptionValuation;
import com.qfae.pricing.service.DatedCarry;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Immutable private inputs bound to a single authorized cut. No feed lookup or implicit tenor roll. */
final class PricingInputs {
    private PricingInputs() {}

    enum Selection { BSM, EXACT_FUTURE_PROXY, CARRY_FORWARD, AUTO }
    enum Convention { EUROPEAN_INR_PER_UNIT }
    enum Authority { OFFLINE_ATTESTED }
    /** Compact comparison evidence only. Do not embed mutable raw provider payloads in commands. */
    record ProviderIv(DhanReference observation, VendorComparison.Convention convention) {
        ProviderIv {
            if (observation == null || observation.vendor() == null || observation.known() == null
                    || observation.receipt() == null || observation.known().isBefore(observation.receipt())
                    || observation.delivery() == null || observation.master() == null || observation.source() == null
                    || observation.canonical() == null || observation.vendor().expiry() == null
                    || observation.vendor().strike() == null || observation.vendor().right() == null
                    || observation.vendor().iv() == null
                    || observation.observations() != null && !observation.observations().isNull()
                    || observation.nativeData() != null && !observation.nativeData().isNull()
                    || observation.sides() != null && !observation.sides().isEmpty()
                    || convention == null || convention.known() == null || convention.source() != PremiumSource.MID)
                throw new IllegalArgumentException("Invalid observed provider IV");
        }
    }

    record Policy(String version, Selection selection, Convention convention, Authority authority,
                  String generation, UUID underlying, Instant expiry, boolean compare,
                  DatedCarry.Curve rateCurve, DatedCarry.Curve dividendCurve,
                  Volatility independent, ProviderIv providerIv) {
        Policy {
            if (!named(version) || selection == null || convention == null || authority == null
                    || !named(generation) || underlying == null || expiry == null)
                throw new IllegalArgumentException("Incomplete financial policy");
        }

        void validate(Double rate, Double yield, String rateRef, String yieldRef, Instant known, String history) {
            if (known == null || !named(rateRef) || !named(yieldRef) || rateRef.startsWith("mbdc:") || history != null
                    || (rateCurve == null) != (dividendCurve == null)
                    || rateCurve != null && (rate != null || yield != null
                        || !rateRef.equals(rateCurve.reference()) || !yieldRef.equals(dividendCurve.reference())
                        || rateCurve.kind() != DatedCarry.Kind.RATE || dividendCurve.kind() != DatedCarry.Kind.DIVIDEND
                        || !"INR".equals(rateCurve.currency()) || !"INR".equals(dividendCurve.currency())
                        || rateCurve.known().isAfter(known) || dividendCurve.known().isAfter(known))
                    || independent != null && (independent.origin() == VolatilityOrigin.OBSERVED
                        || independent.knownAt() == null || independent.knownAt().isAfter(known))
                    || providerIv != null && (providerIv.observation().known().isAfter(known)
                        || providerIv.convention().known().isAfter(known)))
                throw new IllegalArgumentException("Ambiguous, unavailable or unauthorized pricing inputs");
        }
    }

    record Rates(double rate, double dividend, String convention) {}
    record Resolution(PricingModelType model, String reason, CanonicalObservation context, Rates rates,
                      boolean constructed, String failure) {
        String coordinate() { return model == BLACK_76 ? "FORWARD" : "SPOT"; }
    }
    record Comparison(double volatility, String volatilitySource, double carryForward,
                      double bsmInr, double equivalentBlack76Inr, Double observedProxyBlack76Inr) {}
    record Evidence(String policyVersion, PricingModelType model, String coordinate, String selectionReason,
                    String dayCount, String currency, String carryConvention, double rate, double dividend,
                    Double spot, Double forward, ChainCutAnalytics.Input context, BlackScholesFormula.Input input,
                    Comparison comparison, BlackScholesFormula.Valuation independentValue,
                    Double independentMinusMid, Double providerIvMinusMid, String providerStatus,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    VendorComparison.Diagnostics vendorDiagnostics) {}

    static Rates rates(ChainCut cut, Instant maturity) {
        var c = cut.carry();
        var p = c.pricing();
        if (p == null || p.rateCurve() == null)
            return new Rates(c.rate(), c.yield(), "FLAT_ANNUAL_CONTINUOUS_CUT_ACT365F");
        var r = DatedCarry.resolve(p.rateCurve(), p.dividendCurve(), "INR", cut.marketCut(), maturity, cut.knowledgeCut());
        return new Rates(r.rateContinuous(), r.yieldContinuous(), r.version());
    }

    static Resolution resolve(ChainCut cut, CanonicalObservation spot, List<CanonicalObservation> futures,
                              Collection<CanonicalObservation> options, AlignedOptionValuation.Policy limits) {
        var p = cut.carry().pricing();
        Rates rates;
        try {
            rates = rates(cut, cut.expiry());
        } catch (IllegalArgumentException invalid) {
            return failed("CURVE_UNAVAILABLE_OR_UNBRACKETED");
        }
        if (p == null) return new Resolution(BLACK_SCHOLES_MERTON, "SCALAR_BSM", spot, rates, false, null);
        if (!p.underlying().equals(cut.underlying()) || !p.expiry().equals(cut.expiry())
                || !p.generation().equals(cut.generation())) return failed("POLICY_SCOPE_MISMATCH");
        if (spot == null || !spot.instrument().canonicalId().equals(cut.underlying())
                || spot.instrument().product() != Product.SPOT || !current(spot, cut, limits.maxContextAge()))
            return failed("UNQUALIFIED_SPOT");
        for (var option : options) {
            var b = option.instrument();
            if (b.product() != Product.OPTION || b.side() == null || b.strike() == null || b.strike().signum() <= 0
                    || b.tickSize() == null || b.tickSize().signum() <= 0 || !named(b.specVersion())
                    || !cut.exchange().equals(b.exchange()) || !cut.segment().equals(b.segment())
                    || !cut.expiry().equals(option.quality().effectiveExpiry()) || !sameFeed(spot, option)
                    || !current(option, cut, limits.maxOptionAge())) return failed("UNQUALIFIED_OPTION_OR_GENERATION");
        }
        if (p.selection() == Selection.BSM)
            return new Resolution(BLACK_SCHOLES_MERTON, "EXPLICIT_BSM", spot, rates, false, null);
        if (p.selection() == Selection.CARRY_FORWARD)
            return new Resolution(BLACK_76, "CARRY_DERIVED_FORWARD", spot, rates, true, null);
        var exact = futures.stream().filter(f -> cut.expiry().equals(f.quality().effectiveExpiry())).distinct().toList();
        if (exact.size() > 1) return failed("AMBIGUOUS_EXACT_FUTURE");
        String missing = futures.isEmpty() ? "NO_FORWARD" : "MATURITY_MISMATCH";
        if (!exact.isEmpty()) {
            var f = exact.getFirst();
            var trade = f.clocks().lastTradeAt();
            if (!sameFeed(spot, f) || f.instrument().product() != Product.FUTURE
                    || !cut.exchange().equals(f.instrument().exchange())
                    || !cut.expiry().atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate().equals(f.instrument().expiry()))
                return failed("FORWARD_IDENTITY_OR_GENERATION");
            if (current(f, cut, limits.maxContextAge()) && trade != null && !trade.isAfter(f.clocks().marketAt())
                    && Duration.between(trade, cut.marketCut()).compareTo(limits.maxTradeAge()) <= 0
                    && Duration.between(trade, cut.marketCut()).compareTo(limits.maxContextAge()) <= 0
                    && aligned(spot, trade, limits.maxSkew())
                    && options.stream().allMatch(o -> aligned(o, trade, limits.maxSkew())
                            && aligned(o, f.clocks().marketAt(), limits.maxSkew())))
                return new Resolution(BLACK_76, "OBSERVED_FUTURE_AS_FIXED_FORWARD_PROXY", f, rates, false, null);
            missing = "STALE_OR_UNALIGNED_FORWARD";
        }
        return p.selection() == Selection.AUTO
                ? new Resolution(BLACK_SCHOLES_MERTON, "AUTO_BSM_" + missing, spot, rates, false, null)
                : failed(missing);
    }

    private static boolean current(CanonicalObservation o, ChainCut cut, Duration age) {
        return o.quality().eligible() && cut.generation().equals(o.quality().referenceGeneration())
                && cut.underlying().equals(o.instrument().underlyingId())
                && o.body() instanceof Quote q && q.lastPrice() != null && q.lastPrice().signum() > 0
                && !o.clocks().knownAt().isAfter(cut.knowledgeCut()) && !o.clocks().marketAt().isAfter(cut.marketCut())
                && Duration.between(o.clocks().marketAt(), cut.marketCut()).compareTo(age) <= 0;
    }

    private static boolean aligned(CanonicalObservation o, Instant trade, Duration skew) {
        return Duration.between(o.clocks().marketAt(), trade).abs().compareTo(skew) <= 0;
    }

    static boolean sameFeed(CanonicalObservation a, CanonicalObservation b) {
        var x = a.source().wire();
        var y = b.source().wire();
        if (!a.instrument().provider().equals(b.instrument().provider())
                || !Objects.equals(a.source().instanceId(), b.source().instanceId())
                || !a.quality().referenceGeneration().equals(b.quality().referenceGeneration())
                || a.clocks().source() != b.clocks().source()) return false;
        if (x == null || y == null) return x == y;
        if (!Objects.equals(x.masterVersion(), y.masterVersion())) return false;
        if (x.delivery() == null || y.delivery() == null) return x.delivery() == y.delivery();
        return x.delivery().provider() != null && a.instrument().provider().equalsIgnoreCase(x.delivery().provider())
                && x.delivery().provider().equalsIgnoreCase(y.delivery().provider())
                && x.delivery().generation() != null && x.delivery().generation().equals(y.delivery().generation());
    }

    private static Resolution failed(String reason) {
        return new Resolution(null, null, null, null, false, reason);
    }

    static Volatility volatility(Policy p, Binding b) {
        if (p == null || p.independent() == null) return null;
        var id = p.independent().applicableId();
        return b.canonicalId().equals(id) || b.underlyingId().equals(id) ? p.independent() : null;
    }

    static Evidence evidence(ChainCut cut, Resolution resolved, CanonicalObservation spot, Result result) {
        var p = cut.carry().pricing();
        var i = result.input();
        var mid = result.calibrations().get(PremiumSource.MID);
        Double iv = mid == null || !mid.inversion().isSuccess() ? null : mid.inversion().impliedVolatility();
        Double cash = spot == null ? null : ((Quote)spot.body()).lastPrice().doubleValue();
        Double forward = i == null ? null : i.model() == BLACK_76 ? i.underlying()
                : i.underlying() * Math.exp((i.rate() - i.yield()) * i.time());
        var value = result.independentValuation();
        Comparison comparison = null;
        if (p != null && p.compare() && i != null && (value != null || iv != null)) {
            double vol = value == null ? iv : result.independentVolatility().value();
            double f = cash * Math.exp((i.rate() - i.yield()) * i.time());
            var bsm = new BlackScholesFormula.Input(BLACK_SCHOLES_MERTON,i.call(),cash,i.strike(),i.time(),i.rate(),i.yield());
            var black = new BlackScholesFormula.Input(BLACK_76,i.call(),f,i.strike(),i.time(),i.rate(),i.yield());
            comparison = new Comparison(vol, value == null ? "CALIBRATED_MID" : result.independentVolatility().reference(),
                    f, BlackScholesFormula.prepare(bsm).price(vol), BlackScholesFormula.prepare(black).price(vol),
                    i.model() == BLACK_76 && !resolved.constructed() ? BlackScholesFormula.prepare(i).price(vol) : null);
        }
        String status = "NOT_SUPPLIED";
        Double providerDifference = null;
        VendorComparison.Diagnostics diagnostics = null;
        if (p != null && p.providerIv() != null && result.option() != null) {
            var observed = p.providerIv();
            var report = VendorComparison.compare(observed.observation(), result, observed.convention(), cut.knowledgeCut());
            status = report.status().name();
            diagnostics = report.diagnostics();
            if (report.difference() != null) providerDifference = report.difference().iv();
        }
        return new Evidence(p == null ? "legacy-bsm-v1" : p.version(), resolved.model(), resolved.coordinate(),
                resolved.reason(), "ACT/365F", "INR", resolved.rates().convention(), resolved.rates().rate(),
                resolved.rates().dividend(), cash, forward,
                resolved.context() == null ? null : ChainCutAnalytics.Input.of(resolved.context()), i, comparison,
                value, value == null || mid == null ? null : value.price() - mid.observedPremium().doubleValue(),
                providerDifference, status, diagnostics);
    }

    private static boolean named(String s) { return s != null && !s.isBlank(); }
}
