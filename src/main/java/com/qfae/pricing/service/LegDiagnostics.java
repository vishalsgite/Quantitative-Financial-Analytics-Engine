package com.qfae.pricing.service;

import com.qfae.pricing.blackscholes.BlackScholesFormula.Greeks;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.pricing.service.PremiumAttribution.Shock;
import com.qfae.pricing.service.PremiumAttribution.State;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Mathematical combination of already qualified marks. All cash amounts in INR.
 * One common coordinate shock. Maturities, rate, yield and volatility shocks remain per leg. */
public final class LegDiagnostics {
    public static final String VERSION = "signed-matched-leg-reprice-v1";
    private LegDiagnostics() {}

    public record Leg(State mark, long signedLots, String unitEvidence, Shock scenario) {
        public Leg {
            var option = mark.valuation().option();
            if (signedLots == 0 || unitEvidence == null || unitEvidence.isBlank() || scenario == null
                    || option.instrument().lotSize() == null || option.instrument().lotSize() <= 0
                    || !option.quality().eligible() || !mark.valuation().context().quality().eligible())
                throw new IllegalArgumentException("Unqualified leg");
        }
    }

    public record Reprice(UUID contract, UUID observation, Instant expiry, String specification, String unitEvidence,
                          long signedUnits, BigDecimal premium, BigDecimal terminalModel, Shock scenario,
                          PremiumAttribution.Change perUnit) {}
    public record Diagnostic(String version, Instant market, Instant known, UUID context, String premiumBasis,
                             PricingModelType coordinate, List<Reprice> repricings, BigDecimal signedPremium,
                             BigDecimal shockedValue, BigDecimal exactChange, Greeks initialGreeks,
                             BigDecimal frozenDeltaNeutralChange) {}

    public static Diagnostic evaluate(List<Leg> legs) {
        if (legs.isEmpty()) throw new IllegalArgumentException("Empty diagnostic");
        var first = legs.getFirst();
        var base = first.mark.valuation();
        var anchor = base.context().id();
        var origin = base.option().instrument();
        var seen = new HashSet<UUID>();
        var rows = new ArrayList<Reprice>();
        BigDecimal paid = BigDecimal.ZERO, end = BigDecimal.ZERO, change = BigDecimal.ZERO;
        double[] sums = new double[8];
        for (Leg leg : legs) {
            var state = leg.mark;
            var result = state.valuation();
            var b = result.option().instrument();
            if (!seen.add(b.canonicalId()) || !b.provider().equals(origin.provider())
                    || !b.exchange().equals(origin.exchange()) || !b.segment().equals(origin.segment())
                    || !b.underlyingId().equals(origin.underlyingId()) || !result.context().id().equals(anchor)
                    || !Objects.equals(result.terms().generation(),base.terms().generation())
                    || !result.formulaVersion().equals(base.formulaVersion())
                    || !result.valuationTime().equals(base.valuationTime()) || !result.knowledgeCut().equals(base.knowledgeCut())
                    || result.input().model() != base.input().model() || result.input().underlying() != base.input().underlying()
                    || first.mark.premiumSource() != state.premiumSource()
                    || leg.scenario.elapsedYears() != first.scenario.elapsedYears()
                    || leg.scenario.coordinateChange() != first.scenario.coordinateChange()
                    || leg.scenario.elapsedYears() > result.input().time()) {
                throw new IllegalArgumentException("Mixed or repeated leg coordinates");
            }
            long qty = Math.multiplyExact(leg.signedLots,b.lotSize().longValue());
            var calibration = state.premiumSource() == null ? null : result.calibrations().get(state.premiumSource());
            var model = calibration == null ? result.independentValuation() : calibration.marketCalibratedReprice();
            var premium = calibration == null ? BigDecimal.valueOf(model.price()) : calibration.observedPremium();
            var shocked = PremiumAttribution.scenarios(state,List.of(leg.scenario)).getFirst();
            var terminal = BigDecimal.valueOf(shocked.value().price());
            var units = BigDecimal.valueOf(qty);
            rows.add(new Reprice(b.canonicalId(),result.option().id(),result.terms().expiry(),b.specVersion(),
                    leg.unitEvidence,qty,premium,terminal,leg.scenario,shocked.change()));
            paid = paid.add(premium.multiply(units));
            end = end.add(terminal.multiply(units));
            change = change.add(BigDecimal.valueOf(shocked.change().exactModelChange()).multiply(units));
            var g = model.greeks();
            if (g == null) throw new IllegalArgumentException("No initial sensitivities");
            double[] risk = {g.delta(),g.gamma(),g.theta(),g.vega(),g.rho(),g.vanna(),g.volga(),g.charm()};
            for (int i=0; i<sums.length; i++) {
                sums[i] = Math.fma(qty,risk[i],sums[i]);
                if (!Double.isFinite(sums[i])) throw new IllegalArgumentException("Sensitivity overflow");
            }
        }
        var greeks = new Greeks(sums[0],sums[1],sums[2],sums[3],sums[4],sums[5],sums[6],sums[7]);
        return new Diagnostic(VERSION,base.valuationTime(),base.knowledgeCut(),anchor,
                first.mark.premiumSource() == null ? "INDEPENDENT" : first.mark.premiumSource().name(),
                base.input().model(),List.copyOf(rows),paid,end,change,greeks,
                change.subtract(BigDecimal.valueOf(greeks.delta()).multiply(BigDecimal.valueOf(first.scenario.coordinateChange()))));
    }
}
