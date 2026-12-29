package com.qfae.ingestion.shadow;

import com.qfae.pricing.model.PricingModelType;
import com.qfae.pricing.service.AlignedOptionValuation.PremiumSource;
import com.qfae.pricing.service.AlignedOptionValuation.Result;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Comparison only. Missing evidence of vendor conventions disables all numerical differences. */
public final class VendorComparison {
    private VendorComparison() {}
    public enum IvUnit { PERCENT, DECIMAL }
    public enum ThetaUnit { PER_YEAR, PER_CALENDAR_DAY_365 }
    public enum VegaUnit { PER_POINT, PER_ABSOLUTE_VOLATILITY }
    public enum Status { NO_CONVENTION, NOT_KNOWN, OTHER_CONTRACT, DIFFERENT_BASIS,
                         INELIGIBLE, COMPARABLE }
    /** A reviewed per-unit convention and mapping for exactly one delivery. */
    public record Convention(String authority, String delivery, UUID vendorCanonical, UUID master,
                             UUID localContract, String specVersion, Instant known, Instant valued, Instant expiry,
                             PricingModelType model, PremiumSource source, BigDecimal premium, BigDecimal coordinate,
                             BigDecimal rate, BigDecimal yield, IvUnit ivUnit, ThetaUnit thetaUnit, VegaUnit vegaUnit) {}

    /** Vendor minus independent inversion, in absolute IV and raw per-unit model coordinates. */
    public record Difference(Double iv, Double delta, Double gamma, Double thetaPerYear, Double vegaPerAbsolute) {}
    public record Residual(double signed, double absolute, Double relative) {}
    public record Diagnostics(Status status, String interpretation, java.time.Duration receiptLag,
                              java.util.Map<String,Residual> vendorMinusInternal, BigDecimal premiumDifferenceTicks) {}
    public record Report(Status status, Convention convention, DhanReference evidence,
                         Result local, Instant knowledge, Difference difference) {
        public boolean analyticsEligible() { return false; }
        public Diagnostics diagnostics() {
            var residuals = new java.util.TreeMap<String,Residual>();
            var lag = evidence == null || local == null ? null
                    : java.time.Duration.between(local.valuationTime(),evidence.receipt());
            BigDecimal ticks = null;
            if (evidence != null && local != null && convention != null && convention.source != null
                    && (status == Status.COMPARABLE || status == Status.DIFFERENT_BASIS)
                    && local.valuationTime().equals(convention.valued)) {
                var tick = local.option().instrument().tickSize();
                var observed = premium(evidence,convention.source);
                var point = local.calibrations().get(convention.source);
                if (observed != null && tick != null && tick.signum()>0 && point != null)
                    ticks = observed.subtract(point.observedPremium()).divide(tick,java.math.MathContext.DECIMAL128);
            }
            if (difference != null) {
                var point = local.calibrations().get(convention.source);
                var g = point.marketCalibratedReprice().greeks();
                add(residuals,"IV",difference.iv,point.inversion().impliedVolatility());
                add(residuals,"DELTA",difference.delta,g.delta());
                add(residuals,"GAMMA",difference.gamma,g.gamma());
                add(residuals,"THETA_ANNUAL",difference.thetaPerYear,g.theta());
                add(residuals,"VEGA_RAW",difference.vegaPerAbsolute,g.vega());
            }
            String quality = status != Status.COMPARABLE ? "UNAVAILABLE" : residuals.isEmpty() ? "NO_VALUES"
                    : residuals.values().stream().anyMatch(x -> x.absolute > 0) ? "UNEXPLAINED_RESIDUAL" : "MATCH";
            return new Diagnostics(status,quality,lag,java.util.Map.copyOf(residuals),ticks);
        }
        private static void add(java.util.Map<String,Residual> values,String name,Double diff,double reference) {
            if (diff == null) return;
            double relative = Math.abs(diff/reference);
            values.put(name,new Residual(diff,Math.abs(diff),Double.isFinite(relative) ? relative : null));
        }
    }

    public static Report compare(DhanReference d, Result local, Convention c, Instant knowledge) {
        Status status = qualify(d,local,c,knowledge);
        Difference diff = null;
        if (status == Status.COMPARABLE) {
            var v = d.vendor();
            var point = local.calibrations().get(c.source);
            var g = point.marketCalibratedReprice().greeks();
            diff = new Difference(minus(v.iv(),c.ivUnit==IvUnit.PERCENT?.01:1,point.inversion().impliedVolatility()),
                    minus(v.delta(),1,g.delta()),minus(v.gamma(),1,g.gamma()),
                    minus(v.theta(),c.thetaUnit==ThetaUnit.PER_CALENDAR_DAY_365?365:1,g.theta()),
                    minus(v.vega(),c.vegaUnit==VegaUnit.PER_POINT?100:1,g.vega()));
        }
        return new Report(status,c,d,local,knowledge,diff);
    }

    private static BigDecimal premium(DhanReference d, PremiumSource source) {
        var v = d.vendor();
        if (source == PremiumSource.LAST_TRADE) {
            if (d.nativeData() == null) return null;
            var n = d.nativeData().at("/result/providerLeg/last_price");
            return n.isNumber() && n.decimalValue().signum()>0 ? n.decimalValue() : null;
        }
        if (v.bid() == null || v.ask() == null || v.bid().signum() <= 0 || v.bid().compareTo(v.ask())>0) return null;
        return switch (source) {
            case BID -> v.bid();
            case ASK -> v.ask();
            case MID -> v.bid().add(v.ask()).divide(BigDecimal.TWO);
            default -> null;
        };
    }

    private static Status qualify(DhanReference d, Result local, Convention c, Instant knowledge) {
        if (c==null || c.authority==null || c.authority.isBlank() || c.known==null || c.valued==null
                || c.model==null || c.source==null || c.premium==null || c.coordinate==null
                || c.rate==null || c.yield==null || c.ivUnit==null || c.thetaUnit==null || c.vegaUnit==null)
            return Status.NO_CONVENTION;
        if (d==null || d.vendor()==null || local==null || local.inputQuality()!=CanonicalObservation.Reason.ACCEPTED
                || local.input()==null || local.option()==null || !local.option().quality().eligible())
            return Status.INELIGIBLE;
        if (knowledge==null || d.known().isAfter(knowledge) || c.known.isAfter(knowledge)
                || local.knowledgeCut().isAfter(knowledge) || c.valued.isAfter(d.receipt()))
            return Status.NOT_KNOWN;
        var b=local.option().instrument();
        var v=d.vendor();
        if (!d.delivery().equals(c.delivery) || !d.master().equals(c.master) || !d.canonical().equals(c.vendorCanonical)
                || !b.canonicalId().equals(c.localContract) || !b.specVersion().equals(c.specVersion)
                || !v.expiry().equals(b.expiry()) || !v.right().equals(b.side().name())
                || v.strike().compareTo(b.strike())!=0 || !local.terms().expiry().equals(c.expiry))
            return Status.OTHER_CONTRACT;
        var point=local.calibrations().get(c.source);
        if (point==null || !point.inversion().isSuccess() || point.marketCalibratedReprice()==null
                || point.marketCalibratedReprice().greeks()==null || v.iv()!=null && v.iv().signum()<0)
            return Status.INELIGIBLE;
        var vendorPremium = premium(d,c.source);
        if (vendorPremium != null && vendorPremium.compareTo(c.premium)!=0
                || (v.bid()!=null || v.ask()!=null) && c.source != PremiumSource.LAST_TRADE && vendorPremium == null
                || !local.valuationTime().equals(c.valued) || point.observedPremium().compareTo(c.premium)!=0
                || c.model!=local.input().model() || c.rate.compareTo(BigDecimal.valueOf(local.input().rate()))!=0
                || c.yield.compareTo(BigDecimal.valueOf(local.input().yield()))!=0
                || c.coordinate.compareTo(BigDecimal.valueOf(local.input().underlying()))!=0
                || c.model==PricingModelType.BLACK_SCHOLES_MERTON && v.underlying()!=null
                        && c.coordinate.compareTo(v.underlying())!=0)
            return Status.DIFFERENT_BASIS;
        return Status.COMPARABLE;
    }

    private static Double minus(BigDecimal value,double scale,double reference) {
        if (value==null) return null;
        double result=value.doubleValue()*scale-reference;
        if (!Double.isFinite(result)) throw new IllegalArgumentException("Unrepresentable difference");
        return result;
    }
}
