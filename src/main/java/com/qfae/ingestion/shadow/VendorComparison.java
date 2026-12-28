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
    public record Report(Status status, Convention convention, DhanReference evidence,
                         Result local, Instant knowledge, Difference difference) {
        public boolean analyticsEligible() { return false; }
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
        if (!local.valuationTime().equals(c.valued) || point.observedPremium().compareTo(c.premium)!=0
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
