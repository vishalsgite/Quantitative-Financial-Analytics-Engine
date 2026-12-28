package com.qfae.pricing.service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Approved single-currency zero curves. Fitting an observed future to another tenor is outside this convention. */
public final class DatedCarry {
    public static final String VERSION="act365f-linear-log-discount-v1";
    public enum Quote { CONTINUOUS, ANNUAL_EFFECTIVE, SIMPLE }
    public enum Kind { RATE, DIVIDEND }
    public record Knot(Instant maturity, double decimalRate) {}
    public record Curve(Kind kind, String reference, String currency, Quote quote, Instant origin,
                        Instant validUntil, Instant published, Instant known, List<Knot> knots) {
        public Curve {
            knots = List.copyOf(knots);
            if (reference==null || reference.isBlank() || currency==null || currency.isBlank() || quote==null
                    || kind==null || !validUntil.isAfter(origin) || published.isAfter(known) || knots.isEmpty())
                throw new IllegalArgumentException("Incomplete dated curve");
            var prior=origin;
            for (var k:knots) {
                if (!k.maturity.isAfter(prior) || !Double.isFinite(k.decimalRate))
                    throw new IllegalArgumentException("Duplicate, unordered or invalid curve input");
                logDiscount(quote,k.decimalRate,years(origin,k.maturity));
                prior=k.maturity;
            }
        }
        private double zero(Instant market, Instant expiry, Instant knowledge) {
            if (market.isBefore(origin) || !market.isBefore(validUntil) || !expiry.isAfter(market)
                    || knowledge.isBefore(market) || known.isAfter(knowledge))
                throw new IllegalArgumentException("Unavailable or expired curve");
            // A rolling tenor curve. Match the remaining tenor at the valuation cut.
            double requested=years(market,expiry);
            double priorT=0, priorLog=0;
            for (var k:knots) {
                double t=years(origin,k.maturity);
                double log=logDiscount(quote,k.decimalRate,t);
                if (t==requested) return -log/t;
                if (t>requested && priorT==0) break;
                if (t>requested) {
                    double fraction=(requested-priorT)/(t-priorT);
                    return -(priorLog+fraction*(log-priorLog))/requested;
                }
                priorLog=log;
                priorT=t;
            }
            throw new IllegalArgumentException("Unbracketed curve tenor");
        }
    }
    public record Resolved(String version, Instant market, Instant knowledge, Instant expiry,
                           Curve rate, Curve dividend, double rateContinuous, double yieldContinuous) {
        public AlignedOptionValuation.Terms terms(UUID id, String spec, String generation) {
            return new AlignedOptionValuation.Terms(id,spec,generation,expiry,
                    rate.known.isAfter(dividend.known)?rate.known:dividend.known,
                    rateContinuous,yieldContinuous,rate.reference,dividend.reference);
        }
    }

    public static Resolved resolve(Curve rate, Curve dividend, String currency, Instant market, Instant expiry, Instant known) {
        if (rate.kind != Kind.RATE || dividend.kind != Kind.DIVIDEND
                || !rate.currency.equals(currency) || !dividend.currency.equals(currency))
            throw new IllegalArgumentException("Incompatible reference roles");
        return new Resolved(VERSION,market,known,expiry,rate,dividend,
                rate.zero(market,expiry,known),dividend.zero(market,expiry,known));
    }

    private static double years(Instant start, Instant end) {
        Duration d=Duration.between(start,end);
        return (d.getSeconds()+d.getNano()*1e-9)/(365*86400.);
    }

    private static double logDiscount(Quote q, double value, double years) {
        double log=switch(q) {
            case SIMPLE -> -Math.log1p(value*years);
            case CONTINUOUS -> -value*years;
            case ANNUAL_EFFECTIVE -> -years*Math.log1p(value);
        };
        if (!Double.isFinite(log) || !Double.isFinite(log/years)
                || !(Math.exp(log)>0) || !Double.isFinite(Math.exp(log)))
            throw new IllegalArgumentException("Undefined discount factor");
        return log;
    }

    private DatedCarry() {}
}
