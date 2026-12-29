package com.qfae.pricing.service;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Approved single-currency zero curves. Fitting an observed future to another tenor is outside this convention. */
public final class DatedCarry {
    public static final String VERSION="act365f-linear-log-discount-v1";
    public enum Quote { CONTINUOUS, ANNUAL_EFFECTIVE, SIMPLE, DISCOUNT_FACTOR }
    public enum Tenor { ROLLING, ABSOLUTE }
    public enum Kind { RATE, DIVIDEND }
    public record Knot(Instant maturity, @JsonProperty(required = true) @JsonSetter(nulls = Nulls.FAIL) double decimalRate) {}
    public record Curve(Kind kind, String reference, String currency, Quote quote, Instant origin,
                        Instant validUntil, Instant published, Instant known, List<Knot> knots,
                        @JsonInclude(JsonInclude.Include.NON_NULL) Tenor tenor) {
        public Curve(Kind kind, String reference, String currency, Quote quote, Instant origin,
                     Instant validUntil, Instant published, Instant known, List<Knot> knots) {
            this(kind,reference,currency,quote,origin,validUntil,published,known,knots,null);
        }

        public Curve {
            knots = List.copyOf(knots);
            if (reference==null || reference.isBlank() || currency==null || currency.isBlank() || quote==null
                    || kind==null || origin==null || published==null || known==null || validUntil==null || !validUntil.isAfter(origin) || published.isAfter(known) || knots.isEmpty())
                throw new IllegalArgumentException("Incomplete dated curve");
            var prior=origin;
            for (var k:knots) {
                if (k.maturity==null || !k.maturity.isAfter(prior) || !Double.isFinite(k.decimalRate))
                    throw new IllegalArgumentException("Duplicate, unordered or invalid curve input");
                logDiscount(quote,k.decimalRate,years(origin,k.maturity));
                prior=k.maturity;
            }
        }
        public double continuousZero(Instant market, Instant expiry, Instant knowledge) {
            if (market.isBefore(origin) || !market.isBefore(validUntil) || !expiry.isAfter(market)
                    || knowledge.isBefore(market) || known.isAfter(knowledge))
                throw new IllegalArgumentException("Unavailable or expired curve");
            if (tenor == Tenor.ABSOLUTE) {
                // Integrate the slope on each intersected segment. This gives
                // log D(expiry) - log D(market) without cancelling two nearby logs.
                Instant left = origin;
                double leftLog = 0, intervalLog = 0;
                for (var k : knots) {
                    double rightLog = logDiscount(quote, k.decimalRate, years(origin, k.maturity));
                    Instant start = market.isAfter(left) ? market : left;
                    Instant end = expiry.isBefore(k.maturity) ? expiry : k.maturity;
                    if (end.isAfter(start)) {
                        intervalLog += (rightLog - leftLog) * (years(start, end) / years(left, k.maturity));
                    }
                    if (!expiry.isAfter(k.maturity)) return -intervalLog / years(market, expiry);
                    left = k.maturity;
                    leftLog = rightLog;
                }
                throw new IllegalArgumentException("Unbracketed absolute maturity");
            }
            // A rolling tenor curve. Match the remaining tenor at the valuation cut.
            var remaining = Duration.between(market, expiry);
            double requested=years(market,expiry);
            double priorT=0, priorLog=0;
            for (var k:knots) {
                double t=years(origin,k.maturity);
                double log=logDiscount(quote,k.decimalRate,t);
                int order = Duration.between(origin, k.maturity).compareTo(remaining);
                // At a continuous knot retain the published number exactly. Vendor
                // convention matching compares the actual decimal input, without tolerance.
                if (order == 0) return quote == Quote.CONTINUOUS ? k.decimalRate : -log/t;
                if (order > 0 && priorT==0) break;
                if (order > 0) {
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
        if (rate == null || dividend == null || rate.kind != Kind.RATE || dividend.kind != Kind.DIVIDEND
                || !rate.currency.equals(currency) || !dividend.currency.equals(currency))
            throw new IllegalArgumentException("Incompatible reference roles");
        double r = rate.continuousZero(market,expiry,known), q = dividend.continuousZero(market,expiry,known);
        logDiscount(Quote.CONTINUOUS,r,years(market,expiry));
        logDiscount(Quote.CONTINUOUS,q,years(market,expiry));
        return new Resolved(VERSION,market,known,expiry,rate,dividend,r,q);
    }

    private static double years(Instant start, Instant end) {
        Duration d=Duration.between(start,end);
        return (d.getSeconds()+d.getNano()*1e-9)/(365*86400.);
    }

    private static double logDiscount(Quote q, double value, double years) {
        double log=switch(q) {
            case DISCOUNT_FACTOR -> Math.log(value);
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
