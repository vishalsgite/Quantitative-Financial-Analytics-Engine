package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.Sensitivities.Risk;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;

import static com.qfae.ingestion.shadow.ExposureHistory.Holding;
import static com.qfae.ingestion.shadow.HistoryAnalytics.Bucket;

/** A terms change breaks the ordinary time series. Only explain adjacent, pinned OI
 * snapshots. The interaction belongs to the new quantity, never to trade flow. */
final class DatedExposure {
    private DatedExposure() {}

    record Units(BigDecimal prior, BigDecimal current, BigDecimal holdings, BigDecimal terms) {}
    record Driver(BigDecimal holdings, BigDecimal terms, BigDecimal repricing,
                  BigDecimal assumption, BigDecimal total) {}
    record Change(UUID previousBar, UUID currentBar, String oldProof, String newProof,
                  Instant effective, Units units, Map<Risk,Driver> gross,
                  Map<String,Map<Risk,Driver>> scenarios) {}

    static Units units(long oldOi, int oldLot, long newOi, int newLot) {
        BigDecimal old = Positioning.scale(oldOi, oldLot);
        BigDecimal current = Positioning.scale(newOi, newLot);
        BigDecimal intermediate = Positioning.scale(newOi, oldLot);
        return new Units(old, current, intermediate.subtract(old), current.subtract(intermediate));
    }

    static Driver drivers(Units u, double start, double end, double beforeScale, double afterScale) {
        var a = BigDecimal.valueOf(start);
        var b = BigDecimal.valueOf(end);
        var s = BigDecimal.valueOf(beforeScale);
        var t = BigDecimal.valueOf(afterScale);
        return new Driver(u.holdings.multiply(a).multiply(s), u.terms.multiply(a).multiply(s),
                u.current.multiply(b.subtract(a)).multiply(s), u.current.multiply(b).multiply(t.subtract(s)),
                u.current.multiply(b).multiply(t).subtract(u.prior.multiply(a).multiply(s)));
    }

    private static Map<Risk,Driver> scaled(Units units, Holding a, Holding b, double scale) {
        var out = new EnumMap<Risk, Driver>(Risk.class);
        for (Risk risk : Risk.values()) {
            out.put(risk, drivers(units, a.raw().get(risk), b.raw().get(risk), scale, scale));
        }
        return out;
    }

    static Change compare(HistoryBatch job, Holding a, Holding b,
                          Map<String,NavigableSet<Instant>> calendar) {
        Bucket old = a.bar(), now = b.bar();
        var x = old.contract();
        var y = now.contract();
        if (!x.canonicalId().equals(y.canonicalId()) || !x.underlyingId().equals(y.underlyingId())
                || !x.provider().equals(y.provider()) || x.providerToken()!=y.providerToken()
                || !x.exchange().equals(y.exchange()) || !x.segment().equals(y.segment())
                || !x.symbol().equals(y.symbol()) || x.product()!=y.product() || x.side()!=y.side()
                || !old.expiry().equals(now.expiry()) || !x.expiry().equals(y.expiry())
                || x.strike().compareTo(y.strike())!=0 || x.specVersion().equals(y.specVersion())
                || x.lotSize().equals(y.lotSize()) || a.leg().input().model()!=b.leg().input().model()
                || a.proof().unit()!=ChainCut.QuantityUnit.CONTRACTS
                || b.proof().unit()!=ChainCut.QuantityUnit.CONTRACTS
                || !adjacent(old,now,calendar) || !adjacent(a.context(),b.context(),calendar)
                || !a.context().contract().equals(b.context().contract())) return null;

        // The admitted request must actually pin a contiguous pair of dated entries.
        var first = binding(job, old);
        var last = binding(job, now);
        if (first==null || last==null || !last.effectiveFrom().equals(first.effectiveTo())) return null;
        var diff = units(old.oi(), x.lotSize(), now.oi(), y.lotSize());
        var scenarios = new TreeMap<String,Map<Risk,Driver>>();
        for (var assumption : job.exposure().assumptions()) {
            if (assumption.knownAt().isAfter(old.end()) || assumption.knownAt().isAfter(job.knowledge())) continue;
            Double scale = switch (assumption.sign()) {
                case LONG -> 1d;
                case SHORT -> -1d;
                case CALL_LONG -> a.leg().input().call() ? 1d : -1d;
                case PUT_LONG -> a.leg().input().call() ? -1d : 1d;
                case FRACTIONS -> assumption.positions().get(x.canonicalId());
                case SIGNED_CONTRACTS -> null; // explicit positions are independent of open interest
            };
            if (scale!=null) scenarios.put(assumption.id(), scaled(diff,a,b,scale));
        }
        return new Change(old.id(),now.id(),a.proof().reference(),b.proof().reference(),
                last.effectiveFrom(),diff,scaled(diff,a,b,1),scenarios);
    }

    private static ReferenceSnapshot.Entry binding(HistoryBatch job, Bucket b) {
        ReferenceSnapshot.Entry match = null;
        for (var e : job.references().entries()) {
            if (e.knownAt().isAfter(job.knowledge()) || e.effectiveFrom().compareTo(b.end())>=0
                    || e.effectiveTo()!=null && !e.effectiveTo().isAfter(b.start())
                    || !e.binding().canonicalId().equals(b.contract().canonicalId())) continue;
            if (match!=null || !e.binding().equals(b.contract()) || !e.expiresAt().equals(b.expiry())
                    || e.effectiveFrom().isAfter(b.start())
                    || e.effectiveTo()!=null && e.effectiveTo().isBefore(b.end())) return null;
            match = e;
        }
        return match;
    }

    private static boolean adjacent(Bucket old, Bucket now, Map<String,NavigableSet<Instant>> calendar) {
        if (!old.usable() || !now.usable() || !old.frame().equals(now.frame())
                || !old.source().equals(now.source()) || !old.origin().dataset().equals(now.origin().dataset())
                || !old.origin().revision().equals(now.origin().revision())) return false;
        if (!now.frame().equals("ONE_DAY"))
            return old.end().equals(now.start()) && old.session().equals(now.session());
        var days = calendar.get(now.contract().segment());
        return days!=null && days.contains(now.session()) && old.session().equals(days.lower(now.session()));
    }
}
