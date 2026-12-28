package com.qfae.volatility.implied;

import static com.qfae.pricing.service.AlignedOptionValuation.PremiumSource.*;

import com.qfae.futures.basis.ParityForwardCalculator;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.iv.ImpliedVolatilityResult;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.pricing.service.AlignedOptionValuation.Result;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;

/** Private diagnostic. The strict observed surface remains entirely independent. */
public final class QuotedSurface {
    public static final String VERSION = "estimated-fixed-forward-paired-l2-v1";
    public enum Status { WITHHELD, UNBRACKETED, EMPTY_PARITY_BAND, JOINTLY_INFEASIBLE,
                         UNRESOLVED, IV_UNAVAILABLE, ESTIMATED }
    public record Bound(double strike, UUID call, UUID put, double lower, double upper, double midpointResidual) {}
    public record Estimate(double strike, double call, double put, double logMoneyness, Double totalVariance,
                           boolean otmCall, ImpliedVolatilityResult inversion) {}
    public record Fit(String version, Status status, Double forward, Double discount, List<Bound> bands,
                      List<Estimate> estimates, int iterations, Double maxDisplacement, Double atmIv) {}
    private QuotedSurface() {}

    public static Fit withheld() {
        return new Fit(VERSION, Status.WITHHELD, null, null, List.of(), List.of(), 0, null, null);
    }

    public static Fit estimate(PointInTimeSurface.Cut cut, List<Result> rows, Duration skew,
                               int maxSweeps, BrentImpliedVolatilitySolver solver) {
        if (cut.source() != MID || rows.size() < 6 || rows.size() > 4096 || skew.isNegative() || maxSweeps <= 0)
            return withheld();
        var pairs = new TreeMap<Double, Result[]>();
        var contracts = new HashSet<UUID>();
        Instant first = Instant.MAX, last = Instant.MIN;
        var base = rows.getFirst();
        for (Result row : rows) {
            if (!PointInTimeSurface.eligible(cut, row) || !row.calibrations().containsKey(MID)
                    || !row.option().quality().eligible() || !row.context().quality().eligible()
                    || !contracts.add(row.option().instrument().canonicalId()) || !compatible(row, base)) return withheld();
            var at = row.option().clocks().marketAt();
            if (at.isBefore(first)) first = at;
            if (at.isAfter(last)) last = at;
            var pair = pairs.computeIfAbsent(row.input().strike(), x -> new Result[2]);
            int side = row.input().call() ? 0 : 1;
            if (pair[side] != null) return withheld();
            pair[side] = row;
        }
        if (pairs.size() * 2 != rows.size() || Duration.between(first, last).compareTo(skew) > 0) return withheld();
        var input = base.input();
        double t = input.time(), d = Math.exp(-input.rate() * t);
        double f = input.model() == PricingModelType.BLACK_76 ? input.underlying()
                : input.underlying() * Math.exp((input.rate() - input.yield()) * t);
        if (!(t > 0 && d > 0 && f > 0 && Double.isFinite(f) && Double.isFinite(d * f))) return withheld();

        int n = pairs.size();
        double[] k = new double[n], h = new double[n], low = new double[n], high = new double[n], target = new double[n];
        var bands = new ArrayList<Bound>();
        // Only roundoff at the scale of the forward. Never a spread allowance.
        double eps = 64 * Math.ulp(d * f);
        boolean empty = false;
        int i = 0;
        for (var entry : pairs.entrySet()) {
            var call = entry.getValue()[0];
            var put = entry.getValue()[1];
            if (ParityForwardCalculator.calculate(call, put, cut.knownAt(), skew) == null) return withheld();
            k[i] = entry.getKey();
            h[i] = d * (f - k[i]);
            double cb = price(call, BID), ca = price(call, ASK), pb = price(put, BID), pa = price(put, ASK);
            double cm = price(call, MID), pm = price(put, MID);
            low[i] = Math.max(Math.max(cb, pb + h[i]), Math.max(0, h[i]));
            high[i] = Math.min(Math.min(ca, pa + h[i]), d * f);
            target[i] = (cm + pm + h[i]) / 2;
            if (!Double.isFinite(target[i]) || !Double.isFinite(low[i]) || !Double.isFinite(high[i])) return withheld();
            bands.add(new Bound(k[i], call.option().id(), put.option().id(), low[i], high[i], cm - pm - h[i]));
            empty |= low[i] > high[i] + eps;
            i++;
        }
        if (empty) return unavailable(Status.EMPTY_PARITY_BAND, f, d, bands, 0);
        var projection = QuoteProjection.solve(k, low, high, target, d, eps, maxSweeps);
        if (projection.state() != QuoteProjection.State.SOLVED) {
            return unavailable(projection.state() == QuoteProjection.State.EMPTY ? Status.JOINTLY_INFEASIBLE
                    : Status.UNRESOLVED, f, d, bands, projection.sweeps());
        }
        var nodes = new ArrayList<Estimate>();
        double displacement = 0;
        for (i = 0; i < n; i++) {
            double c = projection.calls()[i], p = c - h[i];
            var pair = pairs.get(k[i]);
            displacement = Math.max(displacement, Math.max(Math.abs(c - price(pair[0], MID)), Math.abs(p - price(pair[1], MID))));
            var otm = pair[k[i] >= f ? 0 : 1];
            var tick = otm.option().instrument().tickSize();
            var iv = solver.solveMarket(otm.input(), k[i] >= f ? c : p, tick == null ? null : tick.doubleValue());
            Double variance = iv.isSuccess() && iv.impliedVolatility() > 0
                    ? iv.impliedVolatility() * iv.impliedVolatility() * t : null;
            nodes.add(new Estimate(k[i], c, p, Math.log(k[i] / f), variance, k[i] >= f, iv));
        }
        Double atm = null;
        Status status = k[0] >= f || k[n - 1] <= f ? Status.UNBRACKETED : Status.IV_UNAVAILABLE;
        if (status != Status.UNBRACKETED) {
            for (i = 1; i < n; i++) {
                var l = nodes.get(i - 1);
                var r = nodes.get(i);
                if (l.logMoneyness <= 0 && r.logMoneyness >= 0 && l.totalVariance != null && r.totalVariance != null) {
                    double weight = -l.logMoneyness / (r.logMoneyness - l.logMoneyness);
                    double w = l.totalVariance * (1 - weight) + r.totalVariance * weight;
                    if (w > 0 && Double.isFinite(w / t)) {
                        atm = Math.sqrt(w / t);
                        status = Status.ESTIMATED;
                    }
                    break;
                }
            }
        }
        return new Fit(VERSION, status, f, d, List.copyOf(bands), List.copyOf(nodes), projection.sweeps(), displacement, atm);
    }

    private static Fit unavailable(Status status, double f, double d, List<Bound> bands, int sweeps) {
        return new Fit(VERSION, status, f, d, List.copyOf(bands), List.of(), sweeps, null, null);
    }

    private static boolean compatible(Result a, Result b) {
        var x = a.option().instrument();
        var y = b.option().instrument();
        return a.context().id().equals(b.context().id()) && a.input().time() == b.input().time()
                && a.input().underlying() == b.input().underlying() && a.input().rate() == b.input().rate()
                && a.input().yield() == b.input().yield() && x.provider().equals(y.provider())
                && x.exchange().equals(y.exchange()) && x.segment().equals(y.segment())
                && a.terms().rateReference().equals(b.terms().rateReference())
                && a.terms().yieldReference().equals(b.terms().yieldReference());
    }

    private static double price(Result result, com.qfae.pricing.service.AlignedOptionValuation.PremiumSource source) {
        return result.calibrations().get(source).observedPremium().doubleValue();
    }
}
