package com.qfae.volatility.implied;

import java.util.ArrayList;

/**
 * Euclidean projection on the fixed-forward, finite-strike call polytope.
 * Price and strike are in currency per unit. No curve outside the grid is implied.
 */
final class QuoteProjection {
    enum State { EMPTY, SOLVED, ITERATION_LIMIT, NUMERICAL }
    record Result(State state, double[] calls, int sweeps) {}

    private QuoteProjection() {}

    static Result solve(double[] k, double[] low, double[] high, double[] target,
                        double discount, double epsilon, int maxSweeps) {
        int n = k.length;
        var faces = new ArrayList<Face>();
        for (int i = 0; i < n; i++) {
            if (!Double.isFinite(low[i]) || !Double.isFinite(high[i]) || !Double.isFinite(target[i])
                    || !(k[i] > 0) || !Double.isFinite(k[i]) || i > 0 && !(k[i] > k[i - 1])) {
                return new Result(State.NUMERICAL, null, 0);
            }
            faces.add(new Face(i, high[i], 1));
            faces.add(new Face(i, -low[i], -1));
            if (i > 0) {
                faces.add(new Face(i - 1, 0, -1, 1));
                faces.add(new Face(i - 1, discount * (k[i] - k[i - 1]), 1, -1));
            }
            if (i > 1) {
                double span = k[i] - k[i - 2];
                faces.add(new Face(i - 2, 0, -(k[i] - k[i - 1]) / span, 1, -(k[i - 1] - k[i - 2]) / span));
            }
        }
        if (!feasible(k, low, high, discount, epsilon)) return new Result(State.EMPTY, null, 0);
        // Dykstra's algorithm. Each face stores just its nonnegative dual multiplier.
        double[] x = target.clone();
        for (int pass = 1; pass <= maxSweeps; pass++) {
            double maxMove = 0;
            for (Face face : faces) maxMove = Math.max(maxMove, face.project(x));
            if (!Double.isFinite(maxMove)) return new Result(State.NUMERICAL, null, pass);
            if (maxMove <= epsilon && faces.stream().allMatch(f -> f.certified(x, epsilon))) {
                return new Result(State.SOLVED, x, pass);
            }
        }
        return new Result(State.ITERATION_LIMIT, null, maxSweeps);
    }

    // Tighten the upper envelope by both vertical-spread bounds. Its greatest
    // convex minorant still respects the slope bounds (each chord is a weighted
    // mean of admissible slopes). No feasible curve can lie above this minorant.
    private static boolean feasible(double[] k, double[] lo, double[] upper, double d, double eps) {
        double[] hi = upper.clone();
        for (int i = 1; i < k.length; i++) hi[i] = Math.min(hi[i], hi[i - 1]);
        for (int i = k.length - 2; i >= 0; i--) hi[i] = Math.min(hi[i], hi[i + 1] + d * (k[i + 1] - k[i]));
        int[] hull = new int[k.length];
        int size = 0;
        for (int i = 0; i < k.length; i++) {
            while (size >= 2) {
                int a = hull[size - 2], b = hull[size - 1];
                if ((hi[b] - hi[a]) / (k[b] - k[a]) <= (hi[i] - hi[b]) / (k[i] - k[b])) break;
                size--;
            }
            hull[size++] = i;
        }
        for (int h = 1; h < size; h++) {
            int a = hull[h - 1], b = hull[h];
            for (int i = a; i <= b; i++) {
                double ceiling = hi[a] + (hi[b] - hi[a]) * ((k[i] - k[a]) / (k[b] - k[a]));
                if (ceiling + eps < lo[i]) return false;
            }
        }
        return true;
    }

    private static final class Face {
        final int start;
        final double[] normal;
        final double bound;
        final double squared;
        double multiplier;

        Face(int start, double bound, double... normal) {
            this.start = start;
            this.bound = bound;
            this.normal = normal;
            double norm = 0;
            for (double coefficient : normal) norm += coefficient * coefficient;
            squared = norm;
        }

        double violation(double[] x) {
            double sum = -bound;
            for (int j = 0; j < normal.length; j++) sum += x[start + j] * normal[j];
            return sum;
        }

        double project(double[] x) {
            double next = Math.max(0, multiplier + violation(x) / squared);
            double change = multiplier - next;
            for (int j = 0; j < normal.length; j++) x[start + j] += change * normal[j];
            multiplier = next;
            return Math.abs(change);
        }

        boolean certified(double[] x, double eps) {
            double error = violation(x);
            return error <= eps && (multiplier == 0 || error >= -eps);
        }
    }
}
