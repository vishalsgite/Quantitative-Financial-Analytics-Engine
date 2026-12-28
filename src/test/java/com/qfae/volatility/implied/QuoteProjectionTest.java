package com.qfae.volatility.implied;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuoteProjectionTest {
    @Test void irregularStrikesRequireDistanceWeightedConvexity() {
        double[] k = {80,90,120}, target = {20,18,4};
        // y <= 0.75x + 0.25z. Midpoints violate by 2. Closed projection along the normal.
        double v = 2 / (1 + 0.75*0.75 + 0.25*0.25);
        var solution = QuoteProjection.solve(k,new double[]{20,15,3},new double[]{22,19,7},target,.98,1e-10,500);
        assertEquals(QuoteProjection.State.SOLVED,solution.state());
        assertArrayEquals(new double[]{20+.75*v,18-v,4+.25*v},solution.calls(),1e-9);
        assertArrayEquals(new double[]{20,18,4},target);
        var infeasible = QuoteProjection.solve(k,new double[]{20,17,3},new double[]{20.25,19,5},target,.98,1e-10,500);
        assertEquals(QuoteProjection.State.EMPTY,infeasible.state());
    }

    @Test void multipleActiveFacesAndInsufficientBudget() {
        double[] k = {80,95,100,125}, target = {20,19,1,2};
        double[] low = {19,6,1,1}, high = {24,20,10,3};
        var result = QuoteProjection.solve(k,low,high,target,.95,1e-11,500);
        assertEquals(QuoteProjection.State.SOLVED,result.state());
        var c = result.calls();
        double previous = -.95;
        for (int i = 1; i < k.length; i++) {
            double slope = (c[i]-c[i-1]) / (k[i]-k[i-1]);
            assertTrue(slope >= previous-1e-10 && slope <= 1e-10);
            assertTrue(c[i]>=low[i]-1e-10 && c[i]<=high[i]+1e-10);
            previous=slope;
        }
        assertEquals(QuoteProjection.State.ITERATION_LIMIT,
                QuoteProjection.solve(k,low,high,target,.95,1e-11,1).state());
    }
}
