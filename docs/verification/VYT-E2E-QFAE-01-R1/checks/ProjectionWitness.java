package com.qfae.volatility.implied;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.Arrays;

public final class ProjectionWitness {
    public static void main(String[] args) throws Exception {
        var input = new BufferedReader(new InputStreamReader(System.in));
        for(String line; (line=input.readLine())!=null;) {
            double[] a=Arrays.stream(line.split(" ")).mapToDouble(Double::parseDouble).toArray();
            int n=(a.length-1)/4;
            var solution=QuoteProjection.solve(Arrays.copyOfRange(a,1,n+1),
                    Arrays.copyOfRange(a,n+1,2*n+1),Arrays.copyOfRange(a,2*n+1,3*n+1),
                    Arrays.copyOfRange(a,3*n+1,4*n+1),a[0],1e-11,5000);
            System.out.print(solution.state());
            if(solution.state()==QuoteProjection.State.SOLVED)
                for(double v:solution.calls()) System.out.print(" "+v);
            System.out.println();
        }
    }
}
