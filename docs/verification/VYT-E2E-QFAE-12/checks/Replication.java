package com.qfae.ingestion.shadow;

import java.util.*;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import static com.qfae.pricing.model.PricingModelType.BLACK_SCHOLES_MERTON;
import static java.lang.Math.*;

/** Frictionless, zero-carry Q replication experiment. All grids use the same paths. */
public class Replication {
    public static void main(String[] args) {
        var random=new Random(712);
        int paths=12000;
        double[] error=new double[4],squares=new double[4],spot=new double[65];
        double start=BlackScholesFormula.prepare(new Input(BLACK_SCHOLES_MERTON,true,100,100,1,0,0)).price(.2);
        for(int i=0;i<paths;i++) {
            spot[0]=100;
            for(int j=1;j<=64;j++) spot[j]=spot[j-1]*exp(-.02/64+.2*random.nextGaussian()/8);
            for(int k=0;k<4;k++) {
                int width=64>>(2*k);
                double mark=start;
                for(int step=0;step<64;step+=width) {
                    var before=new Input(BLACK_SCHOLES_MERTON,true,spot[step],100,(64-step)/64.,0,0);
                    var v=BlackScholesFormula.prepare(before).evaluate(.2);
                    mark+=v.greeks().delta()*(spot[step+width]-spot[step]);
                }
                double e=mark-max(spot[64]-100,0);
                error[k]+=e;
                squares[k]+=e*e;
            }
        }
        for(int k=0;k<4;k++) {
            double rmse=sqrt(squares[k]/paths);
            System.out.printf(Locale.ROOT,"intervals=%d n=%d mean=%.7f rmse=%.7f%n",1<<(2*k),paths,error[k]/paths,rmse);
            if(abs(error[k]/paths)>5*rmse/sqrt(paths) || k>0 && squares[k]>=squares[k-1]) throw new AssertionError();
        }
    }
}
