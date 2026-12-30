package com.qfae.ingestion.shadow;

import org.junit.jupiter.api.Test;
import java.util.Arrays;
import java.util.Random;
import static com.qfae.ingestion.shadow.Extremes.*;
import static org.junit.jupiter.api.Assertions.*;

class TailConditioningTest {
    static final Policy POLICY=new Policy(128,16,5,128,.05,.01,.015,8,0,100,7,.02,.5);

    private static void absent(Tail t,int count) {
        assertEquals(count,t.exceedances());
        assertEquals("INSUFFICIENT_OR_TIED",t.status());
        assertNull(t.shape());
        assertNull(t.scale());
        assertNull(t.quantile());
        assertNull(t.es());
    }

    @Test void identicalAndNumericallyUnresolvedExcessesHaveNoShape() {
        var x=new double[256];
        for(int i=0;i<12;i++) x[3*i+1]=.003;
        absent(measure(x,ResearchTest.EVENTS).upside(),12);
        for(int sign: new int[]{1,-1}) for(int n:new int[]{7,8,12,19,28,42,64}) {
            var r=new double[128];
            for(int i=0;i<n;i++) r[2*i]=sign*.03;
            absent(tail(r,sign,POLICY),n);
            r[0]=sign*Math.nextUp(.03);
            absent(tail(r,sign,POLICY),n);
        }
        var small=new double[12];
        for(int i=0;i<12;i++) small[i]=.02+i*.01;
        absent(tail(small,1,POLICY),12);
        assertThrows(IllegalArgumentException.class,()->tail(new double[]{0,Double.NaN},1,POLICY));
        assertThrows(IllegalArgumentException.class,()->tail(new double[]{Double.POSITIVE_INFINITY},-1,POLICY));
    }

    @Test void unstableThresholdDeletionAndBootstrapAbstain() {
        double[] x=new double[128];
        for(int i=0;i<32;i++) x[i]=i<12?.02:.0101+i*.0001;
        var higher=tail(x,1,POLICY);
        assertEquals("UNSTABLE",higher.status());
        assertNull(higher.higherShape());
        assertNull(higher.es());
        Arrays.fill(x,0);
        for(int i=0;i<11;i++) x[2*i]=.02;
        x[31]=.03;
        // The unconstrained PWM fit has a finite endpoint below the observed maximum.
        var unsupported=tail(x,1,POLICY);
        assertEquals("INVALID_SUPPORT",unsupported.status());
        assertNull(unsupported.es());
        x[31]=.50;
        var leave=tail(x,1,POLICY);
        assertEquals("UNSTABLE",leave.status());
        assertNotNull(leave.shape());
        assertNull(leave.leaveMaxOut());
        assertNull(leave.quantile());
        assertNull(leave.es());
        assertEquals(leave,tail(x,1,POLICY));
    }

    private static Policy policy(double scale,int quiet,double probability) {
        return new Policy(1024,48,24,1024,.05,scale*.001,scale*.00125,
                20,quiet,200,7,probability,.6);
    }

    @Test void validDispersedPeaksScaleAndInvalidExtrapolationsAbstain() {
        var random=new Random(91234);
        double[] x=random.doubles(1024).map(v->-.001*Math.log1p(-v)).toArray();
        Tail base=tail(x,1,policy(1,0,.01));
        assertEquals("DESCRIPTIVE",base.status(),base::toString);
        assertTrue(base.es()>base.quantile());
        for(double factor:new double[]{1e-12,1e12}) {
            double[] y=Arrays.stream(x).map(v->-v*factor).toArray();
            var changed=tail(y,-1,policy(factor,0,.01));
            assertEquals(base.status(),changed.status());
            assertEquals(base.shape(),changed.shape(),1e-12);
            assertEquals(base.scale(),changed.scale()/factor,1e-14);
            assertEquals(base.quantile(),changed.quantile()/factor,1e-14);
            assertEquals(base.es(),changed.es()/factor,1e-14);
        }
        var clusters=tail(x,1,policy(1,1,.01));
        assertTrue(clusters.exceedances()>clusters.peaks());
        assertNull(clusters.es());
        for(double probability:new double[]{.0001,.49}) {
            var out=tail(x,1,policy(1,0,probability));
            assertEquals("OUTSIDE_EMPIRICAL_SUPPORT",out.status());
            assertNull(out.quantile());
            assertNull(out.es());
        }
        x[5]=100;
        var outlier=tail(x,1,policy(1,0,.01));
        assertNotEquals("DESCRIPTIVE",outlier.status());
        assertNull(outlier.es());
    }
}
