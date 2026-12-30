package com.qfae.ingestion.shadow;

import com.qfae.volatility.realized.CandleAction;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class CandleSemanticsTest {
    private static Technicals engine() {
        return new Technicals(new Technicals.Settings(3,2,3,2,2,2,2,.1,.02,.2),null);
    }
    @Test void closeLocationIsCenteredAcrossBodies() {
        var c=CandleAction.of(100,105,98,102,null);
        assertEquals(2,c.body());
        assertEquals(7,c.range());
        assertEquals(3,c.upperShadow());
        assertEquals(2,c.lowerShadow());
        assertEquals(1./7,c.closeLocation());
        assertEquals(4./7,(1+c.closeLocation())/2);
        for(double open:new double[]{99,104}) {
            assertEquals(1,CandleAction.of(open,105,98,105,null).closeLocation());
            assertEquals(-1,CandleAction.of(open,105,98,98,null).closeLocation());
            assertEquals(0,CandleAction.of(open,105,98,101.5,null).closeLocation());
            assertEquals(1./7,CandleAction.of(open,105,98,102,null).closeLocation());
        }
        assertNull(CandleAction.of(100,100,100,100,null).closeLocation());
    }
    @Test void volumeIndicatorsUseCenteredClvAndPreserveMissingness() {
        var series=engine();
        series.step(new Technicals.Bar(100,105,98,102,70d));
        series.step(new Technicals.Bar(100,105,98,98,30d));
        var v=series.step(new Technicals.Bar(100,105,98,105,10d)).values();
        assertEquals(-10,v.get("adl"),1e-12);
        assertEquals(-10./110,v.get("cmf"),1e-12);
        v=series.step(new Technicals.Bar(100,100,100,100,10d)).values();
        assertEquals(-10,v.get("adl"),1e-12);
        assertEquals(-20./50,v.get("cmf"),1e-12);
        v=series.step(new Technicals.Bar(100,105,98,102,null)).values();
        assertFalse(v.containsKey("adl"));
        assertFalse(v.containsKey("cmf"));
        for(int i=0;i<3;i++) {
            v=series.step(new Technicals.Bar(100,105,98,102,0d)).values();
            assertEquals(0,v.get("adl"));
            assertFalse(v.containsKey("cmf"));
        }
        assertThrows(IllegalArgumentException.class,()->new Technicals.Bar(100,98,105,102,5d));
    }
}
