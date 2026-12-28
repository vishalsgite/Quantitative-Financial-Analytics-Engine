package com.qfae.ingestion.shadow;

import com.qfae.pricing.service.DatedCarry;
import com.qfae.pricing.service.DatedCarry.*;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class DatedCarryTest {
    @Test void logDiscountInterpolationRequiresBracketsAndIndependentKnownDates() {
        Instant t = Instant.parse("2026-12-08T04:00:00Z");
        Instant near = t.plusSeconds(30 * 86400L), far = t.plusSeconds(90 * 86400L);
        var rate = new Curve(Kind.RATE,"rate-v1","INR",Quote.SIMPLE,t,t.plusSeconds(500),t,t.plusSeconds(5),
                List.of(new Knot(near,-0.01),new Knot(far,0.05)));
        var yield = new Curve(Kind.DIVIDEND,"yield-v2","INR",Quote.ANNUAL_EFFECTIVE,t,t.plusSeconds(500),t,t,
                List.of(new Knot(near,0.021),new Knot(far,0.021)));
        Instant mid = t.plusSeconds(60 * 86400L);
        var resolved = DatedCarry.resolve(rate,yield,"INR",t,mid,t.plusSeconds(5));
        double expectedDiscount = 1 / Math.sqrt((1 - .01*30/365) * (1 + .05*90/365));
        assertEquals(expectedDiscount, Math.exp(-resolved.rateContinuous()*60/365),1e-14);
        assertEquals(1.021, Math.exp(resolved.yieldContinuous()),1e-14);
        assertThrows(IllegalArgumentException.class, () -> DatedCarry.resolve(rate,yield,"INR",t,mid,t));
        assertThrows(IllegalArgumentException.class, () -> DatedCarry.resolve(rate,yield,"USD",t,mid,t.plusSeconds(6)));
        for (var expiry : List.of(near.minusNanos(1),far.plusNanos(1))) {
            assertThrows(IllegalArgumentException.class, () -> DatedCarry.resolve(rate,yield,"INR",t,expiry,t.plusSeconds(5)));
        }
        assertTrue(DatedCarry.resolve(rate,yield,"INR",t,near,t.plusSeconds(5)).rateContinuous()<0);
    }
}
