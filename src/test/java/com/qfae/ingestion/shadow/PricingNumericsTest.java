package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.AutomaticPricingTest.*;
import static com.qfae.ingestion.shadow.QuotedChainTest.T;
import static com.qfae.pricing.blackscholes.BlackScholesFormula.*;
import static com.qfae.pricing.service.DatedCarry.*;
import static org.junit.jupiter.api.Assertions.*;

import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.model.PricingModelType;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

class PricingNumericsTest {
    @Test void subnormalTrialDoesNotDiscardAWelldefinedInteriorRoot() {
        var solver = new BrentImpliedVolatilitySolver(120,1e-8,.0001,8,.1);
        // Independent 90-digit normal integrals and inverse roots. The second Brent
        // trial used to subtract two equal, subnormal CDFs with unequal weights.
        for (boolean call : List.of(false,true)) {
            var input = new Input(PricingModelType.BLACK_SCHOLES_MERTON,call,26900,25000,3d/365,.061,.014);
            var model = prepare(input);
            assertEquals(2*Double.MIN_VALUE,model.evaluate(.021121964179943588).discountedExtrinsic());
            assertEquals(0d,model.evaluate(.021).discountedExtrinsic());
            double target = call ? 1917.8849981803592 : 8.449057611027614;
            var root = solver.solve(input,target);
            assertTrue(root.isSuccess(),root::toString);
            assertEquals(call ? .40880575334201626 : .40880575334155084,root.impliedVolatility(),1e-9);
            assertEquals(target,model.price(root.impliedVolatility()),1e-8);
        }
    }

    @Test void scaledCoordinateRetainsRepresentableTimeValueBeyondCdfUnderflow() {
        // Compare both signs of log moneyness. At this scale the unweighted normal
        // probabilities underflow but the option price is still representable.
        for (boolean call : List.of(false,true)) {
            var f = new Input(PricingModelType.BLACK_76,call,call?1e200:1.5e200,call?1.5e200:1e200,1,0,0);
            assertEquals(5.38739610067445e-130,prepare(f).price(.0105),1e-141);
            assertEquals(5.592876813090768e-118,prepare(f).price(.0107),1e-129);
        }
    }

    @Test void absoluteDatesRebaseDiscountFactorsAndDoNotRollTenors() {
        var later = T.plus(Duration.ofDays(10));
        var rate = new Curve(Kind.RATE,"absolute","INR",Quote.DISCOUNT_FACTOR,T,END,T,T,
                List.of(new Knot(later,1.002),new Knot(END,.992)),Tenor.ABSOLUTE);
        var dividend = new Curve(Kind.DIVIDEND,"q","INR",Quote.ANNUAL_EFFECTIVE,T,END,T,T,
                List.of(new Knot(later,.02),new Knot(END,.02)),Tenor.ABSOLUTE);
        var market = T.plus(Duration.ofDays(5));
        var resolved = resolve(rate,dividend,"INR",market,T.plus(Duration.ofDays(25)),market);
        assertEquals(Math.sqrt(.992), Math.exp(-20*resolved.rateContinuous()/365),1e-14);
        assertEquals(Math.log1p(.02),resolved.yieldContinuous(),1e-14);
        var near = resolve(rate,dividend,"INR",later.minusNanos(1),later,later);
        assertEquals(-Math.log(1.002)*36.5,near.rateContinuous(),1e-13);
        assertThrows(IllegalArgumentException.class,() -> resolve(rate,dividend,"INR",later,END.plusNanos(1),later));
        assertThrows(IllegalArgumentException.class,() -> resolve(rate,dividend,"INR",END,END.plusSeconds(1),END));
        var rolling = curve(true,-.01);
        assertThrows(IllegalArgumentException.class,() -> resolve(rolling,dividend,"INR",T,EXP.minusNanos(1),T));
        assertEquals(-.01,resolve(rolling,dividend,"INR",T,EXP,T).rateContinuous(),1e-15);
        for (var quote : Quote.values()) {
            assertThrows(IllegalArgumentException.class,() -> new Curve(Kind.RATE,"bad","INR",quote,T,END,T,T,
                    List.of(new Knot(EXP,-1e100))));
        }
        assertThrows(IllegalArgumentException.class,() -> new Curve(Kind.RATE,"bad","INR",Quote.DISCOUNT_FACTOR,T,END,T,T,
                List.of(new Knot(EXP,0))));
        assertThrows(IllegalArgumentException.class,() -> new Curve(Kind.RATE,"bad","INR",Quote.CONTINUOUS,T,END,T,T,
                List.of(new Knot(EXP,.1),new Knot(EXP,.2))));
    }

    @Test void terminalPayoffDoesNotAuthorizeExpiredInversion() {
        var solver = new BrentImpliedVolatilitySolver(100,1e-7,.0001,5);
        for (var model : PricingModelType.values()) for (boolean call : List.of(false,true)) {
            for (Duration remaining : List.of(Duration.ofDays(1),Duration.ofHours(1),Duration.ofMinutes(1),
                    Duration.ofSeconds(1),Duration.ofMillis(1),Duration.ofNanos(1),Duration.ZERO)) {
                var input = new Input(model,call,26000,26000,remaining.toNanos()/31_536_000e9,-.01,.012);
                var value = prepare(input).evaluate(.3);
                assertTrue(Double.isFinite(value.price()) && value.price() >= value.lowerBound()
                        && value.price() <= value.upperBound());
                var iv = solver.solveMarket(input,value.price(),.05);
                if (remaining.compareTo(Duration.ofMillis(1)) < 0) assertFalse(iv.isSuccess());
                if (remaining.isZero()) assertEquals(Status.EXPIRY_PAYOFF,value.status());
            }
            assertEquals(call ? 100 : 0,prepare(new Input(model,call,26100,26000,0,.05,.01)).price(.3));
        }
        for (var at : List.of(EXP,EXP.plusNanos(1))) {
            assertThrows(IllegalArgumentException.class,() -> new ChainCut("grid",QuotedChainTest.SPOT,"NSE","NFO",
                    EXP,at,at,at.plusSeconds(25),"gen",new ChainCut.Carry(0,0,"r","q",T,END,T)));
        }
    }

    @Test void independentFiniteDifferencesCheckElapsedThetaDiffusionAndModelDrift() {
        var rng = new Random(42002);
        double max = 0;
        for (int j=0; j<160; j++) {
            double k = 24000+rng.nextDouble()*4000;
            double t = .03+rng.nextDouble()*.7;
            double r = -.025+rng.nextDouble()*.12;
            double q = .005+rng.nextDouble()*.03;
            double sigma = .15+rng.nextDouble()*.6;
            for (boolean call : List.of(true,false)) for (var model : PricingModelType.values()) {
                boolean fixed = model == PricingModelType.BLACK_76;
                double x = fixed ? 26000*Math.exp((r-q)*t) : 26000;
                double h = x*1e-4, dt = t*1e-4;
                java.util.function.DoubleBinaryOperator price = (a,b) ->
                        prepare(new Input(model,call,a,k,b,r,q)).price(sigma);
                double v = price.applyAsDouble(x,t);
                double theta = (price.applyAsDouble(x,t-dt)-price.applyAsDouble(x,t+dt))/(2*dt);
                double up = price.applyAsDouble(x+h,t), down = price.applyAsDouble(x-h,t);
                double delta = (up-down)/(2*h);
                double diffusion = .5*sigma*sigma*x*x*(up-2*v+down)/(h*h);
                double drift = fixed ? 0 : (r-q)*x*delta;
                double scale = Math.max(1,Math.abs(theta)+Math.abs(diffusion)+Math.abs(drift)+Math.abs(r*v));
                max = Math.max(max,Math.abs(theta+diffusion+drift-r*v)/scale);
                assertEquals(v,prepare(new Input(PricingModelType.BLACK_SCHOLES_MERTON,call,26000,k,t,r,q)).price(sigma),2e-10);
            }
        }
        System.out.println("PDE 640 normalized max " + max);
        assertTrue(max < 5e-6);
    }
}
