package com.qfae.ingestion.shadow;

import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.pricing.service.AlignedOptionValuation;
import com.qfae.pricing.service.LegDiagnostics;
import com.qfae.pricing.service.PremiumAttribution;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.QuotedChainTest.*;
import static org.junit.jupiter.api.Assertions.*;

class FinancialDiagnosticsTest {
    private static DisplayedBook.Level row(int rank,String price,long size) {
        return new DisplayedBook.Level(rank,new BigDecimal(price),size,2);
    }

    @Test void depthConcentrationAndChangeHaveIndependentSignAndCapacityControls() {
        var b = List.of(row(1,"99.95",20),row(2,"99.90",30));
        var a = List.of(row(1,"100.05",10),row(2,"100.10",10));
        var book = DisplayedBook.measure(5,b,a,TICK,BigDecimal.valueOf(6),25);
        assertTrue(book.partial());
        assertEquals(10,book.spreadBps().doubleValue());
        assertEquals(100.01666666666667,book.microprice().doubleValue(),1e-12);
        assertEquals(.52,book.bids().concentration().doubleValue());
        assertEquals(.4,book.inverseRankImbalance().doubleValue(),1e-15);
        assertEquals(20,book.bids().insideBand());
        assertEquals(5,book.asks().unfilled());
        assertEquals(100.075,book.asks().vwap().doubleValue());
        assertEquals(.01,book.bids().slippageFromTouch().doubleValue());
        var change = DisplayedBook.change(b,a,List.of(row(1,"99.95",25),row(2,"99.90",20)),
                List.of(row(1,"100.10",50),row(2,"100.15",22)),5);
        assertEquals(15,change.byRank().getFirst().intValueExact());
        assertEquals(0,change.byRank().getLast().intValueExact());
        assertEquals(15,change.sum().intValueExact());
        assertThrows(IllegalArgumentException.class,() -> DisplayedBook.measure(1,b,a,TICK,BigDecimal.ONE,1));
        assertNull(DisplayedBook.measure(5,b,List.of(),TICK,BigDecimal.ONE,1));
        for(int n:List.of(5,20,200)) {
            var bids=new ArrayList<DisplayedBook.Level>();
            var asks=new ArrayList<DisplayedBook.Level>();
            for(int i=1;i<=n;i++) {
                bids.add(row(i,""+(500-i),4294967295L));
                asks.add(row(i,""+(500+i),4294967295L));
            }
            var wide = DisplayedBook.measure(n,bids,asks,BigDecimal.ONE,BigDecimal.TEN,50);
            assertFalse(wide.partial());
            assertEquals(n*4294967295L,wide.asks().displayed());
            assertEquals(0,wide.imbalance().signum());
        }
    }

    private static final AlignedOptionValuation VALUATION = new AlignedOptionValuation(
            new BrentImpliedVolatilitySolver(120,1e-8,.0001,5,.05));

    @Test void vendorOnlyComparisonRequiresDatedMatchingConvention() throws Exception {
        var expiry = T.plusSeconds(30*86400L);
        var p = BigDecimal.valueOf(7);
        var option = tick(4,new BigDecimal("100.00"),p,p,T,expiry);
        var spot = tick(0,null,BigDecimal.valueOf(100),null,T,null);
        var id = option.instrument().canonicalId();
        var result = VALUATION.calculate(new ShardHistory(List.of(option)),id,new ShardHistory(List.of(spot)),
                SPOT,PricingModelType.BLACK_SCHOLES_MERTON,T,T,new AlignedOptionValuation.Terms(id,"v1",
                        "gen",expiry,T,0,0,"flat-0","test"),ChainCutAnalytics.Policy.defaults().pricing(),null);
        var vendorId = java.util.UUID.randomUUID();
        var master = java.util.UUID.randomUUID();
        var g = java.util.UUID.randomUUID();
        var doc=ShadowFoundationTest.JSON.readTree("""
                {"schema":1,"provider":"DHAN","analyticsEligible":false,"product":"CHAIN","receipt":"%1$s",
                 "sourceId":"%2$s","delivery":"%2$s/0","master":"%3$s","tradingDate":"2026-12-15","observations":[],
                 "binding":{"canonical":"%4$s","key":{"segment":"NSE_FNO","securityId":148},"version":2,
                   "instrument":{"optionType":"PE","expiryDate":"2027-01-14","strikePrice":100}},
                 "data":{"request":{"Expiry":"2027-01-14"},"result":{"side":"PE","strike":100,"underlyingPrice":100,
                    "providerLeg":{"security_id":148,"implied_volatility":61.30,
                        "greeks":{"delta":-0.47,"theta":-0.12,"vega":0.114}}}}}
                """.formatted(T,g,master,vendorId));
        var source = DhanReference.decode(doc,1,vendorId.toString());
        assertEquals(VendorComparison.Status.NO_CONVENTION,VendorComparison.compare(source,result,null,T).status());
        for (int rate : List.of(0,1)) {
            var proof = new VendorComparison.Convention("fixture",source.delivery(),vendorId,master,id,"v1",T, T,expiry,
                    result.input().model(),AlignedOptionValuation.PremiumSource.MID,p,BigDecimal.valueOf(100),
                    BigDecimal.valueOf(rate),BigDecimal.ZERO,VendorComparison.IvUnit.PERCENT,
                    VendorComparison.ThetaUnit.PER_CALENDAR_DAY_365,VendorComparison.VegaUnit.PER_POINT);
            var report = VendorComparison.compare(source,result,proof,T);
            assertFalse(report.analyticsEligible());
            if(rate==0) {
                assertEquals(VendorComparison.Status.COMPARABLE,report.status());
                // Zero carry and K=S. Put price 7 implies Phi(sigma*sqrt(T)/2)=.535.
                assertEquals(.613-.61281875231398,report.difference().iv(),1e-8);
                assertEquals(-.005,report.difference().delta(),1e-8);
                assertEquals(-.12*365+42.47391150133644,report.difference().thetaPerYear(),1e-6);
                assertEquals(11.4-11.39327545570521,report.difference().vegaPerAbsolute(),1e-7);
                assertNull(report.difference().gamma());
                var metrics = report.diagnostics();
                assertEquals("UNEXPLAINED_RESIDUAL",metrics.interpretation());
                assertNull(metrics.premiumDifferenceTicks());
                var another = doc.deepCopy();
                ((com.fasterxml.jackson.databind.node.ObjectNode)another.at("/data/result/providerLeg"))
                        .put("top_bid_price",7).put("top_ask_price",7.10);
                var fresh = DhanReference.decode(another,1,vendorId.toString());
                var mismatch = VendorComparison.compare(fresh,result,proof,T);
                assertEquals(VendorComparison.Status.DIFFERENT_BASIS,mismatch.status());
                assertNull(mismatch.difference());
                assertEquals(1,mismatch.diagnostics().premiumDifferenceTicks().intValueExact());
                assertEquals(java.time.Duration.ZERO,metrics.receiptLag());
                assertEquals(.005,metrics.vendorMinusInternal().get("DELTA").absolute(),1e-8);
                assertTrue(metrics.vendorMinusInternal().get("DELTA").relative()>0);
                assertFalse(metrics.vendorMinusInternal().containsKey("GAMMA"));
                assertEquals(VendorComparison.Status.NOT_KNOWN,
                        VendorComparison.compare(source,result,proof,T.minusNanos(1)).status());
            } else {
                assertEquals(VendorComparison.Status.DIFFERENT_BASIS,report.status());
                assertNull(report.difference());
                assertTrue(report.diagnostics().vendorMinusInternal().isEmpty());
            }
        }
    }

    private static LegDiagnostics.Leg leg(int key,long signed,BigDecimal premium,int k,int days,double elapsed) {
        var expiry = T.plusSeconds(days*86400L);
        var option = tick(key,BigDecimal.valueOf(k),premium,premium,T,expiry);
        var spot = tick(0,null,BigDecimal.valueOf(100),null,T,null);
        var id = option.instrument().canonicalId();
        var result = VALUATION.calculate(new ShardHistory(List.of(option)),id,new ShardHistory(List.of(spot)),
                SPOT,PricingModelType.BLACK_SCHOLES_MERTON,T,T,new AlignedOptionValuation.Terms(id,"v1",
                        "gen",expiry,T,0,0,"flat-0","test"),ChainCutAnalytics.Policy.defaults().pricing(),null);
        return new LegDiagnostics.Leg(new PremiumAttribution.State(result,AlignedOptionValuation.PremiumSource.MID),
                signed,"lot-v1",new PremiumAttribution.Shock(6,0,elapsed,0,0));
    }

    @Test void signedPayoffsInLotsAndMatchedCalendarRepricing() {
        // Four strikes x two rights. Terminal S=106, zero carry. Off-grid synthetic premiums are permitted here.
        // Signed row indices are weights. Ratio weights share a single contract key.
        int[] strikes = {90,90,100,100,110,110,120,120};
        int[] intrinsic = {16,0,6,0,0,4,0,14};
        int[] marks = {13,3,7,7,3,13,2,22};
        int[][] structures = {
            {0,0,1,1}, {0,0,-1,-1}, {0,1,0,0,1}, {0,-1,0,0,-1},
            {1,0,-1}, {0,0,0,-1,0,1}, {1,0,-2,0,1},
            {0,1,-1,-1,1}, {0,1,0,-1,-1,0,1}, {1,0,-2},
            {0,0,1,-1}, {1,-1,-1,1}, {0,-1,0,0,1}
        };
        for(int[] weights : structures) {
            var legs=new ArrayList<LegDiagnostics.Leg>();
            long expected=0,initial=0;
            for(int i=0;i<weights.length;i++) if(weights[i]!=0) {
                legs.add(leg(i+1,weights[i],BigDecimal.valueOf(marks[i]),strikes[i],30,30.0/365));
                expected += 25L * weights[i] * intrinsic[i];
                initial += 25L * weights[i] * marks[i];
            }
            var result=LegDiagnostics.evaluate(legs);
            assertEquals(initial,result.signedPremium().longValueExact());
            assertEquals(expected,result.shockedValue().doubleValue(),1e-9);
            assertEquals(expected-initial,result.exactChange().doubleValue(),1e-5);
            assertEquals(result.exactChange().doubleValue()-6*result.initialGreeks().delta(),
                    result.frozenDeltaNeutralChange().doubleValue(),1e-10);
        }
        var shortLeg=leg(3,-1,BigDecimal.valueOf(7),100,30,30.0/365);
        for (int k:List.of(100,110)) {
            var far = leg(9,1,BigDecimal.valueOf(10),k,60,30.0/365);
            var result = LegDiagnostics.evaluate(List.of(shortLeg,far));
            assertEquals(6,result.repricings().getFirst().terminalModel().doubleValue(),1e-12);
            assertTrue(result.repricings().getLast().terminalModel().doubleValue() > Math.max(106-k,0));
        }
        assertThrows(IllegalArgumentException.class,()->LegDiagnostics.evaluate(List.of(shortLeg,shortLeg)));
    }
}
