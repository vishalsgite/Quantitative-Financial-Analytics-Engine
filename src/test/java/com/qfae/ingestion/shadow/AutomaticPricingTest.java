package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.PricingInputs.Selection.*;
import static com.qfae.ingestion.shadow.QuotedChainTest.*;
import static com.qfae.pricing.model.PricingModelType.*;
import static org.junit.jupiter.api.Assertions.*;

import com.qfae.pricing.service.AlignedOptionValuation;
import com.qfae.pricing.service.DatedCarry;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class AutomaticPricingTest {
    static final Instant EXP = T.plus(Duration.ofDays(1));
    static final Instant END = T.plus(Duration.ofDays(40));

    static DatedCarry.Curve curve(boolean rate, double first) {
        return new DatedCarry.Curve(rate ? DatedCarry.Kind.RATE : DatedCarry.Kind.DIVIDEND,
                (rate ? "r" : "q") + first, "INR", DatedCarry.Quote.CONTINUOUS, T, END, T, T,
                List.of(new DatedCarry.Knot(EXP,first),new DatedCarry.Knot(END,rate ? .045 : .01)));
    }

    static ChainCut.Carry carry(PricingInputs.Selection mode, double r, double q) {
        var rate = curve(true,r);
        var dividend = curve(false,q);
        var vol = new AlignedOptionValuation.Volatility(.17, "synthetic-independent-1",
                AlignedOptionValuation.ValuationKind.INDEPENDENT_MODEL_VALUATION, SPOT, T, T, T.minusSeconds(300),
                "prior-window", "v1", "data-1", AlignedOptionValuation.VolatilityOrigin.ESTIMATED);
        var policy = new PricingInputs.Policy("synthetic",mode,PricingInputs.Convention.EUROPEAN_INR_PER_UNIT,
                PricingInputs.Authority.OFFLINE_ATTESTED,"gen",SPOT,EXP,true,rate,dividend,vol,null);
        return new ChainCut.Carry(null,null,rate.reference(),dividend.reference(),T,END,T,null,policy);
    }

    static CanonicalObservation future(int n, Instant expiry, Instant at, String provider) {
        var o = tick(n,null,BigDecimal.valueOf(26004),TICK,at,expiry);
        var b = o.instrument();
        return new CanonicalObservation(1,o.id(),o.source(),new Binding(b.canonicalId(),SPOT,provider,b.providerToken(),
                "NSE","NFO-FUT","synthetic",Product.FUTURE,b.expiry(),null,null,TICK,25,"v1"),
                o.clocks(),o.quality(),o.body());
    }

    static ChainCutCoordinator.Pending synthetic(ChainCut.Carry terms, List<CanonicalObservation> futures,
                                                 Case mode) throws Exception {
        var sample = fixture(grids().get(1).split(","),mode,true);
        var part = sample.captures().get("r");
        var schedule = new ChainCut.Automatic(SPOT,"NSE","NFO",EXP,terms,part.cut().quantityEvidence(),2);
        var cut = schedule.at("grid","gen",T).withPrefix(new CausalPrefix(T,part.cut().prefix().fences().stream()
                .map(f -> new CausalPrefix.Fence(f.stage(),f.topic(),0,"fixture",0,10,10)).toList()));
        var capture = new ChainCut.Capture(cut,"r",List.of("r"),sample.contracts(),part.options(),part.spot(),
                futures,List.of(),10,3);
        return new ChainCutCoordinator.Pending(cut,List.of("r"),sample.contracts(),
                new TreeMap<>(Map.of("r",capture)),false,3);
    }

    static ChainCutAnalytics.Calculation calculate(PricingInputs.Selection mode, CanonicalObservation... refs)
            throws Exception {
        return WORKER.calculate(synthetic(carry(mode,.065,.012),List.of(refs),Case.EXACT),T,null,TOPIC);
    }

    @Test void datedCarryEquivalentPricesAreNotEquivalentDerivatives() throws Exception {
        var first = calculate(BSM);
        var second = calculate(CARRY_FORWARD);
        assertTrue(first.event().eligibleForPointInTime());
        assertTrue(second.event().eligibleForPointInTime());
        assertNotEquals(first.event().revisionId(),second.event().revisionId());
        var bsm = first.event().payload();
        var black = second.event().payload();
        assertEquals(3,black.parityEstimate().strikes());
        assertEquals(26000 * Math.exp(.053/365),black.parityEstimate().median(),1e-9);
        assertTrue(black.parityEstimate().medianAbsoluteDeviation()<1e-9);
        assertEquals("FORWARD",black.grossExposures().getFirst().coordinate());
        assertEquals("SPOT",bsm.grossExposures().getFirst().coordinate());
        assertEquals(6,black.diagnostics().byContract().size());
        assertEquals(black.estimatedSurface().status(),bsm.estimatedSurface().status());
        for (int j=0; j<6; j++) {
            var leg = black.legs().get(j);
            var proof = leg.pricing();
            assertEquals(BLACK_76,proof.model());
            assertEquals("CARRY_DERIVED_FORWARD",proof.selectionReason());
            assertEquals(SPOT,proof.context().instrumentId());
            assertEquals(proof.comparison().bsmInr(),proof.comparison().equivalentBlack76Inr(),1e-9);
            assertEquals(proof.comparison().equivalentBlack76Inr(),proof.independentValue().price(),1e-10);
            assertNotEquals(0,proof.independentMinusMid());
            var mid = leg.premiums().stream().filter(v -> v.source().equals("MID")).findFirst().orElseThrow();
            assertEquals(.12,mid.impliedVolatilityDecimal(),1e-7);
            assertTrue(mid.detail().higher().usable());
            assertNotNull(mid.detail().higher().elasticity());
            assertEquals(mid.rawGreeksPerUnit().theta()/365,mid.detail().thetaPerCalendarDay());
            assertEquals(mid.rawGreeksPerUnit().vega()*.01,mid.detail().vegaPerPoint());
            assertEquals(-new BigDecimal(mid.observedInrPerUnit()).doubleValue()/365,mid.rawGreeksPerUnit().rho(),1e-8);
            var spotGreek = bsm.legs().get(j).premiums().stream().filter(v -> v.source().equals("MID"))
                    .findFirst().orElseThrow().rawGreeksPerUnit();
            assertEquals(spotGreek.delta(),mid.rawGreeksPerUnit().delta()*Math.exp(.053/365),1e-7);
            assertNotEquals(spotGreek.delta(),mid.rawGreeksPerUnit().delta());
        }
        assertEquals(BLACK_76,second.midSamples().getFirst().cohort().model());
        assertNotEquals(first.midSamples().getFirst().cohort(),second.midSamples().getFirst().cohort());
    }

    @Test void exactProxyAndIndependentMaturityResolution() throws Exception {
        var matching = future(7,EXP,T,"kite");
        var monthly = future(8,END,T,"kite");
        var near = calculate(AUTO,monthly,matching).event();
        assertTrue(near.eligibleForPointInTime());
        var proof = near.payload().legs().getFirst().pricing();
        assertEquals(BLACK_76,proof.model());
        assertEquals(26004,proof.forward());
        assertEquals(matching.id(),proof.context().observationId());
        assertNotEquals(proof.comparison().observedProxyBlack76Inr(),proof.comparison().equivalentBlack76Inr());
        assertEquals(26000*Math.exp(.035*40/365),near.payload().futures().getLast().theoreticalForwardInrPerUnit(),1e-9);
        var fallback = calculate(AUTO,monthly).event().payload().legs().getFirst().pricing();
        assertEquals(BLACK_SCHOLES_MERTON,fallback.model());
        assertEquals("AUTO_BSM_MATURITY_MISMATCH",fallback.selectionReason());
        assertEquals("AUTO_BSM_NO_FORWARD",calculate(AUTO).event().payload().legs().getFirst().pricing().selectionReason());
        assertEquals(List.of("MATURITY_MISMATCH"),calculate(EXACT_FUTURE_PROXY,monthly).event().reasons());
        assertEquals(List.of("AMBIGUOUS_EXACT_FUTURE"),calculate(AUTO,matching,future(8,EXP,T,"kite")).event().reasons());
        assertEquals(List.of("FORWARD_IDENTITY_OR_GENERATION"),calculate(AUTO,future(7,EXP,T,"other")).event().reasons());
        assertEquals(List.of("STALE_OR_UNALIGNED_FORWARD"),
                calculate(EXACT_FUTURE_PROXY,future(7,EXP,T.minusSeconds(6),"kite")).event().reasons());
        assertFalse(WORKER.calculate(synthetic(carry(BSM,.065,.012),List.of(),Case.STALE),T,null,TOPIC)
                .event().eligibleForPointInTime());
    }

    @Test void correctionRevisionsRemainExactAndColdDeterministic() throws Exception {
        var pending = synthetic(carry(BSM,.065,.012),List.of(),Case.TICK_SPREAD);
        var json = ShadowFoundationTest.JSON;
        var original = WORKER.calculate(pending,T,null,TOPIC).event();
        var ids = new java.util.HashSet<UUID>();
        ids.add(original.eventId());
        for (var replacement : List.of(carry(BSM,.045,.012),carry(BSM,.065,.018),carry(CARRY_FORWARD,.065,.012))) {
            var updated = synthetic(replacement,List.of(),Case.TICK_SPREAD);
            var known = T.plusSeconds(5);
            var cause = new ChainCut.RevisionAuthority(original.eventId(), CutIdentity.hash(replacement),
                    known,ChainCut.RevisionAction.REPLACE);
            var cut = new ChainCut("grid",SPOT,"NSE","NFO",EXP,T,known,known.plusSeconds(25),"gen",
                    replacement,List.of(),pending.cut().quantityEvidence(),new CausalPrefix(known,pending.cut().prefix().fences()),cause);
            var active = new ChainCutCoordinator.Pending(cut,updated.expected(),updated.contracts(),updated.captures(),false,3);
            var revised = WORKER.calculate(active,known,null,TOPIC).event().superseding(original.eventId());
            assertTrue(revised.eligibleForPointInTime());
            assertTrue(ids.add(revised.eventId()));
            assertEquals(original.eventId(),revised.supersedesEventId());
            assertEquals(known,revised.knowledgeCut());
            assertEquals(T,revised.cutoffAt());
            var head = new ChainCutCoordinator.RevisionHead(original.eventId(),Map.of(),true,true,6,6,T,null,null,null);
            assertTrue(head.authorizes(cause));
            assertFalse(head.authorizes(new ChainCut.RevisionAuthority(revised.eventId(),cause.evidenceId(),known,cause.action())));
            assertFalse(WORKER.withdrawn(active,pending.contracts(),known,"WITHDRAWN_REFERENCE",TOPIC).eligibleForPointInTime());
        }
        var cold = json.readValue(json.writeValueAsBytes(pending),ChainCutCoordinator.Pending.class);
        assertEquals(original.eventId(),WORKER.calculate(cold,END,null,TOPIC).event().eventId());
        assertEquals(original,json.readValue(json.writeValueAsBytes(original),ChainCutAnalytics.Envelope.class));
    }

    @Test void vendorEvidenceRequiresSameBasisAndTradeNeedsItsOwnClock() throws Exception {
        var ref = carry(BSM,.065,.012);
        var original = synthetic(ref,List.of(),Case.TICK_SPREAD);
        var option = original.captures().get("r").options().getFirst();
        var b = option.instrument();
        var book = ((Quote)option.body()).marketDepth();
        var premium = book.bids().getFirst().price().add(book.asks().getFirst().price()).divide(BigDecimal.TWO);
        var vendor = new DhanReference.VendorLeg(b.expiry(),b.strike(),"CE",BigDecimal.valueOf(26000),
                new BigDecimal("14.50"),null,null,null,null,null,null,null,null,null,null,null,null);
        var observed = new DhanReference("fixture","synthetic",SPOT,SPOT,b.expiry().minusDays(1),SPOT,"NFO",
                123L,1L,T,T,null,null,null,null,List.of(),vendor,null,null);
        var worker = new ChainCutAnalytics(new AlignedOptionValuation(
                new com.qfae.pricing.iv.BrentImpliedVolatilitySolver(100,1e-7,.0001,5)),LiveIvHistory.DEFAULT,
                new ChainCutAnalytics.Policy(new AlignedOptionValuation.Policy(Duration.ofSeconds(5),Duration.ofSeconds(5),
                        Duration.ofSeconds(1),Duration.ofSeconds(1),BigDecimal.TEN,true,true),Duration.ofMinutes(1),50,null,null));
        for (var model : List.of(BLACK_SCHOLES_MERTON,BLACK_76)) {
            var basis = new VendorComparison.Convention("fixture","fixture",SPOT,SPOT,b.canonicalId(),"v1",T,T,EXP,
                    model,AlignedOptionValuation.PremiumSource.MID,premium,BigDecimal.valueOf(26000),new BigDecimal(".065"),
                    new BigDecimal(".012"),VendorComparison.IvUnit.PERCENT,VendorComparison.ThetaUnit.PER_YEAR,
                    VendorComparison.VegaUnit.PER_POINT);
            var p = ref.pricing();
            var policy = new PricingInputs.Policy(p.version(),BSM,p.convention(),p.authority(),"gen",SPOT,EXP,false,
                    p.rateCurve(),p.dividendCurve(),null,new PricingInputs.ProviderIv(observed,basis));
            var terms = new ChainCut.Carry(null,null,ref.rateRef(),ref.yieldRef(),T,END,T,null,policy);
            var pending = synthetic(terms,List.of(),Case.TICK_SPREAD);
            var leg = worker.calculate(pending,T,null,TOPIC).event().payload().legs().getFirst();
            assertEquals(List.of("BID","ASK","MID","LAST_TRADE"),leg.premiums().stream()
                    .map(ChainCutAnalytics.Premium::source).toList());
            if (model == BLACK_SCHOLES_MERTON) {
                assertEquals("COMPARABLE",leg.pricing().providerStatus());
                assertEquals(.145-leg.premiums().get(2).impliedVolatilityDecimal(),leg.pricing().providerIvMinusMid(),1e-12);
            } else {
                assertEquals("DIFFERENT_BASIS",leg.pricing().providerStatus());
                assertNull(leg.pricing().providerIvMinusMid());
            }
            var json = ShadowFoundationTest.JSON;
            var node = json.valueToTree(pending);
            ((com.fasterxml.jackson.databind.node.ObjectNode)node.at("/captures/r/options/0/clocks"))
                    .put("lastTradeAt",T.minusSeconds(2).toString());
            var stale = json.treeToValue(node,ChainCutCoordinator.Pending.class);
            assertEquals(3,worker.calculate(stale,T,null,TOPIC).event().payload().legs().getFirst().premiums().size());
        }
    }

    @Test void policyAndContractClocksRemainIndependent() throws Exception {
        var json = ShadowFoundationTest.JSON;
        var sample = synthetic(carry(BSM,.065,.012),List.of(),Case.EXACT);
        for (String field : List.of("marketAt","knownAt","effectiveExpiry","referenceGeneration")) {
            var node = json.valueToTree(sample);
            String group = field.endsWith("At") ? "clocks" : "quality";
            var changed = (com.fasterxml.jackson.databind.node.ObjectNode)node.at("/captures/r/options/0/" + group);
            changed.put(field,field.equals("referenceGeneration") ? "wrong" : T.plusNanos(1).toString());
            var incorrect = json.treeToValue(node,ChainCutCoordinator.Pending.class);
            assertFalse(WORKER.calculate(incorrect,T,null,TOPIC).event().eligibleForPointInTime());
        }
        var node = json.valueToTree(sample);
        ((com.fasterxml.jackson.databind.node.ObjectNode)node.at("/cut/carry/pricing")).put("expiry",END.toString());
        assertEquals(List.of("POLICY_SCOPE_MISMATCH"),WORKER.calculate(
                json.treeToValue(node,ChainCutCoordinator.Pending.class),T,null,TOPIC).event().reasons());
        ((com.fasterxml.jackson.databind.node.ObjectNode)node.at("/cut/carry/pricing/rateCurve")).put("currency","USD");
        assertThrows(java.io.IOException.class,() -> json.treeToValue(node,ChainCutCoordinator.Pending.class));
    }

    @Test void missingScalarAndMixedOrFutureAuthorityNeverBecomeZero() throws Exception {
        var json = ShadowFoundationTest.JSON;
        var scalar = new ChainCut.Carry(0,0,"rate","yield",T,END,T);
        var node = json.valueToTree(scalar);
        assertEquals(scalar,json.treeToValue(node,ChainCut.Carry.class));
        for (var field : List.of("rate","yield")) {
            var missing = (com.fasterxml.jackson.databind.node.ObjectNode)node.deepCopy();
            missing.remove(field);
            assertThrows(java.io.IOException.class,() -> json.treeToValue(missing,ChainCut.Carry.class));
        }
        var dated = carry(AUTO,.06,.01);
        assertThrows(IllegalArgumentException.class,() -> new ChainCut.Carry(0.,0.,dated.rateRef(),dated.yieldRef(),
                T,END,T,null,dated.pricing()));
        assertThrows(IllegalArgumentException.class,() -> new ChainCut.Carry(null,null,dated.rateRef(),dated.yieldRef(),
                T,END,T.minusNanos(1),null,dated.pricing()));
        assertThrows(IllegalArgumentException.class,() -> new ChainCut.Carry(null,null,"mbdc:test",dated.yieldRef(),
                T,END,T,null,dated.pricing()));
        assertThrows(java.io.IOException.class,() -> json.readValue("{\"maturity\":\"2026-12-15T04:00:00Z\"}",DatedCarry.Knot.class));
    }
}
