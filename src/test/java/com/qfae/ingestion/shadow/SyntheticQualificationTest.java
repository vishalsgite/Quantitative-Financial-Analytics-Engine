package com.qfae.ingestion.shadow;

import com.qfae.ingestion.shadow.CanonicalObservation.Binding;
import com.qfae.ingestion.shadow.CanonicalObservation.Quote;
import com.qfae.ingestion.shadow.CanonicalObservation.Product;
import com.qfae.ingestion.shadow.ProviderFields.*;
import com.qfae.pricing.model.PricingModelType;
import java.math.BigDecimal;
import java.util.*;
import org.junit.jupiter.api.Test;

import static com.qfae.ingestion.shadow.AutomaticPricingTest.*;
import static com.qfae.ingestion.shadow.ProviderPolicyTest.*;
import static com.qfae.ingestion.shadow.QuotedChainTest.*;
import static org.junit.jupiter.api.Assertions.*;

/** No wire, config flag or runtime bean can construct this issuer. It accepts only generated test prices. */
class SyntheticQualificationTest {
    static final String LABEL = "SYNTHETIC_QUALIFICATION";
    static final String NS = "qfae-shadow-synthetic.v1.grid";
    static final String CHAIN = NS+".v2-chain";
    static final String CONTRACT = NS+".v2-contract";

    private static List<DisplayedBook.Level> levels(List<CanonicalObservation.Level> rows) {
        var levels = new ArrayList<DisplayedBook.Level>();
        for (var v : rows) levels.add(new DisplayedBook.Level(levels.size()+1,v.price(),v.quantity(),v.orderCount()));
        return levels;
    }

    record Certified(ChainCutCoordinator.Pending pending,List<ProviderPolicy.Frame> frames) {}
    private static CanonicalObservation issue(CanonicalObservation sample, List<ProviderPolicy.Frame> frames,
                                               ProviderPolicy policy, boolean omitOi) {
        var old = sample.instrument();
        var b = new Binding(old.canonicalId(),old.underlyingId(),"dhan",old.providerToken(),old.exchange(),
                old.segment(),old.symbol(),old.product(),old.expiry(),old.strike(),old.side(),old.tickSize(),
                old.lotSize(),old.specVersion());
        var src = source(Provider.DHAN,GEN,b);
        var q = (Quote)sample.body();
        var facts = new ArrayList<Fact>();
        var grants = new ArrayList<ProviderPolicy.Attestation>();
        var pos = new Position(1,(int)sample.source().offset(),0);
        String delivery = LABEL + "/" + b.providerToken();
        var groups = switch (b.product()) {
            case SPOT -> List.of(Group.PRICE);
            case OPTION -> List.of(Group.PRICE,Group.BOOK,Group.OI,Group.VOLUME);
            case FUTURE -> List.of(Group.PRICE,Group.TRADE);
        };
        for (var g : groups) {
            var map = switch (g) {
                case PRICE, TRADE -> Map.of(g.name(),q.lastPrice());
                case VOLUME -> Map.of("VOLUME",BigDecimal.valueOf(q.totalVolume()));
                case OI -> Map.of("OI",BigDecimal.valueOf(q.openInterest()));
                default -> Map.<String,BigDecimal>of();
            };
            boolean book = g == Group.BOOK;
            facts.add(new Fact(src,g,pos,delivery,g == Group.TRADE ? Clock.LAST_TRADE : Clock.EXCHANGE,T,T,T,null,map,book?5:0,
                    book ? levels(q.marketDepth().bids()) : List.of(),book ? levels(q.marketDepth().asks()) : List.of(),
                    true,null));
            if (!omitOi || g != Group.OI) grants.add(ok(src,g));
        }
        var frame = policy.frame(b,T,T,facts,grants,null);
        if (frame.unavailable() != null) throw new IllegalArgumentException(frame.unavailable());
        frames.add(frame);
        // This coherent fixture keeps one full source snapshot. Never synthesize a quote from split providers.
        for (var f : facts) assertEquals(f,frame.selected(f.group()));
        var id = CutIdentity.id(LABEL,frame.id(),sample.id());
        var s = new CanonicalObservation.Source(LABEL,0,sample.source().offset(),b.canonicalId().toString(),
                id,LABEL,1,b.providerToken(),"synthetic/dhan",frame.id(),null);
        return new CanonicalObservation(1,id,s,b,sample.clocks(),sample.quality(),q);
    }

    static Certified qualify(PricingInputs.Selection selection, boolean omitOi) throws Exception {
        var p = policy(ProviderPolicy.Mode.DHAN_ONLY);
        var original = synthetic(carry(selection,.065,.012),
                selection == PricingInputs.Selection.EXACT_FUTURE_PROXY ? List.of(future(7,EXP,T,"kite")) : List.of(),
                Case.TICK_SPREAD);
        var r = original.captures().get("r");
        var frames = new ArrayList<ProviderPolicy.Frame>();
        var cut = original.cut().withPrefix(new CausalPrefix(T,original.cut().prefix().fences().stream()
                .map(f -> f.stage()!=CausalPrefix.Stage.SOURCE ? f
                        : new CausalPrefix.Fence(f.stage(),LABEL,0,"synthetic",0,10,10)).toList()));
        var capture = new ChainCut.Capture(cut,"r",r.requiredRoutes(),r.expectedContracts(),
                r.options().stream().map(o -> issue(o,frames,p,omitOi)).toList(),
                issue(r.spot(),frames,p,false),r.futures().stream().map(o -> issue(o,frames,p,false)).toList(),
                List.of(),10,3);
        return new Certified(new ChainCutCoordinator.Pending(cut,original.expected(),original.contracts(),
                new TreeMap<>(Map.of("r",capture)),false,3),List.copyOf(frames));
    }

    @Test void onlyIsolatedSyntheticIssuerCanExercisePositiveDhanPricing() throws Exception {
        for (var model : List.of(PricingInputs.Selection.BSM,PricingInputs.Selection.CARRY_FORWARD,
                PricingInputs.Selection.EXACT_FUTURE_PROXY)) {
            var fixture = qualify(model,false);
            var json = ShadowFoundationTest.JSON;
            var original = WORKER.calculate(fixture.pending,T,null,CHAIN);
            var cold = json.readValue(json.writeValueAsBytes(fixture),Certified.class);
            assertEquals(fixture.frames,cold.frames);
            var replay = WORKER.calculate(cold.pending,T,null,CHAIN);
            assertEquals(original.event().eventId(),replay.event().eventId());
            var event = original.event();
            assertTrue(event.eligibleForPointInTime(),event.reasons().toString());
            assertEquals(6,event.payload().coverage().eligible());
            assertEquals(6,original.midSamples().size());
            assertEquals(3,event.payload().parity().size());
            for (var leg : event.payload().legs()) {
                assertEquals("dhan",leg.input().provider());
                assertEquals(LABEL,leg.input().topic());
                assertEquals(3,leg.premiums().size());
                assertEquals(model == PricingInputs.Selection.BSM ? PricingModelType.BLACK_SCHOLES_MERTON
                        : PricingModelType.BLACK_76,leg.pricing().model());
                assertTrue(leg.premiums().stream().allMatch(v -> v.rawGreeksPerUnit()!=null));
            }
        }
        var error = assertThrows(IllegalArgumentException.class,() -> qualify(PricingInputs.Selection.BSM,true));
        assertEquals("OI_NO_AUTHORITY",error.getMessage());
    }

    @Test void splitOiCanBeUsedIndependentlyButIncoherentBookCannotQualify() {
        var p = policy(ProviderPolicy.Mode.HYBRID);
        var a = new DisplayedBook.Level(1,BigDecimal.valueOf(101),5,1);
        var b = new DisplayedBook.Level(1,BigDecimal.valueOf(99),8,1);
        var price = fact(D,Group.PRICE,1,1,100);
        var data = new ArrayList<>(List.of(price,fact(K,Group.OI,2,0,1010),fact(D,Group.OI,1,1,1030),
                fact(D,Group.VOLUME,1,1,67)));
        var grants = List.of(ok(D,Group.PRICE),ok(D,Group.BOOK),ok(D,Group.VOLUME),ok(K,Group.OI),ok(D,Group.OI));
        for (int n : List.of(2,1)) {
            data.add(new Fact(D,Group.BOOK,new Position(n,0,0),price.delivery(),Clock.EXCHANGE,T,T,T,null,
                    Map.of(),5,List.of(b),List.of(a),true,null));
            var frame = p.frame(B,T.plusSeconds(2),T.plusSeconds(2),data,grants,null);
            if (n == 2) assertEquals("INCOHERENT_PRICE_GROUP",frame.unavailable());
            else {
                assertNull(frame.unavailable());
                assertEquals(BigDecimal.valueOf(1010),frame.selected(Group.OI).fields().get("OI"));
                assertEquals(K,frame.selected(Group.OI).source());
                assertEquals(D,frame.selected(Group.PRICE).source());
                assertNotEquals(frame.selected(Group.OI).at(),frame.selected(Group.PRICE).at());
            }
            data.removeLast();
        }
    }
}
