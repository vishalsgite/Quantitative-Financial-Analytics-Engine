package com.qfae.ingestion.shadow;

import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.pricing.service.*;
import java.math.BigDecimal;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.ResearchBatch.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.junit.jupiter.api.Assertions.*;

class ResearchBatchTest {
    static final Instant MATURITY=EXPIRY.atTime(15,30).atZone(ZoneId.of("Asia/Kolkata")).toInstant();
    static DatedCarry.Curve curve(DatedCarry.Kind kind) {
        return new DatedCarry.Curve(kind,"dated-"+kind,"INR",DatedCarry.Quote.CONTINUOUS,START,
                MATURITY,START,START,List.of(new DatedCarry.Knot(START.plusSeconds(86400),0),new DatedCarry.Knot(MATURITY,0)));
    }
    static ResearchBatch.Request sample() throws Exception {
        var inputs=new ArrayList<ResearchBatch.Input>();
        var entries=new ArrayList<ReferenceSnapshot.Entry>();
        var legs=new ArrayList<Leg>();
        int i=0;
        for (var id:List.of(SPOT,CALL,PUT)) {
            boolean spot=id.equals(SPOT);
            var token=spot?101:200+i;
            var binding=new Binding(id,SPOT,"kite",token,"NSE","TEST","SYNTHETIC",
                    spot?Product.SPOT:Product.OPTION,spot?null:EXPIRY,spot?null:BigDecimal.valueOf(100),
                    spot?null:i==1?Side.CE:Side.PE,new BigDecimal(".05"),spot?1:65,"test-v1");
            entries.add(new ReferenceSnapshot.Entry(binding,START,null,START,spot?null:MATURITY));
            inputs.add(new ResearchBatch.Input(new MbdcObservationDecoder.Input(TICKS,0,i,id.toString(),NOW.toEpochMilli()),
                    NOW,chainTick(id,token,spot?"100":"5",spot?null:20L)));
            if(!spot) legs.add(new Leg(id,SPOT,MATURITY,i==1?1:-1,"fixture-unit",
                    new PremiumAttribution.Shock(1,0,0,0,0),null));
            i++;
        }
        var refs=new ReferenceSnapshot.Manifest("test",entries,List.of(
                new ReferenceSnapshot.Session("NSE","TEST",START,NOW.plusSeconds(1),START)));
        return new ResearchBatch.Request("fixture",NOW,NOW,SPOT,refs,inputs,legs,PricingModelType.BLACK_SCHOLES_MERTON,
                AlignedOptionValuation.PremiumSource.MID,ChainCutAnalytics.Policy.defaults().pricing(),
                new BrentImpliedVolatilitySolver(120,1e-9,.0001,5).numericalPolicy(),
                curve(DatedCarry.Kind.RATE),curve(DatedCarry.Kind.DIVIDEND));
    }

    @Test void disconnectedCommandRepricesAndNeverPublishes(@TempDir Path dir) throws Exception {
        var p=dir.resolve("request.json");
        var out=dir.resolve("result.json");
        ResearchBatch.JSON.writeValue(p.toFile(),sample());
        String[] args={p.toString(),out.toString()};
        ResearchBatch.main(args);
        var response=ResearchBatch.JSON.readTree(out.toFile());
        assertFalse(response.required("servingEligible").booleanValue());
        assertEquals(2,response.required("valuations").size());
        // Matched call minus put, zero carry. Unit delta scales exactly once.
        assertEquals(65,response.at("/hypothetical/initialGreeks/delta").doubleValue(),1e-10);
        assertEquals(65,response.at("/hypothetical/exactChange").doubleValue(),1e-7);
        assertEquals(0,response.at("/hypothetical/signedPremium").decimalValue().signum());
        assertThrows(FileAlreadyExistsException.class,()->ResearchBatch.main(args));
        var request=sample();
        request.inputs().add(request.inputs().getFirst());
        assertThrows(IllegalArgumentException.class,()->ResearchBatch.evaluate(request));
    }

    static Request termInput(double back) throws Exception {
        var base=sample();
        var inputs=new ArrayList<>(base.inputs().subList(0,1));
        var entries=new ArrayList<>(base.references().entries().subList(0,1));
        var legs=new ArrayList<Leg>();
        var last=MATURITY.plusSeconds(7*86400);
        for (int week=0;week<=1;week++) {
            Instant maturity=week==0?MATURITY:last;
            for (int k:new int[]{95,100,105}) for(Side side:List.of(Side.CE,Side.PE)) {
                int i=inputs.size();
                int token=700+i;
                UUID id=new UUID(73,i);
                var binding=new Binding(id,SPOT,"kite",token,"NSE","TEST","SERIES"+i,Product.OPTION,
                        EXPIRY.plusWeeks(week),BigDecimal.valueOf(k),side,new BigDecimal(".05"),65,"dated");
                entries.add(new ReferenceSnapshot.Entry(binding,START,null,START,maturity));
                double price=(week==0?5:back)+(side==Side.CE?1:-1)*(100-k)*.5;
                inputs.add(new ResearchBatch.Input(new MbdcObservationDecoder.Input(TICKS,0,i,id.toString(),NOW.toEpochMilli()),
                        NOW,chainTick(id,token,Double.toString(price),20L)));
                legs.add(new Leg(id,SPOT,maturity,1,"fixture-unit",new PremiumAttribution.Shock(1,0,0,0,0),null));
            }
        }
        var refs=new ReferenceSnapshot.Manifest("test",entries,base.references().sessions());
        java.util.function.Function<DatedCarry.Kind,DatedCarry.Curve> rates=kind->
                new DatedCarry.Curve(kind,"pinned-"+kind,"INR",DatedCarry.Quote.CONTINUOUS,START,last,START,START,
                        List.of(new DatedCarry.Knot(START.plusSeconds(86400),0),new DatedCarry.Knot(last,0)));
        return new Request("term",NOW,NOW,SPOT,refs,inputs,legs,base.model(),base.basis(),base.admission(),
                base.numerical(),rates.apply(DatedCarry.Kind.RATE),rates.apply(DatedCarry.Kind.DIVIDEND));
    }

    @Test void calendarUsesStrictMatchedSlicesAndRejectsInversion() throws Exception {
        var output=ResearchBatch.JSON.valueToTree(ResearchBatch.evaluate(termInput(6)));
        assertEquals(12,output.required("valuations").size());
        assertEquals(2,output.required("slices").size());
        // At zero carry with S=K, w=4*(inverseStandardNormal((1+call/S)/2))^2.
        assertEquals(.015728560000078114,output.at("/slices/0/atm/variance").doubleValue(),1e-11);
        assertEquals(.02266220856210964,output.at("/slices/1/atm/variance").doubleValue(),1e-11);
        assertEquals(.36154024644878674,output.at("/forwardAtm/0/annualVariance").doubleValue(),1e-9);
        var reversed=ResearchBatch.JSON.valueToTree(ResearchBatch.evaluate(termInput(4.5)));
        assertTrue(reversed.at("/forwardAtm/0/annualVariance").isNull());
        assertEquals("CALENDAR",reversed.at("/forwardAtm/0/status").textValue());
        assertEquals(12,reversed.required("valuations").size());
    }
}
