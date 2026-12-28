package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.pricing.service.*;
import com.qfae.volatility.implied.PointInTimeSurface;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.*;

/**
 * Opt-in, disconnected research command. Calculate from source bytes and a pinned
 * reference snapshot. No access to serving databases, brokers or output topics.
 */
public final class ResearchBatch {
    private ResearchBatch() {}
    static final ObjectMapper JSON=ShadowConfiguration.codec(new ObjectMapper().findAndRegisterModules())
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT);
    record Input(MbdcObservationDecoder.Input position,Instant received,byte[] envelope) {}
    record Vendor(String key,int schema,byte[] envelope,VendorComparison.Convention convention) {}
    record Leg(UUID contract,UUID coordinate,Instant expiry,long lots,String unitEvidence,
               PremiumAttribution.Shock shock,Vendor comparison) {}
    record Request(String policy,Instant market,Instant knowledge,UUID underlying,
                   ReferenceSnapshot.Manifest references,List<Input> inputs,List<Leg> legs,
                   PricingModelType model,AlignedOptionValuation.PremiumSource basis,
                   AlignedOptionValuation.Policy admission,BrentImpliedVolatilitySolver.NumericalPolicy numerical,
                   DatedCarry.Curve rates,DatedCarry.Curve dividends) {}
    record Report(String id,String policy,boolean servingEligible,String purpose,
                  List<AlignedOptionValuation.Result> valuations,List<DatedCarry.Resolved> carry,
                  List<VendorComparison.Report> vendor,LegDiagnostics.Diagnostic hypothetical,
                  List<PointInTimeSurface.Slice> slices,List<ForwardAtm> forwardAtm) {}
    record ForwardAtm(Instant front,Instant back,String status,Double annualVariance) {}

    // Compare strict, common log-moneyness zero observations only. Gaps in
    // the requested expiry sequence must remain visible, never bridged.
    private static ForwardAtm interval(PointInTimeSurface surface, PointInTimeSurface.Slice a,
                                       PointInTimeSurface.Slice b) {
        Instant front=a.cut().expiry(), back=b.cut().expiry();
        if (!a.flags().isEmpty() || !b.flags().isEmpty() || a.atm()==null || b.atm()==null)
            return new ForwardAtm(front,back,"UNQUALIFIED_SLICE",null);
        var match=surface.between(a,b,a.years(),0,0);
        if (match.value()==null) {
            boolean inverted=match.flags().contains(PointInTimeSurface.Flag.CALENDAR);
            return new ForwardAtm(front,back,inverted ? "CALENDAR" : "INCOMPATIBLE",null);
        }
        double variance=(b.atm().variance()-a.atm().variance())/(b.years()-a.years());
        if (!Double.isFinite(variance) || variance<0)
            return new ForwardAtm(front,back,"INVALID_VARIANCE",null);
        return new ForwardAtm(front,back,"DERIVED",variance);
    }

    static Report evaluate(Request r) throws java.io.IOException {
        if (r.policy==null || r.policy.isBlank() || r.market.isAfter(r.knowledge)
                || r.inputs.isEmpty() || r.legs.isEmpty() || r.basis==null || r.model==null)
            throw new IllegalArgumentException("A complete bounded diagnostic cut is required");
        var p=r.numerical;
        var solver=new BrentImpliedVolatilitySolver(p.maxIterations(),p.priceTolerance(),
                p.volatilityMin(),p.volatilityMax(),p.marketRadius());
        if (!solver.numericalPolicy().equals(p)) throw new IllegalArgumentException("Incompatible solver policy");
        var calculator=new AlignedOptionValuation(solver);
        var refs=new ReferenceSnapshot(r.references);
        var decoder=new MbdcObservationDecoder(JSON,refs);
        var observations=new LinkedHashMap<UUID,CanonicalObservation>();
        var coordinates=new HashSet<ShadowTopology.Coordinate>();
        for (var input:r.inputs) {
            var coordinate=input.position;
            var decoded=decoder.decode(coordinate,input.envelope,input.received);
            var v=decoded.observation();
            if (v==null || !v.quality().eligible() || !"kite".equals(v.instrument().provider())
                    || !v.instrument().underlyingId().equals(r.underlying)
                    || !(v.body() instanceof CanonicalObservation.Quote)
                    || !refs.sameSession(v.instrument(),v.clocks().marketAt(),r.market,r.knowledge)
                    || !coordinates.add(new ShadowTopology.Coordinate(coordinate.topic(),coordinate.partition(),coordinate.offset()))
                    || observations.putIfAbsent(v.id(),v)!=null)
                throw new IllegalArgumentException("Unqualified observation or repeated event in diagnostic inventory");
        }
        var quotes=new ShardHistory(List.copyOf(observations.values()));
        var values=new ArrayList<AlignedOptionValuation.Result>();
        var curves=new ArrayList<DatedCarry.Resolved>();
        var positions=new ArrayList<LegDiagnostics.Leg>();
        var comparisons=new ArrayList<VendorComparison.Report>();
        for (var leg:r.legs) {
            var curve=DatedCarry.resolve(r.rates,r.dividends,"INR",r.market,leg.expiry,r.knowledge);
            var selected=quotes.select(leg.contract,r.market,r.knowledge,r.admission.maxOptionAge()).observation();
            if (selected==null || !leg.expiry.equals(selected.quality().effectiveExpiry()))
                throw new IllegalArgumentException("Missing matched contract");
            var terms=curve.terms(leg.contract,selected.instrument().specVersion(),refs.generation());
            var mark=calculator.calculate(quotes,leg.contract,quotes,leg.coordinate,r.model,r.market,r.knowledge,
                    terms,r.admission,null);
            positions.add(new LegDiagnostics.Leg(new PremiumAttribution.State(mark,r.basis),
                    leg.lots,leg.unitEvidence,leg.shock));
            curves.add(curve);
            values.add(mark);
            var vendor=leg.comparison;
            if (vendor!=null) {
                var obs=DhanReference.decode(JSON.readTree(vendor.envelope),vendor.schema,vendor.key);
                comparisons.add(VendorComparison.compare(obs,mark,vendor.convention,r.knowledge));
            }
        }
        var exposure=LegDiagnostics.evaluate(positions);
        var byExpiry=new TreeMap<Instant,List<AlignedOptionValuation.Result>>();
        for (var v:values) byExpiry.computeIfAbsent(v.terms().expiry(),key->new ArrayList<>()).add(v);
        var surface=new PointInTimeSurface();
        var slices=new ArrayList<PointInTimeSurface.Slice>();
        var adjacent=new ArrayList<ForwardAtm>();
        for (var group:byExpiry.entrySet()) {
            var cut=new PointInTimeSurface.Cut(r.underlying,r.market,r.knowledge,refs.generation(),
                    group.getKey(),r.model,r.basis);
            // No monetary slack for parity. Preserve every original mark and diagnostic.
            var slice=surface.build(cut,group.getValue(),0);
            if (!slices.isEmpty()) adjacent.add(interval(surface,slices.getLast(),slice));
            slices.add(slice);
        }
        return new Report(CutIdentity.hash("research-batch-v2",PointInTimeSurface.VERSION,r),
                r.policy,false,"HYPOTHETICAL",values,curves,comparisons,exposure,
                List.copyOf(slices),List.copyOf(adjacent));
    }

    public static void main(String[] args) throws java.io.IOException {
        if (args.length!=2) throw new IllegalArgumentException("Supply one JSON request and a new report path");
        var result=evaluate(JSON.readValue(Path.of(args[0]).toFile(),Request.class));
        Files.write(Path.of(args[1]),JSON.writeValueAsBytes(result),StandardOpenOption.CREATE_NEW);
    }
}
