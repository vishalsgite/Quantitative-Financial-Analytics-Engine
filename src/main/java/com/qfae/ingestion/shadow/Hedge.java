package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.blackscholes.Sensitivities.Risk;
import com.qfae.pricing.service.PremiumAttribution;
import java.time.*;
import java.util.*;

import static com.qfae.ingestion.shadow.ExposureHistory.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;

/** Signed research scenarios only. No position, direction or executed hedge is inferred from OI. */
final class Hedge {
    private Hedge() {}
    enum Sign { LONG, SHORT, CALL_LONG, PUT_LONG, FRACTIONS, SIGNED_CONTRACTS }
    record Assumption(String id,String version,String description,String evidence,Instant knownAt,Sign sign,
                      Map<UUID,Double> positions,GammaProfile.Motion motion,double move,double volShock,long seconds) {
        Assumption {
            positions=Map.copyOf(positions);
            check(!id.isBlank() && !version.isBlank() && !description.isBlank() && !evidence.isBlank()
                    && knownAt!=null && sign!=null && motion!=null && move>-1 && Double.isFinite(move+volShock)
                    && seconds>=0 && positions.size()<=512 && positions.isEmpty()==(sign!=Sign.FRACTIONS && sign!=Sign.SIGNED_CONTRACTS)
                    && positions.values().stream().allMatch(x->Double.isFinite(x) && (sign==Sign.FRACTIONS
                    ? Math.abs(x)<=1 : x==Math.rint(x) && Math.abs(x)<=Long.MAX_VALUE)),"SCENARIO_POLICY");
        }
        double units(UUID id,Holding h) {
            return switch(sign) {
                case LONG -> h.units();
                case SHORT -> -h.units();
                case CALL_LONG -> h.leg().input().call() ? h.units() : -h.units();
                case PUT_LONG -> h.leg().input().call() ? -h.units() : h.units();
                case FRACTIONS -> positions.get(id)*h.units();
                case SIGNED_CONTRACTS -> positions.get(id)*h.row().lot();
            };
        }
    }
    record Adjustment(UUID contract,double assumedUnits,double currentHedge,double currentNotional,
                      Double futureLots,Double displayedDemandRatio,String depthReference,
                      double gamma,double vanna,double charm,double exactChange,double higherResidual,
                      double notionalAtShock,double exactPortfolioMove,double selectedTaylor,double residual) {}
    record Result(String assumption,String status,Map<Risk,Double> signed,List<Adjustment> adjustments,
                  GammaProfile.Result profile,Double flipMovement) {}

    static Result run(HistoryBatch job,Assumption a,Map<UUID,Holding> holdings,SurfaceHistory.Index books,
                      Frame previous,Migration migration) {
        var at=holdings.values().iterator().next().bar().end();
        if(a.knownAt.isAfter(at) || a.knownAt.isAfter(job.knowledge())
                || !a.positions.isEmpty() && !a.positions.keySet().equals(holdings.keySet()))
            return new Result(a.id,"UNAVAILABLE_ASSUMPTION",Map.of(),List.of(),null,null);
        var signed=new EnumMap<Risk,Double>(Risk.class);
        var legs=new ArrayList<GammaProfile.Leg>();
        var changes=new ArrayList<Adjustment>();
        double elapsed=a.seconds/(365d*86400);
        for(var entry:holdings.entrySet()) {
            var id=entry.getKey();
            var h=entry.getValue();
            var i=h.leg().input();
            double units=a.units(id,h);
            h.raw().forEach((k,v)->signed.merge(k,v*units,Double::sum));
            var leg=new GammaProfile.Leg(i,h.vol(),units,h.curve());
            legs.add(leg);
            var next=GammaProfile.shift(leg,1+a.move,a.motion,a.volShock,elapsed);
            if(next==null) continue;
            var initial=h.leg().inversionCheck();
            var g=initial.greeks();
            double gamma=-units*g.gamma()*i.underlying()*a.move;
            double vanna=-units*g.vanna()*(next.volatility()-h.vol());
            double charm=-units*g.charm()*elapsed;
            double hedge=-units*g.delta(),exact=-units*(next.value().greeks().delta()-g.delta());
            var attribution=PremiumAttribution.extended(i,h.vol(),initial.price(),next.input(),
                    next.volatility(),next.value().price());
            if(attribution==null) continue;
            Double lots=null,ratio=null;
            String reference=null;
            if(i.model()==BLACK_76) {
                var size=h.context().contract().lotSize();
                if(size!=null && size>0) lots=hedge/size;
                var point=books==null ? null : books.get(h.context());
                var proof=Positioning.evidence(h.context(),job.exposure().depthUnits(),job.knowledge());
                if(point!=null && proof!=null) {
                    var snapshot=point.band().snapshot();
                    double shown=(exact>0 ? snapshot.asks() : snapshot.bids()).displayed()
                            *(double)proof.verifiedMultiplier(h.context().contract());
                    if(shown>0) {
                        ratio=Math.abs(exact)/shown;
                        reference=proof.reference()+"/"+point.id();
                    }
                }
            }
            changes.add(new Adjustment(id,units,hedge,hedge*i.underlying(),lots,ratio,reference,
                    gamma,vanna,charm,exact,exact-gamma-vanna-charm,(hedge+exact)*next.input().underlying(),
                    units*attribution.base().exactModelChange(),units*attribution.approximation(),
                    units*attribution.taylorResidual()));
        }
        var profile=new GammaProfile(legs,a.motion,a.volShock,elapsed,job.exposure().grid()).search();
        Double shift=null;
        if(profile.confirmedFlip()!=null && migration.status().equals("MATCHED")) {
            var last=previous.result().scenarios().stream().filter(p->p.assumption.equals(a.id)).findFirst().orElseThrow();
            if(last.profile!=null && last.profile.confirmedFlip()!=null)
                shift=profile.confirmedFlip().ratio()-last.profile.confirmedFlip().ratio();
        }
        check(signed.values().stream().allMatch(Double::isFinite),"NONFINITE_EXPOSURE");
        return new Result(a.id,changes.size()==holdings.size() ? "HYPOTHETICAL" : "INCOMPLETE_SHOCK",
                signed,changes,profile,shift);
    }
}
