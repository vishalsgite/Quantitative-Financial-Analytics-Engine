package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static com.qfae.ingestion.shadow.ExchangeTest.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.*;
import static com.qfae.ingestion.shadow.GammaProfile.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.ExposureTest.planted;
import static com.qfae.ingestion.shadow.HistoryWorker.JSON;

class AdmissionTest {
    static final Grid G=new Grid(.94,1.06,25,80,1e-11,.001,900);
    @Test void positiveMinimaNegativeMaxima() {
        for(double x:new double[]{25000,25050}) for(double vol:new double[]{.16,.15,.17})
            for(double days:new double[]{10,9.8,11}) for(double units:new double[]{65,-65,.065,65000}) {
                var legs=List.of(new Leg(new Input(BLACK_76,false,x,23500,days/365,.06,0),vol,units,null),
                        new Leg(new Input(BLACK_76,true,x,26500,days/365,.06,0),vol,units,null));
                var r=new GammaProfile(legs,Motion.FIXED_IV,0,9./365,G).search();
                assertEquals("NO_ROOT_DETECTED",r.status());
                assertNull(r.confirmedFlip());
                assertTrue(r.profile().stream().allMatch(p->p.gammaNotional()*units>0));
            }
    }
    @Test void cancellationScaleAndBrackets() {
        var base=ExposureTest.roots().roots();
        assertEquals(.9020312388589127,base.getFirst().ratio(),1e-10);
        assertEquals(1.108786370255957,base.getLast().ratio(),1e-10);
        double w=.09,d=.14,k=100*Math.exp(.5*w*w);
        for(double scale:new double[]{1,-1,1e-8}) {
            for(double eps:new double[]{0,1e-7,-1e-7}) {
                var legs=List.of(planted(k*Math.exp(-d),scale),planted(k,-2*scale*Math.exp(-d*d/(2*w*w))*(1+eps)),
                        planted(k*Math.exp(d),scale));
                var r=new GammaProfile(legs,Motion.FIXED_IV,0,0,G).search();
                if(eps>0) {
                    assertEquals(2,r.roots().size());
                    assertEquals("CROSSING",r.confirmedFlip().type());
                } else {
                    assertNull(r.confirmedFlip());
                    if(eps==0) assertEquals("TANGENCY_CANDIDATE",r.nearestCandidate().type());
                    else assertFalse(r.nearZero().isEmpty());
                }
            }
            var a=planted(95,scale);
            var b=planted(105,-scale);
            var fixed=planted(105,-scale*shift(a,1,Motion.FIXED_IV,0,0).value().greeks().gamma()
                    /shift(b,1,Motion.FIXED_IV,0,0).value().greeks().gamma());
            assertEquals(1,new GammaProfile(List.of(a,fixed),Motion.FIXED_IV,0,0,G).search().confirmedFlip().ratio(),1e-10);
            assertNull(new GammaProfile(List.of(a,b),Motion.FIXED_IV,0,0,
                    new Grid(.94,1.06,25,80,1e-11,.001,25)).search().confirmedFlip());
            assertNull(new GammaProfile(List.of(a,b),Motion.SVI_LOG_MONEYNESS,0,0,G).search().confirmedFlip());
        }
        assertEquals("PARTIAL_DOMAIN",new GammaProfile(List.of(planted(1,1)),Motion.FIXED_IV,0,.2499,G).search().status());
    }

    static final String LEG=SOURCE+"/contracts/0";
    static final String PX=SOURCE+"/basket/members/0/price";
    @Test void comparableWindowsPerVenue() {
        for(var venue:Venue.values()) for(var kind:List.of(Kind.INDEX_FUTURE,Kind.STOCK_FUTURE,Kind.INDEX_OPTION)) {
            boolean opt=kind==Kind.INDEX_OPTION;
            if(venue==Venue.BSE && opt) continue;
            var good=one(venue,kind,opt?Settlement.Purpose.BASE:Settlement.Purpose.DAILY,
                    opt?Method.OPTION_CLOSE:Method.FUTURE_VWAP);
            long value=opt?175:kind==Kind.STOCK_FUTURE?111:25015;
            for(long[] c:new long[][]{{0,0},{99,101*value},{100,100*(value-2)},{101,99*value},
                    {200,100*value},{100,100*value},{200,200*value}}) {
                var v=change(good,x->nodeAt(x,LEG+"/session/venues/0").put("units",c[0]).put("turnover",c[1]));
                var result=first(v);
                if((c[0]==100 && c[1]==100*value)|| c[1]==200*value) assertNotNull(result.result());
                else {
                    assertEquals("CONTRADICTORY_TRADE_WINDOWS",result.status());
                    assertNull(result.comparison());
                    assertEquals(1,replay(v).exchange().statistics().values().iterator().next().excluded());
                }
            }
            assertNotNull(first(change(good,x->nodeAt(x,LEG).remove("session"))).result());
            var pop=new MarketEvidence.Population("day","regular","units","corrected");
            assertEquals("INCOMPATIBLE_TRADE_POPULATION",first(change(good,x->nodeAt(x,LEG+"/window")
                    .set("population",JSON.valueToTree(pop)))).status());
            assertEquals("TRADE_CONFLICT",first(change(good,x->nodeAt(x,LEG+"/window/venues/0")
                    .put("units",0).put("turnover",0))).status());
        }
    }
    @Test void finalPrintClockAndAuction() {
        for(var venue:Venue.values()) {
            var base=single(frame(venue,AT,IndexReplay.Phase.CLOSE,50,0));
            for(int delay:new int[]{-1,0,1}) {
                var job=change(base,x->{
                    var at=delay<0 ? AT.minusSeconds(1) : AT;
                    nodeAt(x,PX).put("value",201).put("time",at.toString())
                            .set("source",JSON.valueToTree(proof("final",AT.plusSeconds(delay))));
                });
                var r=evaluate(job).index();
                if(delay<0) {
                    assertEquals("PREMATURE_FINAL_CLOSE",r.status());
                    assertNull(r.comparison());
                } else assertEquals(24189.75,r.result().value().doubleValue(),1e-9);
            }
            var auction=change(base,x->{
                nodeAt(x,SOURCE+"/session").put("continuousEnd",AT.minusSeconds(2).toString());
                nodeAt(x,PX).put("time",AT.minusSeconds(1).toString());
            });
            assertEquals("PREMATURE_FINAL_CLOSE",evaluate(auction).index().status());
            assertEquals("AUTHORITY_OR_WITHDRAWAL",evaluate(change(base,x->nodeAt(x,PX+"/source")
                    .put("withdrawn",true))).index().status());
            assertEquals("PREMATURE_FINAL_TARGET",evaluate(change(base,x->nodeAt(x,SOURCE+"/published/0")
                    .put("at",AT.minusSeconds(1).toString()))).index().comparison().status());
        }
    }
}
