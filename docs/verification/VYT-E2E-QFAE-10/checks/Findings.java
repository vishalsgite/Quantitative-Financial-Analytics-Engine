package com.qfae.ingestion.shadow;

import java.util.*;
import static com.qfae.ingestion.shadow.ExchangeTest.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.GammaProfile.*;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;

public class Findings {
    public static void main(String[] args) {
        for(double x:new double[]{25000,25050}) for(double vol:new double[]{.16,.15,.17})
            for(double days:new double[]{10,9.8,11}) for(double units:new double[]{65,-65,.065,65000}) {
                var legs=List.of(new Leg(new Input(BLACK_76,false,x,23500,days/365,.06,0),vol,units,null),
                        new Leg(new Input(BLACK_76,true,x,26500,days/365,.06,0),vol,units,null));
                var r=new GammaProfile(legs,Motion.FIXED_IV,0,9./365,new Grid(.94,1.06,25,80,1e-11,.001,900)).search();
                System.out.println("gamma "+x+" "+vol+" "+days+" "+units+" "+r.status()+" "+r.nearest());
            }
        System.out.println("planted "+ExposureTest.roots().roots());
        for(var k:List.of(Kind.INDEX_FUTURE,Kind.INDEX_OPTION)) {
            var j=one(Venue.NSE,k,k==Kind.INDEX_FUTURE?Settlement.Purpose.DAILY:Settlement.Purpose.BASE,
                    k==Kind.INDEX_FUTURE?Method.FUTURE_VWAP:Method.OPTION_CLOSE);
            for(int count:new int[]{100,0,200}) {
                var a=first(change(j,z->{
                    var o=k==Kind.INDEX_OPTION;
                    nodeAt(z,SOURCE+"/contracts/0/session/venues/0").put("units",count).put("turnover",count*(o?173:25012));
                    ((com.fasterxml.jackson.databind.node.ArrayNode)z.at(SOURCE+"/published")).add(
                            HistoryWorker.JSON.valueToTree(target(o?"INDEX_OPTION-BASE":"INDEX_FUTURE-DAILY",AT,o?175:25015.5)));
                }));
                System.out.println("nested "+k+" "+count+" "+a.status()+" "+(a.result()==null?"withheld":a.result().reference()+" "+a.comparison().status()+" "+a.comparison().within()));
            }
        }
        var close=single(frame(Venue.NSE,AT,IndexReplay.Phase.CLOSE,50,0));
        for(int i=0;i<2;i++) {
            var c=evaluate(i==0?close:change(close,x->{
                var prior=AT.minusSeconds(1);
                nodeAt(x,SOURCE+"/basket/members/0/price").put("value",201).put("time",prior.toString())
                        .set("source",HistoryWorker.JSON.valueToTree(proof("early",prior)));
            })).index();
            System.out.println("close "+i+" "+c.status()+" "+(c.result()==null?"withheld":c.result().value()+" "+c.comparison().status()));
        }
    }
}
