package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.JSON;
import static com.qfae.ingestion.shadow.PortfolioTest.*;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;

/** Identical probe for the reviewed package and candidate, with independently invertible tick marks. */
class SharedForwardTest {
    static HistoryBatch sample(int from,int to,double r) {
        int days=10;
        var base=attach(example(days,1,1,0,null,0),request(0));
        return change(base,x->{
            var ps=nodeAt(x,"/portfolio");
            ps.putObject("hedges");
            ps.putArray("scenarios");
            ps.putArray("cuts").add(T.plusSeconds(2*86400+300).toString());
            var defs=ps.putArray("portfolios");
            for(int sign:new int[]{1,-1}) defs.add(JSON.<com.fasterxml.jackson.databind.JsonNode>valueToTree(
                    definition("package"+sign,Portfolio.Template.CUSTOM,order(1,2,sign,300),
                            order(2,3,-sign,300),order(3,1,-sign,25000))));
            nodeAt(x,"/policy").put("model","BLACK_76").put("tolerance",1e-10);
            nodeAt(x,"/policy").set("rate",JSON.valueToTree(curve(com.qfae.pricing.service.DatedCarry.Kind.RATE,r)));
            int[] level={from,to,25000};
            for(int i=1;i<=3;i++) for(int d=0;d<3;d++) {
                double v=level[d];
                if(i>1) v=Math.rint(20*BlackScholesFormula.prepare(new BlackScholesFormula.Input(
                        BLACK_76,i==2,v,25000,(days-1-d)/365.,r,0)).price(.24))/20;
                var path="/slices/"+(i*days+d)+"/pages/1/";
                for(var part:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle"))
                    for(var key:List.of("open","high","low","close")) nodeAt(x,path+part).put(key,v);
            }
        });
    }
    @org.junit.jupiter.api.Test void commonForward() {
        for(int f:new int[]{24000,26000,25000}) for(int change:new int[]{-240,240}) {
            var j=sample(f,f+change,0);
            for(var rule:PortfolioHistory.Convention.values()) {
                var r=replay(change(j,x->x.put("historyShock",rule.name()))).portfolio();
                for(var c:r.results()) {
                    var h=c.history();
                    org.junit.jupiter.api.Assertions.assertEquals(2,h.replayedShocks().observations());
                    org.junit.jupiter.api.Assertions.assertEquals(0,h.replayedShocks().loss().historicalVar(),1e-5);
                    org.junit.jupiter.api.Assertions.assertEquals(0,h.replayedShocks().loss().expectedShortfall(),1e-5);
                    var v=h.intervals().getFirst();
                    org.junit.jupiter.api.Assertions.assertEquals(1,v.shifts().size());
                    org.junit.jupiter.api.Assertions.assertEquals(0,v.markChange(),1e-8);
                    org.junit.jupiter.api.Assertions.assertEquals(0,v.shock(),1e-5);
                    double dx=switch(rule) {
                        case LOG_RETURN,RELATIVE -> 25000.*change/f;
                        default -> change;
                    };
                    org.junit.jupiter.api.Assertions.assertEquals(25000+dx,v.shifts().getFirst().level(),1e-8);
                }
            }
        }
    }
    @org.junit.jupiter.api.Test void discountAndExpiry() {
        var c=replay(sample(24000,24240,.06)).portfolio().results();
        var x=c.getFirst().history().intervals().getFirst().shock();
        org.junit.jupiter.api.Assertions.assertEquals(-x,c.getLast().history().intervals().getFirst().shock(),1e-7);
        // Independently rounded CE and PE premiums leave a small IV mismatch.
        org.junit.jupiter.api.Assertions.assertEquals(65*240*Math.expm1(-.06*6/365),x,65*.15);
        var original=job(0,null);
        var fixed=replay(change(original,o->nodeAt(o,"/policy").put("model","BLACK_76"))).portfolio();
        org.junit.jupiter.api.Assertions.assertEquals(2,cut(fixed,"calendar",C).history().intervals().getLast().shifts().size());
        org.junit.jupiter.api.Assertions.assertEquals(1,cut(fixed,"shared",C).history().intervals().getLast().shifts().size());
        org.junit.jupiter.api.Assertions.assertEquals(2,cut(replay(original).portfolio(),"shared",C).history().intervals().getLast().shifts().size());
    }
}
