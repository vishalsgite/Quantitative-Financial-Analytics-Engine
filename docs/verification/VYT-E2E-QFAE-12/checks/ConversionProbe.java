package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.BlackScholesFormula;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.JSON;
import static com.qfae.ingestion.shadow.PortfolioTest.*;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;

/** Identical probe for the reviewed package and candidate, with independently invertible tick marks. */
public class ConversionProbe {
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
    public static void main(String[] args) {
        for(int level:new int[]{24000,26000,25000}) for(int change:new int[]{240,-240}) {
            var r=replay(sample(level,level+change,0)).portfolio();
            for(var c:r.results()) {
                var a=c.history().intervals().getFirst();
                System.out.printf(Locale.ROOT,"%d %d %s marked=%.4f shock=%.9f%n",level,level+change,c.strategy(),a.markChange(),a.shock());
            }
        }
    }
}
