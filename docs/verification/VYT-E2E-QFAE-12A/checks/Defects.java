package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.PortfolioTest.*;

public class Defects {
    static HistoryBatch settled(int count) {
        return change(ResearchTest.job(0,null),x->{
            var p=nodeAt(x,"/portfolio");
            p.putArray("cuts").add(END.toString());
            p.putObject("hedges");
            p.putArray("portfolios").add(JSON.<JsonNode>valueToTree(
                    definition("expired",Portfolio.Template.CALL,order(1,2,1,150)))).add(JSON.<JsonNode>valueToTree(
                    definition("combo",Portfolio.Template.CALL_CALENDAR,order(1,2,-1,150),order(2,17,1,300))));
            var paths=p.putArray("scenarios");
            for(int i=0;i<count;i++) paths.add(JSON.<JsonNode>valueToTree(path("path"+i,60,i,0,GammaProfile.Motion.FIXED_IV,Map.of())));
            nodeAt(x,"/research").putArray("cuts").add(END.toString());
        });
    }
    static HistoryBatch law(boolean extra) {
        var research=ResearchTest.job(0,null).research();
        return change(SharedForwardTest.sample(24000,24240,0),x->{
            var p=nodeAt(x,"/portfolio");
            p.putArray("portfolios").add(JSON.<JsonNode>valueToTree(definition("single",Portfolio.Template.CALL,order(1,2,1,300))));
            p.putArray("scenarios").add(JSON.<JsonNode>valueToTree(path("down",0,0,-.08,GammaProfile.Motion.FIXED_IV,Map.of())));
            nodeAt(p,"/scenarios/0").put("rate",0);
            x.set("research",JSON.valueToTree(research));
            var r=nodeAt(x,"/research");
            r.putArray("cuts").add(p.at("/cuts/0"));
            r.putArray("families").add("MERTON");
            r.putArray("stress").add("MERTON");
            r.remove("validation");
            var q=nodeAt(r,"/law");
            q.remove("kou"); q.remove("sabr");
            if(extra) nodeAt(q,"/heston").put("v0",.0025);
            else q.remove("heston");
        });
    }
    public static void main(String[] args) {
        for(int count:new int[]{0,1,4}) try {
            var c=replay(settled(count));
            System.out.println("settled "+count+" "+c.portfolio().results().stream().map(v->v.status()).toList()+" packages="+c.research().cuts().getFirst().packages().size());
        } catch(Exception e) {System.out.println("settled "+count+" "+e+" "+Arrays.stream(e.getStackTrace()).filter(a->a.getClassName().endsWith("ResearchPortfolio")).findFirst());}
        for(boolean h:List.of(false,true)) {
            var r=replay(law(h));
            System.out.println("Heston present="+h+" "+r.research().cuts().getFirst().packages().getFirst().stresses().getLast());
        }
    }
}
