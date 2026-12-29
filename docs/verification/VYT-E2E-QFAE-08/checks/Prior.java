package com.qfae.ingestion.shadow;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.AdvancedTest.*;
import static com.qfae.ingestion.shadow.Variation.*;
public class Prior {
    public static void main(String[] args) {
        var tracker=new Tracker(RULES);
        State state=null;
        var returns=path(.001,-.001,.001,-.001,.001,-.001);
        for(int i=1;i<=6;i++){
            var m=measure(returns.subList(0,i),RULES,null,null);
            var at=returns.get(i-1).at();
            var move=tracker.add(at,m.volatility());
            state=regime(at,move,m,false,state,RULES);
            System.out.println(i+" "+m.volatility()+" "+move.state()+" "+state.regime());
        }
        for(int middle:List.of(100,101)){
            var job=change(batch(),x->{
                var r=new AdvancedVolatility.Request("demo","ONE_DAY",RULES,null,AdvancedVolatility.Premium.CLOSE,
                        1,.01,3,1000,100,null,List.of(),.1);
                x.set("advanced",HistoryWorker.JSON.valueToTree(r));
                for(int day=0;day<3;day++){
                    String ptr="/slices/"+(8+day)+"/pages/1/";
                    int price=day==0?100:day==1?middle:105;
                    for(String suffix:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle"))
                        nodeAt(x,ptr+suffix).put("low",90).put("high",150).put("close",price);
                }
            });
            var result=replay(job);
            var filtered=new ArrayList<>(result.chains());
            filtered.remove(1);
            var c=AdvancedVolatility.replay(job,result.bars(),filtered,null).contracts().stream()
                    .filter(l->l.option().equals(id(2))).toList();
            System.out.println("day2="+middle+" last="+c.getLast().at()+" prior="+c.getLast().dynamics().baseline());
        }
    }
}
