package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static org.junit.jupiter.api.Assertions.*;

class Reproduce {
    static void field(ObjectNode tree,int slice,int row,String name,long value) {
        String page="/slices/"+slice+"/pages/"+row/3+"/";
        int i=row%3;
        for(var path:List.of("response/page/items/"+i,"proofs/"+i+"/archive","proofs/"+i+"/decision/eligibleCandle"))
            nodeAt(tree,page+path).put(name,value);
    }
    static HistoryBatch sample(int counter,boolean limited) {
        return change(PositioningTest.enable(example(4,1,2,0,null,0),"ONE_MINUTE"),v->{
            nodeAt(v,"/slices/4").put("volume","SESSION_COUNTER");
            nodeAt(v,"/policy/units/0").put("unit","UNDERLYING_UNITS");
            if(limited) nodeAt(v,"/policy/positioning/volumeUnits/0").put("effectiveTo",T.plusSeconds(60).toString());
            for(int i=0;i<2;i++) {
                field(v,4,i,"openInterest",100+i*10);
                field(v,4,i,"volume",i==0 ? counter : 110);
                for(var name:List.of("open","close","low","high")) field(v,4,i,name,101+i);
            }
        });
    }
    static HistoryAnalytics.Bucket bar(HistoryBatch job,int instrument,int minute) {
        return replay(job).bars().stream().filter(b->b.contract().canonicalId().equals(id(instrument))
                && b.start().equals(T.plusSeconds(60L*minute)) && "ONE_MINUTE".equals(b.frame())).findFirst().orElseThrow();
    }
    static HistoryBatch denied() {
        return change(sample(100,false),v->{
            nodeAt(v,"/slices/16").put("volume","SESSION_COUNTER");
            for(int i:List.of(4,16)) nodeAt(v,"/slices/"+i+"/pages/0/proofs/0").put("scope","UNVERIFIED_V1");
        });
    }
    public static void main(String[] args) {
        var a=bar(denied(),1,0);
        var b=bar(denied(),4,0);
        var x=bar(sample(100,false),1,1);
        var y=bar(sample(95,false),1,1);
        var second=replay(sample(100,true)).positioning().cuts().get(1).instruments().getFirst();
        System.out.println("denied "+a.reason()+" "+a.id()+" "+b.id()+"\nvolumes "+x.volume()+" "+y.volume()+
                " revisions "+x.id()+" "+y.id()+"\nOI "+second.movement()+" volume="+second.mark().interval());
    }
}
