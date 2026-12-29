package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static org.junit.jupiter.api.Assertions.*;

class ContinuityTest {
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
    @Test void logicalAndDirectDependencyRevisions() {
        var a=bar(denied(),1,0);
        var b=bar(denied(),4,0);
        assertEquals("CANDLE_AUTHORITY_MISSING",a.reason());
        assertNotEquals(a.id(),b.id());
        assertNotEquals(a.origin().logical(),b.origin().logical());
        var job=sample(100,false);
        var x=bar(job,1,1);
        var y=bar(sample(95,false),1,1);
        assertEquals(10,x.volume());
        assertEquals(15,y.volume());
        assertEquals(x.origin().logical(),y.origin().logical());
        assertNotEquals(x.id(),y.id());
        assertEquals(bar(job,1,2).id(),bar(sample(95,false),1,2).id());
        for(var name:List.of("openInterest","close")) {
            var corrected=change(job,v->{field(v,4,0,"high",102); field(v,4,0,name,102);});
            assertNotEquals(x.id(),bar(corrected,1,1).id());
        }
        var other=change(job,v->nodeAt(v,"/slices/4").put("feedGeneration","new"));
        assertNotEquals(x.id(),bar(other,1,1).id());
        assertEquals(x.origin().logical(),bar(other,1,1).origin().logical());
        assertEquals(x,bar(job,1,1));
    }

    @Test void independentProofLossAndRecovery() {
        var cut=replay(sample(100,true)).positioning().cuts().get(1).instruments().getFirst();
        assertNull(cut.mark().interval());
        assertEquals(10,cut.movement().unitsChange().longValueExact());
        assertEquals(10/60d,cut.movement().unitsPerSecond());
        assertEquals("LONG_BUILDUP_PROXY",cut.movement().classification());
        for(var path:List.of("/policy/units","/policy/positioning/volumeUnits")) {
            var job=change(sample(100,false),v->{
                var proofs=(com.fasterxml.jackson.databind.node.ArrayNode)v.at(path);
                var later=proofs.get(0).deepCopy();
                ((ObjectNode)later).put("effectiveFrom",T.plusSeconds(120).toString());
                ((ObjectNode)proofs.get(0)).put("effectiveTo",T.plusSeconds(60).toString());
                proofs.add((com.fasterxml.jackson.databind.JsonNode)later);
            });
            var cuts=replay(job).positioning().cuts();
            var row=cuts.get(1).instruments().getFirst();
            assertEquals(1,row.movement().points().intValueExact());
            if(path.endsWith("/units")) {
                assertNull(row.units());
                assertNotNull(row.mark().interval());
                assertNotNull(row.activity().volumeAcceleration());
                assertNull(cuts.get(2).instruments().getFirst().movement().unitsChange());
            } else assertNull(row.mark().interval());
            assertNotNull(cuts.get(3).instruments().getFirst().movement().unitsChange());
        }
    }
}
