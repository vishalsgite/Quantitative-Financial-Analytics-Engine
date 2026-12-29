package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ArrayNode;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static org.junit.jupiter.api.Assertions.*;

/** Destructive changes below are made to separate in-memory synthetic captures. */
public class Causality {
    static HistoryBatch daily(int n) {
        return change(StudyTest.enable(example(n,0,1,0,null,37)),x->{
            var p=nodeAt(x,"/analytics");
            p.putArray("frames").add("ONE_DAY");
            p.put("cadence",1);
        });
    }
    static HistoryBatch changeClose(HistoryBatch job,int day) {
        return change(job,x->{
            String base="/slices/"+day+"/pages/1/";
            for(String path:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle")) {
                var row=nodeAt(x,base+path);
                for(String field:List.of("open","high","low","close")) row.put(field,row.get(field).asInt()+20);
            }
        });
    }
    public static void main(String[] ignored) {
        var job=daily(41);
        var base=replay(job).analytics();
        var later=replay(changeClose(job,40)).analytics();
        var prefix=replay(daily(40)).analytics();
        var corrected=replay(changeClose(job,2)).analytics();
        int pairs=0,estimates=0;
        for(int i=0;i<40;i++) {
            assertEquals(prefix.intervals().get(i).technical(),base.intervals().get(i).technical());
            assertEquals(base.intervals().get(i),later.intervals().get(i));
        }
        for(var r:base.relationships()) if(r.end().isBefore(job.market()) && r.rolling()!=null) {
            assertTrue(later.relationships().contains(r));
            pairs++;
            if(r.tests()!=null && r.tests().x()!=null) estimates++;
        }
        assertTrue(pairs>0 && estimates>0);
        var end=base.intervals().get(40);
        assertNotEquals(end,later.intervals().get(40));
        assertEquals(end.technical().values().get("sma"),corrected.intervals().get(40).technical().values().get("sma"));
        assertNotEquals(base.intervals().get(14).technical().values().get("ema"),
                corrected.intervals().get(14).technical().values().get("ema"));
        var lost=replay(change(job,x->nodeAt(x,"/slices/10/pages/0/proofs/1/decision").remove("eligibleCandle"))).analytics();
        assertNull(lost.intervals().get(10).technical());
        assertEquals(1,lost.intervals().get(11).technical().samples());
        assertNull(lost.intervals().get(11).technical().action().change());
        var synthetic=StudyTest.job(0,null);
        var original=replay(synthetic).analytics();
        var shuffled=change(synthetic,x->{
            for(String key:List.of("synthetic","prints")) {
                var list=(ArrayNode)x.at("/tape/lanes/0/"+key);
                var entry=list.get(0).deepCopy();
                list.add(list.remove(0));
                list.add(entry);
            }
        });
        assertArrayEquals(HistoryWorker.bytes(original),HistoryWorker.bytes(replay(shuffled).analytics()));
        System.out.println("prefix and future mutation: 40 spot endpoints, "+pairs+" paired cuts, "+estimates+" fitted cuts");
        System.out.println("recursive correction, missing authority, reordered duplicate quote and transaction: passed");
    }
}
