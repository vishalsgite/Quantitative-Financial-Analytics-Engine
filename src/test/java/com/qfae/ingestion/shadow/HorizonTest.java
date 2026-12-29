package com.qfae.ingestion.shadow;

import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.JSON;
import static org.junit.jupiter.api.Assertions.*;

class HorizonTest {
    static HistoryBatch series(HistoryBatch input,String frame,int window) {
        var request=new AdvancedVolatility.Request("test",frame,AdvancedTest.RULES,null,
                AdvancedVolatility.Premium.CLOSE,1,.01,5,1000,500,null,List.of(),.01);
        return change(input,x->{
            x.set("advanced",JSON.valueToTree(request));
            nodeAt(x,"/advanced/rules").put("window",window);
        });
    }
    static void price(com.fasterxml.jackson.databind.node.ObjectNode x,int slice,int j,double price) {
        String ptr="/slices/"+slice+"/pages/"+(j/3)+"/";
        for(var key:List.of("response/page/items/"+(j%3),"proofs/"+(j%3)+"/archive","proofs/"+(j%3)+"/decision/eligibleCandle"))
            nodeAt(x,ptr+key).put("high",50000).put("low",.01).put("close",price);
    }

    @Test void growingIntegratedPrefixIsNotExpansion() {
        var job=series(example(9,0,0,0,null,0),"ONE_DAY",64);
        job=change(job,x->{ for(int i=0;i<9;i++) price(x,i,4,25000*Math.exp(.001*(i%2))); });
        var path=replay(job).volatility().path();
        for(int i=1;i<9;i++) {
            var p=path.get(i);
            assertEquals(i*1e-6,p.sample().rv(),1e-16);
            assertEquals("WINDOW_FILL",p.realized().state());
            assertEquals("UNKNOWN",p.regime().regime());
        }
        var ready=series(job,"ONE_DAY",4);
        var last=replay(ready).volatility().path().getLast();
        assertEquals("UNCHANGED",last.realized().state());
        assertEquals("NORMAL",last.regime().regime());
        var jump=change(ready,x->price(x,8,4,30000));
        assertEquals("EXTREME",replay(jump).volatility().path().getLast().regime().regime());
        var fall=change(ready,x->price(x,3,4,30000));
        assertEquals("CONTRACTION",replay(fall).volatility().path().getLast().realized().state());
        var gap=change(ready,x->nodeAt(x,"/slices/5/pages/1/proofs/1").put("scope","UNVERIFIED_V1"));
        assertEquals("WINDOW_FILL",replay(gap).volatility().path().getLast().realized().state());
        var flat=series(example(3,0,0,0,null,-1),"ONE_MINUTE",3);
        var state=replay(flat).volatility();
        assertEquals(state,replay(flat).volatility());
        for(int i:List.of(0,5,10)) {
            assertEquals("WINDOW_FILL",state.path().get(i).realized().state());
            assertEquals(0,state.path().get(i+4).sample().rv());
            assertEquals("NORMAL",state.path().get(i+4).regime().regime());
        }
    }

    @Test void dailyMissingFailureAndRestoredRevision() {
        for(int middle:List.of(100,101,40000)) {
            var job=change(series(batch(),"ONE_DAY",4),x->{
                price(x,8,4,100);price(x,9,4,middle);price(x,10,4,105);
            });
            var data=replay(job);
            var chain=new ArrayList<>(data.chains());
            chain.remove(1);
            var missing=AdvancedVolatility.replay(job,data.bars(),chain,null);
            var last=missing.contracts().stream().filter(a->a.option().equals(id(2))).toList().getLast();
            assertNull(last.dynamics().baseline());
            assertNull(last.attribution());
            assertNull(last.priorRevision());
            var full=data.volatility().contracts().stream().filter(a->a.option().equals(id(2))).toList();
            if(middle==40000) {
                assertEquals(2,full.size());
                assertNull(full.getLast().dynamics().change());
            } else {
                assertEquals(full.get(1).bar(),full.getLast().priorRevision());
                assertNotNull(full.getLast().dynamics().acceleration());
            }
            for(boolean denied:List.of(true,false)) {
                var withheld=change(job,x->{
                    if(denied) nodeAt(x,"/slices/9/pages/0/proofs/0").put("scope","UNVERIFIED_V1");
                    else nodeAt(x,"/slices/9").put("feedGeneration","replaced");
                });
                var c=replay(withheld).volatility().contracts().stream().filter(a->a.option().equals(id(2))).toList();
                assertNull(c.getLast().attribution());
                assertNull(c.getLast().dynamics().acceleration());
            }
        }
    }

    @Test void onlyAdjacentCalendarSessionsAndMatchingTerms() {
        var result=replay(batch());
        var days=result.bars().stream().filter(b->b.frame().equals("ONE_DAY") && b.contract().canonicalId().equals(id(2))).toList();
        var a=days.getFirst();
        var b=days.get(1);
        var later=b.session().plusSeconds(3*86400);
        var moved=new HistoryAnalytics.Bucket(b.contract(),b.expiry(),b.source(),b.frame(),later,later,later.plusSeconds(300),
                b.expected(),b.present(),b.id(),b.records(),null,b.open(),b.high(),b.low(),b.close(),b.volume(),
                b.counter(),b.oi(),b.previousClose(),b.oiChange(),b.volumeStatus(),b.origin());
        var calendar=new TreeSet<>(List.of(a.session(),later));
        assertTrue(AdvancedVolatility.adjacent(moved,a,Map.of("NFO",calendar)));
        calendar.add(b.session());
        assertFalse(AdvancedVolatility.adjacent(moved,a,Map.of("NFO",calendar)));
        assertFalse(AdvancedVolatility.adjacent(moved,days.get(2),Map.of("NFO",calendar)));
    }
}
