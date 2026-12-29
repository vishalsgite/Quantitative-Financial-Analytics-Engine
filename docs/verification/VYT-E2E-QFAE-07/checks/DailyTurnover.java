package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.MarketTape.*;
import static org.junit.jupiter.api.Assertions.*;

/** Recheck the standard daily contribution separately from the first to last trade variant. */
public class DailyTurnover {
    public static void main(String[] args) {
        var job=PositioningTest.matched();
        var x=MicroTest.lane(job,1,5,false);
        var a=x.open().plusSeconds(61);
        var b=x.close().minusSeconds(1);
        var prints=List.of(new TradeFlow.Print("a",1,a,a,BigDecimal.valueOf(25001),100,1),
                new TradeFlow.Print("b",2,b,b,BigDecimal.valueOf(25032),200,-1));
        var lane=new Lane(x.source(),x.open(),x.close(),5,true,null,List.of(),x.synthetic(),prints,true);
        var attached=change(job,v->v.set("tape",JSON.valueToTree(new Input(MicroTest.RULES,List.of(lane)))));
        var trades=replay(attached).liquidity().series().getFirst().trades();
        double cash=25001*100+25032*200;
        assertEquals(cash,trades.turnoverInr().doubleValue());
        assertEquals(5/(25027*cash),trades.sessionAmihud(),1e-22);
        assertEquals(31/(25001*cash),trades.intradayAmihud(),1e-22);
        assertNull(trades.classified().getLast().evaluationOnly());
        assertEquals(-100,trades.exactCvd());
        System.out.println("daily="+trades.sessionAmihud()+" intraday="+trades.intradayAmihud());
    }
}
