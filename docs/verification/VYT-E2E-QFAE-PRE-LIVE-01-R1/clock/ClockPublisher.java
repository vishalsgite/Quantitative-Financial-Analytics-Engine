package com.marketdata.historical.qualified;
import com.marketdata.observation.*;
import com.marketdata.observation.MarketObservation.*;
import com.marketdata.historical.qualified.AnalyticalJournal.Observation;
import static com.marketdata.historical.qualified.AnalyticalJournal.JSON;
import java.nio.file.*;
import java.math.*;
import java.time.*;
import java.util.*;

public class ClockPublisher {
    public static void main(String[] args) throws Exception {
        var dir=Path.of("local");
        var pin=Files.readAllLines(Path.of("publish.log")).stream().filter(r->r.startsWith("L5 ")).findFirst().orElseThrow().split(" ")[1];
        var inputs=JSON.readTree(dir.resolve(pin+".json").toFile()).get("observations");
        var base=new ArrayList<Observation>();
        for(var x:inputs)base.add(JSON.treeToValue(x,Observation.class));
        var journal=new AnalyticalJournal(dir,4000000,Set.of("fixture"));
        for(String variant:List.of("A","AB","ABC","BAC","BCA","CAB","CBA","ACB","ABBC","ABF","ACA","ABD","ABE","ACG","ABCW","ABO","ABK","AC","B","N","NB","X","AX")){
            var items=new ArrayList<>(base);
            var orig=items.removeLast();
            var s=orig.source().scope();
            var anchor=orig.source().clocks().exchange();
            for(char k:variant.toCharArray()){
                int frame=switch(k){case 'A'->12; case 'B','D','E','F'->13; case 'C','K','O'->14; default->15;};
                int delta=switch(k){case 'B','E','W'->-1; case 'C','G'->1;case 'F'->2;default->0;};
                var at=anchor.plusSeconds(delta);
                var receipt=anchor.plusSeconds(Math.max(0,delta));
                int value=k=='A'?100:k=='B'?99:k=='C'?102:103;
                Delivery prior=null;
                Kind kind=Kind.LAST_PRICE;
                Map<MarketObservation.Field,Value> fields=Map.of(Field.PRICE,new Scalar(BigDecimal.valueOf(value)));
                if(k=='O'){kind=Kind.OI_ONLY;fields=Map.of(Field.OI,new Scalar(BigDecimal.valueOf(7)));}

                if(k=='K'){kind=Kind.DEPTH;fields=Map.of(Field.BIDS,orig.source().fields().get(Field.BIDS),Field.ASKS,orig.source().fields().get(Field.ASKS));}
                var scope=s;
                if(k=='N'){
                    scope=new Scope(s.provider(),new UUID(42,8877),s.venue(),s.segment(),s.securityId(),s.canonical(),s.master(),s.session(),s.role());
                    frame=1; at=receipt=anchor;
                }
                if(k=='W'){kind=Kind.WITHDRAWAL;fields=Map.of(Field.PRICE,new Missing(Presence.WITHDRAWN,"test"));prior=orig.source().delivery();receipt=anchor.plusSeconds(1);}
                var message=new MarketObservation(scope,new Delivery(scope.provider(),scope.generation(),frame,0,0),kind,"synthetic",
                    new Clocks(receipt,receipt,at,null,at),fields,prior);
                items.add(new Observation(k=='X'?"alternate":"acct","standard","references","source",message));
            }
            System.out.println(variant+" "+journal.capture(items,32));
        }
    }
}
