package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.SpecialistSessionTest.*;
import static org.junit.jupiter.api.Assertions.*;

class RedeliveryTest {
    static final Instant T = END.minusSeconds(10);
    static DhanReference.Captured item(int capacity, boolean bid, int frame, int received, int seen, int count) {
        var doc = side(bid,count).put("product","DEPTH_"+capacity+"_"+(bid?"BID":"ASK"))
                .put("delivery",SOURCE+"/"+frame+"/"+(bid?1:2)).put("receipt",T.plusMillis(received).toString());
        ((ObjectNode)doc.get("data")).put("capacity",capacity).put("staleAt",T.plusSeconds(2).toString());
        return new DhanReference.Captured(capture(doc).observation(),T.plusMillis(seen));
    }

    static Optional<ProviderFields.Fact> select(List<DhanReference.Captured> seq,int cap,int market,int knowledge) {
        var link = new ProviderFields.Link(UUID.fromString(KEY),new UUID(5,6),2,SOURCE,
                "NSE","NSE_FNO",101,"ROOT",ProviderPolicyTest.B,T,END,T);
        return ProviderFields.specialist(seq,link,cap,T.plusMillis(market),T.plusMillis(knowledge),
                Duration.ofSeconds(1),ProviderPolicyTest.policy(ProviderPolicy.Mode.DHAN_ONLY));
    }

    static Map<Long,Integer> permutations(int cap,boolean bid,int knowledge) {
        var data=List.of(item(cap,bid,1,0,10,3),item(cap,!bid,1,0,20,2),item(cap,bid,1,0,900,3));
        var times=new TreeMap<Long,Integer>();
        for(int i=0;i<3;i++) for(int j=0;j<3;j++) if(i!=j) {
            var fact=select(List.of(data.get(i),data.get(j),data.get(3-i-j)),cap,0,knowledge).orElseThrow();
            assertFalse(fact.continuous());
            assertEquals(ProviderFields.Origin.DHAN_REFERENCE,fact.source().origin());
            times.merge(Duration.between(T,fact.known()).toMillis(),1,Integer::sum);
        }
        return times;
    }

    public static void main(String[] args) {
        for(int n:List.of(20,200)) System.out.println(n+" "+permutations(n,true,1000));
    }

    @Test void allOrdersUseEarliestAttestedReceiptOnBothSides() {
        for(int n:List.of(20,200)) for(boolean bid:List.of(true,false)) for(int at:List.of(20,899,900,1000))
            assertEquals(Map.of(20L,6),permutations(n,bid,at));
    }

    @Test void restartReplacementsConflictsAndNoBackdating() throws Exception {
        for(int n:List.of(20,200)) {
            var a=item(n,false,1,0,20,2);
            var b=item(n,true,1,0,900,3);
            var many=List.of(b,a,item(n,true,1,0,40,3),item(n,true,1,0,70,3));
            assertTrue(select(many,n,0,39).isEmpty());
            assertEquals(T.plusMillis(900), select(List.of(b,a),n,0,900).orElseThrow().known());
            var json=ShadowFoundationTest.JSON;
            var replay=json.readValue(json.writeValueAsBytes(many),DhanReference.Captured[].class);
            assertEquals(T.plusMillis(40),select(Arrays.asList(replay),n,0,950).orElseThrow().known());
            assertTrue(select(many,n,2000,2000).isEmpty());
            var replacement=item(n,true,2,300,400,1);
            assertEquals(T.plusMillis(400),select(List.of(b,a,replacement),n,350,900).orElseThrow().known());
            var conflict=List.of(b,a,item(n,true,1,0,20,2));
            assertTrue(select(conflict,n,0,899).isPresent());
            assertThrows(IllegalArgumentException.class,()->select(conflict,n,0,900));
            assertThrows(IllegalArgumentException.class,()->DhanReference.specialist(many,new UUID(1,4),
                    n,T,T.plusSeconds(1),Duration.ZERO));
        }
    }
}
