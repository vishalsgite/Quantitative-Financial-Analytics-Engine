package com.qfae.ingestion.shadow;

import java.time.LocalDate;
import java.util.*;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.AnalyticalRights.*;
import static com.qfae.ingestion.shadow.AnalyticalRights.Action.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static org.junit.jupiter.api.Assertions.*;

class AnalyticalRightsTest {
    static final LocalDate DAY=LocalDate.of(2026,12,1);
    static final Scope PRICE=new Scope("dhan","one","std",id(1),"PRICE");
    static Decision change(int n,Scope scope,Action action,int prior,int known,int from,String generation) {
        return new Decision(id(n),prior==0?null:id(prior),scope,action,T.plusSeconds(known),T.plusSeconds(from),
                T.plusSeconds(120),"test","review","subscription",node(),id(9),"v",generation,DAY,"EXCHANGE",
                "points","NONE","stream",true,false,false,true,true,true,action==RESTORE?"gap-audit":null);
    }
    static AnalyticalRights reload(int known,Decision... events) {
        var wire=HistoryWorker.bytes(new Snapshot("mbdc-authority-v1",List.of(events)));
        return new AnalyticalRights(HistoryWorker.parse(wire,Snapshot.class),T.plusSeconds(known),Set.of("test"),20);
    }
    static String check(AnalyticalRights r,int when,String generation) {
        return r.resolve(PRICE,T.plusSeconds(when),T.plusSeconds(when),id(9),"v",generation,
                DAY,"EXCHANGE","points","NONE","stream").reason();
    }
    @Test void clockCutsAndOwnerReplacement() {
        var g=change(1,PRICE,GRANT,0,0,0,"a");
        for(var reason:List.of(DENIED_806,REVOKE,DENY,OUTAGE,EXPIRED)) {
            var denial=change(2,PRICE,reason,1,20,7,"a");
            var restoration=change(3,PRICE,RESTORE,2,30,25,"b");
            assertNull(check(reload(19,g,denial,restoration),9,"a"));
            assertNull(check(reload(50,g,denial,restoration),6,"a"));
            assertEquals(reason.name(),check(reload(50,g,denial,restoration),11,"b"));
            assertEquals(reason.name(),check(reload(29,g,denial,restoration),27,"b"));
            assertNull(check(reload(31,g,denial,restoration),27,"b"));
            assertEquals("BINDING_MISMATCH",check(reload(31,g,denial,restoration),27,"a"));
            assertEquals("EXPIRED",check(reload(120,g,denial,restoration),27,"b"));
            assertThrows(IllegalArgumentException.class,()->reload(40,g,denial,change(3,PRICE,GRANT,2,30,25,"b")));
            assertThrows(IllegalArgumentException.class,()->reload(40,g,restoration,denial));
        }
    }
    @Test void independentScopesAndConflicts() {
        var g=change(1,PRICE,GRANT,0,0,0,"a");
        for(var s:List.of(new Scope("dhan","two","std",id(1),"PRICE"),
                new Scope("dhan","one","std",id(1),"OI"),new Scope("dhan","one","std",id(2),"PRICE"),
                new Scope("kite","one","std",id(1),"PRICE"),new Scope("dhan","one","depth",id(1),"PRICE"))) {
            assertNull(check(reload(30,g,change(2,s,REVOKE,0,20,7,"a")),21,"a"));
        }
        assertThrows(IllegalArgumentException.class,()->reload(40,g,g));
        assertThrows(IllegalArgumentException.class,()->reload(40,g,change(2,PRICE,DENY,1,22,22,"a"),
                change(3,PRICE,RESTORE,2,21,23,"b")));
        assertEquals("NO_GRANT",check(reload(40),21,"a"));
    }
}
