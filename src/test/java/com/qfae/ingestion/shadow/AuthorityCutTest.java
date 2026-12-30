package com.qfae.ingestion.shadow;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.AnalyticalRights.*;
import static com.qfae.ingestion.shadow.AnalyticalRights.Action.*;
import static com.qfae.ingestion.shadow.AnalyticalRightsTest.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static org.junit.jupiter.api.Assertions.*;

class AuthorityCutTest {
    static final Instant CUT=T.plusSeconds(10);
    static final Decision GRANTED=change(1,PRICE,GRANT,0,0,0,"a");
    static String reason(AnalyticalRights r,Instant at,Instant cut) {
        return r.point(PRICE,at,cut,id(9),"v","a",DAY,"EXCHANGE","points","NONE","stream").reason();
    }
    @Test void selectionAndCandleHaveDifferentRightEdges() {
        for(var action:List.of(DENY,DENIED_806,OUTAGE,EXPIRED,REVOKE)) {
            var denial=change(2,PRICE,action,1,20,10,"a");
            var r=reload(20,GRANTED,denial);
            var quote=CUT.minusSeconds(1);
            assertNull(reason(reload(19,GRANTED,denial),quote,CUT));
            assertNull(reason(r,quote,CUT.minusNanos(1)));
            assertEquals(action.name(),reason(r,quote,CUT));
            assertEquals(action.name(),reason(r,CUT,CUT));
            assertEquals(action.name(),reason(r,quote,CUT.plusNanos(1)));
            assertEquals("FUTURE_OBSERVATION",reason(r,CUT.plusNanos(1),CUT));
            assertNull(r.resolve(PRICE,quote,CUT,id(9),"v","a",DAY,"EXCHANGE","points","NONE","stream").reason());
            assertEquals(action.name(),r.resolve(PRICE,quote,CUT.plusNanos(1),id(9),"v","a",DAY,"EXCHANGE",
                    "points","NONE","stream").reason());
        }
    }
    @Test void supersessionRequiresCoverageAndPostGapObservation() {
        var quote=CUT.minusSeconds(1);
        var r=reload(25,GRANTED,change(2,PRICE,REVOKE,1,20,10,"a"),change(3,PRICE,RESTORE,2,25,15,"a"));
        assertEquals("AUTHORITY_CHANGED",reason(r,quote,CUT.plusSeconds(5)));
        assertNull(reason(r,CUT.plusSeconds(5),CUT.plusSeconds(5)));
        var rollover=reload(25,GRANTED,change(2,PRICE,GRANT,1,21,10,"b"));
        assertEquals("AUTHORITY_CHANGED",reason(rollover,quote,CUT));
        assertEquals("BINDING_MISMATCH",reason(rollover,CUT,CUT));
        assertEquals(CUT.plusNanos(1000),SourceLedger.ceiling(CUT.plusNanos(1)).toInstant());
        assertEquals(CUT,SourceLedger.ceiling(CUT.minusNanos(1)).toInstant());
    }
}
