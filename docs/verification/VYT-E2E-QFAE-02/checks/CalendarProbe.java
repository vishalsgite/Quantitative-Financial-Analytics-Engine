package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.ContractDayTest.contract;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.UUID;

/** Synthetic notices only. Neither these dates nor these hours populate the operational calendar. */
public final class CalendarProbe {
    static final ZoneId IST = ZoneId.of("Asia/Kolkata");
    static final Instant START = Instant.parse("2026-12-01T03:00:00Z");
    static final Instant CUT = Instant.parse("2026-12-15T04:00:00Z");
    static final Instant NOTICE = CUT.plusSeconds(10);
    static final Instant WEEK = Instant.parse("2026-12-22T10:00:00Z");
    static final Instant REVISED = Instant.parse("2026-12-21T09:30:00Z");
    static final Instant MONTH = Instant.parse("2026-12-29T10:00:00Z");

    static ContractDay day(Binding b, Instant open, Instant close, Instant received,
                           ContractDay.ExceptionWindow... exceptions) {
        boolean trading = !open.equals(close);
        var hours = new ContractDay.Hours(open.atZone(IST).toLocalDate(),trading);
        return new ContractDay(received,received,new ContractDay.Schedule(b.canonicalId(),b.providerToken(),
                b.expiry(),"OPTION","calendar-" + received,hours,open,close,
                trading ? close.minusSeconds(600) : null,trading ? close : null,
                "NOT_APPLICABLE",null,null,null,List.of(exceptions)));
    }

    static ReferenceSnapshot snapshot(String generation, Instant weekly, Instant known) {
        var spot = contract(SPOT,Product.SPOT,null);
        var w = contract(CALL,Product.OPTION,weekly.atZone(IST).toLocalDate());
        var m = contract(PUT,Product.OPTION,MONTH.atZone(IST).toLocalDate());
        var open = CUT.minusSeconds(900);
        var end = CUT.plusSeconds(21600);
        var pause = new ContractDay.ExceptionWindow(new UUID(34,1),"RESUME",CUT.minusSeconds(20),
                CUT.plusSeconds(2),NOTICE);
        return new ReferenceSnapshot(new ReferenceSnapshot.Manifest(generation,List.of(
                new ReferenceSnapshot.Entry(spot,START,null,START,null),
                new ReferenceSnapshot.Entry(w,START,null,known,weekly),
                new ReferenceSnapshot.Entry(m,START,null,START,MONTH)),List.of(),List.of(
                day(w,open,end,known),day(m,open,end,START),day(m,open,end.plusSeconds(900),NOTICE,pause),
                day(w,weekly.minusSeconds(12000),weekly,known),
                day(m,REVISED.minusSeconds(12000),REVISED.plusSeconds(2700),known),
                day(m,WEEK,WEEK,known),
                day(m,WEEK.plusSeconds(86400),WEEK.plusSeconds(90000),known),
                day(m,MONTH.minusSeconds(12000),MONTH,known))));
    }

    static List<Binding> members(ReferenceSnapshot ref, Instant expiry, Instant knowledge) {
        var carry = new ChainCut.Carry(.04,.01,"sample-rate","sample-dividend",START,MONTH,START);
        var cut = new ChainCut("calendar",SPOT,"NSE","NFO",expiry,CUT,knowledge,
                knowledge.plusSeconds(25),ref.generation(),carry);
        return ref.cohort(cut,Product.OPTION);
    }

    public static void main(String[] args) {
        var original = snapshot("original",WEEK,START);
        var replacement = snapshot("replacement",REVISED,NOTICE);
        var before = members(original,WEEK,CUT);
        assertEquals(List.of(CALL),before.stream().map(Binding::canonicalId).toList());
        assertTrue(members(replacement,REVISED,NOTICE.minusNanos(1)).isEmpty());
        assertTrue(members(replacement,WEEK,NOTICE).isEmpty());
        var weekly = members(replacement,REVISED,NOTICE).getFirst();
        var monthly = members(replacement,MONTH,NOTICE).getFirst();
        assertNotEquals(before.getFirst().expiry(),weekly.expiry());
        assertEquals(before,members(original,WEEK,CUT));
        assertTrue(replacement.sameSession(monthly,CUT,CUT,NOTICE.minusNanos(1)));
        assertFalse(replacement.sameSession(monthly,CUT,CUT,NOTICE));
        assertTrue(replacement.sameSession(monthly,CUT.plusSeconds(2),CUT.plusSeconds(2),NOTICE));
        var extension = CUT.plusSeconds(22200);
        assertFalse(replacement.sameSession(monthly,extension,extension,CUT));
        assertTrue(replacement.sameSession(monthly,extension,extension,NOTICE));
        assertFalse(replacement.sameSession(monthly,WEEK,WEEK,WEEK));
        var special = WEEK.plusSeconds(86400);
        assertTrue(replacement.sameSession(monthly,special,special.plusSeconds(3600).minusNanos(1),special));
        assertFalse(replacement.sameSession(monthly,special,special.plusSeconds(3600),special));
        for (var expiry : List.of(REVISED,MONTH)) {
            var b = expiry.equals(MONTH) ? monthly : weekly;
            var last = expiry.minusNanos(1);
            var r = replacement.resolve(b.canonicalId(),"kite",b.providerToken(),last,last);
            assertEquals(Reason.ACCEPTED,r.reason());
            assertEquals(expiry,r.expiresAt());
            assertEquals(Reason.EXPIRED,replacement.resolve(b.canonicalId(),"kite",b.providerToken(),expiry,expiry).reason());
            assertEquals(Reason.EXPIRED,replacement.resolve(b.canonicalId(),"kite",b.providerToken(),
                    expiry.plusNanos(1),expiry.plusNanos(1)).reason());
        }
        assertTrue(replacement.sameSession(monthly,REVISED,REVISED,REVISED));
        System.out.println("Calendar and replacement passed for two generations and two effective maturities");
    }
}
