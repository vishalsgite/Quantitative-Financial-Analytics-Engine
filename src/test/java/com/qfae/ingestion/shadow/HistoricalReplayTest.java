package com.qfae.ingestion.shadow;

import com.qfae.volatility.realized.PointInTimeVolatility;
import com.qfae.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.ContractDayTest.*;
import static com.qfae.ingestion.shadow.HistoricalReplay.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.SPOT;
import static org.junit.jupiter.api.Assertions.*;

class HistoricalReplayTest {
    static final Binding FUT = contract(NEXT,Product.FUTURE,DATE.plusDays(7));
    static final UUID MASTER = new UUID(1,2);
    static final String FRAME = "ONE_MINUTE";
    static final Instant LATE = OPEN.plusSeconds(86400);
    static final ReferenceSnapshot.Manifest GENERATION = new ReferenceSnapshot.Manifest("dated",List.of(
            new ReferenceSnapshot.Entry(contract(SPOT,Product.SPOT,null),INITIAL,null,INITIAL,null),
            new ReferenceSnapshot.Entry(FUT,INITIAL,null,INITIAL,LATER.plusSeconds(604800))),
            List.of(),List.of(day(FUT,LATER,INITIAL)));

    private static PointInTimeVolatility.Request window(int first, Instant cut) {
        return new PointInTimeVolatility.Request(NEXT,"kite","dated","file-v1","test"+first,FRAME,
                PointInTimeVolatility.Basis.ADJACENT_INTRADAY,OPEN.plusSeconds(240),cut,250*390,
                java.util.stream.IntStream.range(first,first+3).mapToObj(i -> new PointInTimeVolatility.Slot(
                        OPEN.plusSeconds(i*60L),OPEN.plusSeconds(i*60L+60),"day")).toList());
    }

    private static Row row(int index, int revision, int price, int seconds, UUID parent) {
        var when=OPEN.plusSeconds(60L*index);
        var at=OPEN.plusSeconds(seconds);
        var bar=price==0 ? null : new OhlcBarObservation(FUT.providerToken(),FRAME,when,when.plusSeconds(60),
                BigDecimal.valueOf(100),BigDecimal.valueOf(110),BigDecimal.valueOf(90),BigDecimal.valueOf(price),
                revision==0?100:145,true,false);
        return new Row(new UUID(index,revision),parent,parent==null?Action.ORIGINAL:
                bar==null?Action.WITHDRAW:Action.REPLACE,MASTER,"file-v1",FUT,when,when.plusSeconds(60),
                "r1",FRAME,at,at,bar,bar==null?null:Long.valueOf(revision==0?0:77));
    }
    static Pin grant(Row r) {
        return new Pin(r.id(),r.digest(),"dated","independent-fixture/"+r.id(),r.captured().plusSeconds(5));
    }
    @Test void asKnownRevisionChangesEveryDependentWindowWithoutRewritingObservation() {
        var origin = row(1,0,102,120,null);
        var next = row(1,1,105,86400,origin.id());
        var remove = row(1,2,0,86500,next.id());
        var inputs=List.of(remove,row(0,0,100,60,null),origin,row(2,0,98,180,null),row(3,0,101,240,null),next);
        var grants=inputs.stream().map(HistoricalReplayTest::grant).toList();
        var replay=new HistoricalReplay(GENERATION,grants,inputs);
        var w=window(0,OPEN.plusSeconds(300));
        var old=replay.calculate(Mode.AS_KNOWN,w);
        assertTrue(old.availableForResearch());
        assertEquals(0,old.versions().get(1).oi());
        assertEquals(Math.pow(Math.log(1.02),2)+Math.pow(Math.log(98./102),2),
                old.result().intradayRealizedVariance(),1e-15);
        assertEquals(old.result().revisions(), replay.calculate(Mode.AS_KNOWN,window(0,LATE.plusSeconds(4))).result().revisions());
        var after=replay.corrected(w,LATE.plusSeconds(5));
        assertTrue(after.availableForResearch());
        assertEquals(next.id(),after.result().revisions().get(1));
        assertEquals(145,after.versions().get(2).bar().volume());
        assertEquals(77,after.versions().get(2).oi());
        assertEquals(Math.pow(Math.log(1.05),2)+Math.pow(Math.log(98./105),2),
                after.result().intradayRealizedVariance(),1e-15);
        var actual=replay.calculate(Mode.AS_KNOWN,List.of(window(0,LATE.plusSeconds(5)),window(1,LATE.plusSeconds(5))));
        assertEquals(after.result(),actual.getFirst().result());
        assertTrue(actual.stream().allMatch(x -> x.result().revisions().contains(next.id())));
        assertEquals(old,replay.calculate(Mode.AS_KNOWN,w));
        assertEquals(old.result().revisions(),replay.calculate(Mode.AS_OBSERVED,window(0,LATE.plusSeconds(110))).result().revisions());
        var withdrawn=replay.calculate(Mode.AS_KNOWN,window(1,LATE.plusSeconds(105)));
        assertEquals(List.of(origin.start()),withdrawn.withdrawn());
        assertFalse(withdrawn.availableForResearch());
        assertNull(withdrawn.result().closeToClose());
    }

    @Test void orphanBranchAlterationUnapprovedAndRepeatedInputs() {
        var origin=row(1,0,102,120,null);
        var correction=row(1,1,105,86400,origin.id());
        var alternative=row(1,2,106,86401,origin.id());
        var turn=window(0,LATE.plusSeconds(60));
        var rows=List.of(correction,origin,origin,row(0,0,100,60,null),row(2,0,98,180,null),alternative);
        var none=rows.stream().distinct().filter(r -> r.action()==Action.ORIGINAL).map(HistoricalReplayTest::grant).toList();
        var base=new HistoricalReplay(GENERATION,none,rows).calculate(Mode.AS_KNOWN,turn);
        assertTrue(base.availableForResearch());
        assertEquals(origin.id(),base.result().revisions().get(1));
        var branch=rows.stream().distinct().map(HistoricalReplayTest::grant).toList();
        assertFalse(new HistoricalReplay(GENERATION,branch,rows).calculate(Mode.AS_KNOWN,turn).availableForResearch());
        assertThrows(IllegalArgumentException.class,()->new HistoricalReplay(GENERATION,branch,
                List.of(row(1,1,106,86400,origin.id()),origin,correction)));
        assertThrows(IllegalArgumentException.class,()->new HistoricalReplay(GENERATION,List.of(grant(origin)),
                List.of(row(1,0,101,120,null))));
        var orphan=new HistoricalReplay(GENERATION,List.of(grant(correction)),rows);
        assertTrue(orphan.calculate(Mode.AS_KNOWN,turn).unresolved().contains(origin.start()));
    }
}
