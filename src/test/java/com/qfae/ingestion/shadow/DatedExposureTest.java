package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;

class DatedExposureTest {
    @Test void exactTermsInteractionAndSignedRisk() {
        for (long[] pair : List.of(new long[]{10000,10000},new long[]{0,12},new long[]{65,0},
                new long[]{Long.MAX_VALUE,Long.MAX_VALUE-1})) {
            for (int lot : List.of(65,75)) {
                var u = DatedExposure.units(pair[0],lot,pair[1],140-lot);
                assertEquals(u.current().subtract(u.prior()),u.holdings().add(u.terms()));
                assertEquals(BigDecimal.valueOf(pair[1]).multiply(BigDecimal.valueOf(140-2*lot)),u.terms());
                var d = DatedExposure.drivers(u,.025,.035,-1,.5);
                assertEquals(0,d.total().compareTo(d.holdings().add(d.terms()).add(d.repricing()).add(d.assumption())));
            }
        }
        assertThrows(IllegalArgumentException.class, () -> DatedExposure.units(1,0,1,75));
    }
    @Test void derivativeHistoryRequiresExactTicks() {
        var plan = RevisionQueueTest.plan(java.util.UUID.randomUUID().toString(),-1);
        var terms = plan.originals().getFirst().binding();
        var row = HistoryWorker.JSON.createObjectNode();
        for (String field : List.of("open","high","low","close")) row.put(field,"102.0500");
        assertTrue(MbdcImport.onGrid(terms,row));
        assertFalse(MbdcImport.onGrid(terms,row.put("close","102.03")));
        assertFalse(MbdcImport.onGrid(terms,row.putNull("close")));
    }

    @Test void datedComparisonOnQualifiedHistory() {
   var base=ExposureTest.job(0,null);
   var x=replay(base);
   var changeAt=T.plusSeconds(60);
   var j=change(base,tree->{
     var terms=nodeAt(tree,"/policy/units/0").deepCopy().put("specVersion","new-lot").put("reference","new-size").put("effectiveFrom",changeAt.toString());
     ((com.fasterxml.jackson.databind.node.ArrayNode)tree.at("/policy/units")).add(terms);
     nodeAt(tree,"/exposure").putArray("universe").add(id(8).toString());
     var book=nodeAt(tree,"/references/entries/8");
     var newer=book.deepCopy().put("effectiveFrom",changeAt.toString());
     book.put("effectiveTo",changeAt.toString());
     nodeAt(newer,"/binding").put("specVersion","new-lot").put("lotSize",75);
     ((com.fasterxml.jackson.databind.node.ArrayNode)tree.at("/references/entries")).add(newer);
   });
   var bars=x.bars().stream().map(b->{
      if(!b.contract().canonicalId().equals(id(8)))return b;
      var c=b.end().isAfter(changeAt)?j.references().entries().getLast().binding():b.contract();
      return new HistoryAnalytics.Bucket(c,b.expiry(),b.source(),b.frame(),b.session(),b.start(),b.end(),b.expected(),b.present(),b.id(),b.records(),b.reason(),b.open(),b.high(),b.low(),b.close(),b.volume(),b.counter(),10000L,b.previousClose(),null,b.volumeStatus(),b.origin());
   }).toList();
   var z=ExposureHistory.replay(j,bars,x.chains().stream().filter(ch->!ch.end().isAfter(changeAt.plusSeconds(60))).toList(),x.volatility(),x.liquidity());
        assertEquals(2,z.cuts().size());
        var m = z.cuts().getLast().migration();
        assertEquals("DATED_TERMS",m.status());
        assertTrue(m.movement().isEmpty());
        var delta = m.terms().get(id(8));
        assertEquals(new BigDecimal("650000"),delta.units().prior());
        assertEquals(new BigDecimal("750000"),delta.units().current());
        assertEquals(new BigDecimal("100000"),delta.units().terms());
        assertEquals(BigDecimal.ZERO,delta.units().holdings());
        assertFalse(delta.gross().isEmpty());
        delta.gross().forEach((risk,d) -> {
            assertEquals(0,d.total().compareTo(d.terms().add(d.repricing())));
            assertEquals(0,d.total().negate().compareTo(delta.scenarios().get("SHORT").get(risk).total()));
        });
        var gap = change(j,tree -> nodeAt(tree,"/references/entries/8")
                .put("effectiveTo",changeAt.minusNanos(1).toString()));
        var incomplete = ExposureHistory.replay(gap,bars,x.chains().stream()
                .filter(ch->!ch.end().isAfter(changeAt.plusSeconds(60))).toList(),x.volatility(),x.liquidity());
        assertEquals("INCOMPLETE",incomplete.cuts().getFirst().status());
        assertEquals("INITIAL",incomplete.cuts().getLast().migration().status());
        assertNull(incomplete.cuts().getLast().migration().baseline());
        assertTrue(incomplete.cuts().getLast().migration().terms().isEmpty());
    }
}
