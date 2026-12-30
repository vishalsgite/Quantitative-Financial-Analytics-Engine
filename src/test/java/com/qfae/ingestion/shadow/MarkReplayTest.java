package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;

class MarkReplayTest {
    private PortfolioStudy.Mark mark(int leg, String realized) {
        var put=HistoryTest.example(4,1,1,0,null,0).references().entries().get(3);
        var position=new Portfolio.Leg(PortfolioTest.order(leg,3,-1,110),put.binding(),PortfolioTest.END,-65);
        return new PortfolioStudy.Mark(position,null,"fixture","SETTLED",null,new BigDecimal(realized),
                null,null,null,null,null,null,null,null,null,null,null,null);
    }

    @Test void computedPropertiesHaveAnExplicitWireOrder() throws Exception {
        var type=PortfolioStudy.Mark.class;
        var fields=new ArrayList<>(Arrays.stream(type.getRecordComponents()).map(c->c.getName()).toList());
        fields.addAll(List.of("pnlPerLongUnit","pnlPerSignedLot"));
        assertNotNull(JSON.findMixInClassFor(type));
        var node=JSON.readTree(bytes(mark(1,"650.00")));
        var actual=new ArrayList<String>();
        node.fieldNames().forEachRemaining(actual::add);
        assertEquals(fields,actual);
        assertEquals("-10.00",node.get("pnlPerLongUnit").asText());
        assertEquals("650.00",node.get("pnlPerSignedLot").asText());
    }

    @Test void wireOrderCannotChangeAlphabeticalRevisionDeterminants() throws Exception {
        var position=mark(1,"650.00");
        var determinants=new TreeMap<String,Object>();
        for(var field:PortfolioStudy.Mark.class.getRecordComponents())
            determinants.put(field.getName(),field.getAccessor().invoke(position));
        determinants.put("pnlPerLongUnit",new BigDecimal("-10.00"));
        determinants.put("pnlPerSignedLot",new BigDecimal("650.00"));
        assertEquals(CutIdentity.id(determinants),CutIdentity.id(position));
    }

    @Test void unorderedMapInsertionDoesNotChangeIdentityButFinancialOrderAndScaleDo() {
        var a=mark(1,"650.00");
        var b=mark(2,"715.00");
        var m=new LinkedHashMap<String,Object>();
        m.put("positions",List.of(b,a));
        m.put("byLeg",Map.of("b",b,"a",a));
        var forward=bytes(m);
        var inverse=new LinkedHashMap<String,Object>();
        inverse.put("byLeg",new TreeMap<>(Map.of("a",a,"b",b)));
        inverse.put("positions",List.of(b,a));
        assertArrayEquals(forward,bytes(inverse));
        for(var changed:List.of(List.of(a,b),List.of(b,mark(1,"650.0")),List.of(b,mark(1,"715.00")))) {
            inverse.put("positions",changed);
            assertNotEquals(digest(forward),digest(bytes(inverse)));
        }
    }
}
