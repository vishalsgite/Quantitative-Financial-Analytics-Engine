package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ObjectNode;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static org.junit.jupiter.api.Assertions.*;

/** Deliberately supply an apparent positive local candle alongside a restricted provider. */
public class Boundary {
    public static void main(String[] args) {
        var job=PositioningTest.matched();
        var restricted=change(job,x->{
            x.at("/references/entries").forEach(e->((ObjectNode)e.get("binding")).put("provider","dhan"));
            for(var slice:x.get("slices")) {
                ((ObjectNode)slice.at("/pin/contract")).put("provider","dhan");
                for(var capture:slice.get("pages")) {
                    capture.at("/response/page/items").forEach(row->((ObjectNode)row).put("provider","DHAN"));
                    capture.get("proofs").forEach(p->((ObjectNode)p.get("archive")).put("provider","DHAN"));
                }
            }
            ((ObjectNode)x.at("/policy/units/0")).put("provider","dhan");
            ((ObjectNode)x.at("/policy/positioning/volumeUnits/0")).put("provider","dhan");
        });
        var negative=replay(restricted);
        assertEquals(60,negative.withheld().size());
        assertTrue(negative.withheld().values().stream().allMatch("REFERENCE_ONLY"::equals));
        assertTrue(negative.bars().stream().noneMatch(HistoryAnalytics.Bucket::usable));
        assertTrue(negative.chains().stream().allMatch(c->c.options().isEmpty() && c.basis()==null));
        assertTrue(negative.positioning().cuts().stream().allMatch(c->c.chains().isEmpty()
                && c.instruments().stream().allMatch(i->i.units()==null && i.movement().unitsChange()==null)
                && c.futures().nextOfNearNext()==null));
        var raw=replay(change(job,x->{
            for(var slice:x.get("slices")) for(var p:slice.get("pages")) ((ObjectNode)p).putArray("proofs");
        }));
        assertEquals(60,raw.withheld().size());
        assertTrue(raw.bars().isEmpty() && raw.chains().isEmpty() && raw.positioning().cuts().isEmpty());
        assertThrows(IllegalArgumentException.class,()->replay(change(job,x->x.put("knowledge",job.market().toString()))));
        System.out.println("Dhan 480/480 withheld, bare exports 60/60 withheld, backdated replay rejected");
    }
}
