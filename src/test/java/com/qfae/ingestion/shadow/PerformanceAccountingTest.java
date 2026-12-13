package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.Reason.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Set;
import org.junit.jupiter.api.Test;

class PerformanceAccountingTest {
    private static final ShadowTopology.Coordinate SOURCE = new ShadowTopology.Coordinate("ticks", 3, 42);

    @Test
    void waitsForTheExactCommittedRouteSetRegardlessOfObservationOrder() {
        var receipt = new PerformanceAccounting.Receipt();
        add(receipt, "shard", "south", ACCEPTED, 10);
        add(receipt, "ingress", "", ACCEPTED, 11);
        add(receipt, "router", "", ACCEPTED, 12);
        add(receipt, "context", "spot", ACCEPTED, 13);
        assertEquals(0, receipt.completion(Set.of("north", "south"), false, true));
        add(receipt, "shard", "north", OUTSIDE_QUOTE_HISTORY, 14);
        assertEquals(14, receipt.completion(Set.of("north", "south"), false, true));
        assertFalse(receipt.useful());
        assertThrows(IllegalStateException.class, () -> receipt.completion(Set.of("north", "other"), false, true));
        assertThrows(IllegalStateException.class, () -> add(receipt, "shard", "north", ACCEPTED, 15));
    }

    @Test
    void duplicateSourceCoordinateTerminatesAtRouterWithoutFinancialWork() {
        var receipt = new PerformanceAccounting.Receipt();
        add(receipt, "router", "", DUPLICATE, 10);
        assertEquals(0, receipt.completion(Set.of(), true, false));
        add(receipt, "ingress", "", ACCEPTED, 11);
        assertEquals(11, receipt.completion(Set.of(), true, false));
        assertFalse(receipt.useful());
    }

    private static void add(PerformanceAccounting.Receipt receipt, String stage, String route,
                            CanonicalObservation.Reason reason, long observed) {
        receipt.record(new ShadowTopology.Progress(1, stage, "bench", SOURCE, null, SOURCE, null, route, reason),
                observed);
    }
}
