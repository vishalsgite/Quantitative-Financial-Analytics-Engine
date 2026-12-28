package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.DeadlineWitness.Step.*;
import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DeadlineWitnessTest {
    @ParameterizedTest(name="{0}")
    @CsvSource({
            "before,       1,  3,  3,  8,  9, 1,1",
            "exact,        1,  3,  3,  8, 10, 1,1",
            "one ns late,  1,  3,  3,  8, 11, 0,0",
            "late journal, 1, 11, 11,  8,  9, 0,0",
            "reader delay, 1,  7, 12,  8,  9, 0,1",
            "late send,   11, 13, 15, 17, 18, 0,0",
            "late commit,  1,  6,  6, 11, 12, 0,0",
            "routes first, 1,  9, 10,  2,  4, 1,1"
    })
    void everyRequiredPositionCounts(String name,long sent,long journalPoll,long checked,
                                     long first,long second,int complete,int visible) {
        var w = new DeadlineWitness(1,10);
        w.record(0,SUBMIT,sent,sent);
        w.record(0,FIRST_ROUTE,first,first);
        w.record(0,SECOND_ROUTE,second,second);
        w.record(0,JOURNAL,journalPoll,checked);
        assertEquals(complete,w.snapshot().complete());
        assertEquals(visible,w.snapshot().visible());
        assertEquals(sent <= 10 ? 1 : 0,w.snapshot().submitted());
        assertThrows(AssertionError.class,()->w.record(0,JOURNAL,15,15));
    }

    @Test void lastPollSpansDeadlineAndSecondIdentityFinishesFirst() {
        var w = new DeadlineWitness(2,10);
        for (int id : new int[]{0,1}) {
            w.record(id,SUBMIT,1,2);
            w.record(id,JOURNAL,5,6);
            w.record(id,FIRST_ROUTE,7,8);
        }
        w.record(1,SECOND_ROUTE,9,10);
        assertEquals(1,w.snapshot().complete());
        w.record(0,SECOND_ROUTE,9,11);
        assertEquals(new DeadlineWitness.Snapshot(2,2,3,1,1,2),w.snapshot());
        assertEquals(11,w.completion(0));
    }
}
