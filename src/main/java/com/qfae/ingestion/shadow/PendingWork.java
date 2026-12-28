package com.qfae.ingestion.shadow;

import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * One instance per stream task. Keep waiting cuts in the logged store and
 * evaluate a ready cut immediately, without head-of-line blocking on a lost
 * shard. The byte gauge and sweep cursor are hints local to this assignment.
 * Restore the gauge from authoritative rows before the first write.
 */
final class PendingWork {
    private final KeyValueStore<String, byte[]> store;
    private final ChainCutCoordinator.Budget budget;
    private long used = -1;
    private String cursor;

    PendingWork(KeyValueStore<String, byte[]> store, ChainCutCoordinator.Budget budget) {
        this.store = store;
        this.budget = budget;
    }

    byte[] get(String key) {
        return store.get(key);
    }

    private static long charge(String uuid, byte[] value) {
        return value == null ? 0 : (long) uuid.length() + value.length;
    }

    private long used() {
        if (used < 0) {
            long restored = 0;
            try (var rows = store.all()) {
                while (rows.hasNext()) {
                    var row = rows.next();
                    restored = Math.addExact(restored, charge(row.key, row.value));
                }
            }
            used = restored;
        }
        return used;
    }

    void put(String key, byte[] bytes, byte[] previous) {
        long next = Math.addExact(used() - charge(key, previous), charge(key, bytes));
        if (next > budget.pendingBytes() && next > used) {
            // Abort this transaction. The broker still owns the uncommitted
            // input. Never write a terminal refusal or a fictitious withdrawal.
            throw new IllegalStateException("Pending cut budget exhausted; restore headroom before restarting the task");
        }
        store.put(key, bytes);
        used = next;
    }

    void delete(String key) {
        var removed = store.delete(key);
        if (used >= 0) used -= charge(key, removed);
    }

    List<String> nextPage() {
        var keys = new ArrayList<String>();
        try (var rows = store.range(cursor, null)) {
            while (keys.size() < budget.sweepRows() && rows.hasNext()) {
                var key = rows.next().key;
                if (!key.equals(cursor)) keys.add(key);
            }
            cursor = rows.hasNext() ? keys.getLast() : null;
        }
        return keys;
    }
}
