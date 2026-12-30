package com.qfae.ingestion.shadow;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Per-topology immutable quote memo. The hash only chooses an eviction slot.
 * Exact bytes are mandatory, including generation, clocks and delivery.
 * Nothing here records admission, routing progress or state-store ownership.
 */
final class WireMemo<T> {
    private record Entry<T>(byte[] bytes,T value) {}
    private final AtomicReferenceArray<Entry<T>> entries;
    private final int limit;

    WireMemo(int slots,int maxBytes) {
        if(slots<0 || maxBytes<1) throw new IllegalArgumentException("Invalid wire memo budget");
        entries=new AtomicReferenceArray<>(slots);
        limit=maxBytes;
    }
    private int slot(byte[] bytes) { return Math.floorMod(Arrays.hashCode(bytes),entries.length()); }

    void remember(byte[] bytes,T value) {
        if(entries.length()>0 && bytes.length<=limit)
            entries.set(slot(bytes),new Entry<>(bytes.clone(),value));
    }
    T find(byte[] bytes) {
        if(entries.length()==0 || bytes==null || bytes.length>limit) return null;
        var current=entries.get(slot(bytes));
        return current!=null && Arrays.equals(current.bytes(),bytes)?current.value():null;
    }
}
