package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.ingestion.shadow.CanonicalObservation.Reason;
import java.io.IOException;
import java.time.Instant;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.TreeSet;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;

/** Ordered per-observation rows, with one bounded count per shard-local instrument. */
final class ShardQuoteStore {
    private static final HexFormat HEX = HexFormat.of();
    static final int DEFAULT_INDEX_PAGES = 16;
    private final int pageLimit;
    private final LinkedHashMap<String, TreeSet<String>> pages = new LinkedHashMap<>(16, 0.75f, true);

    private final KeyValueStore<String, byte[]> quotes;
    private final KeyValueStore<String, Long> counts;
    private final int capacity;
    private final int limit;
    private final java.time.Clock clock;
    private final Duration protection;

    ShardQuoteStore(KeyValueStore<String, byte[]> quotes, KeyValueStore<String, Long> counts, int capacity) {
        this(quotes,counts,capacity,capacity,null,null);
    }

    ShardQuoteStore(KeyValueStore<String,byte[]> quotes, KeyValueStore<String,Long> counts,
                    int capacity,int limit,java.time.Clock clock,Duration protection) {
        this(quotes,counts,capacity,limit,clock,protection,DEFAULT_INDEX_PAGES);
    }

    static int validatePages(int pages) {
        if (pages < 1 || pages > 1024) throw new IllegalArgumentException("Quote index pages must be in [1,1024]");
        return pages;
    }

    ShardQuoteStore(KeyValueStore<String,byte[]> quotes, KeyValueStore<String,Long> counts,
                    int capacity,int limit,java.time.Clock clock,Duration protection,int pageLimit) {
        this.pageLimit=validatePages(pageLimit);
        if (limit<capacity) throw new IllegalArgumentException("Quote limit below hot history");
        this.limit=limit;
        this.clock=clock;
        this.protection=protection;
        this.quotes = quotes;
        this.counts = counts;
        this.capacity = capacity;
    }

    // This task is the only writer. Index just the first ordered keys for
    // recently used instruments. On reassignment, eviction or an empty page
    // seek the restored store. No page holds prices or decides eligibility.
    private String sweepCursor;

    private String oldest(String instrument, long count) {
        var page = pages.get(instrument);
        if (page == null) {
            if (pages.size() == pageLimit) pages.pollFirstEntry();
            page = new TreeSet<>();
            pages.put(instrument, page);
        }
        if (page.isEmpty()) {
            try (var rows = quotes.range(prefix(instrument), upperBound(instrument))) {
                while (page.size() < capacity && rows.hasNext()) page.add(rows.next().key);
            }
            if (page.size() != Math.min(capacity, count)) {
                throw new IllegalStateException("Quote history count disagrees with stored observations");
            }
        }
        return page.first();
    }

    private void add(String instrument, long count, String row, byte[] routed) {
        quotes.put(row, routed);
        var page = pages.get(instrument);
        if (page != null && !page.isEmpty()
                && (page.size() == count || row.compareTo(page.last()) < 0)) {
            page.add(row);
            if (page.size() > capacity) page.pollLast();
        }
    }

    private void evict(String instrument, String key) {
        quotes.delete(key);
        pages.get(instrument).remove(key);
    }

    private long retire(String instrument, long count, String fence, int budget) {
        long original = count;
        while (count > capacity && budget-- > 0) {
            String first = oldest(instrument, count);
            if (first.compareTo(fence) >= 0) break;
            evict(instrument, first);
            count--;
        }
        if (original != count) counts.put(instrument, count);
        return count;
    }

    // Bounded, fair maintenance also visits instruments which have gone quiet.
    void sweep(int budget) {
        if (protection == null) return;
        var selected = new ArrayList<String>();
        try (var it = counts.range(sweepCursor, null)) {
            while (selected.size() < budget && it.hasNext()) {
                String key = it.next().key;
                if (!key.equals(sweepCursor)) selected.add(key);
            }
        }
        String cutoff = timeKey(clock.instant().minus(protection));
        for (String key : selected) {
            sweepCursor = key;
            long count = counts.get(key);
            long retained = retire(key, count, prefix(key) + cutoff, budget);
            budget -= Math.max(1, Math.toIntExact(count - retained));
            if (budget <= 0) return;
        }
        sweepCursor = null;
    }

    Reason put(String instrument, CanonicalObservation observation, byte[] routed) {
        String row = prefix(instrument) + orderKey(observation);
        if (quotes.get(row) != null) return Reason.DUPLICATE;
        Long stored = counts.get(instrument);
        long count = stored == null ? 0 : stored;
        if (count < capacity) {
            add(instrument, count, row, routed);
            counts.put(instrument, count + 1);
            return Reason.ACCEPTED;
        }
        String fence = protection == null ? null : prefix(instrument) + timeKey(clock.instant().minus(protection));
        if (fence != null) count = retire(instrument, count, fence, capacity);
        String first = oldest(instrument, count);
        // Unexpired evidence may still be needed by a queued, earlier cut.
        if (fence != null && first.compareTo(fence) >= 0 && row.compareTo(fence) >= 0) {
            if (count >= limit) throw new IllegalStateException("Unexpired quote evidence reached the configured limit");
            add(instrument, count, row, routed);
            counts.put(instrument, count + 1);
            return Reason.ACCEPTED;
        }
        if (row.compareTo(first) <= 0) return Reason.OUTSIDE_QUOTE_HISTORY;
        evict(instrument, first);
        add(instrument, count - 1, row, routed);
        return Reason.RETAINED_WITH_EVICTION;
    }

    static ShardHistory readHistory(ReadOnlyKeyValueStore<String, byte[]> store, String instrument, ObjectMapper json) {
        var observations = new ArrayList<CanonicalObservation>();
        try (var rows = store.range(prefix(instrument), upperBound(instrument))) {
            while (rows.hasNext()) {
                observations.add(json.readValue(rows.next().value, ShadowTopology.Routed.class).observation());
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot decode shadow quote", e);
        }
        return new ShardHistory(observations);
    }

    record CutSelection(CanonicalObservation current, CanonicalObservation previous) {}

    static CutSelection select(ReadOnlyKeyValueStore<String, byte[]> store, String instrument, ObjectMapper json,
                               CanonicalObservation.Binding binding, Instant marketCut, Instant knowledgeCut,
                               Duration maxAge, Duration baselineAge) {
        var lower = prefix(instrument) + timeKey(marketCut.minus(maxAge).minus(baselineAge).minusNanos(1));
        var upper = prefix(instrument) + timeKey(marketCut) + "\uffff";
        CanonicalObservation current = null;
        CanonicalObservation previous = null;
        try (var rows = store.reverseRange(lower, upper)) {
            while (rows.hasNext()) {
                var observation = json.readValue(rows.next().value, ShadowTopology.Routed.class).observation();
                var market = observation.clocks().marketAt();
                if (previous != null && market.isBefore(previous.clocks().marketAt())) break;
                if (current != null && baselineAge.isZero() && market.isBefore(current.clocks().marketAt())) break;
                if (!observation.quality().eligible() || !binding.equals(observation.instrument())
                        || observation.clocks().knownAt().isAfter(knowledgeCut)) continue;
                if (current == null) {
                    if (Duration.between(market, marketCut).compareTo(maxAge) > 0) break;
                    current = observation;
                } else if (market.equals(current.clocks().marketAt())) {
                    if (ShardHistory.ORDER.compare(observation, current) > 0) current = observation;
                } else if (Duration.between(market.plusNanos(1), current.clocks().marketAt()).compareTo(baselineAge) <= 0
                        && (previous == null || ShardHistory.ORDER.compare(observation, previous) > 0)) {
                    previous = observation;
                }
            }
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot decode shadow cut history", failure);
        }
        return new CutSelection(current, previous);
    }

    private static String prefix(String key) {
        return key + "/";
    }

    private static String upperBound(String key) {
        return key + "0";
    }

    private static String orderKey(CanonicalObservation observation) {
        var source = observation.source();
        return timeKey(observation.clocks().marketAt()) + timeKey(observation.clocks().upstreamPublishedAt())
                + source.topic() + "/" + HEX.toHexDigits(source.partition()) + HEX.toHexDigits(source.offset());
    }

    private static String timeKey(Instant time) {
        return HEX.toHexDigits(time.getEpochSecond() ^ Long.MIN_VALUE) + HEX.toHexDigits(time.getNano());
    }
}
