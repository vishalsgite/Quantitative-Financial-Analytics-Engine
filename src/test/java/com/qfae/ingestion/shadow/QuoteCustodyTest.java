package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.assertj.core.api.Assertions.*;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.*;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class QuoteCustodyTest {
    @TempDir Path state;

    private TopologyTestDriver driver() {
        var plan = routing(1);
        var settings = new Properties();
        settings.put(StreamsConfig.APPLICATION_ID_CONFIG, "shadow-custody");
        settings.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        settings.put(StreamsConfig.STATE_DIR_CONFIG, state.toString());
        var topics = ShadowTopology.Topics.from("shadow-custody", plan.epoch());
        return new TopologyTestDriver(new ShadowTopology(JSON, references(), plan, topics,
                Clock.fixed(NOW, ZoneOffset.UTC), new SimpleMeterRegistry(), "fixture", 32,
                Duration.ofHours(1)).build(TICKS), settings, NOW);
    }

    private CanonicalObservation quote(int offset, Instant at) {
        return new CanonicalObservation(1, new UUID(6,offset),
                new Source(TICKS,0,offset,"key",null,"tick",1,101,"fixture",null,null),
                null, new Clocks(at,at,null,null,at,at,at,at,at,at.plusNanos(offset),null),
                new Quality(true,Reason.ACCEPTED,true,"fixture",false),null);
    }

    @Test void alternatingSymbolsDoNotScanAnEntireProtectedPagePerInput() {
        try (var driver = driver()) {
            KeyValueStore<String, byte[]> disk = driver.getKeyValueStore(ShadowTopology.TIMELINES);
            @SuppressWarnings("unchecked")
            KeyValueStore<String, byte[]> rows = org.mockito.Mockito.mock(KeyValueStore.class,
                    org.mockito.AdditionalAnswers.delegatesTo(disk));
            KeyValueStore<String, Long> counts = driver.getKeyValueStore(ShadowTopology.QUOTE_COUNTS);
            var store = new ShardQuoteStore(rows, counts, 32, 256,
                    Clock.fixed(NOW, ZoneOffset.UTC), Duration.ofMinutes(5));
            var symbols = java.util.List.of("ce", "pe", "future");
            for (int n = 0; n < 256; n++) {
                for (String key : symbols) {
                    var event = quote(n, NOW.minusSeconds(n % 60));
                    assertThat(store.put(key, event, new byte[]{(byte) n})).isEqualTo(Reason.ACCEPTED);
                }
            }
            for (var symbol : symbols) assertThat(counts.get(symbol)).isEqualTo(256L);
            org.mockito.Mockito.verify(rows, org.mockito.Mockito.times(3))
                    .range(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyString());
        }
    }

    @Test void evictedIndexPagesAndTaskRestorationLeaveExactlyTheSameOrderedRows() {
        assertThatThrownBy(() -> ShardQuoteStore.validatePages(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ShardQuoteStore.validatePages(1025)).isInstanceOf(IllegalArgumentException.class);
        try (var driver = driver()) {
            KeyValueStore<String, byte[]> rows = driver.getKeyValueStore(ShadowTopology.TIMELINES);
            KeyValueStore<String, Long> counts = driver.getKeyValueStore(ShadowTopology.QUOTE_COUNTS);
            var order = new java.util.ArrayList<Integer>();
            for (int i=0; i<160; i++) order.add(i);
            java.util.Collections.shuffle(order, new java.util.Random(12147));
            var keys = java.util.List.of("ce", "pe", "future");
            for (var half : java.util.List.of(order.subList(0,80), order.subList(80,160))) {
                var store = new ShardQuoteStore(rows, counts, 32, 32, null, null, 2);
                for (int i : half) {
                    for (String key : keys) {
                        int rank = key.equals("pe") ? 159 - i : i;
                        store.put(key, quote(rank, NOW.plusSeconds(rank / 2)), new byte[]{(byte) rank});
                    }
                }
            }
            for (String key : keys) {
                assertThat(counts.get(key)).isEqualTo(32L);
                try (var it = rows.range(key+"/",key+"0")) {
                    for (int i=128; i<160; i++) assertThat(it.next().value).containsExactly((byte)i);
                    assertThat(it.hasNext()).isFalse();
                }
            }
        }
    }

    @Test void protectedSurplusRetiresWithoutConsumingTheNextSessionBudget() {
        try (var driver = driver()) {
            KeyValueStore<String, byte[]> rows = driver.getKeyValueStore(ShadowTopology.TIMELINES);
            KeyValueStore<String, Long> counts = driver.getKeyValueStore(ShadowTopology.QUOTE_COUNTS);
            var q = new ShardQuoteStore(rows, counts,32,40,Clock.fixed(NOW,ZoneOffset.UTC),Duration.ofMinutes(5));
            byte[] b = {1};
            for (int i=0; i<40; i++) assertThat(q.put("ce",quote(i,NOW),b)).isEqualTo(Reason.ACCEPTED);
            assertThat(q.put("ce",quote(2,NOW),b)).isEqualTo(Reason.DUPLICATE);
            assertThatThrownBy(() -> q.put("ce",quote(41,NOW),b)).isInstanceOf(IllegalStateException.class);
            assertThat(counts.get("ce")).isEqualTo(40);
            Instant next = NOW.plus(Duration.ofDays(1));
            var restored = new ShardQuoteStore(rows,counts,32,40,Clock.fixed(next,ZoneOffset.UTC),Duration.ofMinutes(5));
            restored.put("ce",quote(42,next),b);
            assertThat(counts.get("ce")).isEqualTo(32);
            assertThat(restored.put("ce",quote(0,NOW.minusSeconds(2)),b)).isEqualTo(Reason.OUTSIDE_QUOTE_HISTORY);
        }
    }

    @Test void quietSurplusAndEqualTimeOrderingSurvivePageTurnAndReassignment() {
        try (var driver = driver()) {
            KeyValueStore<String, byte[]> rows = driver.getKeyValueStore(ShadowTopology.TIMELINES);
            KeyValueStore<String, Long> counts = driver.getKeyValueStore(ShadowTopology.QUOTE_COUNTS);
            var q = new ShardQuoteStore(rows,counts,32,256,Clock.fixed(NOW,ZoneOffset.UTC),Duration.ofMinutes(5));
            var keys = java.util.List.of("ce","pe","future");
            var order = new java.util.ArrayList<Integer>();
            for (int i=0;i<256;i++) order.add(i);
            java.util.Collections.shuffle(order,new java.util.Random(1783));
            for (String key : keys) {
                for (int i : order) q.put(key,quote(i,NOW.minusSeconds(300)),new byte[]{(byte)i});
            }
            q.sweep(17);
            assertThat(counts.get("ce")).isEqualTo(256);
            var fresh = new ShardQuoteStore(rows,counts,32,256,Clock.fixed(NOW.plusNanos(1),ZoneOffset.UTC),
                    Duration.ofMinutes(5));
            for (int i=0;i<64;i++) fresh.sweep(17);
            for (var key : keys) {
                assertThat(counts.get(key)).isEqualTo(32);
                try (var it=rows.range(key+"/",key+"0")) {
                    for (int i=224;i<256;i++) assertThat(it.next().value).containsExactly((byte)i);
                    assertThat(it.hasNext()).isFalse();
                }
            }
        }
    }

    @Test void waitingWorkIsChargedAfterRestorationAndTheHardStopIsNonTerminal() {
        assertThatThrownBy(() -> new ChainCutCoordinator.Budget(1024,1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChainCutCoordinator.Budget(1L<<20,0)).isInstanceOf(IllegalArgumentException.class);
        try (var driver = driver()) {
            KeyValueStore<String,byte[]> durable = driver.getKeyValueStore(ShadowTopology.TIMELINES);
            var policy = new ChainCutCoordinator.Budget(1L<<20,7);
            var backlog = new PendingWork(durable,policy);
            for (int i=0;i<96;i++) backlog.put(new UUID(3,i).toString(), new byte[10000],null);
            var resumed = new PendingWork(durable,policy);
            String last = new UUID(3,100).toString();
            assertThatThrownBy(() -> resumed.put(last,new byte[93000],null)).isInstanceOf(IllegalStateException.class);
            assertThat(resumed.get(last)).isNull();
            var seen = new java.util.HashSet<String>();
            while (seen.size()<96) {
                var page = resumed.nextPage();
                assertThat(page).isNotEmpty().hasSizeLessThanOrEqualTo(7);
                for (String key : page) {
                    assertThat(seen.add(key)).isTrue();
                    resumed.delete(key);
                }
            }
            resumed.put(last,new byte[93000],null);
            resumed.put(last,new byte[990000],resumed.get(last));
            assertThat(resumed.get(last)).hasSize(990000);
        }
    }
}
