import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.ingestion.shadow.CanonicalObservation;
import com.qfae.ingestion.shadow.ShardHistory;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.util.Collector;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.UUID;

/** Bounded Flink keyed-state feasibility probe. It makes no Kafka or output-authority claims. */
public final class FlinkTimelineProbe {
    private static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    private static final int HISTORY = 8;
    private static final Comparator<CanonicalObservation> ORDER = Comparator
            .comparing((CanonicalObservation o) -> o.clocks().marketAt())
            .thenComparing(o -> o.clocks().upstreamPublishedAt())
            .thenComparing(o -> o.source().topic())
            .thenComparingInt(o -> o.source().partition())
            .thenComparingLong(o -> o.source().offset());

    private record Row(CanonicalObservation observation, String wire) {}

    private static final class Timeline extends KeyedProcessFunction<String, String, String> {
        private transient ListState<String> owned;

        @Override
        public void open(org.apache.flink.api.common.functions.OpenContext configuration) {
            owned = getRuntimeContext().getListState(new ListStateDescriptor<>("canonical-quote-timeline", Types.STRING));
        }

        @Override
        public void processElement(String wire, Context context, Collector<String> output) throws Exception {
            JsonNode command = JSON.readTree(wire);
            if (command.has("observation")) {
                JsonNode observation = command.get("observation");
                var admitted = JSON.treeToValue(observation, CanonicalObservation.class);
                if (!admitted.equals(JSON.readValue(JSON.writeValueAsBytes(admitted), CanonicalObservation.class))) {
                    throw new IllegalStateException("Full canonical observation round trip changed");
                }
                if (!(admitted.body() instanceof CanonicalObservation.Quote)) return;
                var existing = rows();
                existing.add(new Row(admitted, observation.toString()));
                existing.sort(Comparator.comparing(Row::observation, ORDER));
                owned.update(existing.stream().skip(Math.max(0, existing.size() - HISTORY)).map(Row::wire).toList());
                return;
            }
            var history = new ShardHistory(rows().stream().map(Row::observation).toList());
            var result = history.select(UUID.fromString(context.getCurrentKey()),
                    Instant.parse(command.get("marketCut").asText()),
                    Instant.parse(command.get("knowledgeCut").asText()), Duration.ofSeconds(5));
            String selected = result.observation() == null ? "null" : result.observation().id().toString();
            if (!selected.equals(command.get("selected").asText()) ||
                    !result.reason().name().equals(command.get("status").asText())) {
                throw new IllegalStateException("Point-in-time selection diverged from the fixed corpus");
            }
            output.collect(selected);
        }

        private ArrayList<Row> rows() throws Exception {
            var values = new ArrayList<Row>();
            var stored = owned.get();
            if (stored != null) {
                for (var wire : stored) values.add(new Row(JSON.readValue(wire, CanonicalObservation.class), wire));
            }
            return values;
        }
    }

    private static KeyedOneInputStreamOperatorTestHarness<String, String, String> harness() throws Exception {
        return new KeyedOneInputStreamOperatorTestHarness<>(new KeyedProcessOperator<>(new Timeline()),
                value -> JSON.readTree(value).get("key").asText(), Types.STRING);
    }

    public static void main(String[] args) throws Exception {
        var corpus = Files.readAllLines(Path.of(args[0]));
        int split = corpus.size() / 2;
        long start = System.nanoTime();
        OperatorSubtaskState snapshot;
        int queries;
        try (var before = harness()) {
            before.open();
            for (var line : corpus.subList(0, split)) before.processElement(new StreamRecord<>(line));
            queries = before.extractOutputValues().size();
            snapshot = before.snapshot(1L, 1L);
        }
        long snapshotFinished = System.nanoTime();
        try (var after = harness()) {
            after.initializeState(snapshot);
            after.open();
            for (var line : corpus.subList(split, corpus.size())) after.processElement(new StreamRecord<>(line));
            queries += after.extractOutputValues().size();
        }
        if (queries != corpus.stream().filter(line -> line.contains("\"knowledgeCut\"")).count()) {
            throw new IllegalStateException("Lost timeline queries");
        }
        System.out.printf(java.util.Locale.ROOT,
                "FLINK_TIMELINE records=%d queries=%d checkpoint_bytes=%d first_half_and_snapshot_ms=%.3f restore_and_tail_ms=%.3f%n",
                corpus.size(), queries, snapshot.getStateSize(), (snapshotFinished - start) / 1e6,
                (System.nanoTime() - snapshotFinished) / 1e6);
    }
}
