package com.qfae.ingestion.shadow;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;

/** Bounded control-plane reader. Sequential committed fences compose across the existing EOS stages. */
final class BrokerCutAttestor {
    private static final Duration BROKER_DEADLINE = Duration.ofSeconds(2);
    private final String group;
    private final Map<String, String> topicIds;
    private final Clock clock;
    private final MeterRegistry metrics;
    static final class PrefixPending extends IllegalStateException {
        PrefixPending(String reason) { super(reason); }
    }

    BrokerCutAttestor(String group, Map<String, String> topicIds, Clock clock) {
        this(group, topicIds, clock, null);
    }

    BrokerCutAttestor(String group, Map<String, String> topicIds, Clock clock, MeterRegistry metrics) {
        this.group = group;
        this.topicIds = Map.copyOf(topicIds);
        this.clock = clock;
        this.metrics = metrics;
    }

    CausalPrefix attest(Admin admin, KafkaConsumer<byte[], byte[]> reader, ChainCut cut,
                        List<String> sources, ShadowTopology.Topics topics) throws Exception {
        return attest(admin, reader, cut, sources, topics, cut.deadline());
    }

    CausalPrefix attest(Admin admin, KafkaConsumer<byte[], byte[]> reader, ChainCut cut,
                        List<String> sources, ShadowTopology.Topics topics, Instant attemptDeadline) throws Exception {
        if (attemptDeadline.isAfter(cut.deadline())) throw new IllegalArgumentException("Attempt exceeds cut deadline");
        if (clock.instant().isBefore(cut.knowledgeCut())) {
            throw new IllegalArgumentException("Cannot attest future knowledge");
        }
        checkDeadline(attemptDeadline);
        var names = java.util.stream.Stream.concat(sources.stream(),
                java.util.stream.Stream.of(topics.journal(), topics.context(), topics.shards())).toList();
        var all = partitions(admin, names);
        var begins = timed("retained_starts", () -> reader.beginningOffsets(all, BROKER_DEADLINE));
        var progress = new Progress(admin);
        var fences = new ArrayList<CausalPrefix.Fence>();
        fences.addAll(stage(progress, reader, attemptDeadline, CausalPrefix.Stage.SOURCE, all, begins, sources));
        fences.addAll(stage(progress, reader, attemptDeadline, CausalPrefix.Stage.JOURNAL, all, begins, List.of(topics.journal())));
        fences.addAll(stage(progress, reader, attemptDeadline, CausalPrefix.Stage.CONTEXT, all, begins, List.of(topics.context())));
        var shardFences = stage(progress, reader, attemptDeadline, CausalPrefix.Stage.SHARD, all, begins, List.of(topics.shards()));
        var committed = progress.refresh();
        for (var fence : java.util.stream.Stream.concat(fences.stream(), shardFences.stream()).toList()) {
            var position = committed.get(fence.coordinate());
            if ((position == null ? fence.retainedStart() : position.offset()) < fence.appliedNext()) {
                throw new IllegalStateException("Consumer position regressed during attestation");
            }
        }
        fences.addAll(timed("shard_tail", () -> shardRecordFences(reader, attemptDeadline, shardFences)));
        var retained = timed("retained_starts", () -> reader.beginningOffsets(all, BROKER_DEADLINE));
        if (fences.stream().anyMatch(f -> retained.get(f.coordinate()) != f.retainedStart())) {
            throw new IllegalStateException("Retention changed while attesting cut");
        }
        if (!all.equals(partitions(admin, names)) || !new java.util.HashSet<>(all).equals(retained.keySet())) {
            throw new IllegalStateException("Topic partition set changed during prefix attestation");
        }
        checkDeadline(attemptDeadline);
        return new CausalPrefix(cut.knowledgeCut(), fences);
    }

    private void checkDeadline(Instant deadline) {
        if (!clock.instant().isBefore(deadline)) throw new PrefixPending("Attestation attempt elapsed");
    }

    private List<CausalPrefix.Fence> stage(Progress progress, KafkaConsumer<byte[], byte[]> reader, Instant deadline,
                                           CausalPrefix.Stage stage, List<TopicPartition> all,
                                           Map<TopicPartition, Long> begins, List<String> names) throws Exception {
        var selected = all.stream().filter(partition -> names.contains(partition.topic())).toList();
        if (selected.isEmpty()) throw new IllegalStateException("Missing attestation stage");
        String operation = stage.name().toLowerCase(java.util.Locale.ROOT);
        return timed(operation, () -> fence(progress, reader, deadline, stage, selected, begins));
    }

    private final class Progress {
        private final Admin admin;
        private Map<TopicPartition, OffsetAndMetadata> positions;

        private Progress(Admin admin) { this.admin = admin; }

        private Map<TopicPartition, OffsetAndMetadata> current() throws Exception {
            return positions == null ? refresh() : positions;
        }

        private Map<TopicPartition, OffsetAndMetadata> refresh() throws Exception {
            positions = timed("group_offsets", () -> admin.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata().get(2, TimeUnit.SECONDS));
            return positions;
        }
    }

    @FunctionalInterface
    private interface BrokerCall<T> { T call() throws Exception; }

    private <T> T timed(String operation, BrokerCall<T> call) throws Exception {
        long start = System.nanoTime();
        try {
            return call.call();
        } finally {
            if (metrics != null) metrics.timer("qfae.shadow.cut.broker", "operation", operation)
                    .record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    /** Consumer-group offsets can advance over non-data records. Match shard-local state to visible records only. */
    private List<CausalPrefix.Fence> shardRecordFences(KafkaConsumer<byte[], byte[]> reader, Instant deadline,
                                                       List<CausalPrefix.Fence> brokerFences) {
        var partitions = brokerFences.stream().map(CausalPrefix.Fence::coordinate).toList();
        reader.assign(partitions);
        reader.resume(partitions);
        var starts = new HashMap<TopicPartition, Long>();
        var last = new HashMap<TopicPartition, Long>();
        var result = new ArrayList<CausalPrefix.Fence>();
        for (var fence : brokerFences) {
            long start = Math.max(fence.retainedStart(), fence.stableEndExclusive() - 256);
            starts.put(fence.coordinate(), start);
            reader.seek(fence.coordinate(), start);
        }
        var remaining = new ArrayList<>(brokerFences);
        while (!remaining.isEmpty() && clock.instant().isBefore(deadline)) {
            var records = reader.poll(Duration.ofMillis(75));
            var finished = new ArrayList<CausalPrefix.Fence>();
            for (var fence : remaining) {
                var partition = fence.coordinate();
                for (var record : records.records(partition)) {
                    if (record.offset() < fence.stableEndExclusive()) last.put(partition, record.offset() + 1);
                }
                if (reader.position(partition, BROKER_DEADLINE) < fence.stableEndExclusive()) continue;
                Long applied = last.get(partition);
                if (applied == null && starts.get(partition) != fence.retainedStart()) {
                    throw new IllegalStateException("Visible shard tail is outside the bounded control-record scan");
                }
                result.add(new CausalPrefix.Fence(fence.stage(), fence.topic(), fence.partition(), fence.topicId(),
                        fence.retainedStart(), fence.stableEndExclusive(), applied == null ? fence.retainedStart() : applied));
                reader.pause(List.of(partition));
                finished.add(fence);
            }
            remaining.removeAll(finished);
        }
        if (!remaining.isEmpty()) throw new PrefixPending("Cannot read visible shard tail before attempt deadline");
        return List.copyOf(result);
    }

    private List<CausalPrefix.Fence> fence(Progress progress, KafkaConsumer<byte[], byte[]> reader,
                                          Instant deadline, CausalPrefix.Stage stage, List<TopicPartition> partitions,
                                          Map<TopicPartition, Long> begins) throws Exception {
        checkDeadline(deadline);
        var request = new HashMap<TopicPartition, OffsetSpec>();
        for (var partition : partitions) request.put(partition, OffsetSpec.latest());
        var ends = timed("stable_ends", () -> progress.admin.listOffsets(request,
                new ListOffsetsOptions(IsolationLevel.READ_COMMITTED)).all().get(2, TimeUnit.SECONDS));
        var awaiting = new ArrayList<>(partitions);
        var complete = new ArrayList<CausalPrefix.Fence>();
        Map<TopicPartition, OffsetAndMetadata> committed = progress.current();
        var lastProbe = new HashMap<TopicPartition, Long>();
        long fallbackAt = 0;
        while (!awaiting.isEmpty() && clock.instant().isBefore(deadline)) {
            var lagging = new ArrayList<TopicPartition>();
            for (var partition : awaiting) {
                long begin = begins.get(partition);
                long end = ends.get(partition).offset();
                OffsetAndMetadata member = committed.get(partition);
                if (end < begin || member != null && member.offset() < begin) {
                    throw new IllegalStateException("Retained input gap");
                }
                long next = member == null ? begin : member.offset();
                if (next >= end) {
                    complete.add(new CausalPrefix.Fence(stage, partition.topic(), partition.partition(),
                            topicIds.get(partition.topic()), begin, end, Math.min(next, end)));
                } else {
                    lagging.add(partition);
                }
            }
            awaiting.retainAll(lagging);
            if (awaiting.isEmpty()) break;
            long now = System.nanoTime();
            var probe = new ArrayList<TopicPartition>();
            for (var partition : lagging) {
                var position = committed.get(partition);
                long next = position == null ? begins.get(partition) : position.offset();
                if (now >= fallbackAt || !Objects.equals(lastProbe.get(partition), next)) {
                    lastProbe.put(partition, next);
                    probe.add(partition);
                }
            }
            if (!probe.isEmpty()) {
                reader.assign(probe);
                reader.resume(probe);
                for (var partition : probe) reader.seek(partition, lastProbe.get(partition));
                var pending = timed("visible_gap_poll", () -> reader.poll(Duration.ofMillis(75)));
                for (var partition : probe) {
                    long target = ends.get(partition).offset();
                    // A visible record before the stable boundary still needs committed processor progress.
                    if (pending.records(partition).stream().anyMatch(record -> record.offset() < target)
                            || reader.position(partition, BROKER_DEADLINE) < target) continue;
                    var position = committed.get(partition);
                    long start = begins.get(partition);
                    complete.add(new CausalPrefix.Fence(stage, partition.topic(), partition.partition(),
                            topicIds.get(partition.topic()), start, target, position == null ? start : position.offset()));
                    awaiting.remove(partition);
                }
                fallbackAt = now + TimeUnit.MILLISECONDS.toNanos(250);
            }
            if (!awaiting.isEmpty()) {
                Thread.sleep(50);
                committed = progress.refresh();
            }
        }
        if (!awaiting.isEmpty()) throw new PrefixPending("Application group has unapplied visible input");
        return complete.stream().sorted(Comparator.comparing(CausalPrefix.Fence::topic)
                .thenComparingInt(CausalPrefix.Fence::partition)).toList();
    }

    private List<TopicPartition> partitions(Admin admin, List<String> names) throws Exception {
        var descriptions = timed("topic_metadata", () -> admin.describeTopics(names).allTopicNames().get(2, TimeUnit.SECONDS));
        if (!descriptions.keySet().equals(Set.copyOf(names))) throw new IllegalStateException("Incomplete topic metadata");
        var partitions = new ArrayList<TopicPartition>();
        for (var entry : descriptions.entrySet()) {
            if (!entry.getValue().topicId().toString().equals(topicIds.get(entry.getKey()))) {
                throw new IllegalStateException("Topic identity changed before prefix attestation");
            }
            for (var partition : entry.getValue().partitions()) {
                partitions.add(new TopicPartition(entry.getKey(), partition.partition()));
            }
        }
        if (partitions.isEmpty() || partitions.size() > 128) throw new IllegalStateException("Prefix partition budget");
        return partitions.stream().sorted(Comparator.comparing(TopicPartition::topic)
                .thenComparingInt(TopicPartition::partition)).toList();
    }
}
