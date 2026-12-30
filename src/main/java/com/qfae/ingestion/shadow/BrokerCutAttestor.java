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
import org.apache.kafka.common.KafkaFuture;

/** Bounded control-plane reader. Sequential committed fences compose across the existing EOS stages. */
final class BrokerCutAttestor {
    static final int MAX_PROOF_PARTITIONS = 128;
    static final int PROOF_POLL_MS = 75;
    private static final Duration BROKER_DEADLINE = Duration.ofSeconds(2);
    private final String group;
    private final Map<String, String> topicIds;
    private final Clock clock;
    private final MeterRegistry metrics;
    record ProgressHint(String topic, int partition, String topicId, long committedNext) {}

    static final class TopicEvidenceUnavailable extends IllegalStateException {
        final String disposition;

        TopicEvidenceUnavailable(String disposition, String message) {
            super(message);
            this.disposition = disposition;
        }
    }

    static final class PrefixPending extends IllegalStateException {
        final ProgressHint hint;

        PrefixPending(String reason) { this(reason, null); }

        PrefixPending(String reason, ProgressHint hint) {
            super(reason);
            this.hint = hint;
        }
    }

    final class Budget {
        private final Instant deadline;
        private final long end;

        Budget(Instant deadline) {
            this.deadline = deadline;
            end = System.nanoTime() + Math.max(0, Duration.between(clock.instant(), deadline).toNanos());
        }

        long remainingNanos() {
            return Math.min(end - System.nanoTime(), Duration.between(clock.instant(), deadline).toNanos());
        }

        Duration limit(Duration maximum) {
            long remaining = remainingNanos();
            if (remaining <= 0) throw new PrefixPending("Attestation attempt elapsed");
            return Duration.ofNanos(Math.min(remaining, maximum.toNanos()));
        }

        <T> T await(KafkaFuture<T> result) throws Exception {
            try {
                return result.get(limit(BROKER_DEADLINE).toNanos(), TimeUnit.NANOSECONDS);
            } catch (java.util.concurrent.TimeoutException | org.apache.kafka.common.errors.TimeoutException timeout) {
                throw new PrefixPending("Broker response exceeded the proof budget");
            } catch (java.util.concurrent.ExecutionException failure) {
                if (failure.getCause() instanceof org.apache.kafka.common.errors.TimeoutException) {
                    throw new PrefixPending("Broker timed out during proof collection");
                }
                throw failure;
            }
        }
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
        return attest(admin, reader, cut, sources, topics, attemptDeadline, null);
    }

    CausalPrefix attest(Admin admin, KafkaConsumer<byte[], byte[]> reader, ChainCut cut, List<String> sources,
                        ShadowTopology.Topics topics, Instant attemptDeadline, ProgressHint hint) throws Exception {
        return attest(admin, reader, cut, sources, topics, attemptDeadline, hint, null, 0);
    }

    CausalPrefix attest(Admin admin, KafkaConsumer<byte[], byte[]> reader, ChainCut cut, List<String> sources,
                        ShadowTopology.Topics topics, Instant attemptDeadline, ProgressHint hint,
                        Set<Integer> requiredShards, int ownedPartitionCount) throws Exception {
        if (attemptDeadline.isAfter(cut.deadline())) throw new IllegalArgumentException("Attempt exceeds cut deadline");
        if (clock.instant().isBefore(cut.knowledgeCut())) {
            throw new IllegalArgumentException("Cannot attest future knowledge");
        }
        var budget = new Budget(attemptDeadline);
        budget.limit(BROKER_DEADLINE);
        var names = java.util.stream.Stream.concat(sources.stream(),
                java.util.stream.Stream.of(topics.journal(), topics.context(), topics.shards())).toList();
        var progress = new Progress(admin, budget);
        try {
            // A shard hint from another cohort cannot postpone this proof.
            if (hint == null || requiredShards == null || !topics.shards().equals(hint.topic())
                    || requiredShards.contains(hint.partition())) {
                awaitRetryProgress(progress, names, hint);
            }
            return collect(admin, reader, cut, sources, topics, names, budget, progress, requiredShards, ownedPartitionCount);
        } catch (org.apache.kafka.common.errors.TimeoutException timeout) {
            throw new PrefixPending("Broker read timed out during proof collection");
        }
    }

    private CausalPrefix collect(Admin admin, KafkaConsumer<byte[], byte[]> reader, ChainCut cut, List<String> sources,
                                 ShadowTopology.Topics topics, List<String> names, Budget budget, Progress progress,
                                 Set<Integer> requiredShards, int ownedPartitionCount) throws Exception {
        var described = partitions(admin, names, budget);
        var all = proofPartitions(described, topics, requiredShards, ownedPartitionCount);
        var begins = timed("retained_starts", () -> reader.beginningOffsets(all, budget.limit(BROKER_DEADLINE)));
        var fences = new ArrayList<CausalPrefix.Fence>();
        fences.addAll(stage(progress, reader, budget, CausalPrefix.Stage.SOURCE, all, begins, sources));
        fences.addAll(stage(progress, reader, budget, CausalPrefix.Stage.JOURNAL, all, begins, List.of(topics.journal())));
        fences.addAll(stage(progress, reader, budget, CausalPrefix.Stage.CONTEXT, all, begins, List.of(topics.context())));
        var shardFences = stage(progress, reader, budget, CausalPrefix.Stage.SHARD, all, begins, List.of(topics.shards()));
        var committed = progress.refresh();
        for (var fence : java.util.stream.Stream.concat(fences.stream(), shardFences.stream()).toList()) {
            var position = committed.get(fence.coordinate());
            if ((position == null ? fence.retainedStart() : position.offset()) < fence.appliedNext()) {
                throw new IllegalStateException("Consumer position regressed during attestation");
            }
        }
        fences.addAll(timed("shard_tail", () -> shardRecordFences(reader, budget, shardFences)));
        var retained = timed("retained_starts", () -> reader.beginningOffsets(all, budget.limit(BROKER_DEADLINE)));
        if (fences.stream().anyMatch(f -> retained.get(f.coordinate()) != f.retainedStart())) {
            throw new IllegalStateException("Retention changed while attesting cut");
        }
        if (!described.equals(partitions(admin, names, budget)) || !new java.util.HashSet<>(all).equals(retained.keySet())) {
            throw new IllegalStateException("Topic partition set changed during prefix attestation");
        }
        budget.limit(BROKER_DEADLINE);
        return new CausalPrefix(cut.knowledgeCut(), fences);
    }

    static List<TopicPartition> proofPartitions(List<TopicPartition> described, ShadowTopology.Topics topics,
                                                Set<Integer> requiredShards, int ownedPartitionCount) {
        if (requiredShards != null) {
            if (requiredShards.isEmpty() || requiredShards.stream().anyMatch(id -> id < 0 || id >= ownedPartitionCount)) {
                throw new IllegalStateException("Unproven shard partition coverage");
            }
            var indices = java.util.stream.IntStream.range(0, ownedPartitionCount).boxed()
                    .collect(java.util.stream.Collectors.toSet());
            for (var name : List.of(topics.journal(), topics.context(), topics.shards())) {
                var actual = described.stream().filter(partition -> name.equals(partition.topic()))
                        .map(TopicPartition::partition).collect(java.util.stream.Collectors.toSet());
                if (!actual.equals(indices)) throw new IllegalStateException("Owned partition set changed");
            }
        }
        var selected = requiredShards == null ? described : described.stream()
                .filter(partition -> !topics.shards().equals(partition.topic()) || requiredShards.contains(partition.partition()))
                .toList();
        if (selected.isEmpty() || selected.size() > MAX_PROOF_PARTITIONS) {
            throw new IllegalStateException("Prefix partition budget");
        }
        return selected;
    }

    private void awaitRetryProgress(Progress progress, List<String> names, ProgressHint hint) throws Exception {
        if (hint == null || hint.partition() < 0 || hint.committedNext() < 0 || !names.contains(hint.topic())
                || !Objects.equals(topicIds.get(hint.topic()), hint.topicId())) return;
        var coordinate = new TopicPartition(hint.topic(), hint.partition());
        long start = System.nanoTime();
        long fallback = start + Math.min(TimeUnit.MILLISECONDS.toNanos(600),
                Math.max(0, progress.budget.remainingNanos() / 4));
        var gateBudget = new Budget(clock.instant().plusNanos(Math.max(0, fallback - start)));
        String outcome = "fallback";
        try {
            while (System.nanoTime() < fallback) {
                OffsetAndMetadata position;
                try {
                    position = progress.refresh(gateBudget).get(coordinate);
                } catch (PrefixPending timedOut) {
                    break;
                }
                // A re-created partition or a reset position never proves anything. It only bypasses the wait.
                if (position == null || position.offset() != hint.committedNext()) {
                    outcome = position != null && position.offset() > hint.committedNext() ? "advanced" : "changed";
                    break;
                }
                long remaining = Math.min(fallback - System.nanoTime(), progress.budget.remainingNanos());
                if (remaining > 0) TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(125)));
            }
        } finally {
            if (metrics != null) metrics.timer("qfae.shadow.cut.retry.wait", "result", outcome)
                    .record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    private List<CausalPrefix.Fence> stage(Progress progress, KafkaConsumer<byte[], byte[]> reader, Budget budget,
                                           CausalPrefix.Stage stage, List<TopicPartition> all,
                                           Map<TopicPartition, Long> begins, List<String> names) throws Exception {
        var selected = all.stream().filter(partition -> names.contains(partition.topic())).toList();
        if (selected.isEmpty()) throw new IllegalStateException("Missing attestation stage");
        String operation = stage.name().toLowerCase(java.util.Locale.ROOT);
        return timed(operation, () -> fence(progress, reader, budget, stage, selected, begins));
    }

    private final class Progress {
        private final Admin admin;
        private final Budget budget;
        private Map<TopicPartition, OffsetAndMetadata> positions;

        private Progress(Admin admin, Budget budget) {
            this.admin = admin;
            this.budget = budget;
        }

        private Map<TopicPartition, OffsetAndMetadata> current() throws Exception {
            return positions == null ? refresh() : positions;
        }

        private Map<TopicPartition, OffsetAndMetadata> refresh() throws Exception {
            return refresh(budget);
        }

        private Map<TopicPartition, OffsetAndMetadata> refresh(Budget remaining) throws Exception {
            positions = timed("group_offsets", () -> remaining.await(admin.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata()));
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
    private List<CausalPrefix.Fence> shardRecordFences(KafkaConsumer<byte[], byte[]> reader, Budget budget,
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
        while (!remaining.isEmpty() && budget.remainingNanos() > 0) {
            var records = reader.poll(budget.limit(Duration.ofMillis(PROOF_POLL_MS)));
            var finished = new ArrayList<CausalPrefix.Fence>();
            for (var fence : remaining) {
                var partition = fence.coordinate();
                for (var record : records.records(partition)) {
                    if (record.offset() < fence.stableEndExclusive()) last.put(partition, record.offset() + 1);
                }
                if (reader.position(partition, budget.limit(BROKER_DEADLINE)) < fence.stableEndExclusive()) continue;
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
                                          Budget budget, CausalPrefix.Stage stage, List<TopicPartition> partitions,
                                          Map<TopicPartition, Long> begins) throws Exception {
        budget.limit(BROKER_DEADLINE);
        var request = new HashMap<TopicPartition, OffsetSpec>();
        for (var partition : partitions) request.put(partition, OffsetSpec.latest());
        var ends = timed("stable_ends", () -> budget.await(progress.admin.listOffsets(request,
                new ListOffsetsOptions(IsolationLevel.READ_COMMITTED)).all()));
        var awaiting = new ArrayList<>(partitions);
        var complete = new ArrayList<CausalPrefix.Fence>();
        Map<TopicPartition, OffsetAndMetadata> committed = progress.current();
        var lastProbe = new HashMap<TopicPartition, Long>();
        // A single read-committed witness near the tail can prove that an entire
        // lagging prefix is still pending. It can never prove completion. Do not
        // refetch that prefix at every intermediate group position.
        var visibleThrough = new HashMap<TopicPartition,Long>();
        var sampled = new java.util.HashSet<TopicPartition>();
        long fallbackAt = 0;
        while (!awaiting.isEmpty() && budget.remainingNanos() > 0) {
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
                if (next < visibleThrough.getOrDefault(partition, next)) continue;
                if (now >= fallbackAt || !Objects.equals(lastProbe.get(partition), next)) {
                    lastProbe.put(partition, next);
                    probe.add(partition);
                }
            }
            if (!probe.isEmpty()) {
                reader.assign(probe);
                reader.resume(probe);
                var tailOnly = new java.util.HashSet<TopicPartition>();
                for (var partition : probe) {
                    long start = lastProbe.get(partition);
                    long target = ends.get(partition).offset();
                    if (target-start > 2 && sampled.add(partition)) {
                        tailOnly.add(partition);
                        start = target-2; // Last data plus a possible transaction marker.
                    }
                    reader.seek(partition,start);
                }
                var pending = timed("visible_gap_poll", () -> reader.poll(budget.limit(Duration.ofMillis(PROOF_POLL_MS))));
                for (var partition : probe) {
                    long target = ends.get(partition).offset();
                    // A visible record before the stable boundary still needs committed processor progress.
                    long witnessed = pending.records(partition).stream().mapToLong(record->record.offset()+1)
                            .filter(offset->offset<=target).max().orElse(-1L);
                    if (witnessed >= 0) {
                        visibleThrough.put(partition,witnessed);
                        continue;
                    }
                    if (tailOnly.contains(partition)) {
                        lastProbe.remove(partition);
                        continue;
                    }
                    if (reader.position(partition, budget.limit(BROKER_DEADLINE)) < target) continue;
                    var position = committed.get(partition);
                    long start = begins.get(partition);
                    complete.add(new CausalPrefix.Fence(stage, partition.topic(), partition.partition(),
                            topicIds.get(partition.topic()), start, target, position == null ? start : position.offset()));
                    awaiting.remove(partition);
                }
                fallbackAt = now + TimeUnit.MILLISECONDS.toNanos(250);
            }
            if (!awaiting.isEmpty() && budget.remainingNanos() > 0) {
                try {
                    TimeUnit.NANOSECONDS.sleep(budget.limit(Duration.ofMillis(50)).toNanos());
                    if (budget.remainingNanos() > 0) committed = progress.refresh();
                } catch (PrefixPending timeout) {
                    throw pending(awaiting, committed);
                }
            }
        }
        if (!awaiting.isEmpty()) throw pending(awaiting, committed);
        return complete.stream().sorted(Comparator.comparing(CausalPrefix.Fence::topic)
                .thenComparingInt(CausalPrefix.Fence::partition)).toList();
    }

    private PrefixPending pending(List<TopicPartition> awaiting, Map<TopicPartition, OffsetAndMetadata> committed) {
        ProgressHint hint = awaiting.stream().filter(committed::containsKey).findFirst()
                .map(key -> new ProgressHint(key.topic(), key.partition(), topicIds.get(key.topic()), committed.get(key).offset()))
                .orElse(null);
        return new PrefixPending("Application group has unapplied visible input", hint);
    }

    List<TopicPartition> partitions(Admin admin, List<String> names, Budget budget) throws Exception {
        var descriptions = timed("topic_metadata", () -> budget.await(admin.describeTopics(names).allTopicNames()));
        if (!descriptions.keySet().equals(Set.copyOf(names))) {
            throw new TopicEvidenceUnavailable("INCOMPLETE_TOPIC_METADATA", "Incomplete topic metadata");
        }
        var partitions = new ArrayList<TopicPartition>();
        for (var entry : descriptions.entrySet()) {
            if (!entry.getValue().topicId().toString().equals(topicIds.get(entry.getKey()))) {
                throw new TopicEvidenceUnavailable("SOURCE_TOPIC_ID_CHANGED", "Topic identity changed before prefix attestation");
            }
            for (var partition : entry.getValue().partitions()) {
                partitions.add(new TopicPartition(entry.getKey(), partition.partition()));
            }
        }
        return partitions.stream().sorted(Comparator.comparing(TopicPartition::topic)
                .thenComparingInt(TopicPartition::partition)).toList();
    }
}
