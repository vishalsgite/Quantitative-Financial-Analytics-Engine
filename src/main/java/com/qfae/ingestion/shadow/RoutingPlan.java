package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Fixed placement for an epoch. The partition prefix is parsed by the Kafka partitioner. */
public record RoutingPlan(String epoch, int partitions, BigDecimal strikeBucketWidth,
                          Map<Shard, Integer> placements) {
    private static final ZoneId MARKET_ZONE = ZoneId.of("Asia/Kolkata");

    /** Logical chain identity. Kafka partitions and worker identities do not form part of this key. */
    public record Domain(UUID underlyingId, String exchange, String segment, Instant expiresAt) {
        private static final Pattern COMPONENT = Pattern.compile("[A-Za-z0-9_.:-]{1,128}");

        public Domain {
            Objects.requireNonNull(underlyingId);
            Objects.requireNonNull(expiresAt);
            if (!validComponent(exchange) || !validComponent(segment)) {
                throw new IllegalArgumentException("Invalid exchange or segment in exact domain");
            }
        }

        private static boolean validComponent(String value) {
            return value != null && COMPONENT.matcher(value).matches();
        }

        public String key() {
            return underlyingId + "/" + exchange + "/" + segment + "/" + expiresAt;
        }
    }

    public record Shard(UUID underlyingId, LocalDate expiry, long bucket,
                        String exchange, String segment, Instant expiresAt) {
        public Shard(UUID underlyingId, LocalDate expiry, long bucket) {
            this(underlyingId, expiry, bucket, null, null, null);
        }

        public Shard(Domain domain, long bucket) {
            this(domain.underlyingId(), null, bucket, domain.exchange(), domain.segment(), domain.expiresAt());
        }

        public Shard {
            Objects.requireNonNull(underlyingId);
            if (exchange != null || segment != null || expiresAt != null) {
                if (expiresAt == null || !Domain.validComponent(exchange) || !Domain.validComponent(segment)) {
                    throw new IllegalArgumentException("Incomplete exact domain placement");
                }
                var marketDate = expiresAt.atZone(MARKET_ZONE).toLocalDate();
                if (expiry != null && !marketDate.equals(expiry)) {
                    throw new IllegalArgumentException("Expiry date disagrees with exact domain expiry");
                }
                expiry = marketDate;
            } else {
                Objects.requireNonNull(expiry);
            }
        }

        public String key() {
            if (expiresAt != null) return domain().key() + "/" + bucket;
            return underlyingId + "/" + expiry + "/" + bucket;
        }

        private Domain domain() {
            return new Domain(underlyingId, exchange, segment, expiresAt);
        }

        boolean matches(UUID underlying, String exchange, String segment, Instant expiry) {
            if (!underlyingId.equals(underlying)) return false;
            if (expiresAt == null) return this.expiry.equals(expiry.atZone(MARKET_ZONE).toLocalDate());
            return expiresAt.equals(expiry) && this.exchange.equals(exchange) && this.segment.equals(segment);
        }
    }
    public record Placement(Shard shard, int partition) {}

    public RoutingPlan {
        placements = Map.copyOf(placements);
        if (!epoch.matches("[a-z0-9-]{1,24}") || partitions < 1 || partitions > 128
                || strikeBucketWidth.signum() <= 0 || placements.isEmpty() || placements.size() > 2048
                || placements.values().stream().anyMatch(partition -> partition < 0 || partition >= partitions)) {
            throw new IllegalArgumentException("Invalid shadow routing plan");
        }
        if (placements.keySet().stream().map(shard -> shard.expiresAt() != null).distinct().count() != 1) {
            throw new IllegalArgumentException("Exact and date-only placements require separate epochs");
        }
    }

    public static RoutingPlan from(String epoch, int partitions, BigDecimal bucketWidth, List<Placement> rows) {
        return new RoutingPlan(epoch, partitions, bucketWidth,
                rows.stream().collect(Collectors.toUnmodifiableMap(Placement::shard, Placement::partition)));
    }

    Shard optionShard(Binding binding) {
        return optionShard(binding, null);
    }

    Shard optionShard(Binding binding, Instant effectiveExpiry) {
        long bucket = binding.strike().divide(strikeBucketWidth, 0, RoundingMode.FLOOR).longValueExact();
        if (!exactDomains()) return new Shard(binding.underlyingId(), binding.expiry(), bucket);
        return new Shard(binding.underlyingId(), binding.expiry(), bucket, binding.exchange(), binding.segment(), effectiveExpiry);
    }

    boolean exactDomains() {
        return placements.keySet().iterator().next().expiresAt() != null;
    }

    /** Each required context observation is copied to every option shard in its underlying. */
    Set<Integer> requiredPartitions(ChainCut cut) {
        if (!exactDomains() || !epoch.equals(cut.epoch())) return Set.of();
        return placements.entrySet().stream()
                .filter(entry -> entry.getKey().matches(cut.underlying(), cut.exchange(), cut.segment(), cut.expiry()))
                .map(Map.Entry::getValue).collect(Collectors.toUnmodifiableSet());
    }

    int maxRequiredShardPartitions() {
        if (!exactDomains()) return partitions;
        return placements.entrySet().stream()
                .collect(Collectors.groupingBy(entry -> entry.getKey().domain(),
                        Collectors.mapping(Map.Entry::getValue, Collectors.toSet())))
                .values().stream().mapToInt(Set::size).max().orElseThrow();
    }

    void validateReferences(ReferenceSnapshot.Manifest manifest) {
        var fanout = placements.keySet().stream()
                .collect(Collectors.groupingBy(Shard::underlyingId, Collectors.counting()));
        Set<Shard> referenced = new HashSet<>();
        long stateKeys = 0;
        for (ReferenceSnapshot.Entry entry : manifest.entries()) {
            Binding binding = entry.binding();
            if (binding.product() == Product.OPTION) {
                var shard = optionShard(binding, entry.expiresAt());
                if (!placements.containsKey(shard)) {
                    throw new IllegalArgumentException("Eligible option lacks a shard placement");
                }
                referenced.add(shard);
                stateKeys++;
            } else {
                long targets = fanout.getOrDefault(binding.underlyingId(), 0L);
                if (targets > 64) {
                    throw new IllegalArgumentException("Underlying context fan-out exceeds 64 shards");
                }
                stateKeys += targets;
            }
        }
        if (stateKeys > 20_000) {
            throw new IllegalArgumentException("Shadow deployment exceeds the partition-state key budget");
        }
        if (exactDomains() && !referenced.equals(placements.keySet())) {
            throw new IllegalArgumentException("Exact shard placement lacks a matching option reference");
        }
    }

    String route(Shard shard) {
        Integer partition = placements.get(shard);
        if (partition == null) {
            throw new IllegalArgumentException("Shard absent from routing plan");
        }
        return partition + "|" + epoch + "|" + shard.key();
    }
}
