package com.qfae.ingestion.shadow;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** Verification by source topic, partition and offset, independent of event UUID deduplication. */
final class PerformanceAccounting {
    private PerformanceAccounting() {}

    record Mark(CanonicalObservation.Reason reason, long observedAt) {}

    static final class Receipt {
        private final Map<String, Mark> stages = new HashMap<>();
        private final Map<String, Mark> routes = new HashMap<>();
        private Mark rejected;

        void record(ShadowTopology.Progress progress, long observedAt) {
            if (progress.stage().equals("shard-correction")) return;
            boolean shard = progress.stage().equals("shard");
            var marks = shard ? routes : stages;
            String key = shard ? progress.route() : progress.stage();
            if (marks.putIfAbsent(key, new Mark(progress.disposition(), observedAt)) != null) {
                throw new IllegalStateException("Duplicate progress for source " + progress.source() + " at " + key);
            }
        }

        Map<String, Mark> routes() { return Map.copyOf(routes); }
        Mark stage(String name) { return stages.get(name); }

        void reject(CanonicalObservation.Reason reason, long observedAt) {
            if (rejected != null) throw new IllegalStateException("Duplicate ingress disposition");
            rejected = new Mark(reason, observedAt);
        }

        long completion(Set<String> expected, boolean duplicate, boolean context) {
            Mark ingress = stages.get("ingress");
            Mark router = stages.get("router");
            if (!expected.containsAll(routes.keySet())) throw new IllegalStateException("Unexpected destination route");
            if (rejected != null && ingress != null) {
                if (router != null || !routes.isEmpty() || rejected.reason() != ingress.reason()) {
                    throw new IllegalStateException("Rejected source moved beyond ingress");
                }
                return Math.max(ingress.observedAt(), rejected.observedAt());
            }
            if (ingress == null || router == null) return 0;
            if (duplicate) {
                if (router.reason() != CanonicalObservation.Reason.DUPLICATE || !routes.isEmpty()) {
                    throw new IllegalStateException("Duplicate was not suppressed at router");
                }
                return Math.max(ingress.observedAt(), router.observedAt());
            }
            if (router.reason() != CanonicalObservation.Reason.ACCEPTED) {
                if (!routes.isEmpty()) throw new IllegalStateException("Rejected source reached shard route");
                return Math.max(ingress.observedAt(), router.observedAt());
            }
            if ((context && !stages.containsKey("context")) || routes.size() != expected.size()) return 0;
            long last = Math.max(ingress.observedAt(), router.observedAt());
            if (context) last = Math.max(last, stages.get("context").observedAt());
            for (Mark route : routes.values()) last = Math.max(last, route.observedAt());
            return last;
        }

        boolean useful() {
            return stages.containsKey("router") && stages.get("router").reason() == CanonicalObservation.Reason.ACCEPTED
                    && routes.values().stream().allMatch(mark -> mark.reason() == CanonicalObservation.Reason.ACCEPTED
                    || mark.reason() == CanonicalObservation.Reason.RETAINED_WITH_EVICTION);
        }
    }
}
