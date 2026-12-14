package com.qfae.ingestion.shadow;

import com.qfae.ingestion.shadow.CanonicalObservation.Product;
import com.qfae.instrument.client.MarketDataInstrumentClient.UpstreamLiveScope;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Startup check on the pinned private manifest. Source proof still covers every source partition. */
record ScopedLiveUniverse(Map<String, UUID> underlyings, Map<String, UUID> context, boolean futures) {
    ScopedLiveUniverse {
        if (underlyings == null || context == null) {
            throw new IllegalArgumentException("Both underlying and shared-context maps are required");
        }
        underlyings = Map.copyOf(underlyings);
        context = Map.copyOf(context);
        var symbols = new ArrayList<>(underlyings.keySet());
        symbols.addAll(context.keySet());
        var ids = new HashSet<>(underlyings.values());
        ids.addAll(context.values());
        if (underlyings.isEmpty() || context.isEmpty() || ids.size() != symbols.size()
                || symbols.stream().map(ScopedLiveUniverse::symbol).distinct().count() != symbols.size()
                || symbols.stream().anyMatch(name -> !symbol(name).equals(name) || name.isBlank())) {
            throw new IllegalArgumentException("Specify distinct canonical spot and shared-context bindings");
        }
    }

    static void requireMatchingGateway(String manifestDigest, UpstreamLiveScope gateway) {
        if (gateway == null || !gateway.gateway() || !gateway.restricted()
                || !manifestDigest.equals(gateway.manifestSha256())) {
            throw new IllegalStateException("The active MBDC gateway must use the same restricted live manifest");
        }
    }

    void validate(ShadowConfiguration.Deployment deployment) {
        var active = Set.copyOf(underlyings.values());
        var anchors = new HashMap<>(underlyings);
        anchors.putAll(context);
        var seenAnchors = new HashSet<UUID>();
        var futureUnderlyings = new HashSet<UUID>();
        var tradable = new HashSet<UUID>();
        var domains = new HashSet<RoutingPlan.Domain>();
        for (var entry : deployment.references().entries()) {
            var binding = entry.binding();
            tradable.add(binding.canonicalId());
            if (binding.product() == Product.SPOT) {
                if (!binding.canonicalId().equals(binding.underlyingId())
                        || !binding.canonicalId().equals(anchors.get(symbol(binding.symbol())))) {
                    throw new IllegalArgumentException("Spot or shared context disagrees with restricted live scope");
                }
                seenAnchors.add(binding.canonicalId());
                continue;
            }
            if (!active.contains(binding.underlyingId())) {
                throw new IllegalArgumentException("Derivative belongs to a disabled live underlying");
            }
            if (binding.product() == Product.FUTURE) futureUnderlyings.add(binding.underlyingId());
            if (binding.product() == Product.OPTION) {
                domains.add(new RoutingPlan.Domain(binding.underlyingId(), binding.exchange(),
                        binding.segment(), entry.expiresAt()));
            }
        }
        var schedules = deployment.autoCuts() == null ? List.<ChainCut.Automatic>of() : deployment.autoCuts();
        var scheduled = new HashSet<RoutingPlan.Domain>();
        for (var cut : schedules) {
            if (!scheduled.add(new RoutingPlan.Domain(cut.underlying(), cut.exchange(), cut.segment(), cut.expiry()))) {
                throw new IllegalArgumentException("Duplicate exact-expiry schedule in the restricted live scope");
            }
        }
        var windows = deployment.volatilityWindows() == null ? List.<VolatilityCutWork.Policy>of() : deployment.volatilityWindows();
        if (!seenAnchors.equals(Set.copyOf(anchors.values()))
                || !futureUnderlyings.equals(futures ? active : Set.of())
                || !scheduled.equals(domains) || !domains.stream().map(RoutingPlan.Domain::underlyingId)
                        .collect(java.util.stream.Collectors.toSet()).equals(active)
                || windows.stream().anyMatch(window -> !tradable.contains(window.instrument()))) {
            throw new IllegalArgumentException("Restricted live manifest has missing or inconsistent evidence or schedules");
        }
    }

    private static String symbol(String value) {
        return value.trim().toUpperCase(Locale.ROOT);
    }
}
