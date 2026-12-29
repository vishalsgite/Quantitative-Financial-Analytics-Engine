package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.pricing.model.PricingModelType.BLACK_SCHOLES_MERTON;
import static com.qfae.pricing.service.AlignedOptionValuation.PremiumSource.MID;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.qfae.futures.basis.ImpliedCarryCalculator;
import com.qfae.futures.basis.ParityForwardCalculator;
import com.qfae.liquidity.depth.DepthImbalanceCalculator;
import com.qfae.liquidity.depth.MicropriceCalculator;
import com.qfae.optionchain.maxpain.SettlementPayoffCalculator;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.service.AlignedOptionValuation;
import com.qfae.pricing.service.PremiumAttribution;
import com.qfae.volatility.implied.PointInTimeSurface;
import com.qfae.volatility.implied.QuotedSurface;
import java.math.BigDecimal;
import java.math.MathContext;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;

/** Bounded worker for a configured universe. It never converts shard positions into source watermarks. */
final class ChainCutAnalytics {
    private final String config;
    private static final MathContext DECIMAL = MathContext.DECIMAL128;
    record Display(BigDecimal bandBps, long sweepUnits) {
        Display {
            if (bandBps.signum() < 0 || sweepUnits < 1) throw new IllegalArgumentException("Invalid display units");
        }
    }
    record Policy(AlignedOptionValuation.Policy pricing, Duration baselineAge, int fitSweeps, Display display, BigDecimal concentrationShare,
                  @JsonInclude(JsonInclude.Include.NON_NULL) ProviderPolicy providers) {
        Policy(AlignedOptionValuation.Policy pricing, Duration baselineAge, int fitSweeps, Display display,
               BigDecimal concentrationShare) {
            this(pricing,baselineAge,fitSweeps,display,concentrationShare,null);
        }
        Policy {
            Objects.requireNonNull(pricing);
            if (concentrationShare != null && (concentrationShare.signum() <= 0 || concentrationShare.compareTo(BigDecimal.ONE)>0))
                throw new IllegalArgumentException("Invalid concentration threshold");
            if (baselineAge.isNegative() || baselineAge.compareTo(pricing.maxOptionAge()) < 0
                    || fitSweeps < 0 || fitSweeps > 100_000) throw new IllegalArgumentException("Invalid chain policy");
        }
        static Policy defaults() {
            Duration fresh = Duration.ofSeconds(5);
            return new Policy(new AlignedOptionValuation.Policy(fresh, fresh, Duration.ofSeconds(1), fresh,
                    new BigDecimal("50"), true, false), Duration.ofMinutes(5), 2048, null, null);
        }
    }
    private final Policy policy;
    Policy policy() { return policy; }
    private final AlignedOptionValuation valuation;
    private final DepthImbalanceCalculator imbalance = new DepthImbalanceCalculator();
    private final MicropriceCalculator microprice = new MicropriceCalculator();
    private final ImpliedCarryCalculator carry = new ImpliedCarryCalculator();

    ChainCutAnalytics(AlignedOptionValuation valuation) {
        this(valuation, LiveIvHistory.DEFAULT);
    }

    ChainCutAnalytics(AlignedOptionValuation valuation, LiveIvHistory.Policy historyPolicy) {
        this(valuation, historyPolicy, Policy.defaults());
    }

    ChainCutAnalytics(AlignedOptionValuation valuation, LiveIvHistory.Policy historyPolicy, Policy policy) {
        this.valuation = valuation;
        this.policy = policy;
        this.config = CutIdentity.hash("chain-live-shadow-v5", policy, valuation.numericalPolicy(),
                QuotedSurface.VERSION, "configured-membership", historyPolicy);
    }

    record Input(UUID observationId, UUID instrumentId, String provider, String topic, int partition,
                 String offset, Instant eventAt, Instant knownAt, String instanceId, Delivery delivery, UUID masterVersion) {
        Input(UUID observationId, UUID instrumentId, String provider, String topic, int partition,
              String offset, Instant eventAt, Instant knownAt) {
            this(observationId, instrumentId, provider, topic, partition, offset, eventAt, knownAt, null, null, null);
        }
        static Input of(CanonicalObservation observation) {
            var source = observation.source();
            return new Input(observation.id(), observation.instrument().canonicalId(), observation.instrument().provider(),
                    source.topic(), source.partition(), Long.toString(source.offset()),
                    observation.clocks().marketAt(), observation.clocks().knownAt(), source.instanceId(),
                    source.wire() == null ? null : source.wire().delivery(),
                    source.wire() == null ? null : source.wire().masterVersion());
        }
    }
    record Premium(String source, String observedInrPerUnit, Double impliedVolatilityDecimal, String convergence,
                   Double residualInrPerUnit, Double halfTickVolatilityUncertainty,
                   com.qfae.pricing.iv.ImpliedVolatilityResult.MarketPolicy marketPolicy,
                   BlackScholesFormula.Greeks rawGreeksPerUnit, int iterations, Double bracketLow, Double bracketHigh,
                   @JsonInclude(JsonInclude.Include.NON_NULL) CalibrationDetail detail) {}
    record CalibrationDetail(Double rawVega, Double repricedInr, Double vegaPerPoint, Double rhoPerPoint,
                             Double thetaPerCalendarDay, Double charmPerCalendarDay, String numericalQuality,
                             @JsonInclude(JsonInclude.Include.NON_NULL)
                             com.qfae.pricing.blackscholes.Sensitivities.Higher higher) {
        static CalibrationDetail of(AlignedOptionValuation.Calibration calibration, BlackScholesFormula.Input input) {
            var iv = calibration.inversion();
            var value = calibration.marketCalibratedReprice();
            var g = value == null ? null : value.greeks();
            return new CalibrationDetail(iv.rawVega(), iv.repricedPremium(), g == null ? null : g.vegaPerPoint(),
                    g == null ? null : g.rhoPerPoint(), g == null ? null : g.thetaPerDay(365),
                    g == null ? null : g.charmPerDay(365), value == null ? iv.status().name() : value.status().name(),
                    value==null ? null : com.qfae.pricing.blackscholes.Sensitivities.higher(input,iv.impliedVolatility(),value));
        }
    }
    record Book(String status, String bidInrPerUnit, String askInrPerUnit, String midInrPerUnit,
                String spreadInrPerUnit, String relativeSpread, String spreadTicks,
                String bidVisibleQuantity, String askVisibleQuantity, int bidLevels, int askLevels,
                Double topImbalance, Double visibleImbalance, String micropriceInrPerUnit, long ageMillis,
                DisplayedBook.Snapshot displayed) {}
    record Changes(String rawOiChange, String rawVolumeDelta, String volumeStatus, long intervalMillis, Input baseline,
                   String oiChangePercent, String priceOiDirection, DisplayedBook.Change quoteChange,
                   @JsonInclude(JsonInclude.Include.NON_NULL) Positioning.Move positioning) {}
    record Leg(UUID contract, String strikeInr, Side side, String specVersion, Integer lotSize, String tickSize,
               String lastTradedInrPerUnit, Instant lastTradedAt, String rawOpenInterest, String rawCumulativeVolume,
               Reason valuationQuality, List<Premium> premiums, Book book, Input input, Changes changes,
               @JsonInclude(JsonInclude.Include.NON_NULL) PricingInputs.Evidence pricing) {}
    record PriorBasis(UUID contract, Instant maturity, String contractVersion, String basisInrPerUnit, Instant tradedAt, Input input) {}
    record BasisChange(String changeInrPerUnit, String velocityInrPerUnitPerSecond, Instant baselineCut, Instant baselineTradeAt,
                       Input baselineFuture, Input baselineSpot) {}
    record Future(UUID contract, Instant maturity, Instant tradedAt, String futuresInrPerUnit, String spotInrPerUnit, String basisInrPerUnit,
                  String relativeBasis, Double annualizedLogCarry, Double theoreticalForwardInrPerUnit,
                  String spreadFromPriorMaturityInrPerUnit, Input input, String contractVersion, BasisChange basisChange,
                  String carryConvention, Double fairValueResidualInrPerUnit, BigDecimal openInterestUnits,
                  Rollover observedPair) {}
    record Rollover(UUID previousObservedMaturity, BigDecimal deferredShareOfCombinedUnits) {}
    record Coverage(int expected, int observed, int eligible, int missingShards, int unknownOpenInterest,
                    int unknownVolume, boolean sourcePrefixVerified, String cohortScope) {}
    record Exposure(Side side, int eligible, int expected, String coordinate, String rule, String unitReference,
                    BigDecimal grossAbsoluteDelta, BigDecimal grossGamma, BigDecimal grossVegaPerPoint,
                    BigDecimal grossThetaPerYear, BigDecimal grossAbsoluteVannaPerPoint,
                    BigDecimal grossAbsoluteCharmPerYear) {}
    record ScenarioSet(UUID contract, String origin, List<PremiumAttribution.Scenario> results) {}
    record AttributionPoint(UUID contract, String specVersion, BlackScholesFormula.Input input, double volatility,
                            String marketPremiumInrPerUnit, Input option, Input context) {}
    record Prior(Instant marketCut, Instant knowledgeCut, String referenceGeneration, List<AttributionPoint> points,
                 Input spot, List<PriorBasis> basis, UUID eventId, ChainCut.Carry carry,
                 @JsonInclude(JsonInclude.Include.NON_NULL) String providerPolicy) {
        Prior(Instant marketCut, Instant knowledgeCut, String referenceGeneration, List<AttributionPoint> points,
              Input spot, List<PriorBasis> basis) {
            this(marketCut, knowledgeCut, referenceGeneration, points, spot, basis, null, null, null);
        }
    }
    record Attribution(UUID contract, Instant startingMarketCut, Instant startingKnowledgeCut, Input startingOption,
                       Input startingContext, PremiumAttribution.Change change, double observedPremiumChange,
                       double marketResidual, String origin, UUID baselineChainEventId,
                       ChainCut.Carry baselineCarry, AttributionPoint baselineValuation, AttributionPoint currentValuation) {}
    record Calculation(Envelope event, Prior next, List<com.qfae.volatility.implied.PointInTimeIvHistory.Sample> midSamples) {
        Calculation(Envelope event, Prior next) { this(event, next, List.of()); }
    }
    record ShardPosition(String route, String observedShardPrefix) {}
    record ProviderEvidence(String version, ProviderPolicy.Mode mode, String policyId,
                            String authority, List<String> frames) {}
    record Summary(UUID underlying, Instant expiry, String exchange, String segment, Coverage coverage,
                   List<Leg> legs, List<Future> futures, List<ParityForwardCalculator.Band> parity,
                   String observedOiPcr, String putRawOi, String callRawOi, String quantityQuality,
                   String atmSpotStrikeInr, PointInTimeSurface.Value localAtm, List<PointInTimeSurface.Flag> surfaceFlags,
                   Input spotContext, List<String> missingRoutes, List<UUID> missingContracts,
                   List<ShardPosition> observedShardPositions, List<Exposure> grossExposures, List<ScenarioSet> scenarios,
                   List<Attribution> attributions, String surfaceCompleteness, CausalPrefix causalPrefix,
                   String comparableVolumePcr, SettlementPayoffCalculator.Minimum maxPain,
                   Double volatilityRiskReversal25, Double volatilityButterfly25, List<UUID> outsideSession,
                   QuotedSurface.Fit estimatedSurface, ChainDiagnostics.Slice diagnostics,
                   @JsonInclude(JsonInclude.Include.NON_NULL) ParityForwardCalculator.Estimate parityEstimate,
                   @JsonInclude(JsonInclude.Include.NON_NULL) String attributionStatus,
                   @JsonInclude(JsonInclude.Include.NON_NULL) ProviderEvidence providerEvidence,
                   @JsonInclude(JsonInclude.Include.NON_NULL) Positioning.LivePairs matchedPositions) {}
    record Envelope(int schemaVersion, String eventType, UUID eventId, String logicalKey, UUID revisionId,
                    UUID supersedesEventId,
                    String authority, Instant eventAt, Instant cutoffAt, Instant knowledgeCut, Instant inputKnownAt,
                    Instant calculatedAt, Instant durablyAvailableAt, String timeMode, String formulaVersion,
                    String calculationConfigHash, String referenceSnapshotId, String topologyEpoch,
                    String completeness, List<String> reasons, boolean eligibleForPointInTime, Summary payload,
                    List<UUID> expectedContracts, ChainCut.Carry carryEvidence, ChainCut.RevisionAuthority revisionAuthority) {
        Envelope superseding(UUID earlier) {
            return new Envelope(schemaVersion, eventType, eventId, logicalKey, revisionId, earlier, authority, eventAt,
                    cutoffAt, knowledgeCut, inputKnownAt, calculatedAt, durablyAvailableAt, timeMode, formulaVersion,
                    calculationConfigHash, referenceSnapshotId, topologyEpoch, completeness, reasons, eligibleForPointInTime,
                    payload, expectedContracts, carryEvidence, revisionAuthority);
        }
    }

    String policyId() { return config; }

    Calculation calculate(ChainCutCoordinator.Pending active, Instant now, Prior prior, String outputTopic) {
        var cut = active.cut();
        if (!cut.carry().appliesAt(cut.marketCut(), cut.knowledgeCut())) {
            return new Calculation(envelope(active, now, "UNKNOWN", List.of("REFERENCE_EXPIRED"), null, outputTopic), null);
        }
        if (active.conflict()) return new Calculation(unavailable(active, now, outputTopic), null);
        var captures = active.captures().values();
        var spots = captures.stream().map(ChainCut.Capture::spot).filter(Objects::nonNull).distinct().toList();
        var spot = spots.size() == 1 ? spots.getFirst() : null;
        var options = new TreeMap<UUID, CanonicalObservation>();
        var baselines = new java.util.HashMap<UUID, CanonicalObservation>();
        for (var part : captures) {
            for (var quote : part.options()) {
                if (options.putIfAbsent(quote.instrument().canonicalId(), quote) != null) {
                    return new Calculation(unavailable(active, now, outputTopic), null);
                }
            }
            for (var baseline : part.baselines()) baselines.put(baseline.instrument().canonicalId(), baseline);
        }
        var providers = policy.providers();
        String providerId = providers == null ? null : CutIdentity.hash(providers);
        if (prior != null && !Objects.equals(providerId,prior.providerPolicy())) prior = null;
        ProviderEvidence providerEvidence = null;
        if (providers != null) {
            var frames = new ArrayList<String>();
            String problem = spot == null ? "MISSING_CONTEXT" : null;
            if (spot != null) {
                var first = providers.admitted(spot,cut);
                frames.add(first.id());
                problem = first.unavailable();
                for (var o : options.values()) {
                    if (problem != null) break;
                    var option = providers.admitted(o,cut);
                    frames.add(option.id());
                    problem = option.unavailable();
                    if (problem == null && !PricingInputs.sameFeed(spot,o)) problem = "SOURCE_MISMATCH";
                }
            }
            if (problem != null)
                return new Calculation(envelope(active,now,"UNKNOWN",List.of("PROVIDER_" + problem),null,outputTopic),null);
            providerEvidence = new ProviderEvidence(providers.version(),providers.mode(),providerId,
                    "MBDC_ADMITTED_KITE",List.copyOf(frames));
        }
        var candidates = cut.carry().pricing() == null ? List.<CanonicalObservation>of()
                : captures.stream().flatMap(c -> c.futures().stream()).distinct()
                        .filter(f -> providers == null || providers.reject(f,cut) == null).toList();
        var resolved = PricingInputs.resolve(cut, spot, candidates, options.values(), policy.pricing());
        if (resolved.failure() != null) {
            return new Calculation(envelope(active, now, "UNKNOWN", List.of(resolved.failure()), null, outputTopic), null);
        }
        var context = resolved.context();
        var history = new ShardHistory(context == null ? List.of() : List.of(context));
        var carryEvidence = cut.carry();
        var financial = carryEvidence.pricing();
        var legs = new ArrayList<Leg>();
        var priceResults = new ArrayList<AlignedOptionValuation.Result>();
        var oi = new EnumMap<Side, BigDecimal>(Side.class);
        int missingOi = 0, missingVolume = 0;
        for (var observation : options.values()) {
            var binding = observation.instrument();
            var quote = (Quote) observation.body();
            var result = valuation.calculate(new ShardHistory(List.of(observation)), binding.canonicalId(),
                    history, context == null ? cut.underlying() : context.instrument().canonicalId(), resolved.model(),
                    cut.marketCut(), cut.knowledgeCut(), new AlignedOptionValuation.Terms(binding.canonicalId(),
                            binding.specVersion(), cut.generation(), cut.expiry(), carryEvidence.knownAt(),
                            resolved.rates().rate(), resolved.rates().dividend(), carryEvidence.rateRef(), carryEvidence.yieldRef()),
                    premiumPolicy(observation,cut), PricingInputs.volatility(financial, binding), resolved.constructed());
            if (result.calibrations().containsKey(MID)) priceResults.add(result);
            if (quote.openInterest() == null) missingOi++;
            else oi.merge(binding.side(), BigDecimal.valueOf(quote.openInterest()), BigDecimal::add);
            if (quote.totalVolume() == null) missingVolume++;
            var premiums = result.calibrations().entrySet().stream().sorted(java.util.Map.Entry.comparingByKey())
                    .map(cell -> {
                        var calibrated = cell.getValue();
                        var iv = calibrated.inversion();
                        var value = calibrated.marketCalibratedReprice();
                        return new Premium(cell.getKey().name(), decimal(calibrated.observedPremium()),
                                iv.impliedVolatility(), iv.status().name(), iv.finalPriceResidual(),
                                iv.halfTickVolatilityUncertainty(), iv.marketPolicy(), value == null ? null : value.greeks(),
                                iv.iterations(), iv.bracketLow(), iv.bracketHigh(),
                                financial == null ? null : CalibrationDetail.of(calibrated,result.input()));
                    }).toList();
            legs.add(new Leg(binding.canonicalId(), decimal(binding.strike()), binding.side(), binding.specVersion(),
                    binding.lotSize(), decimal(binding.tickSize()), decimal(quote.lastPrice()),
                    observation.clocks().lastTradeAt(), count(quote.openInterest()), count(quote.totalVolume()),
                    result.inputQuality(), premiums, book(observation, cut), Input.of(observation),
                    changes(cut,baselines.get(binding.canonicalId()), observation),
                    financial == null ? null : PricingInputs.evidence(cut, resolved, spot, result)));
        }
        var surface = new PointInTimeSurface().build(new PointInTimeSurface.Cut(cut.underlying(), cut.marketCut(),
                cut.knowledgeCut(), cut.generation(), cut.expiry(), resolved.model(), MID), priceResults, 1e-6);
        boolean forwardProgress = prior == null || cut.marketCut().isAfter(prior.marketCut())
                && !cut.knowledgeCut().isBefore(prior.knowledgeCut());
        var futures = futures(active, spot, forwardProgress ? prior : null);
        var missingRoutes = active.expected().stream().filter(route -> !active.captures().containsKey(route)).toList();
        var prefix = active.retainedPrefix() == null ? cut.prefix() : active.retainedPrefix();
        boolean fenced = prefix != null && missingRoutes.isEmpty()
                && captures.stream().allMatch(part -> part.spot() != null && prefix.covers(part.spot())
                    && part.options().stream().allMatch(prefix::covers)
                    && part.baselines().stream().allMatch(prefix::covers)
                    && part.futures().stream().allMatch(prefix::covers));
        var rejected = captures.stream().flatMap(c -> c.outsideSession().stream()).filter(id -> !options.containsKey(id))
                .distinct().sorted().toList();
        var coverage = new Coverage(active.contracts().size(), legs.size() + rejected.size(), (int) priceResults.stream()
                .filter(r -> r.calibrations().get(MID).inversion().isSuccess()).count(), missingRoutes.size(),
                missingOi, missingVolume, fenced, "CONFIGURED_MANIFEST");
        var ce = oi.get(Side.CE);
        var pe = oi.get(Side.PE);
        boolean compatibleRawOi = options.values().stream().map(o -> o.instrument().provider()).distinct().count() == 1;
        var spotPrice = spot == null ? null : ((Quote) spot.body()).lastPrice();
        var atm = spotPrice == null ? null : options.values().stream().map(o -> o.instrument().strike())
                .min(Comparator.comparing((BigDecimal k) -> k.subtract(spotPrice).abs()).thenComparing(BigDecimal::compareTo))
                .orElse(null);
        var points = attributionPoints(priceResults);
        var attributions = forwardProgress ? attributions(cut, prior, points) : List.<Attribution>of();
        var bands = parity(priceResults, cut);
        var result = new Summary(cut.underlying(), cut.expiry(), cut.exchange(), cut.segment(), coverage, List.copyOf(legs),
                futures, bands, compatibleRawOi && pe != null && ce != null && ce.signum() > 0
                        ? decimal(pe.divide(ce, DECIMAL)) : null, compatibleRawOi ? decimal(pe) : null,
                compatibleRawOi ? decimal(ce) : null, "PROVIDER_RAW_MULTIPLIER_UNATTESTED",
                decimal(atm), surface.atm(), surface.flags(), spot == null ? null : Input.of(spot), missingRoutes,
                active.contracts().stream().filter(id -> !options.containsKey(id)).toList(),
                captures.stream().map(part -> new ShardPosition(part.route(), Long.toString(part.observedShardPrefix()))).toList(),
                exposures(cut, priceResults, active.expectedCalls(), active.contracts().size() - active.expectedCalls()),
                scenarios(cut, atm, priceResults), attributions, "PARTIAL", fenced ? prefix : null,
                comparableVolumePcr(legs, active.contracts().size()), maxPain(cut, options, fenced, spotPrice, active.contracts().size()),
                surface.riskReversal25(), surface.butterfly25(), rejected,
                fenced && coverage.eligible() == coverage.expected() && active.contracts().size() == priceResults.size()
                        ? QuotedSurface.estimate(surface.cut(), priceResults, policy.pricing().maxSkew(),
                                policy.fitSweeps(), valuation.solver())
                        : QuotedSurface.withheld(),
                fenced && compatibleRawOi && coverage.eligible() == coverage.expected()
                        ? ChainDiagnostics.summarize(cut, priceResults, spotPrice, surface.forward(), policy.concentrationShare())
                        : null,
                financial == null || !synchronous(priceResults) ? null
                        : ParityForwardCalculator.estimate(bands, surface.forward()),
                financial == null ? null : prior == null ? "NO_COMPATIBLE_BASELINE"
                        : !forwardProgress ? "OUT_OF_ORDER"
                        : attributions.size() == legs.size() ? "MATCHED"
                        : "UNMATCHED_CONTRACT_MODEL_SOURCE_OR_AGE",providerEvidence,
                fenced && coverage.eligible()==coverage.expected() && missingRoutes.isEmpty()
                        && active.contracts().size()==legs.size() ? Positioning.matched(cut,legs,options,baselines) : null);
        var reasons = new ArrayList<String>();
        if (!fenced) reasons.add("SOURCE_PREFIX_UNATTESTED");
        if (!rejected.isEmpty()) reasons.add("OUTSIDE_SESSION");
        if (!missingRoutes.isEmpty()) reasons.add("MISSING_SHARDS");
        if (spots.size() != 1) reasons.add("MISSING_OR_CONFLICTING_SPOT");
        if (options.size() != active.contracts().size()) reasons.add("MISSING_CONSTITUENTS");
        if (coverage.eligible() != coverage.expected()) reasons.add("MISSING_ELIGIBLE_MID_IV");
        if (missingOi != 0 || missingVolume != 0) reasons.add("MISSING_QUANTITY_INPUTS");
        var priorBasis = futures.stream().map(value -> new PriorBasis(value.contract(), value.maturity(), value.contractVersion(),
                value.basisInrPerUnit(), value.tradedAt(), value.input())).toList();
        var event = envelope(active, now, reasons.isEmpty() ? "COMPLETE" : "PARTIAL", List.copyOf(reasons), result, outputTopic);
        var iv = event.eligibleForPointInTime() ? priceResults.stream().map(price ->
                new com.qfae.volatility.implied.PointInTimeIvHistory.Sample(
                        new com.qfae.volatility.implied.PointInTimeIvHistory.Cohort(price.option().instrument().canonicalId(),
                                cut.underlying(), cut.expiry(), price.input().model(), MID, cut.generation(), price.formulaVersion(),
                        ProviderFields.lineage(price.option(),price.context(),providers)),
                        price.option().id(), CutIdentity.id("live-mid-valuation-v1", event.revisionId(), price.option().id()),
                        price.option().clocks().marketAt(), cut.marketCut(), cut.knowledgeCut(), price.input().strike(),
                        price.input().time(), price.calibrations().get(MID).inversion())).toList()
                : List.<com.qfae.volatility.implied.PointInTimeIvHistory.Sample>of();
        return new Calculation(event,
                (forwardProgress || cut.revisionAuthority() != null) && event.eligibleForPointInTime()
                        && (!points.isEmpty() || !priorBasis.isEmpty())
                        ? new Prior(cut.marketCut(), cut.knowledgeCut(), cut.generation(), points, Input.of(spot), priorBasis,
                                event.eventId(), cut.carry(), providerId) : null, iv);
    }

    Envelope unavailable(ChainCutCoordinator.Pending active, Instant now, String outputTopic) {
        return envelope(active, now, "UNKNOWN", List.of(active.conflict() ? "CONFLICTING_CAPTURE" : "UNAVAILABLE"), null, outputTopic);
    }

    Envelope withdrawn(ChainCutCoordinator.Pending active, List<UUID> members, Instant now, String reason, String outputTopic) {
        var compact = new ChainCutCoordinator.Pending(active.cut(), List.of(), members, new TreeMap<>(), false, 0);
        return envelope(compact, now, "UNKNOWN", List.of("AUTHORITATIVE_INVALIDATION", reason), null, outputTopic);
    }

    private Envelope envelope(ChainCutCoordinator.Pending active, Instant now, String completeness,
                                     List<String> reasons, Summary result, String outputTopic) {
        var cut = active.cut();
        String key = "CHAIN_ANALYTICS/LIVE/" + cut.scope() + "/" + cut.marketCut() + "/" + cut.knowledgeCut();
        // Input lists are sorted by canonical identity or maturity. Runtime timestamps do not participate.
        var members = active.contracts().stream().distinct().sorted().toList();
        var revision = CutIdentity.id("chain-revision-membership-v1",
                CutIdentity.revision(key, config, cut, result, completeness, reasons), members);
        var eventId = CutIdentity.id("chain-shadow-event-v2", outputTopic, cut.epoch(), revision);
        var known = new ArrayList<Instant>();
        known.add(cut.carry().knownAt());
        if (cut.revisionAuthority() != null) known.add(cut.revisionAuthority().knownAt());
        if (result != null) {
            result.legs().forEach(leg -> {
                known.add(leg.input().knownAt());
                if (leg.changes() != null) known.add(leg.changes().baseline().knownAt());
            });
            result.futures().forEach(future -> {
                known.add(future.input().knownAt());
                if (future.basisChange() != null) {
                    known.add(future.basisChange().baselineFuture().knownAt());
                    known.add(future.basisChange().baselineSpot().knownAt());
                }
            });
            result.attributions().forEach(attribution -> {
                known.add(attribution.startingOption().knownAt());
                known.add(attribution.startingContext().knownAt());
            });
            if (result.spotContext() != null) known.add(result.spotContext().knownAt());
        }
        if (cut.quantityEvidence() != null) known.add(cut.quantityEvidence().knownAt());
        return new Envelope(2, "CHAIN_ANALYTICS", eventId, key, revision, null, "SHADOW", cut.marketCut(), cut.marketCut(),
                cut.knowledgeCut(), known.stream().max(Instant::compareTo).orElse(null), now, null, "LIVE",
                BlackScholesFormula.VERSION, config, cut.generation(), cut.epoch(), completeness, reasons,
                "COMPLETE".equals(completeness), result, members, cut.carry(), cut.revisionAuthority());
    }

    private static List<AttributionPoint> attributionPoints(List<AlignedOptionValuation.Result> results) {
        return results.stream()
                .filter(result -> result.calibrations().get(MID).inversion().isSuccess())
                .map(result -> {
                    var cell = result.calibrations().get(MID);
                    var binding = result.option().instrument();
                    return new AttributionPoint(binding.canonicalId(), binding.specVersion(), result.input(),
                            cell.inversion().impliedVolatility(), decimal(cell.observedPremium()),
                            Input.of(result.option()), Input.of(result.context()));
                }).toList();
    }

    private List<Attribution> attributions(ChainCut cut, Prior prior, List<AttributionPoint> points) {
        if (prior == null || prior.eventId() == null || !prior.referenceGeneration().equals(cut.generation())
                || !Objects.equals(prior.carry() == null ? null : prior.carry().pricing(), cut.carry().pricing())
                || Duration.between(prior.marketCut(), cut.marketCut()).compareTo(policy.baselineAge()) > 0) return List.of();
        var results = new ArrayList<Attribution>();
        for (var end : points) {
            var start = prior.points().stream().filter(point -> point.contract().equals(end.contract())
                    && point.specVersion().equals(end.specVersion())).findFirst().orElse(null);
            if (start == null || start.input().model() != end.input().model()
                    || start.input().call() != end.input().call() || start.input().strike() != end.input().strike()
                    || !consistent(start.option(),end.option()) || !consistent(start.context(),end.context()))
                continue;
            var change = PremiumAttribution.change(start.input(), start.volatility(), end.input(), end.volatility());
            double observed = new BigDecimal(end.marketPremiumInrPerUnit())
                    .subtract(new BigDecimal(start.marketPremiumInrPerUnit())).doubleValue();
            results.add(new Attribution(end.contract(), prior.marketCut(), prior.knowledgeCut(),
                    start.option(), start.context(), change, observed, observed - change.exactModelChange(),
                    "MARKET_CALIBRATED_BOTH_ENDPOINTS", prior.eventId(), prior.carry(), start, end));
        }
        return List.copyOf(results);
    }

    private AlignedOptionValuation.Policy premiumPolicy(CanonicalObservation observation, ChainCut cut) {
        var p = policy.pricing();
        if (!p.allowLastTrade() || policy.providers() == null || policy.providers().select(observation.instrument(),
                ProviderFields.Group.TRADE, ProviderPolicy.Use.PRIVATE_ANALYSIS,cut.marketCut(),cut.knowledgeCut(),
                ProviderFields.kite(observation),List.of(),null).qualified()) return p;
        return new AlignedOptionValuation.Policy(p.maxOptionAge(),p.maxContextAge(),p.maxSkew(),p.maxTradeAge(),
                p.maximumSpread(),p.allowLocked(),false);
    }

    private static boolean consistent(Input a, Input b) {
        return a.instrumentId().equals(b.instrumentId()) && sameSource(a,b);
    }

    private static boolean sameSource(Input a, Input b) {
        return a.provider().equals(b.provider()) && a.topic().equals(b.topic())
                && Objects.equals(a.instanceId(), b.instanceId()) && Objects.equals(a.masterVersion(), b.masterVersion())
                && (a.delivery() == null ? b.delivery() == null : b.delivery() != null
                    && a.delivery().generation().equals(b.delivery().generation()));
    }

    static boolean comparable(CanonicalObservation a, CanonicalObservation b) {
        var x = a.source();
        var y = b.source();
        if (!a.instrument().equals(b.instrument()) || !Objects.equals(x.instanceId(), y.instanceId())
                || !Objects.equals(a.quality().referenceGeneration(), b.quality().referenceGeneration())
                || !x.topic().equals(y.topic())) return false;
        if (x.wire() == null || y.wire() == null) return x.wire() == y.wire();
        var before = x.wire().delivery();
        var after = y.wire().delivery();
        return Objects.equals(x.wire().masterVersion(), y.wire().masterVersion())
                && before != null && after != null && before.generation().equals(after.generation())
                && (after.frame() > before.frame() || after.frame() == before.frame() && after.packet() > before.packet());
    }

    private Changes changes(ChainCut cut,CanonicalObservation prior, CanonicalObservation current) {
        if (prior == null) return null;
        if (!comparable(prior, current)) return new Changes(null, null, "SOURCE_RESET",
                Duration.between(prior.clocks().marketAt(), current.clocks().marketAt()).toMillis(), Input.of(prior), null, null, null, null);
        var before = (Quote) prior.body();
        var after = (Quote) current.body();
        Long oi = after.openInterest() == null || before.openInterest() == null ? null
                : after.openInterest() - before.openInterest();
        Long volume = after.totalVolume() == null || before.totalVolume() == null ? null
                : after.totalVolume() - before.totalVolume();
        var move=Positioning.live(cut,prior,current);
        if(cut.carry().positionRules()!=null) {
            if(move==null || move.baseline()==null) volume=null;
            if(move==null || move.rawChange()==null) oi=null;
        }
        String status = volume == null ? "MISSING" : volume < 0 ? "RESET_OR_REVISED" : "OBSERVED_DIFFERENCE";
        return new Changes(count(oi), volume == null || volume < 0 ? null : count(volume), status,
                Duration.between(prior.clocks().marketAt(), current.clocks().marketAt()).toMillis(), Input.of(prior),
                oi == null || before.openInterest() == 0 ? null : decimal(BigDecimal.valueOf(oi).movePointRight(2)
                        .divide(BigDecimal.valueOf(before.openInterest()), DECIMAL)),
                oi == null || before.lastPrice() == null || after.lastPrice() == null
                        || move!=null && move.points()==null ? null :
                        "PRICE_" + direction(after.lastPrice().compareTo(before.lastPrice())) + "_OI_" + direction(oi),
                policy.display() == null || cut.carry().positionRules()!=null && (move==null || move.baseline()==null)
                        ? null : quoteChange(before.marketDepth(), after.marketDepth()),
                move);
    }

    private static String direction(long sign) { return sign > 0 ? "UP" : sign < 0 ? "DOWN" : "FLAT"; }

    private static List<DisplayedBook.Level> levels(List<Level> side) {
        var result = new ArrayList<DisplayedBook.Level>();
        for (Level row : side)
            result.add(new DisplayedBook.Level(result.size()+1, row.price(), row.quantity(), row.orderCount()));
        return result;
    }

    private static DisplayedBook.Change quoteChange(Depth before, Depth after) {
        if (before == null || after == null) return null;
        try {
            return DisplayedBook.change(levels(before.bids()), levels(before.asks()), levels(after.bids()), levels(after.asks()), 5);
        } catch (IllegalArgumentException invalidLevel) {
            return null;
        }
    }

    private static String comparableVolumePcr(List<Leg> legs, int expected) {
        if (legs.isEmpty() || legs.size() != expected) return null;
        var first = legs.getFirst();
        if (first.changes() == null) return null;
        BigDecimal ce = BigDecimal.ZERO, pe = BigDecimal.ZERO;
        for (var leg : legs) {
            var change = leg.changes();
            if (change == null || change.rawVolumeDelta() == null
                    || !first.input().provider().equals(leg.input().provider())
                    || !first.specVersion().equals(leg.specVersion())
                    || !first.input().eventAt().equals(leg.input().eventAt())
                    || !first.changes().baseline().eventAt().equals(change.baseline().eventAt())) return null;
            BigDecimal quantity = new BigDecimal(change.rawVolumeDelta());
            if (leg.side() == Side.CE) ce = ce.add(quantity);
            else pe = pe.add(quantity);
        }
        return ce.signum() > 0 ? decimal(pe.divide(ce, DECIMAL)) : null;
    }

    private static SettlementPayoffCalculator.Minimum maxPain(ChainCut cut,
            java.util.Map<UUID, CanonicalObservation> options, boolean fenced, BigDecimal spot, int expected) {
        var unit = cut.quantityEvidence();
        if (!fenced || unit == null || spot == null || options.size() != expected) return null;
        var strikes = new TreeMap<BigDecimal, EnumMap<Side, BigDecimal>>();
        boolean nonzero = false;
        for (var observation : options.values()) {
            var binding = observation.instrument();
            Integer multiplier = unit.verifiedMultiplier(binding);
            Long oi = ((Quote) observation.body()).openInterest();
            if (multiplier == null || oi == null) return null;
            nonzero |= oi > 0;
            strikes.computeIfAbsent(binding.strike(), ignored -> new EnumMap<>(Side.class)).merge(binding.side(),
                    BigDecimal.valueOf(oi).multiply(BigDecimal.valueOf(multiplier)), BigDecimal::add);
        }
        if (!nonzero || strikes.size() < 3) return null;
        var nodes = strikes.entrySet().stream().map(entry -> new SettlementPayoffCalculator.GrossStrike(entry.getKey(),
                entry.getValue().getOrDefault(Side.CE, BigDecimal.ZERO),
                entry.getValue().getOrDefault(Side.PE, BigDecimal.ZERO))).toList();
        return SettlementPayoffCalculator.minimum(nodes, spot);
    }

    private static List<ScenarioSet> scenarios(ChainCut cut, BigDecimal atm,
                                               List<AlignedOptionValuation.Result> results) {
        if (atm == null || cut.scenarios().isEmpty()) return List.of();
        var scenarios = new ArrayList<ScenarioSet>();
        for (var result : results) {
            if (atm.compareTo(result.option().instrument().strike()) != 0
                    || !result.calibrations().get(MID).inversion().isSuccess()) continue;
            try {
                scenarios.add(new ScenarioSet(result.option().instrument().canonicalId(), "ASSUMPTION_SCENARIO",
                        PremiumAttribution.scenarios(new PremiumAttribution.State(result, MID), cut.scenarios())));
            } catch (IllegalArgumentException | ArithmeticException invalidShock) {
                scenarios.add(new ScenarioSet(result.option().instrument().canonicalId(), "UNAVAILABLE", List.of()));
            }
        }
        return List.copyOf(scenarios);
    }

    private static List<Exposure> exposures(ChainCut cut, List<AlignedOptionValuation.Result> results, int expectedCalls, int expectedPuts) {
        var units = cut.quantityEvidence();
        if (units == null) return List.of();
        var all = new ArrayList<Exposure>();
        for (Side side : Side.values()) {
            BigDecimal delta = BigDecimal.ZERO, gamma = BigDecimal.ZERO, vega = BigDecimal.ZERO, theta = BigDecimal.ZERO;
            BigDecimal vanna = BigDecimal.ZERO, charm = BigDecimal.ZERO;
            int eligible = 0;
            for (var result : results) {
                var observation = result.option();
                if (observation.instrument().side() != side) continue;
                Integer multiplier = units.verifiedMultiplier(observation.instrument());
                Long openInterest = ((Quote) observation.body()).openInterest();
                var value = result.calibrations().get(MID).marketCalibratedReprice();
                if (multiplier == null || openInterest == null || value == null || value.greeks() == null) continue;
                var quantity = BigDecimal.valueOf(openInterest).multiply(BigDecimal.valueOf(multiplier));
                var g = value.greeks();
                delta = delta.add(quantity.multiply(BigDecimal.valueOf(Math.abs(g.delta()))));
                gamma = gamma.add(quantity.multiply(BigDecimal.valueOf(g.gamma())));
                vega = vega.add(quantity.multiply(BigDecimal.valueOf(g.vegaPerPoint())));
                theta = theta.add(quantity.multiply(BigDecimal.valueOf(g.theta())));
                vanna = vanna.add(quantity.multiply(BigDecimal.valueOf(Math.abs(g.vannaPerPoint()))));
                charm = charm.add(quantity.multiply(BigDecimal.valueOf(Math.abs(g.charm()))));
                eligible++;
            }
            if (eligible > 0) all.add(new Exposure(side, eligible, side == Side.CE ? expectedCalls : expectedPuts,
                    results.getFirst().input().model() == BLACK_SCHOLES_MERTON ? "SPOT" : "FORWARD",
                    "UNSIGNED_OI_TIMES_GREEK",
                    units.reference(), delta, gamma, vega, theta, vanna, charm));
        }
        return List.copyOf(all);
    }

    private List<Future> futures(ChainCutCoordinator.Pending active, CanonicalObservation spot, Prior baseline) {
        if (spot == null) return List.of();
        var spotPrice = ((Quote) spot.body()).lastPrice();
        var cut = active.cut();
        var byExpiry = new TreeMap<Instant, List<CanonicalObservation>>();
        for (var part : active.captures().values()) {
            for (var observation : part.futures()) {
                if (policy.providers() != null && (policy.providers().reject(observation,cut) != null
                        || !PricingInputs.sameFeed(spot,observation))) continue;
                var traded = observation.clocks().lastTradeAt();
                if (traded == null || traded.isAfter(observation.clocks().marketAt())
                        || Duration.between(traded, cut.marketCut()).compareTo(policy.pricing().maxTradeAge()) > 0
                        || Duration.between(traded, spot.clocks().marketAt()).abs().compareTo(policy.pricing().maxSkew()) > 0
                        || observation.quality().effectiveExpiry() == null) continue;
                var peers = byExpiry.computeIfAbsent(observation.quality().effectiveExpiry(), ignored -> new ArrayList<>());
                if (!peers.contains(observation)) peers.add(observation);
            }
        }
        var output = new ArrayList<Future>();
        Future prior = null;
        for (var maturity : byExpiry.entrySet()) {
            if (maturity.getValue().size() != 1) continue;
            var obs = maturity.getValue().getFirst();
            var tradedAt = obs.clocks().lastTradeAt();
            var future = ((Quote) obs.body()).lastPrice();
            var basis = future.subtract(spotPrice);
            var remaining = Duration.between(cut.marketCut(), maturity.getKey());
            if (remaining.isNegative() || remaining.isZero()) continue;
            double years = (remaining.getSeconds() + remaining.getNano() * 1e-9) / 31_536_000;
            Double theoretical = null;
            String convention;
            try {
                var terms = PricingInputs.rates(cut, maturity.getKey());
                theoretical = spotPrice.doubleValue() * Math.exp((terms.rate() - terms.dividend()) * years);
                convention = terms.convention();
            } catch (IllegalArgumentException unsupported) {
                convention = "UNBRACKETED_OR_EXPIRED_CURVE";
            }
            var basisPoint = new PriorBasis(obs.instrument().canonicalId(), maturity.getKey(), obs.instrument().specVersion(),
                    decimal(basis), tradedAt, Input.of(obs));
            var unit = cut.quantityEvidence();
            var multiplier = unit == null || !unit.appliesAt(cut.marketCut(), cut.knowledgeCut())
                    ? null : unit.verifiedMultiplier(obs.instrument());
            var oi = ((Quote) obs.body()).openInterest();
            var units = multiplier == null || multiplier <= 0 || oi == null || oi < 0 ? null
                    : BigDecimal.valueOf(oi).multiply(BigDecimal.valueOf(multiplier));
            boolean aligned = prior != null && prior.input().instanceId() != null && sameSource(prior.input(),basisPoint.input())
                    && Duration.between(prior.tradedAt(), tradedAt).abs().compareTo(policy.pricing().maxSkew()) <= 0;
            Rollover pair = null;
            if (aligned && units != null && prior.openInterestUnits() != null
                    && Duration.between(prior.input().eventAt(), obs.clocks().marketAt()).abs()
                            .compareTo(policy.pricing().maxSkew()) <= 0) {
                var combined = units.add(prior.openInterestUnits());
                if (combined.signum() > 0) pair = new Rollover(prior.contract(), units.divide(combined, DECIMAL));
            }
            boolean validCarry = theoretical != null && Double.isFinite(theoretical) && theoretical > 0
                    && Double.isFinite(future.doubleValue() - theoretical);
            output.add(new Future(obs.instrument().canonicalId(), maturity.getKey(), tradedAt, decimal(future), decimal(spotPrice),
                    decimal(basis), decimal(basis.divide(spotPrice, DECIMAL)),
                    remaining.compareTo(Duration.ofMinutes(5)) < 0 ? null : carry.calculate(spotPrice, future, years),
                    validCarry ? theoretical : null,
                    aligned ? decimal(future.subtract(new BigDecimal(prior.futuresInrPerUnit()))) : null, basisPoint.input(),
                    basisPoint.contractVersion(), basisChange(cut, baseline, Input.of(spot), basisPoint),
                    convention, validCarry ? future.doubleValue() - theoretical : null,
                    units, pair));
            prior = output.getLast();
        }
        return List.copyOf(output);
    }

    static BasisChange basisChange(ChainCut cut, Prior baseline, Input spot, PriorBasis future) {
        if (baseline == null || baseline.spot() == null || baseline.basis() == null
                || !cut.generation().equals(baseline.referenceGeneration())
                || !cut.marketCut().isAfter(baseline.marketCut()) || cut.knowledgeCut().isBefore(baseline.knowledgeCut())
                || !consistent(spot,baseline.spot()) || spot.eventAt().isBefore(baseline.spot().eventAt())) return null;
        var elapsed = Duration.between(baseline.marketCut(), cut.marketCut());
        var seconds = BigDecimal.valueOf(elapsed.getSeconds()).add(BigDecimal.valueOf(elapsed.getNano(), 9));
        for (var old : baseline.basis()) {
            if (!future.contract().equals(old.contract()) || !future.contractVersion().equals(old.contractVersion())
                    || !future.maturity().equals(old.maturity()) || !consistent(future.input(),old.input())
                    || future.tradedAt().isBefore(old.tradedAt())) continue;
            var change = new BigDecimal(future.basisInrPerUnit()).subtract(new BigDecimal(old.basisInrPerUnit()));
            return new BasisChange(decimal(change), decimal(change.divide(seconds, DECIMAL)), baseline.marketCut(),
                    old.tradedAt(), old.input(), baseline.spot());
        }
        return null;
    }

    private boolean synchronous(List<AlignedOptionValuation.Result> prices) {
        if (prices.isEmpty()) return false;
        Instant first = Instant.MAX, last = Instant.MIN;
        for (var price : prices) {
            var at = price.option().clocks().marketAt();
            if (at.isBefore(first)) first = at;
            if (at.isAfter(last)) last = at;
        }
        return Duration.between(first, last).compareTo(policy.pricing().maxSkew()) <= 0;
    }

    private List<ParityForwardCalculator.Band> parity(List<AlignedOptionValuation.Result> results, ChainCut cut) {
        var pairs = new TreeMap<BigDecimal, List<AlignedOptionValuation.Result>>();
        results.forEach(result -> pairs.computeIfAbsent(result.option().instrument().strike(),
                ignored -> new ArrayList<>()).add(result));
        var bands = new ArrayList<ParityForwardCalculator.Band>();
        for (var pair : pairs.values()) {
            if (pair.size() != 2 || pair.getFirst().input().call() == pair.getLast().input().call()) continue;
            var call = pair.getFirst().input().call() ? pair.getFirst() : pair.getLast();
            var put = pair.getFirst().input().call() ? pair.getLast() : pair.getFirst();
            if (!PricingInputs.sameFeed(call.option(), put.option())) continue;
            var band = ParityForwardCalculator.calculate(call, put, cut.knowledgeCut(), policy.pricing().maxSkew());
            if (band != null) bands.add(band);
        }
        return List.copyOf(bands);
    }

    private Book book(CanonicalObservation observation, ChainCut cut) {
        var depth = ((Quote) observation.body()).marketDepth();
        long age = Duration.between(observation.clocks().marketAt(), cut.marketCut()).toMillis();
        if (depth == null) return unavailableBook("MISSING_DEPTH", age);
        var bids = side(depth.bids(), Comparator.reverseOrder());
        var asks = side(depth.asks(), Comparator.naturalOrder());
        if (bids == null || asks == null) return unavailableBook("CONFLICTING_LEVELS", age);
        var bid = bids.isEmpty() ? null : bids.firstEntry().getValue();
        var ask = asks.isEmpty() ? null : asks.firstEntry().getValue();
        long totalBid = bids.values().stream().mapToLong(Level::quantity).sum();
        long totalAsk = asks.values().stream().mapToLong(Level::quantity).sum();
        boolean twoSided = bid != null && ask != null;
        BigDecimal spread = twoSided ? ask.price().subtract(bid.price()) : null;
        boolean valid = twoSided && spread.signum() >= 0;
        BigDecimal mid = valid ? bid.price().add(ask.price()).divide(BigDecimal.valueOf(2)) : null;
        var tick = observation.instrument().tickSize();
        DisplayedBook.Snapshot snapshot = null;
        if (valid && tick != null && policy.display() != null) {
            var display = policy.display();
            try {
                snapshot = DisplayedBook.measure(5,levels(depth.bids()),levels(depth.asks()),tick,display.bandBps(),display.sweepUnits());
            } catch (IllegalArgumentException invalidLevel) {
                return unavailableBook("INVALID_RANK_OR_LEVEL",age);
            }
        }
        return new Book(!twoSided ? "ONE_OR_BOTH_SIDES_MISSING" : !valid ? "CROSSED"
                : spread.signum() == 0 ? "LOCKED" : "TWO_SIDED",
                bid == null ? null : decimal(bid.price()), ask == null ? null : decimal(ask.price()), decimal(mid),
                valid ? decimal(spread) : null, valid ? decimal(spread.divide(mid, DECIMAL)) : null,
                valid && tick != null ? decimal(spread.divide(tick, DECIMAL)) : null,
                bids.isEmpty() ? null : Long.toString(totalBid), asks.isEmpty() ? null : Long.toString(totalAsk),
                bids.size(), asks.size(), valid ? imbalance.calculateFromIntegers(bid.quantity(), ask.quantity()) : null,
                valid ? imbalance.calculateFromQuantities(totalBid, totalAsk) : null,
                valid ? decimal(microprice.calculate(bid.price(), bid.quantity(), ask.price(), ask.quantity(), mid).microprice()) : null,
                age, snapshot);
    }

    private static TreeMap<BigDecimal, Level> side(List<Level> levels, Comparator<BigDecimal> order) {
        if (levels.size() > 10) return null;
        var values = new TreeMap<BigDecimal, Level>(order);
        for (Level level : levels) {
            if (level.price().signum() <= 0 || level.quantity() <= 0) continue;
            if (values.putIfAbsent(level.price(), level) != null) return null;
        }
        return values;
    }

    private static Book unavailableBook(String status, long age) {
        return new Book(status, null, null, null, null, null, null, null, null, 0, 0, null, null, null, age, null);
    }

    private static String decimal(BigDecimal value) { return value == null ? null : value.toPlainString(); }
    private static String count(Long value) { return value == null ? null : value.toString(); }
}
