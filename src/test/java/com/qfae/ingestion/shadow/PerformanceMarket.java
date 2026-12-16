package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.model.PricingModelType;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/** Synthetic contract terms and prices. No live observations or exchange calendar claims. */
final class PerformanceMarket {
    static final ZoneId KOLKATA = ZoneId.of("Asia/Kolkata");
    static final double RATE = .065;
    static final double SIGMA = .22;
    static final String SEGMENT = "TEST";
    static final String EPOCH = "bench";
    private static final BigDecimal TICK = new BigDecimal("0.05");

    record Instrument(Binding binding, Instant expiry, double spot, double mid) {}
    record Input(String topic, Instrument instrument, byte[] body, boolean duplicate) {}

    final List<Instrument> spots = new ArrayList<>();
    final List<Instrument> futures = new ArrayList<>();
    final List<Instrument> options = new ArrayList<>();
    final List<Instrument> all = new ArrayList<>();
    final Instrument vix;
    final List<ChainCut.Automatic> cuts = new ArrayList<>();
    final List<VolatilityCutWork.Policy> volatility;
    final RoutingPlan plan;
    final ReferenceSnapshot.Manifest manifest;
    final ReferenceSnapshot reference;
    final Instant candleBase;
    private final ObjectNode tickTemplate = fixture("frozen-normalized-tick.json");
    private final ObjectNode candleTemplate = fixture("frozen-candle.json");

    PerformanceMarket(Instant anchor, int partitions, int expiries, int strikes, int cadence,
                      boolean concentrate, int bucketWidth, boolean exactDomains) throws IOException {
        this(anchor, partitions, expiries, strikes, cadence, concentrate, bucketWidth, exactDomains, 2);
    }

    PerformanceMarket(Instant anchor, int partitions, int expiries, int strikes, int cadence,
                      boolean concentrate, int bucketWidth, boolean exactDomains, int underlyingCount) throws IOException {
        var placements = new LinkedHashMap<RoutingPlan.Shard, Integer>();
        var date = LocalDate.ofInstant(anchor, KOLKATA);
        var effective = anchor.minus(30, ChronoUnit.MINUTES);
        var expires = anchor.plus(3, ChronoUnit.HOURS);
        candleBase = anchor.truncatedTo(ChronoUnit.MINUTES).minus(4, ChronoUnit.MINUTES);
        for (int index = 0; index < underlyingCount; index++) {
            long baseToken = (index + 1L) * 10_000;
            double spot = index == 0 ? 25_000 : 55_000;
            String symbol = index == 0 ? "NIFTY" : "BANKNIFTY";
            UUID underlying = id(baseToken);
            String spotSymbol = underlyingCount == 1 ? "NIFTY 50" : symbol;
            spots.add(add(baseToken, underlying, spotSymbol, Product.SPOT, null, null, null, spot, spot));
            for (int maturity = 0; maturity < Math.max(expiries, 2); maturity++) {
                var expiry = date.plusDays(7L + 14L * maturity).atTime(15, 30).atZone(KOLKATA).toInstant();
                double years = years(anchor, expiry);
                double forward = spot * Math.exp(RATE * years);
                futures.add(add(baseToken + 1 + maturity, underlying, symbol, Product.FUTURE, expiry,
                        null, null, spot, forward));
                if (maturity >= expiries) continue;
                var carry = new ChainCut.Carry(RATE, 0, "benchmark-rate", "benchmark-zero-yield",
                        effective, expires, effective);
                cuts.add(new ChainCut.Automatic(underlying, "NSE", SEGMENT, expiry, carry, null, cadence));
                for (int strike = 0; strike < strikes; strike++) {
                    var strikePrice = BigDecimal.valueOf((long) spot + (strike - strikes / 2L) * 100);
                    long bucket = strikePrice.longValueExact() / bucketWidth;
                    var shard = exactDomains
                            ? new RoutingPlan.Shard(new RoutingPlan.Domain(underlying, "NSE", SEGMENT, expiry), bucket)
                            : new RoutingPlan.Shard(underlying, LocalDate.ofInstant(expiry, KOLKATA), bucket);
                    placements.computeIfAbsent(shard, missing -> concentrate ? 0 : placements.size() % partitions);
                    for (Side side : Side.values()) {
                        var input = new BlackScholesFormula.Input(PricingModelType.BLACK_SCHOLES_MERTON, side == Side.CE,
                                spot, strikePrice.doubleValue(), years, RATE, 0);
                        double theoretical = BlackScholesFormula.prepare(input).price(SIGMA);
                        options.add(add(baseToken + 100 + 100L * maturity + 2L * strike + side.ordinal(), underlying,
                                symbol, Product.OPTION, expiry, strikePrice, side, spot, theoretical));
                    }
                }
            }
        }
        vix = add(50_000, id(50_000), underlyingCount == 1 ? "INDIA VIX" : "INDIA-VIX", Product.SPOT,
                null, null, null, 15, 15);
        plan = RoutingPlan.from(EPOCH, partitions, BigDecimal.valueOf(bucketWidth), placements.entrySet().stream()
                .map(placement -> new RoutingPlan.Placement(placement.getKey(), placement.getValue())).toList());
        manifest = new ReferenceSnapshot.Manifest("benchmark-v1", all.stream()
                .map(i -> new ReferenceSnapshot.Entry(i.binding(), effective, null, effective, i.expiry())).toList(),
                List.of(new ReferenceSnapshot.Session("NSE", SEGMENT, effective, expires, effective)));
        reference = new ReferenceSnapshot(manifest);
        plan.validateReferences(manifest);
        volatility = spots.stream().map(i -> new VolatilityCutWork.Policy(i.binding().canonicalId(),
                "ONE_MINUTE", 3, 252 * 375)).toList();
        if (underlyingCount == 1) {
            var placementsList = plan.placements().entrySet().stream()
                    .map(p -> new RoutingPlan.Placement(p.getKey(), p.getValue())).toList();
            var spotBinding = spots.getFirst().binding();
            var scope = new ScopedLiveUniverse(Map.of(spotBinding.symbol(), spotBinding.canonicalId()),
                    Map.of(vix.binding().symbol(), vix.binding().canonicalId()), true);
            scope.validate(new ShadowConfiguration.Deployment(EPOCH, partitions, plan.strikeBucketWidth(),
                    placementsList, manifest, Map.of(), cuts, volatility, null, scope));
        }
    }

    private Instrument add(long token, UUID underlying, String symbol, Product kind, Instant expiry,
                           BigDecimal strike, Side side, double spot, double mid) {
        var value = new Instrument(new Binding(id(token), underlying, "kite", token, "NSE", SEGMENT,
                kind == Product.SPOT && symbol.contains(" ") ? symbol : symbol + "-" + token,
                kind, expiry == null ? null : LocalDate.ofInstant(expiry, KOLKATA),
                strike, side, TICK, kind == Product.SPOT ? null : 50, "benchmark-spec"), expiry, spot,
                BigDecimal.valueOf(mid).divide(TICK, 0, RoundingMode.HALF_UP).multiply(TICK).doubleValue());
        all.add(value);
        return value;
    }

    Set<String> expectedRoutes(Instrument instrument) {
        var binding = instrument.binding();
        if (binding.product() == Product.OPTION) return Set.of(plan.route(plan.optionShard(binding, instrument.expiry())));
        return plan.placements().keySet().stream().filter(s -> s.underlyingId().equals(binding.underlyingId()))
                .map(plan::route).collect(Collectors.toUnmodifiableSet());
    }

    Input quote(Instrument instrument, Instant at, long sequence) throws IOException {
        var event = tickTemplate.deepCopy();
        var binding = instrument.binding();
        metadata((ObjectNode) event.get("metadata"), binding, sequence, "TICK_NORMALIZED", at);
        var payload = (ObjectNode) event.get("payload");
        payload.put("instrumentToken", binding.providerToken()).put("systemIngressTimestamp", at.toString())
                .put("exchangeTimestamp", at.toString()).put("lastTradedTimestamp", at.toString())
                .put("lastPrice", instrument.mid()).put("totalVolume", 10_000 + sequence)
                .put("averagePrice", instrument.mid());
        if (binding.product() != Product.SPOT) payload.put("openInterest", binding.side() == Side.PE ? 25_000 : 20_000);
        var depth = payload.putObject("marketDepth");
        var mid = BigDecimal.valueOf(instrument.mid());
        depth.putArray("bids").addObject().put("price", mid.subtract(TICK)).put("quantity", 150).put("orderCount", 2);
        depth.putArray("asks").addObject().put("price", mid.add(TICK)).put("quantity", 200).put("orderCount", 3);
        return new Input(TICKS, instrument, JSON.writeValueAsBytes(event), false);
    }

    Input candle(Instrument instrument, int minute, Instant published, long sequence) throws IOException {
        var event = event(instrument, published, sequence, "CANDLE_ONE_MINUTE");
        event.set("payload", candleBody(instrument, minute));
        return new Input(CANDLES, instrument, JSON.writeValueAsBytes(event), false);
    }

    Input correction(Instrument instrument, int minute, int revision, Instant published, long sequence) throws IOException {
        var event = event(instrument, published, sequence, "CANDLE_CORRECTED");
        var before = candleBody(instrument, minute);
        before.put("high", instrument.mid() + 8 + revision - 1).put("tickCount", 119 + revision);
        var after = before.deepCopy().put("high", instrument.mid() + 8 + revision).put("tickCount", 120 + revision);
        var body = event.putObject("payload");
        var appliedAt = candleBase.plusSeconds(60L * (minute + 1) + revision);
        body.put("instrumentToken", instrument.binding().providerToken()).put("timeFrame", "ONE_MINUTE")
                .put("bucketStartTime", before.path("bucketStartTime").asText())
                .put("appliedAt", appliedAt.toString()).put("reason", "LATE_EXCHANGE_TICK_INSERTION")
                .put("correctionId", new UUID(4, sequence).toString()).put("correctionSequence", revision);
        body.set("originalCandle", before);
        body.set("correctedCandle", after);
        return new Input(CORRECTED, instrument, JSON.writeValueAsBytes(event), false);
    }

    private ObjectNode candleBody(Instrument instrument, int minute) {
        var start = candleBase.plusSeconds(60L * minute);
        return candleTemplate.deepCopy().put("instrumentToken", instrument.binding().providerToken())
                .put("bucketStartTime", start.toString()).put("bucketEndTime", start.plusSeconds(60).toString())
                .put("generatedAt", start.plusSeconds(60).toString()).put("open", instrument.mid())
                .put("close", instrument.mid() + minute).put("high", instrument.mid() + 8).put("low", instrument.mid() - 3);
    }

    private ObjectNode event(Instrument instrument, Instant at, long sequence, String type) {
        var event = JSON.createObjectNode();
        metadata(event.putObject("metadata"), instrument.binding(), sequence, type, at);
        return event;
    }

    private static void metadata(ObjectNode node, Binding binding, long sequence, String type, Instant at) {
        node.put("eventId", new UUID(3, sequence).toString()).put("eventType", type).put("schemaVersion", 1)
                .put("sourceInstanceId", "qfae-benchmark").put("traceId", "0000000000")
                .put("canonicalInstrumentId", binding.canonicalId().toString())
                .put("instrumentToken", binding.providerToken()).put("timestamp", at.toString());
    }

    static double years(Instant at, Instant expiry) {
        return (expiry.getEpochSecond() - at.getEpochSecond()) / (365.0 * 86400);
    }

    private static UUID id(long token) {
        return new UUID(0, token);
    }
}
