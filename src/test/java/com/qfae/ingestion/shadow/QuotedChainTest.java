package com.qfae.ingestion.shadow;

import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.AlignedOptionValuation;
import com.qfae.volatility.implied.PointInTimeSurface;
import com.qfae.volatility.implied.QuotedSurface;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static org.junit.jupiter.api.Assertions.*;

class QuotedChainTest {
    static final Instant T = Instant.parse("2026-12-15T04:00:00Z");
    static final UUID SPOT = new UUID(10, 0);
    static final BigDecimal TICK = new BigDecimal(".05");
    static final String TOPIC = "qfae-shadow-fixture.v1.grid.v2-chain";
    static final ChainCutAnalytics WORKER = new ChainCutAnalytics(new AlignedOptionValuation(
            new BrentImpliedVolatilitySolver(100, 1e-6, .0001, 5, .05)));

    enum Case { EXACT, TICK_SPREAD, OUTSIDE, BOW, STALE }

    static CanonicalObservation tick(int index, BigDecimal strike, BigDecimal price, BigDecimal ask,
                                     Instant at, Instant expiry) {
        UUID id = new UUID(10, index);
        var src = new Source("input", 0, index, id.toString(), new UUID(15,index), "TICK_NORMALIZED",
                1, index + 1, "source", "trace", null);
        var clocks = new Clocks(at, at, at, at, at, at, at, at, at, at, TimestampSource.EXCHANGE_WIRE);
        var binding = new Binding(id, SPOT, "kite", index + 1, "NSE", index == 0 ? "INDEX" : "NFO", "fixture",
                index == 0 ? Product.SPOT : Product.OPTION, expiry == null ? null : expiry.atZone(ZoneId.of("Asia/Kolkata")).toLocalDate(),
                strike, index == 0 ? null : index % 2 == 1 ? Side.CE : Side.PE, TICK, 25, "v1");
        var body = index == 0 ? new Quote(price, null, null, null, null, null, null, null, null, null)
                : new Quote(price, 7, 123L, null, index == 1 ? 0L : 10L, 17L, 0L,
                new Depth(List.of(new Level(price, 50, 1)), List.of(new Level(ask, 30, 2))), 50, 30);
        return new CanonicalObservation(1, new UUID(16,index), src, binding, clocks,
                new Quality(true, Reason.ACCEPTED, true, "gen", false, expiry), body);
    }

    private static CanonicalObservation future(int n, Long oi, Instant expiry, String provider) {
        var o = tick(n,null, BigDecimal.valueOf(26000+n), TICK,T,expiry);
        var b = o.instrument();
        return new CanonicalObservation(1,o.id(),o.source(),
                new Binding(b.canonicalId(),SPOT,provider,b.providerToken(),"NSE","NFO","future",
                        Product.FUTURE,b.expiry(),null,null,TICK,n == 7 ? 25 : 50,"v1"),
                o.clocks(),o.quality(),new Quote(BigDecimal.valueOf(26000+n),1,100L,null,
                        oi,null,null,null,null,null));
    }

    @Test void pairRollUsesBothLotConversionsOnceAndIndependentMaturities() throws Exception {
        var active = fixture(grids().getFirst().split(","),Case.TICK_SPREAD,false);
        var c = active.captures().get("r");
        var expiry = active.cut().expiry();
        for (String scenario : List.of("two","unqualified","bothZero","missing")) {
            var first = future(7,scenario.equals("bothZero") ? 0L : 4L,expiry,"kite");
            Long secondOi = scenario.equals("missing") ? null : Long.valueOf(scenario.equals("bothZero") ? 0 : 3);
            var second = future(8,secondOi,expiry.plusSeconds(28*86400L),
                    scenario.equals("unqualified") ? "elsewhere" : "kite");
            active.captures().put("r",new ChainCut.Capture(active.cut(),"r",c.requiredRoutes(),c.expectedContracts(),
                    c.options(),c.spot(),List.of(first,second),List.of(),9,3));
            var rows = WORKER.calculate(active,T,null,TOPIC).event().payload().futures();
            assertEquals(2,rows.size());
            assertNull(rows.getFirst().observedPair());
            var deferred = rows.getLast();
            if (scenario.equals("two")) {
                assertEquals(0,new BigDecimal("0.6").compareTo(deferred.observedPair().deferredShareOfCombinedUnits()));
                assertEquals("1",deferred.spreadFromPriorMaturityInrPerUnit());
                assertEquals(150,deferred.openInterestUnits().intValueExact());
                var years = java.time.Duration.between(T,deferred.maturity()).toDays()/365.;
                var spotPrice = ((Quote)c.spot().body()).lastPrice().doubleValue();
                assertEquals(26008 - spotPrice*Math.exp(.053*years),deferred.fairValueResidualInrPerUnit(),1e-9);
            } else assertNull(deferred.observedPair());
        }
    }

    static ChainCutCoordinator.Pending withHistory(ChainCutCoordinator.Pending pending,
                                                   List<CanonicalObservation> previous) {
        // Offset 0 is the context, 1..6 are the baselines and 7..12 the current six legs.
        var c = pending.captures().get("r");
        var now = c.options().stream().map(o -> {
            var s = o.source();
            var src = new Source(s.topic(),s.partition(),s.offset()+6,s.key(),s.eventId(),s.eventType(),
                    s.schemaVersion(),s.instrumentToken(),s.instanceId(),s.traceId(),s.producerEpochNanos(),s.wire());
            return new CanonicalObservation(o.version(),o.id(),src,o.instrument(),o.clocks(),o.quality(),o.body());
        }).toList();
        var original = c.cut();
        var prefix = new CausalPrefix(T, original.prefix().fences().stream()
                .map(f -> new CausalPrefix.Fence(f.stage(),f.topic(),f.partition(),f.topicId(),0,13,13)).toList());
        var cut = new ChainCut(original.epoch(),original.underlying(),original.exchange(),original.segment(),
                original.expiry(),T,T,original.deadline(),original.generation(),original.carry(),
                original.scenarios(),original.quantityEvidence(),prefix);
        var capture = new ChainCut.Capture(cut,c.route(),c.requiredRoutes(),c.expectedContracts(),
                now,c.spot(),c.futures(),previous,13,c.expectedCalls());
        var cuts = new TreeMap<String,ChainCut.Capture>();
        cuts.put("r",capture);
        return new ChainCutCoordinator.Pending(cut,c.requiredRoutes(),pending.contracts(),cuts,false,3);
    }

    @Test void decimalNotationSurvivesReplayWithoutResettingVolume() throws Exception {
        var pending = fixture(grids().getFirst().split(","),Case.EXACT,true);
        var c = pending.captures().get("r");
        var base = new ArrayList<CanonicalObservation>();
        for (var now : c.options()) {
            int n = Math.toIntExact(now.source().offset());
            // Current volume 123. Calls increased by 10 each, puts by 20 each.
            var json = ShadowFoundationTest.JSON;
            var tree = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(
                    json.writeValueAsString(now).replace(T.toString(),T.minusSeconds(1).toString()));
            tree.put("id",new UUID(41,n).toString());
            tree.withObject("/source").put("eventId",new UUID(42,n).toString());
            tree.withObject("/instrument").put("strike",now.instrument().strike().setScale(2))
                    .put("tickSize",new BigDecimal("0.0500"));
            tree.withObject("/body").put("totalVolume",n%2==1 ? 113 : 103);
            base.add(json.treeToValue(tree,CanonicalObservation.class));
        }
        var summary = WORKER.calculate(withHistory(pending,base),T,null,TOPIC).event().payload();
        assertTrue(summary.coverage().sourcePrefixVerified());
        assertEquals("2",summary.comparableVolumePcr());
        assertTrue(summary.legs().stream().allMatch(l -> l.changes().volumeStatus().equals("OBSERVED_DIFFERENCE")));

        var left = c.options().getFirst().instrument();
        var right = base.getFirst().instrument();
        assertNotEquals(left.strike().scale(),right.strike().scale());
        assertEquals(left,right);
        assertEquals(left.hashCode(),right.hashCode());
        var json = ShadowFoundationTest.JSON;
        var tree = json.valueToTree(right);
        for (String name : List.of("strike","tickSize","lotSize","providerToken")) {
            var altered = (com.fasterxml.jackson.databind.node.ObjectNode) tree.deepCopy();
            altered.put(name,111);
            assertNotEquals(left,json.treeToValue(altered,Binding.class));
        }
    }

    static List<String> grids() throws Exception {
        return Files.readAllLines(Path.of("src/test/resources/paired-surface.csv")).stream().skip(1).toList();
    }

    @Test void matchedFutureSkewedStrikesAndMissingOrDifferentExpiryWings() {
        // Independent 65-decimal forward control. Constrained optima are inside both side ranges.
        double[][] controls = {
            {31, 88.0, 12.55, 12.6, 0.15, 0.25, 12.578755082969455},
            {31, 97.5, 4.4, 4.5, 1.45, 1.5, 4.429504216446578},
            {31, 104.0, 1.3, 1.45, 4.8, 4.9, 1.3471220446151353},
            {31, 112.0, 0.25, 0.3, 11.75, 11.8, 0.28130552543797543},
            {49, 88.0, 12.8, 12.85, 0.5, 0.6, 12.85},
            {49, 97.5, 5.0, 5.1, 2.1, 2.15, 5.049881408995668},
            {49, 104.0, 1.9, 2.05, 5.45, 5.55, 1.9776850840899598},
            {49, 112.0, 0.6, 0.65, 12.05, 12.1, 0.6244049918983197}
        };
        var solver = new BrentImpliedVolatilitySolver(120,1e-8,.0001,5,.05);
        var engine = new AlignedOptionValuation(solver);
        var model = com.qfae.pricing.model.PricingModelType.BLACK_76;
        var settings = WORKER.policy().pricing();
        var first = new ArrayList<AlignedOptionValuation.Result>();
        for (int base : List.of(0,4)) {
            Instant expiry = T.plusSeconds((long)controls[base][0] * 86400L);
            var raw = future(21+base,100L,expiry,"kite");
            var forward = new CanonicalObservation(1,raw.id(),raw.source(),raw.instrument(),raw.clocks(),raw.quality(),
                    new Quote(new BigDecimal("100.45"),1,100L,null,100L,null,null,null,null,null));
            var rows = new ArrayList<AlignedOptionValuation.Result>();
            for (int i=base;i<base+4;i++) for(int side=0;side<2;side++) {
                var c = controls[i];
                var o = tick(2*i+1+side,BigDecimal.valueOf(c[1]),BigDecimal.valueOf(c[2+2*side]),
                        BigDecimal.valueOf(c[3+2*side]),T,expiry);
                UUID id = o.instrument().canonicalId();
                rows.add(engine.calculate(new ShardHistory(List.of(o)),id,new ShardHistory(List.of(forward)),
                        forward.instrument().canonicalId(),model,T,T,
                        new AlignedOptionValuation.Terms(id,"v1","gen",expiry,T,.064,0,"rate","none"),settings,null));
            }
            var cut = new PointInTimeSurface.Cut(SPOT,T,T,"gen",expiry,model,AlignedOptionValuation.PremiumSource.MID);
            var fitted = QuotedSurface.estimate(cut,rows,settings.maxSkew(),4096,solver);
            assertEquals(QuotedSurface.Status.ESTIMATED,fitted.status());
            for (int i=0;i<4;i++) assertEquals(controls[base+i][6],fitted.estimates().get(i).call(),1e-11);
            assertEquals(QuotedSurface.Status.WITHHELD,
                    QuotedSurface.estimate(cut,rows.subList(1,8),settings.maxSkew(),4096,solver).status());
            if (base==0) first.addAll(rows);
            else {
                rows.set(0,first.getFirst());
                assertEquals(QuotedSurface.Status.WITHHELD,
                        QuotedSurface.estimate(cut,rows,settings.maxSkew(),4096,solver).status());
            }
        }
    }

    static ChainCutCoordinator.Pending fixture(String[] row, Case mode, boolean certified) {
        var expiry = T.plusSeconds(Integer.parseInt(row[0]) * 86400L);
        var spot = tick(0, null, new BigDecimal(row[2]), null, T, null);
        var options = new ArrayList<CanonicalObservation>();
        for (int i = 0; i < 6; i++) {
            var k = new BigDecimal(row[3]).add(BigDecimal.valueOf((i / 2 - 1) * 50));
            var price = new BigDecimal(row[4+i]);
            if (mode != Case.EXACT) price = price.divide(TICK, 0, RoundingMode.FLOOR).multiply(TICK);
            if (mode == Case.OUTSIDE && i == 2) price = price.add(new BigDecimal(".50"));
            if (mode == Case.BOW && (i == 2 || i == 3)) price = price.add(BigDecimal.valueOf(6));
            var ask = mode == Case.EXACT ? price : price.add(TICK);
            options.add(tick(i + 1, k, price, ask, mode == Case.STALE ? T.minusSeconds(6) : T, expiry));
        }
        var prefix = new CausalPrefix(T, Arrays.stream(CausalPrefix.Stage.values()).map(stage ->
                new CausalPrefix.Fence(stage, stage == CausalPrefix.Stage.SOURCE ? "input" : stage.name(),
                        0, "test-partition", 0, 7, 7)).toList());
        var quantity = new ChainCut.QuantityEvidence("kite","v1","test-units",
                ChainCut.QuantityUnit.CONTRACTS, T, expiry, T);
        var cut = new ChainCut("grid", SPOT, "NSE", "NFO", expiry, T, T, T.plusSeconds(10), "gen",
                new ChainCut.Carry(.065, .012, "fixture-rate", "fixture-yield", T, expiry, T),
                List.of(), quantity, certified ? prefix : null);
        var routes = List.of("r");
        var ids = options.stream().map(o -> o.instrument().canonicalId()).toList();
        var capture = new ChainCut.Capture(cut, "r", routes, ids, options, spot, List.of(), List.of(), 7, 3);
        var map = new TreeMap<String, ChainCut.Capture>();
        map.put("r", capture);
        return new ChainCutCoordinator.Pending(cut, routes, ids, map, false, 3);
    }

    @Test void fiveHundredFixedGridsKeepStrictMarksAndEstimateOnlyInsideTheJointBand() throws Exception {
        var all = grids();
        assertEquals(100, all.size());
        for (String data : all) for (Case mode : Case.values()) {
            var row = data.split(",");
            var pending = fixture(row, mode, true);
            var envelope = WORKER.calculate(pending, T, null, TOPIC).event();
            var summary = envelope.payload();
            var fit = summary.estimatedSurface();
            assertEquals(6, summary.legs().size());
            assertEquals("0", summary.legs().getFirst().rawOpenInterest());
            assertEquals(switch (mode) {
                case EXACT, TICK_SPREAD -> QuotedSurface.Status.ESTIMATED;
                case OUTSIDE -> QuotedSurface.Status.EMPTY_PARITY_BAND;
                case BOW -> QuotedSurface.Status.JOINTLY_INFEASIBLE;
                case STALE -> QuotedSurface.Status.WITHHELD;
            }, fit.status(), mode + " " + data);
            if (mode == Case.EXACT) {
                assertEquals(Double.parseDouble(row[1]), summary.localAtm().volatility(), 1e-8);
                assertEquals(summary.localAtm().volatility(), fit.atmIv(), 1e-8);
            } else {
                assertNull(summary.localAtm());
                if (mode == Case.TICK_SPREAD) {
                    assertTrue(summary.surfaceFlags().contains(PointInTimeSurface.Flag.PARITY));
                    assertEquals(Double.parseDouble(row[13]), fit.atmIv(), 1e-8);
                    for (int i=0; i<3; i++) {
                        assertEquals(Double.parseDouble(row[10+i]), fit.estimates().get(i).call(), 1e-8);
                    }
                    assertTrue(fit.maxDisplacement() <= .025000001);
                } else {
                    assertNull(fit.atmIv());
                    assertTrue(fit.estimates().isEmpty());
                }
            }
        }
    }

    @Test void prefixIsRequiredAndTheEstimateSurvivesPrivateSerialization() throws Exception {
        String[] row = grids().getFirst().split(",");
        var partial = WORKER.calculate(fixture(row, Case.TICK_SPREAD, false), T, null, TOPIC).event();
        assertNull(partial.payload().estimatedSurface().atmIv());
        assertFalse(partial.eligibleForPointInTime());
        var complete = WORKER.calculate(fixture(row, Case.TICK_SPREAD, true), T, null, TOPIC).event();
        var json = ShadowFoundationTest.JSON;
        var read = json.readValue(json.writeValueAsBytes(complete), ChainCutAnalytics.Envelope.class);
        assertTrue(read.eligibleForPointInTime());
        assertEquals(complete.payload().estimatedSurface(), read.payload().estimatedSurface());
        assertNull(read.payload().localAtm());
        assertEquals(3, read.payload().parity().size());
        var diagnostic = read.payload().diagnostics();
        assertEquals(3, diagnostic.pairs().size());
        assertEquals(6, diagnostic.byContract().size());
        assertEquals(0, diagnostic.byContract().getFirst().units().signum());
        assertEquals(500, diagnostic.concentration().getFirst().totalUnderlyingUnits().intValueExact());
        assertEquals(.5, diagnostic.concentration().getFirst().hhi().doubleValue());
        assertEquals(2, diagnostic.concentration().getFirst().peaks().size());
        assertEquals(1.0/3, diagnostic.concentration().getLast().hhi().doubleValue(), 1e-14);
    }
}
