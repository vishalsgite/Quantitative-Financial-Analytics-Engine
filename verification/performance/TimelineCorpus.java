package com.qfae.ingestion.shadow;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Exports full canonical observations and Java reference selections for isolated candidate probes. */
public final class TimelineCorpus {
    private static final Instant ANCHOR = Instant.parse("2026-12-10T04:18:01Z");
    private static final int HISTORY = 8;

    public static void main(String[] args) throws Exception {
        var market = new PerformanceMarket(ANCHOR, 4, 3, 12, 3, false, 400, true);
        var json = ShadowFoundationTest.JSON;
        var smile = ShadowPerformance.observationWire("smile");
        var decoder = new MbdcObservationDecoder(json, market.reference);
        long sequence = 0;
        int observations = 0;
        int queries = 0;
        try (var output = Files.newBufferedWriter(Path.of(args[0]), java.nio.file.StandardOpenOption.CREATE_NEW)) {
            for (var instrument : market.all) {
                var key = instrument.binding().canonicalId();
                var history = new ArrayList<CanonicalObservation>();
                for (int position : new int[]{3, 1, 5, 0, 4, 2, 9, 7, 6, 8, 11, 10}) {
                    var at = ANCHOR.plusMillis(position * 100L);
                    var input = market.quote(instrument, at, ++sequence);
                    var observation = decode(decoder, input, sequence, at, at.plusMillis(250));
                    requireRoundTrip(smile, observation);
                    history.add(observation);
                    var row = json.createObjectNode().put("key", key.toString());
                    row.set("observation", json.valueToTree(observation));
                    output.write(json.writeValueAsString(row));
                    output.newLine();
                    observations++;
                }
                var ordered = history.stream().sorted(ShardHistory.ORDER).toList();
                var retained = new ShardHistory(ordered.subList(ordered.size() - HISTORY, ordered.size()));
                for (var cut : List.of(ANCHOR.plusMillis(450), ANCHOR.plusMillis(900), ANCHOR.plusSeconds(10))) {
                    var known = cut.plusMillis(100);
                    var selected = retained.select(key, cut, known, Duration.ofSeconds(5));
                    var row = json.createObjectNode().put("key", key.toString()).put("marketCut", cut.toString())
                            .put("knowledgeCut", known.toString()).put("freshFrom", cut.minusSeconds(5).toString())
                            .put("status", selected.reason().name());
                    if (selected.observation() != null) row.put("selected", selected.observation().id().toString());
                    else row.putNull("selected");
                    output.write(json.writeValueAsString(row));
                    output.newLine();
                    queries++;
                }
            }
            var spot = market.spots.getFirst();
            for (var input : List.of(market.candle(spot, 0, ANCHOR, ++sequence),
                    market.correction(spot, 0, 1, ANCHOR, ++sequence))) {
                var observation = decode(decoder, input, ++sequence, ANCHOR, ANCHOR.plusMillis(250));
                requireRoundTrip(smile, observation);
                var row = json.createObjectNode().put("key", spot.binding().canonicalId().toString());
                row.set("observation", json.valueToTree(observation));
                output.write(json.writeValueAsString(row));
                output.newLine();
                observations++;
            }
        }
        System.out.printf("CORPUS instruments=%d observations=%d queries=%d retained_per_instrument=%d%n",
                market.all.size(), observations, queries, HISTORY);
    }

    private static void requireRoundTrip(com.fasterxml.jackson.databind.ObjectMapper wire,
                                         CanonicalObservation observation) throws java.io.IOException {
        if (!observation.equals(wire.readValue(wire.writeValueAsBytes(observation), CanonicalObservation.class))) {
            throw new IllegalStateException("Binary encoding changed the canonical observation");
        }
    }

    private static CanonicalObservation decode(MbdcObservationDecoder decoder, PerformanceMarket.Input input,
                                                long offset, Instant at, Instant known) {
        String key = input.instrument().binding().canonicalId().toString();
        var result = decoder.decode(new MbdcObservationDecoder.Input(input.topic(), 0, offset, key, at.toEpochMilli()),
                input.body(), known);
        if (result.observation() == null) throw new IllegalStateException("Fixture was rejected " + result.disposition());
        return result.observation();
    }
}
