package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.UUID;

/** Read the six on-demand producer decisions using the packaged QFAE reader. */
public class Members {
    private static void check(boolean ok, String field) {
        if (!ok) throw new AssertionError(field);
    }

    private static void number(JsonNode node, String expected) {
        check(node.isNumber() && node.decimalValue().compareTo(new BigDecimal(expected)) == 0, expected);
    }

    public static void main(String[] args) throws Exception {
        var json = new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        var expected = Map.of(257, "25000", 513, "15", 769, "100.25",
                1026, "100.25", 1282, "100.50", 1538, "100.25");
        var ids = new HashSet<UUID>();
        var tokens = new HashSet<Integer>();
        for (var line : Files.readAllLines(Path.of(args[0], "members.tsv"))) {
            var columns = line.split(" ", 3);
            var token = Integer.parseInt(columns[0]);
            var at = Instant.parse(columns[1]);
            var doc = json.readTree(columns[2]);
            var c = doc.at("/decision/contract/instrument");
            var id = UUID.fromString(c.required("canonicalInstrumentId").asText());
            check(ids.add(id) && tokens.add(token), "duplicate identity");
            var result = HybridReference.decode(doc, id, token, "dual-1", at);
            check(result.upstream().equals(doc) && !result.analyticsEligible()
                    && result.current("PRICE", at), "authority or provenance");
            var price = result.groups().get("PRICE");
            check(price.source().equals(token == 1282 ? "DHAN" : "KITE"), "price provider");
            number(price.fields().at("/PRICE/number"), expected.get(token));
            if (token == 1282 || token == 1538) {
                for (var instrument : new JsonNode[] {c, doc.at("/decision/dhanBinding/instrument")}) {
                    number(instrument.required("strikePrice"), "25000.00");
                    check(instrument.required("optionType").asText().equals(token == 1282 ? "CE" : "PE"), "right");
                    number(instrument.required("tickSize"), ".05");
                    number(instrument.required("lotSize"), "65");
                    check(instrument.required("expiryDate").equals(c.required("expiryDate")), "expiry");
                }
            }
            if (token == 1282) {
                var day = result.groups().get("DAY");
                check(result.current("DAY", at) && day.source().equals("KITE")
                        && !day.generation().equals(price.generation()), "independent day grant");
                check(doc.at("/decision/rule/day").asText().equals("KITE"), "day rule");
                number(day.fields().at("/OPEN/number"), "98");
                number(day.fields().at("/HIGH/number"), "110");
                number(day.fields().at("/LOW/number"), "90");
                number(day.fields().at("/PRIOR_CLOSE/number"), "97");
                if (doc.at("/decision/rule/oi").isTextual()) {
                    var oi=result.groups().get("OI");
                    check(result.current("OI",at) && oi.source().equals("KITE") && oi.clock().equals("EXCHANGE")
                            && oi.generation().equals(day.generation()) && oi.delivery().equals(day.delivery()),
                            "OI authority or generation");
                    number(oi.fields().at("/OI/number"), "5000000");
                    var clocks=doc.at("/decision/selection/selected/OI/clocks");
                    check(clocks.equals(doc.at("/decision/selection/selected/DAY/clocks"))
                            && !Instant.parse(clocks.required("exchange").asText()).isAfter(oi.receipt()),
                            "Kite exchange time");
                    System.out.println("Verified Kite OI exchange clock alongside Dhan call price");
                }
            }
        }
        check(tokens.equals(expected.keySet()), "roster");
        System.out.println("PASS six hybrid references, distinct clocks and authority, dated CE/PE, DAY, no promotion");
    }
}
