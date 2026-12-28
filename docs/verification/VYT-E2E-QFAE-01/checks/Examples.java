package com.qfae.ingestion.shadow;

import java.nio.file.Files;
import java.nio.file.Path;
import static com.qfae.ingestion.shadow.QuotedChainTest.*;

/** Export synthetic private contract samples outside the checkout. */
public final class Examples {
    public static void main(String[] args) throws Exception {
        String[] row;
        try (var lines = Files.lines(Path.of(args[0]))) {
            row = lines.skip(1).findFirst().orElseThrow().split(",");
        }
        var json = ShadowFoundationTest.JSON;
        for (var kind : Case.values()) {
            for (boolean certified : new boolean[]{false, true}) {
                var pending = fixture(row, kind, certified);
                var out = WORKER.calculate(pending, T, null, TOPIC).event();
                var encoded = json.writeValueAsBytes(out);
                var read = json.readValue(encoded,ChainCutAnalytics.Envelope.class);
                if (!read.eventId().equals(out.eventId()) || !read.revisionId().equals(out.revisionId())
                        || !json.valueToTree(read.payload()).equals(json.valueToTree(out.payload())))
                    throw new AssertionError("Unstable private envelope");
                if (read.payload().estimatedSurface().atmIv() != null
                        && (!certified || (kind != Case.EXACT && kind != Case.TICK_SPREAD)))
                    throw new AssertionError("Ineligible estimate");
                Files.write(Path.of(kind+"-"+certified+".json"), encoded);
            }
        }
    }
}
