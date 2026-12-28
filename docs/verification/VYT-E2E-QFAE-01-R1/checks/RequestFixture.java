package com.qfae.ingestion.shadow;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/** Construct a disconnected input. Run ResearchBatch via the packaged application loader separately. */
public final class RequestFixture {
    public static void main(String[] args) throws Exception {
        Files.write(Path.of(args[0]), ResearchBatch.JSON.writeValueAsBytes(args.length==2 ? ResearchBatchTest.termInput(Double.parseDouble(args[1])) : ResearchBatchTest.sample()),
                StandardOpenOption.CREATE_NEW);
    }
}
