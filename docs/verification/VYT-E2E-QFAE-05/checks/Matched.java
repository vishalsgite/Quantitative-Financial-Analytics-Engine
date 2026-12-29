package com.qfae.ingestion.shadow;

import java.nio.file.Files;
import java.nio.file.Path;

/** Compile against each package independently. Run in fresh JVMs, alternating the order of the builds. */
public class Matched {
    public static void main(String[] args) throws Exception {
        var job=HistoryTest.example(4,3,2,0,null,0);
        if("on".equals(args[1])) {
            job=(HistoryBatch)Class.forName("com.qfae.ingestion.shadow.PositioningTest")
                    .getDeclaredMethod("enable",HistoryBatch.class,String.class).invoke(null,job,"ONE_DAY");
        }
        HistoryRehearsal.measure(Files.createDirectory(Path.of(args[0])),job);
    }
}
