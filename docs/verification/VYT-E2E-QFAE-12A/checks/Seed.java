package com.qfae.ingestion.shadow;

import java.nio.file.*;
public class Seed {
    public static void main(String[] args) throws Exception {
        Files.write(Path.of(args[0]),HistoryWorker.bytes(HistoryTest.example(1,3,2,0,null,0)));
    }
}
