package com.qfae.ingestion.shadow;

import java.nio.file.Path;
import org.apache.kafka.common.TopicPartition;

/** No SQL and no export code. Inputs are from the separate custodian script. */
public final class ArchiveRead {
    public static void main(String[] args) throws Exception {
        var file = Path.of(args[0]).toAbsolutePath();
        var archive = new ProjectionArchive(file.toString(),args[1],"qualification-1");
        var topic = new TopicPartition("independent",0);
        long stop = Long.parseLong(args[2]);
        for (int i=0;i<6;i++) {
            long start=System.nanoTime();
            var proof=archive.verify("synthetic",topic,"A",stop);
            long ns=System.nanoTime()-start;
            if (!args[3].equals(proof.hash()) || proof.next()!=stop) throw new AssertionError("prefix");
            System.out.println("PROOF "+i+" "+ns);
        }
        // Re-read bytes on re-assignment even after a successful verification.
        if (!"mutate".equals(args[4])) return;
        var data=file.resolveSibling("part1.ndjson");
        byte[] original=java.nio.file.Files.readAllBytes(data);
        byte[] changed=original.clone();
        changed[changed.length/2]^=1;
        try {
            java.nio.file.Files.write(data,changed);
            try {
                archive.verify("synthetic",topic,"A",stop);
                throw new AssertionError("stale cache");
            } catch (IllegalStateException expected) {
                System.out.println("CORRUPTION_REJECTED");
            }
        } finally {
            java.nio.file.Files.write(data,original);
        }
    }
}
