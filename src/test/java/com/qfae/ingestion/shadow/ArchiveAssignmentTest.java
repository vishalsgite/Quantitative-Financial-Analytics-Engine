package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.JSON;
import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ArchiveAssignmentTest {
    private static final TopicPartition PART = new TopicPartition("ledger",1);
    @TempDir Path dir;

    private static String digest(Path p) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(p)));
    }

    private ProjectionArchive witness(List<ProjectionArchive.Segment> segments) throws Exception {
        var m=dir.resolve("proof.json");
        Files.write(m,JSON.writeValueAsBytes(new ProjectionArchive.Manifest(1,"epoch","cluster",segments)));
        return new ProjectionArchive(m.toString(),digest(m),"epoch");
    }

    @Test void warmAndColdAssignmentsRecheckIndependentBytes() throws Exception {
        var one=new ProjectionArchive.Entry(0,75,"first","105.05");
        var file=dir.resolve("first.ndjson");
        var line=JSON.writeValueAsString(one)+"\n";
        Files.writeString(file,line);
        var terminal=ProjectionProof.digest("",PART,0,75,"first","105.05");
        var segment=new ProjectionArchive.Segment("ledger","id",1,0,1,"first.ndjson",
                digest(file),"",terminal,1);
        var archive=witness(List.of(segment));
        for (int i=0;i<3;i++) assertEquals(terminal,archive.verify("cluster",PART,"id",1).hash());
        assertThrows(IllegalStateException.class,()->archive.verify("other",PART,"id",1));
        assertThrows(IllegalStateException.class,()->archive.verify("cluster",PART,"changed",1));
        assertThrows(IllegalStateException.class,()->archive.verify("cluster",PART,"id",2));
        Files.writeString(file,line.replace("105.05","100.05"));
        assertThrows(IllegalStateException.class,()->archive.verify("cluster",PART,"id",1));
        Files.delete(file);
        assertThrows(IllegalStateException.class,()->archive.verify("cluster",PART,"id",1));
        Files.writeString(file,line+line);
        var duplicate=new ProjectionArchive.Segment("ledger","id",1,0,1,"first.ndjson",
                digest(file),"",terminal,2);
        var updated=witness(List.of(duplicate));
        assertThrows(IllegalStateException.class,()->updated.verify("cluster",PART,"id",1));
        Files.writeString(file,line);
        var repeated=witness(List.of(segment,segment));
        assertThrows(IllegalStateException.class,()->repeated.verify("cluster",PART,"id",1));
        var gap=new ProjectionArchive.Segment("ledger","id",1,1,2,"first.ndjson",
                digest(file),"",terminal,1);
        var noncontiguous=witness(List.of(gap));
        assertThrows(IllegalStateException.class,()->noncontiguous.verify("cluster",PART,"id",2));
    }
}
