package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Optional, operator-attested read_committed archive. A read-only manifest pin
 * comes from deployment authority independent of the projection database.
 * Kafka is still read from the earliest surviving position, never from a
 * checkpoint selected by the SQL writer.
 */
@Component
final class ProjectionArchive {
    record Manifest(int version,String epoch,String cluster,List<Segment> segments) {}
    record Segment(String topic,String topicId,int partition,long from,long until,String file,
                   String sha256,String previous,String terminal,long records) {}
    record Entry(long offset,long timestamp,String key,String value) {}
    record Prefix(long next,String hash) {}
    private static final ObjectMapper CODEC=ShadowConfiguration.codec(new ObjectMapper())
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES,
                    DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT);
    private final Path location;
    private final String pin;
    private final String epoch;
    // Bounded by this deployment's one pinned manifest. Only remember a
    // successful complete fold. Never memoize file availability or its digest.
    private final java.util.Set<Segment> folded = java.util.concurrent.ConcurrentHashMap.newKeySet();
    static final ProjectionArchive NONE=new ProjectionArchive("","","");

    ProjectionArchive(@Value("${qfae.archive.manifest:}") String manifest,
                      @Value("${qfae.archive.sha256:}") String digest,
                      @Value("${qfae.archive.epoch:}") String epoch) {
        this.location=manifest.isBlank() ? null : Path.of(manifest);
        this.pin=digest;
        this.epoch=epoch;
        if (location==null ? !digest.isEmpty() || !epoch.isEmpty() :
                !location.isAbsolute() || !pin.matches("[0-9a-f]{64}") || epoch.isBlank())
            throw new IllegalArgumentException("Incomplete independent projection proof");
    }

    private static void check(boolean condition) {
        if (!condition) throw new IllegalStateException("Unverified independent archive interval");
    }

    Prefix verify(String cluster,TopicPartition tp,String topicId,long start) {
        if (location==null) {
            check(start==0);
            return new Prefix(0,"");
        }
        try {
            var digest=MessageDigest.getInstance("SHA-256");
            byte[] bytes=Files.readAllBytes(location);
            check(HexFormat.of().formatHex(digest.digest(bytes)).equals(pin));
            Manifest manifest=CODEC.readValue(bytes,Manifest.class);
            check(manifest.version==1 && epoch.equals(manifest.epoch) && cluster.equals(manifest.cluster));
            if (start==0) return new Prefix(0,"");
            long next=0;
            String hash="";
            for (Segment segment:manifest.segments) {
                if (!tp.topic().equals(segment.topic) || tp.partition()!=segment.partition) continue;
                check(topicId.equals(segment.topicId) && segment.from==next && segment.until>next
                        && segment.until<=start && hash.equals(segment.previous)
                        && segment.file.matches("[A-Za-z0-9_-]+[.]ndjson"));
                Path path=location.resolveSibling(segment.file);
                check(Files.isRegularFile(path,java.nio.file.LinkOption.NOFOLLOW_LINKS));
                if (folded.contains(segment)) {
                    // A reassignment in this JVM can skip parsing the same bytes.
                    // Re-open and re-hash the full segment even if size and mtime match.
                    try (var stream=new java.security.DigestInputStream(
                            Files.newInputStream(path,java.nio.file.LinkOption.NOFOLLOW_LINKS),digest)) {
                        stream.transferTo(java.io.OutputStream.nullOutputStream());
                    }
                    check(HexFormat.of().formatHex(digest.digest()).equals(segment.sha256));
                    hash=segment.terminal;
                    next=segment.until;
                    continue;
                }
                long count=0;
                try (var stream=new java.security.DigestInputStream(Files.newInputStream(path,java.nio.file.LinkOption.NOFOLLOW_LINKS),digest);
                     var reader=new java.io.BufferedReader(new java.io.InputStreamReader(stream,
                             java.nio.charset.StandardCharsets.UTF_8.newDecoder()))) {
                    for(String line;(line=reader.readLine())!=null;) {
                        var entry=CODEC.readValue(line,Entry.class);
                        check(entry.offset>=next && entry.offset<segment.until);
                        hash=ProjectionProof.digest(hash,tp,entry.offset,entry.timestamp,entry.key,entry.value);
                        next=Math.addExact(entry.offset,1);
                        count++;
                    }
                }
                // Physical offsets can have holes for transaction markers. Only
                // permit a checkpoint immediately after a witnessed application record.
                check(next==segment.until && count>0 && count==segment.records && hash.equals(segment.terminal)
                        && HexFormat.of().formatHex(digest.digest()).equals(segment.sha256));
                folded.add(segment);
            }
            check(next==start);
            return new Prefix(next,hash);
        } catch(IOException | java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("Missing or invalid archived projection material");
        }
    }
}
