package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import static com.qfae.ingestion.shadow.HistoryWorker.*;

/** An explicit private, read-only contract rehearsal. No consumer group and no subscription or publication. */
public final class AnalyticalRead {
    private AnalyticalRead() {}

    record Query(HistoryApplication.Settings settings,UUID series,Instant knowledge,Path output) {
        Query {
            Objects.requireNonNull(settings);
            Objects.requireNonNull(series);
            Objects.requireNonNull(knowledge);
            Objects.requireNonNull(output);
        }
    }
    record Delivery(String topic,int partition,long offset,Instant calculated,Instant projected,Instant acknowledged) {}
    record Head(String digest,byte[] input,byte[] result,Delivery delivery) {}

    public static void run(String file) throws Exception {
        var query=JSON.readValue(Path.of(file).toFile(),Query.class);
        var db=new SingleConnectionDataSource(Objects.requireNonNull(System.getenv("QFAE_HISTORY_JDBC_URL")),
                System.getenv("QFAE_HISTORY_USER"),System.getenv("QFAE_HISTORY_PASSWORD"),true);
        try {
            var bytes=read(new JdbcTemplate(db),query);
            Files.write(query.output(),bytes,StandardOpenOption.CREATE_NEW);
        } finally { db.destroy(); }
    }

    // Rank the revision before testing delivery. A pending successor must not revive an older price.
    static Head head(JdbcTemplate db,Query query) {
        var s=query.settings();
        var heads=db.query("""
            with latest as (
                select digest,original from history_capture where series=? and view_name=? and knowledge_at<=?
                order by knowledge_at desc,created_at desc,digest desc limit 1
            )
            select c.digest,c.original,r.payload,p.topic,p.partition_id,p.position_id,
                   r.persisted_at,p.projected_at,r.sent_at
            from latest c join history_result r using(digest) join history_projection p using(digest)
            where r.sent_at is not null and r.payload=p.payload and p.topic=?
              and octet_length(c.original)<=? and octet_length(r.payload)<=?
            """,(row,n)->new Head(row.getString(1),row.getBytes(2),row.getBytes(3),
                    new Delivery(row.getString(4),row.getInt(5),row.getLong(6),row.getTimestamp(7).toInstant(),
                            row.getTimestamp(8).toInstant(),row.getTimestamp(9).toInstant())),
                query.series(),s.limits().view().name(),Timestamp.from(query.knowledge().truncatedTo(java.time.temporal.ChronoUnit.MICROS)),
                s.output(),s.limits().maxBytes(),s.limits().maxBytes());
        if(heads.size()!=1) throw new IllegalStateException("NO_VERIFIED_PROJECTION");
        return heads.getFirst();
    }

    static byte[] read(JdbcTemplate db,Query query) throws Exception {
        return read(db,query,false);
    }

    static byte[] read(JdbcTemplate db,Query query,boolean expanded) throws Exception {
        var s=query.settings();
        var current=head(db,query);
        var location=current.delivery();
        var tp=new TopicPartition(location.topic(),location.partition());
        boolean matched=false;
        try(var reader=new KafkaConsumer<>(Map.of("bootstrap.servers",s.servers(),"enable.auto.commit",false,
                "isolation.level","read_committed","auto.offset.reset","none","max.poll.records",1,
                "max.partition.fetch.bytes",HistoryApplication.transport(s),"fetch.max.bytes",HistoryApplication.transport(s)),
                new StringDeserializer(),new ByteArrayDeserializer())) {
            reader.assign(List.of(tp));
            reader.seek(tp,location.offset());
            long end=System.nanoTime()+Duration.ofMillis(s.timeoutMs()).toNanos();
            while(!matched && System.nanoTime()<end) {
                for(var rec:reader.poll(Duration.ofMillis(Math.min(500,s.timeoutMs())))) {
                    if(rec.offset()!=location.offset() || !current.digest().equals(rec.key())
                            || !Arrays.equals(current.result(),rec.value())) throw new IllegalStateException("DELIVERY_CONFLICT");
                    matched=true;
                }
            }
        }
        if(!matched || !current.digest().equals(digest(current.input()))) throw new IllegalStateException("DELIVERY_UNVERIFIED");
        var result=JSON.readTree(current.result());
        if(result.hasNonNull("authority")) {
            if(s.upstream()==null) throw new IllegalArgumentException("CURRENT_AUTHORITY_REQUIRED");
            new MbdcImport(s.upstream(),s.limits().maxRows()).verifyRead(current.input(),query.knowledge(),result.required("authority"));
        }
        var document=AnalyticalContract.describe(current,query,result);
        if(expanded) {
            var input=JSON.readTree(current.input());
            document=AnalyticalValues.extract(parse(document,AnalyticalContract.Report.class),current.result(),
                    input.has("calculation")?input.get("calculation"):input,s.limits());
        }
        if(document.length>s.limits().maxBytes()) throw new IllegalArgumentException("CONTRACT_BUDGET");
        var latest=head(db,query);
        if(!latest.digest().equals(current.digest()) || !latest.delivery().equals(location)
                || !Arrays.equals(latest.result(),current.result())) throw new IllegalStateException("RETRY_REVISED_HEAD");
        return document;
    }
}
