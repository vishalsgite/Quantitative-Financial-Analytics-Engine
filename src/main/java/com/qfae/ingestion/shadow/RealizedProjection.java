package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.volatility.realized.PointInTimeVolatility;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import static com.qfae.ingestion.shadow.DhanReference.require;

/** The private volatility stream carries withdrawals as ineligible successors. */
@Configuration(proxyBeanMethods=false)
@ConditionalOnProperty(name="qfae.revisions.realized-enabled",havingValue="true")
class RealizedProjection {
    @Bean
    KafkaMessageListenerContainer<String,String> realizedReader(
            @Value("${qfae.shadow.bootstrap-servers}") String brokers,
            @Value("${qfae.shadow.namespace}") String namespace,
            @Value("${qfae.shadow.manifest}") Path path,
            @Value("${qfae.shadow.projection-proof-budget:PT30S}") Duration budget,
            PlatformTransactionManager tx,JdbcTemplate db,ObjectMapper mapper,ProjectionArchive archive) throws IOException {
        var json=ShadowConfiguration.codec(mapper);
        var deployment=json.readValue(path.toFile(),ShadowConfiguration.Deployment.class);
        String topic=ShadowTopology.CutTopics.from(namespace,deployment.epoch()).volatility();
        require(topic.matches("qfae-shadow[a-z0-9-]{0,35}\\.v1\\.[a-z0-9-]{1,24}\\.v2-realized"));
        var proof=new ProjectionProof(brokers,db,new TransactionTemplate(tx),budget,archive);
        var reference=new ReferenceSnapshot(deployment.references());
        return ShadowChainProjection.listener(topic,brokers,proof,
                row -> apply(row,db,json,reference,deployment.epoch()));
    }

    static void apply(ConsumerRecord<String,String> row,JdbcTemplate db,ObjectMapper json,
                      ReferenceSnapshot reference,String epoch) {
        VolatilityCutWork.Envelope event;
        try { event=json.readValue(row.value(),VolatilityCutWork.Envelope.class); }
        catch (IOException e) { throw new IllegalArgumentException("Malformed realized result"); }
        require(event.schemaVersion()==2 && "REALIZED_VOLATILITY".equals(event.eventType())
                && "SHADOW".equals(event.authority()) && epoch.equals(event.topologyEpoch())
                && PointInTimeVolatility.VERSION.equals(event.formulaVersion())
                && event.logicalKey().equals(row.key()) && event.revisionId()!=null
                && event.eventId().equals(CutIdentity.id("realized-shadow-v1",epoch,event.revisionId())));
        var result=event.payload();
        var request=result.window();
        require(event.cutoffAt().equals(request.marketCut()) && !event.knowledgeCut().isBefore(request.knowledgeCut())
                && event.referenceSnapshotId().equals(reference.generation())
                && request.referenceGeneration().equals(reference.generation()) && "kite".equals(request.provider())
                && Objects.equals(result.coverage(),event.coverage()));
        db.queryForObject("SELECT pg_advisory_xact_lock(hashtextextended(?,13))::text",String.class,row.key());
        var original=db.queryForList("SELECT wire FROM shadow_realized_event WHERE event_id=?",String.class,event.eventId());
        if (!original.isEmpty()) require(original.getFirst().equals(row.value()));
        else register(row,db,reference,event);
        db.update("INSERT INTO shadow_realized_position VALUES(?,?,?,?)",
                row.topic(),row.partition(),row.offset(),event.eventId());
    }

    private static void register(ConsumerRecord<String,String> row,JdbcTemplate db,ReferenceSnapshot reference,
                                 VolatilityCutWork.Envelope event) {
        var request=event.payload().window();
        if (event.supersedesEventId()!=null)
            require(Boolean.TRUE.equals(db.queryForObject("""
                    SELECT EXISTS(SELECT FROM shadow_realized_event WHERE topic=? AND logical_key=?
                        AND event_id=? AND known_ns<=shadow_ns(?))
                    """,Boolean.class,row.topic(),row.key(),event.supersedesEventId(),event.knowledgeCut().toString())));
        db.update("""
                INSERT INTO shadow_realized_event(event_id,topic,logical_key,previous,known_ns,wire)
                VALUES(?,?,?,?,shadow_ns(?),?)
                """,event.eventId(),row.topic(),row.key(),event.supersedesEventId(),event.knowledgeCut().toString(),row.value());
        if (!event.eligibleForPointInTime()) return;
        var prefix=event.sourcePrefix();
        require(prefix!=null && !prefix.fences().isEmpty() && !prefix.certifiedAt().isAfter(event.knowledgeCut())
                && prefix.revisionChainDigest().matches("[0-9a-f]{64}")
                && event.payload().status()==PointInTimeVolatility.Status.COMPLETE
                && !event.inputs().isEmpty() && event.inputs().stream().allMatch(
                i->i.instrumentId().equals(request.instrument()) && i.provider().equals(request.provider())
                        && !i.knownAt().isAfter(event.knowledgeCut())));
        db.update("INSERT INTO shadow_result_target(target,family,original) VALUES(?,'REALIZED',?::jsonb-'payload')",
                event.eventId(),row.value());
        for (var slot:request.expected()) {
            var binding=reference.bindingAt(request.instrument(),request.provider(),slot.start(),request.knowledgeCut());
            require(binding!=null);
            String segment=binding.product()==CanonicalObservation.Product.SPOT ? "NSE_EQUITY" : "NSE_FNO";
            db.update("INSERT INTO shadow_dependency VALUES(?,?,?,shadow_ns(?),shadow_ns(?)-1,NULL)",
                    event.eventId(),request.instrument(),segment,slot.start().toString(),slot.end().toString());
        }
    }
}
