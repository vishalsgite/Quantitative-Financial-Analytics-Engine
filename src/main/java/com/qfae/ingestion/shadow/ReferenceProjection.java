package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Separate read-only consumer role. The broker ACL and the explicit topic grant are prerequisites. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "qfae.evidence", name = "enabled", havingValue = "true")
class ReferenceProjection {
    @org.springframework.beans.factory.annotation.Autowired
    private ProjectionArchive archive=ProjectionArchive.NONE;

    @Value("${qfae.evidence.notice-publisher:}")
    private String publisher = "";

    private final String brokers;
    private final Map<Integer,String> topics;
    private final Duration budget;
    private final SourceLedger inputs;
    private final JdbcTemplate jdbc;
    private final PlatformTransactionManager tx;

    ReferenceProjection(@Value("${qfae.evidence.servers}") String brokers,
                        @Value("${qfae.evidence.dhan-v1}") String ordinary,
                        @Value("${qfae.evidence.dhan-v2}") String wide,
                        @Value("${qfae.evidence.notice-v1}") String notices,
                        @Value("${qfae.evidence.policy}") String policy,
                        @Value("${qfae.shadow.projection-proof-budget:PT30S}") Duration budget,
                        @Value("${qfae.evidence.provider-plan:}") String plan,
                        JdbcTemplate jdbc, ObjectMapper mapper, PlatformTransactionManager tx,
                        io.micrometer.core.instrument.MeterRegistry meters) throws java.io.IOException {
        for (String topic : Set.of(ordinary,wide,notices)) {
            if (!topic.matches("[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,248}") || topic.startsWith("qfae-shadow")
                    || topic.endsWith(".v2-chain") || topic.endsWith(".v2-contract"))
                throw new IllegalArgumentException("Invalid evidence topic grant");
        }
        if (brokers.isBlank() || policy.isBlank()) throw new IllegalArgumentException("Missing evidence grant");
        this.topics = Map.of(0,notices,1,ordinary,2,wide);
        this.brokers = brokers;
        this.jdbc = jdbc;
        this.tx = tx;
        this.budget = budget;
        SourceLedger.Plan diagnostics = null;
        if (!plan.isBlank()) {
            var path = java.nio.file.Path.of(plan);
            if (java.nio.file.Files.size(path) > 1024*1024) throw new IllegalArgumentException("Provider plan exceeds limit");
            diagnostics = ShadowConfiguration.codec(mapper)
                    .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .readValue(path.toFile(),SourceLedger.Plan.class);
            meters.gauge("qfae.provider.reference.configured",java.util.List.of(
                    io.micrometer.core.instrument.Tag.of("mode",diagnostics.policy().mode().name())),diagnostics,p -> 1.0);
        }
        this.inputs = new SourceLedger(jdbc,mapper,policy,diagnostics);
    }

    private KafkaMessageListenerContainer<String,String> reader(int schema) {
        return ShadowChainProjection.listener(topics.get(schema),brokers,
                new ProjectionProof(brokers,jdbc,new TransactionTemplate(tx),budget,archive),
                r -> {
                    if (schema==0 && !publisher.isBlank()) inputs.authorizedNotice(r,publisher);
                    else inputs.accept(schema,r);
                });
    }

    @Bean KafkaMessageListenerContainer<String,String> noticeEvidence() { return reader(0); }
    @Bean KafkaMessageListenerContainer<String,String> ordinaryEvidence() { return reader(1); }
    @Bean KafkaMessageListenerContainer<String,String> wideEvidence() { return reader(2); }
}
