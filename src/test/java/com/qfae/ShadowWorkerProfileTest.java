package com.qfae;

import com.qfae.analytics.trigger.AnalyticsTriggerProperties;
import com.qfae.ingestion.config.KafkaListenerStartupCoordinator;
import com.qfae.publishing.service.AnalyticsOutboxPublisher;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.ActiveProfiles;

import static org.assertj.core.api.Assertions.assertThat;

@ActiveProfiles("shadow-worker")
@SpringBootTest(properties = {
        "qfae.shadow.enabled=false",
        "spring.flyway.enabled=false",
        "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration",
        "management.endpoint.health.group.readiness.include=readinessState"
})
class ShadowWorkerProfileTest {
    @Autowired
    ApplicationContext context;

    @MockBean
    NamedParameterJdbcTemplate jdbcTemplate;

    @Test
    void backgroundLegacyConsumptionAndPublicationStayInactive() {
        assertThat(context.getBeansOfType(KafkaListenerStartupCoordinator.class)).isEmpty();
        assertThat(context.getBeansOfType(AnalyticsOutboxPublisher.class)).isEmpty();
        assertThat(context.getBean(AnalyticsTriggerProperties.class).enabled()).isFalse();
        assertThat(context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers())
                .noneMatch(MessageListenerContainer::isRunning);
    }
}
