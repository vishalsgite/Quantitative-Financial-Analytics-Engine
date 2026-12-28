package com.qfae.ingestion.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KafkaListenerStartupCoordinatorTest {

    @Test
    void unresponsiveBrokerCannotHoldTheSchedulerThroughShutdown() throws Exception {
        var registry = mock(KafkaListenerEndpointRegistry.class);
        when(registry.getListenerContainers()).thenReturn(List.of());
        try (var silent = new java.net.ServerSocket(0, 8, java.net.InetAddress.getByName("127.0.0.1"))) {
            var coordinator = new KafkaListenerStartupCoordinator(registry,"127.0.0.1:" + silent.getLocalPort());
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> coordinator.probeTimeout(0));
            // A peer that accepts the TCP handshake and never replies to the metadata probe.
            org.junit.jupiter.api.Assertions.assertTimeout(java.time.Duration.ofSeconds(12),
                    coordinator::startListenersWhenKafkaIsAvailable);
            assertEquals(Status.DOWN, coordinator.health().getStatus());
            org.mockito.Mockito.verify(registry,org.mockito.Mockito.never()).start();
        }
    }

    @Test
    void readinessIsDownBeforeBrokerProbeAndListenerStartup() {
        KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
        when(registry.getListenerContainers()).thenReturn(List.of());

        KafkaListenerStartupCoordinator coordinator =
                new KafkaListenerStartupCoordinator(registry, "unavailable:9092");

        assertEquals(Status.DOWN, coordinator.health().getStatus());
    }
}
