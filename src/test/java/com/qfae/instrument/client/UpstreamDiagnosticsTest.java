package com.qfae.instrument.client;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.qfae.observability.logging.JsonLinesEncoder;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import static org.junit.jupiter.api.Assertions.*;

class UpstreamDiagnosticsTest {
    @Test void responseBodyNeverReachesLogsOrSurfacedFailures() throws Exception {
        String marker = "syntheticPrivateMarker";
        var logger = (Logger) LoggerFactory.getLogger(MarketDataInstrumentClient.class);
        Level original = logger.getLevel();
        var events = new ListAppender<ILoggingEvent>();
        events.start();
        logger.addAppender(events);
        var http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var status = new AtomicInteger();
        var hits = new AtomicInteger();
        http.createContext("/", exchange -> {
            hits.incrementAndGet();
            byte[] json = ("{\"nested\":{\"secret\":\"" + marker + "\"}}").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status.get(), json.length);
            exchange.getResponseBody().write(json);
            exchange.close();
        });
        http.start();
        try {
            var client = new MarketDataInstrumentClient("http://127.0.0.1:" + http.getAddress().getPort(), "", 3000, 3000);
            for (var level : new Level[]{Level.INFO, Level.DEBUG}) {
                logger.setLevel(level);
                for (int code : new int[]{403, 503}) {
                    status.set(code);
                    events.list.clear();
                    assertTrue(client.fetchInstrumentByToken(123).isEmpty());
                    assertTrue(client.fetchInstrumentBySymbol("NFO", "CE").isEmpty());
                    assertTrue(client.fetchActiveMasterVersion().isEmpty());
                    assertEquals(level == Level.INFO ? 1 : 3, events.list.size());
                    for (var e : events.list) {
                        assertNull(e.getThrowableProxy());
                        assertTrue(e.getFormattedMessage().contains(Integer.toString(code)));
                        assertFalse(e.getFormattedMessage().contains(marker));
                        assertFalse(new String(new JsonLinesEncoder().encode(e), StandardCharsets.UTF_8).contains(marker));
                    }
                    for (var failure : new Exception[]{
                            assertThrows(IllegalStateException.class, client::fetchLiveScope),
                            assertThrows(IllegalStateException.class, () -> client.fetchAvailableExpiries(marker)),
                            assertThrows(IllegalStateException.class, () -> client.fetchDerivativeChain(marker, null))}) {
                        assertNull(failure.getCause());
                        assertTrue(failure.getMessage().contains(Integer.toString(code)));
                        assertFalse(failure.getMessage().contains(marker));
                    }
                }
            }
            assertEquals(24, hits.get());
        } finally {
            logger.detachAppender(events);
            logger.setLevel(original);
            events.stop();
            http.stop(0);
        }
    }
}
