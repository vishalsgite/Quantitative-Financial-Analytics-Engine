package com.qfae.observability.logging;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.encoder.EncoderBase;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

public final class JsonLinesEncoder extends EncoderBase<ILoggingEvent> {

    private static final Pattern TRACE_ID = Pattern.compile("[0-9]{10}");
    // Suppress the entire payload. Field-level replacements cannot safely handle nested
    // JSON, escaped JSON, query parameters or whitespace inside quoted values.
    private static final Pattern SENSITIVE = Pattern.compile(
            "(?i)[{}?]|\\b(?:authorization|bearer|password|secret|cookie|api[ _-]?key|"
                    + "(?:access|refresh|id)[ _-]?token|response[ _-]?body|request[ _-]?body)\\b");
    private static final Map<String, Pattern> CONTEXT = Map.of(
            "spanId", Pattern.compile("[0-9a-fA-F]{16}"),
            "parentSpanId", Pattern.compile("[0-9a-fA-F]{16}"),
            "traceparent", Pattern.compile("[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}"),
            "eventId", Pattern.compile("[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"),
            "instrumentToken", Pattern.compile("[0-9]{1,19}"));
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final String service = System.getenv().getOrDefault("QFAE_LOG_SERVICE", "QFAE");
    private final String environment = System.getenv().getOrDefault("QFAE_APP_ENVIRONMENT", "local");

    @Override
    public byte[] encode(ILoggingEvent event) {
        Map<String, String> mdc = event.getMDCPropertyMap();
        String candidate = mdc.get("traceId");
        String traceId = candidate != null && TRACE_ID.matcher(candidate).matches()
                ? candidate : "0000000000";
        Map<String, Object> record = new LinkedHashMap<>();
        record.put("traceId", traceId);
        record.put("timestamp", Instant.ofEpochMilli(event.getTimeStamp()).toString());
        record.put("level", event.getLevel().toString());
        record.put("service", service);
        record.put("environment", environment);
        record.put("message", sanitize(event.getFormattedMessage()));
        record.put("logger", event.getLoggerName());
        new TreeMap<>(mdc).forEach((key, value) -> {
            Pattern allowed = CONTEXT.get(key);
            if (allowed != null && value != null && allowed.matcher(value).matches()) record.put(key, value);
        });
        if (event.getThrowableProxy() != null) {
            record.put("exceptionType", event.getThrowableProxy().getClassName());
        }
        try {
            return (objectMapper.writeValueAsString(record) + "\n").getBytes(StandardCharsets.UTF_8);
        } catch (JsonProcessingException e) {
            return ("{\"traceId\":\"0000000000\",\"level\":\"ERROR\","
                    + "\"service\":\"" + service + "\",\"message\":\"log serialization failed\"}\n")
                    .getBytes(StandardCharsets.UTF_8);
        }
    }

    @Override
    public byte[] headerBytes() {
        return null;
    }

    @Override
    public byte[] footerBytes() {
        return null;
    }

    private String sanitize(String value) {
        return value != null && SENSITIVE.matcher(value).find() ? "[REDACTED]" : value;
    }
}
