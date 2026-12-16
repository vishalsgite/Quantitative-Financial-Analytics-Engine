package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.jdbc.core.JdbcTemplate;

/** Stores only independently scanned source evidence in the existing QFAE database. */
final class VolatilityPrefixCheckpoint {
    static final int MAX_PACKED_BYTES = 8 * 1024 * 1024;
    private static final int MAX_EXPANDED_BYTES = 64 * 1024 * 1024;
    private static final String VERSION = "qfae-volatility-prefix-checkpoint-v1";

    record Bucket(UUID instrument, String frame, Instant start, List<CanonicalObservation> revisions, boolean invalid) {}
    record State(String fingerprint, Instant verifiedAt, Instant oldestBucket, List<VolatilitySourceAttestor.Fence> positions,
                 List<Bucket> buckets, Set<UUID> unscopedInvalid) {}
    record Saved(long generation, byte[] authenticator, State state) {
        String identity() { return HexFormat.of().formatHex(authenticator); }
    }

    private final JdbcTemplate jdbc;
    private final ObjectMapper json;
    private final SecretKeySpec key;
    private final String scope;
    private final String fingerprint;

    VolatilityPrefixCheckpoint(JdbcTemplate jdbc, ObjectMapper json, byte[] key, String scope, String fingerprint) {
        if (key.length < 32) throw new IllegalArgumentException("Volatility checkpoint key requires at least 32 bytes");
        this.jdbc = new JdbcTemplate(jdbc.getDataSource());
        this.jdbc.setQueryTimeout(2);
        this.json = json;
        this.key = new SecretKeySpec(key, "HmacSHA256");
        this.scope = scope;
        this.fingerprint = fingerprint;
    }

    static byte[] signingKey(String encoded) {
        try {
            byte[] secret = Base64.getDecoder().decode(encoded);
            if (secret.length >= 32) return secret;
        } catch (IllegalArgumentException invalidEncoding) {
            // Keep the value out of startup diagnostics.
        }
        throw new IllegalArgumentException("Volatility certification requires a Base64 checkpoint key of at least 32 bytes");
    }

    String fingerprint() { return fingerprint; }

    Saved load() {
        var rows = jdbc.query("""
                SELECT generation, snapshot, authenticator
                FROM volatility_prefix_checkpoint WHERE scope = ?
                """, (rs, row) -> decode(rs.getLong(1), rs.getBytes(2), rs.getBytes(3)), scope);
        return rows.isEmpty() ? null : rows.getFirst();
    }

    Saved save(Saved previous, State state) {
        long generation = previous == null ? 1 : Math.incrementExact(previous.generation());
        byte[] packed = pack(state);
        byte[] authentication = sign(generation, packed);
        int updated = previous == null ? jdbc.update("""
                INSERT INTO volatility_prefix_checkpoint (scope, generation, snapshot, authenticator)
                VALUES (?, ?, ?, ?) ON CONFLICT (scope) DO NOTHING
                """, scope, generation, packed, authentication)
                : jdbc.update("""
                UPDATE volatility_prefix_checkpoint SET generation = ?, snapshot = ?, authenticator = ?
                WHERE scope = ? AND generation = ? AND authenticator = ?
                """, generation, packed, authentication, scope, previous.generation(), previous.authenticator());
        if (updated != 1) throw new VolatilitySourceAttestor.Unavailable("CHECKPOINT_CHANGED");
        return new Saved(generation, authentication, state);
    }

    private Saved decode(long generation, byte[] packed, byte[] authentication) {
        if (packed.length > MAX_PACKED_BYTES || !MessageDigest.isEqual(authentication, sign(generation, packed))) {
            throw new VolatilitySourceAttestor.Unavailable("UNAUTHENTICATED_CHECKPOINT");
        }
        try (var input = new GZIPInputStream(new ByteArrayInputStream(packed))) {
            byte[] content = input.readNBytes(MAX_EXPANDED_BYTES + 1);
            if (content.length > MAX_EXPANDED_BYTES) throw new VolatilitySourceAttestor.Unavailable("CHECKPOINT_SIZE");
            var state = json.readValue(content, State.class);
            if (!fingerprint.equals(state.fingerprint())) throw new VolatilitySourceAttestor.Unavailable("CHECKPOINT_SCOPE");
            return new Saved(generation, authentication, state);
        } catch (IOException invalid) {
            throw new VolatilitySourceAttestor.Unavailable("INVALID_CHECKPOINT");
        }
    }

    private byte[] pack(State state) {
        try {
            byte[] content = json.writeValueAsBytes(state);
            if (content.length > MAX_EXPANDED_BYTES) throw new VolatilitySourceAttestor.Unavailable("CHECKPOINT_SIZE");
            var bytes = new ByteArrayOutputStream();
            try (var output = new GZIPOutputStream(bytes)) {
                output.write(content);
            }
            if (bytes.size() > MAX_PACKED_BYTES) throw new VolatilitySourceAttestor.Unavailable("CHECKPOINT_SIZE");
            return bytes.toByteArray();
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot encode volatility checkpoint", failure);
        }
    }

    private byte[] sign(long generation, byte[] packed) {
        try {
            var mac = Mac.getInstance("HmacSHA256");
            mac.init(key);
            mac.update((VERSION + "\n" + scope + "\n").getBytes(StandardCharsets.UTF_8));
            mac.update(ByteBuffer.allocate(Long.BYTES).putLong(generation).array());
            return mac.doFinal(packed);
        } catch (GeneralSecurityException failure) {
            throw new IllegalStateException("Cannot authenticate volatility checkpoint", failure);
        }
    }
}
