package com.qfae.ingestion.shadow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

@EnabledIfSystemProperty(named = "qfae.chain.projection-test", matches = "true")
class VolatilityPrefixCheckpointPostgresTest {
    @Test
    void cursorsAreAuthenticatedAndStaleReplicasCannotOverwriteTheirSuccessor() throws Exception {
        var jdbc = isolatedJdbc();
        byte[] key = new byte[32];
        new java.security.SecureRandom().nextBytes(key);
        var store = new VolatilityPrefixCheckpoint(jdbc, ShadowFoundationTest.JSON, key, "fixture", "manifest-v1");
        assertThat(store.load()).isNull();
        var at = Instant.parse("2026-12-15T06:00:00Z");
        var state = new VolatilityPrefixCheckpoint.State("manifest-v1", at, at.minusSeconds(60),
                List.of(new VolatilitySourceAttestor.Fence("marketdata.candles.1m", 0, "pinned", 0, 45_000)),
                List.of(), Set.of());
        var first = store.save(null, state);
        var second = store.save(store.load(), state);
        assertThat(second.generation()).isEqualTo(2);
        assertThat(store.load().state()).isEqualTo(state);
        assertThatThrownBy(() -> store.save(first, state)).hasMessage("CHECKPOINT_CHANGED");

        var mismatched = new VolatilityPrefixCheckpoint(jdbc, ShadowFoundationTest.JSON, key, "fixture", "manifest-v2");
        assertThatThrownBy(mismatched::load).hasMessage("CHECKPOINT_SCOPE");
        jdbc.update("UPDATE volatility_prefix_checkpoint SET snapshot = set_byte(snapshot, 0, 0) WHERE scope = 'fixture'");
        assertThatThrownBy(store::load).hasMessage("UNAUTHENTICATED_CHECKPOINT");
    }

    static JdbcTemplate isolatedJdbc() throws IOException {
        var url = System.getProperty("qfae.chain.jdbc-url", "");
        assertThat(url).matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test");
        String schema = "volatility_prefix_" + UUID.randomUUID().toString().replace("-", "");
        var root = new JdbcTemplate(new DriverManagerDataSource(url, "postgres", ""));
        root.execute("CREATE SCHEMA " + schema);
        var jdbc = new JdbcTemplate(new DriverManagerDataSource(url + "?currentSchema=" + schema, "postgres", ""));
        jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V20__volatility_prefix_checkpoint.sql")));
        return jdbc;
    }
}
