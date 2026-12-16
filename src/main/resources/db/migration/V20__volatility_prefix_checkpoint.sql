CREATE TABLE volatility_prefix_checkpoint (
    scope text PRIMARY KEY,
    generation bigint NOT NULL CHECK (generation > 0),
    snapshot bytea NOT NULL CHECK (octet_length(snapshot) BETWEEN 1 AND 8388608),
    authenticator bytea NOT NULL CHECK (octet_length(authenticator) = 32)
);
