CREATE TABLE shadow_routing_epoch_contract (
    namespace TEXT NOT NULL,
    routing_epoch TEXT NOT NULL,
    fingerprint TEXT NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (namespace, routing_epoch)
);
