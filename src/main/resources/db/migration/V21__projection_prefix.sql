-- Physical Kafka positions and the analytical event keys have different multiplicities.
-- A populated earlier epoch needs independently verified replay into a fresh namespace.
CREATE TABLE shadow_projection_prefix (
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    topic_id text NOT NULL,
    owner_id uuid NOT NULL,
    next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    prefix_hash text NOT NULL DEFAULT '' CHECK (length(prefix_hash) IN (0,64)),
    last_verified_at timestamptz,
    PRIMARY KEY (topic,partition_id)
);
