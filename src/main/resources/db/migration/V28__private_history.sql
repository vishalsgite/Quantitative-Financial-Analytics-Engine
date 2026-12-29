-- Private historical jobs are independent of the current shadow heads.
CREATE TABLE history_capture (
    digest text PRIMARY KEY, series uuid NOT NULL, view_name text NOT NULL, cause uuid NOT NULL,
    predecessor text REFERENCES history_capture, dataset uuid NOT NULL, revision uuid NOT NULL,
    approved_at timestamptz NOT NULL, knowledge_at timestamptz NOT NULL,
    original bytea NOT NULL, state text NOT NULL, attempts int NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(), UNIQUE(series,view_name,cause)
);
CREATE TABLE history_checkpoint (
    digest text NOT NULL REFERENCES history_capture, ordinal int NOT NULL, body bytea NOT NULL,
    saved_at timestamptz NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(digest,ordinal)
);
CREATE TABLE history_result (
    digest text PRIMARY KEY REFERENCES history_capture, predecessor text REFERENCES history_result,
    payload bytea NOT NULL, persisted_at timestamptz NOT NULL DEFAULT clock_timestamp(), sent_at timestamptz
);
CREATE UNIQUE INDEX history_successor ON history_result(predecessor) WHERE predecessor IS NOT NULL;
CREATE TABLE history_projection (
    digest text PRIMARY KEY REFERENCES history_result, topic text NOT NULL, partition_id int NOT NULL,
    position_id bigint NOT NULL, payload bytea NOT NULL, projected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(topic,partition_id,position_id)
);
CREATE TABLE history_attempt (
    topic text NOT NULL, partition_id int NOT NULL, position_id bigint NOT NULL, digest text NOT NULL,
    disposition text NOT NULL, attempts int NOT NULL DEFAULT 1, observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(topic,partition_id,position_id)
);
