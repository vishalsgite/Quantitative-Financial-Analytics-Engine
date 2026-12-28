-- Distinguish original availability, local first capture, and each Kafka delivery.
CREATE TABLE shadow_input_evidence (
    event_key text PRIMARY KEY,
    stream_key text NOT NULL,
    predecessor text,
    kind text NOT NULL,
    canonical uuid,
    available_at timestamptz NOT NULL,
    captured_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    wire text NOT NULL,
    evidence jsonb NOT NULL,
    body jsonb NOT NULL,
    CHECK (body ->> 'analyticsEligible' IS DISTINCT FROM 'true')
);
CREATE INDEX shadow_input_as_of ON shadow_input_evidence(stream_key,available_at);
CREATE UNIQUE INDEX shadow_input_successor ON shadow_input_evidence(predecessor) WHERE predecessor IS NOT NULL;
CREATE TABLE shadow_input_position (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    physical_offset bigint NOT NULL CHECK (physical_offset >= 0),
    event_key text NOT NULL REFERENCES shadow_input_evidence(event_key),
    broker_time_ms bigint,
    PRIMARY KEY (topic,partition_id,physical_offset)
);
-- A market notice opens an invalidation. Consumers need a new independently pinned
-- reconstruction. No automatic restoration of observation, carry or calendar authority.
CREATE VIEW shadow_source_invalidations AS
SELECT event_key,stream_key,predecessor,kind,canonical,available_at,captured_at,body
FROM shadow_input_evidence WHERE kind IN
('COVERAGE_UNCONFIRMED','SESSION_STATUS','CALENDAR_REVISION','HISTORY','QUARANTINE');
