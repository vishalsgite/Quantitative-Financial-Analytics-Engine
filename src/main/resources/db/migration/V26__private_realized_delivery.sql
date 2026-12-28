-- Keep the original v2 wire and every physical position. Membership of
-- shadow_result_target allows revocation. It does not certify a private result.
CREATE TABLE shadow_realized_event (
    event_id uuid PRIMARY KEY,
    topic text NOT NULL,
    logical_key text NOT NULL,
    previous uuid UNIQUE REFERENCES shadow_realized_event(event_id),
    known_ns numeric NOT NULL,
    captured_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    wire text NOT NULL
);
CREATE UNIQUE INDEX shadow_realized_start ON shadow_realized_event(topic,logical_key) WHERE previous IS NULL;
CREATE TABLE shadow_realized_position (
    topic text NOT NULL, partition_id integer NOT NULL, physical_offset bigint NOT NULL,
    event_id uuid NOT NULL REFERENCES shadow_realized_event(event_id),
    PRIMARY KEY(topic,partition_id,physical_offset)
);
CREATE TRIGGER immutable_realized_event BEFORE UPDATE OR DELETE ON shadow_realized_event
    FOR EACH ROW EXECUTE FUNCTION shadow_no_rewrite();
CREATE TRIGGER immutable_realized_position BEFORE UPDATE OR DELETE ON shadow_realized_position
    FOR EACH ROW EXECUTE FUNCTION shadow_no_rewrite();

CREATE FUNCTION shadow_realized_as_of(source_topic text, business_key text, knowledge_sec bigint, knowledge_ns integer)
RETURNS SETOF shadow_realized_event LANGUAGE sql STABLE STRICT AS $$
    WITH cut AS (SELECT knowledge_sec::numeric*1000000000+knowledge_ns AS t WHERE knowledge_ns BETWEEN 0 AND 999999999),
    visible AS (
        SELECT r.* FROM shadow_realized_event r CROSS JOIN cut
        WHERE r.topic=source_topic AND r.logical_key=business_key
          AND greatest(r.known_ns,extract(epoch FROM captured_at)*1000000000)<=cut.t
    )
    SELECT v.* FROM visible v CROSS JOIN cut
      WHERE EXISTS(SELECT FROM shadow_result_target t WHERE t.target=v.event_id AND t.family='REALIZED')
        AND NOT EXISTS(SELECT FROM visible child WHERE child.previous=v.event_id)
        AND NOT EXISTS(SELECT FROM shadow_required_revision a WHERE a.target=v.event_id AND a.known_ns<=cut.t)
$$;
