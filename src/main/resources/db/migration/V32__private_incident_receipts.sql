-- A broker ACL is required independently of the publisher header. This table is
-- populated only by the deployment owner. No wildcard, no implicit legacy grant.
CREATE TABLE shadow_notice_issuer (
    topic text NOT NULL, publisher text NOT NULL, kind text NOT NULL,
    source text NOT NULL, issuer text NOT NULL, policy text NOT NULL,
    stream_key text NOT NULL, receiver name NOT NULL, valid_from timestamptz NOT NULL, valid_to timestamptz NOT NULL,
    PRIMARY KEY(topic,publisher,kind,source,issuer,policy,stream_key),
    CHECK(valid_to>valid_from AND btrim(issuer)<>'' AND btrim(source)<>'' AND btrim(stream_key)<>'')
);
CREATE TABLE shadow_notice_origin (
    topic text NOT NULL, partition_id integer NOT NULL, physical_offset bigint NOT NULL,
    publisher text NOT NULL, witness name NOT NULL, event_key text NOT NULL REFERENCES shadow_input_evidence,
    PRIMARY KEY(topic,partition_id,physical_offset),
    FOREIGN KEY(topic,partition_id,physical_offset) REFERENCES shadow_input_position
);
CREATE INDEX shadow_origin_event ON shadow_notice_origin(event_key);
CREATE VIEW shadow_notice_principal AS
    SELECT event_key,kind,stream_key,available_at,predecessor,
      coalesce(body#>>'{request,source}',body#>>'{status,source}',body#>>'{schedule,source}',
               CASE WHEN kind='COVERAGE_UNCONFIRMED' THEN 'GATEWAY' END) AS source,
      coalesce(body#>>'{review,actor}',body#>>'{status,actor}',body#>>'{schedule,actor}',
               CASE WHEN kind='COVERAGE_UNCONFIRMED' THEN body->>'owner' END) AS issuer,
      coalesce(body->>'policy','') AS policy
    FROM shadow_source_invalidations;
CREATE FUNCTION shadow_check_notice_origin() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    SELECT p.event_key,g.receiver INTO STRICT NEW.event_key,NEW.witness FROM shadow_input_position p
    JOIN shadow_notice_principal n USING(event_key)
    JOIN shadow_notice_issuer g ON (g.topic,g.publisher,g.kind,g.source,g.issuer,g.policy)=
       (p.topic,NEW.publisher,n.kind,n.source,n.issuer,n.policy)
    WHERE (p.topic,p.partition_id,p.physical_offset)=(NEW.topic,NEW.partition_id,NEW.physical_offset)
      AND n.stream_key=g.stream_key AND g.receiver<>session_user
      AND n.available_at>=g.valid_from AND n.available_at<g.valid_to
      AND p.recorded_at>=g.valid_from AND p.recorded_at<g.valid_to;
    RETURN NEW;
END $$;
CREATE TRIGGER verify_notice_origin BEFORE INSERT ON shadow_notice_origin
    FOR EACH ROW EXECUTE FUNCTION shadow_check_notice_origin();
CREATE TRIGGER immutable_origin BEFORE UPDATE OR DELETE ON shadow_notice_origin
    FOR EACH ROW EXECUTE FUNCTION shadow_no_rewrite();

-- A different, authorized private consumer records the exact committed successor
-- it observed. A broker send or an input receipt alone never closes the incident.
CREATE TABLE shadow_incident_ack (
    revision_id uuid PRIMARY KEY REFERENCES shadow_private_revision(revision_id),
    event_key text NOT NULL REFERENCES shadow_input_evidence,
    topic text NOT NULL, partition_id integer NOT NULL, record_offset bigint NOT NULL,
    digest text NOT NULL, actor name NOT NULL, acknowledged_at timestamptz NOT NULL,
    CHECK(partition_id>=0 AND record_offset>=0)
);
CREATE FUNCTION shadow_check_incident_ack() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.actor:=session_user;
    NEW.acknowledged_at:=clock_timestamp();
    IF NOT EXISTS (
        SELECT FROM shadow_private_revision r
        JOIN shadow_private_delivery d USING(revision_id)
        JOIN shadow_notice_principal n ON n.event_key=r.notice_key
        JOIN shadow_notice_origin o ON o.event_key=n.event_key
        JOIN shadow_notice_issuer g ON (g.topic,g.publisher,g.kind,g.source,g.issuer,g.policy)=
             (o.topic,o.publisher,n.kind,n.source,n.issuer,n.policy)
        WHERE r.revision_id=NEW.revision_id AND r.notice_key=NEW.event_key
          AND (d.topic,d.partition_id,d.record_offset)=(NEW.topic,NEW.partition_id,NEW.record_offset)
          AND d.sent_at IS NOT NULL AND d.sent_at<=NEW.acknowledged_at
          AND encode(sha256(convert_to(d.wire,'UTF8')),'hex')=NEW.digest
          AND n.stream_key=g.stream_key AND o.witness=session_user
          AND g.receiver=session_user AND NEW.acknowledged_at>=g.valid_from AND NEW.acknowledged_at<g.valid_to
          AND r.status IN ('RECALCULATED','WITHDRAWN')
          AND NOT EXISTS(SELECT FROM shadow_input_evidence next WHERE next.predecessor=n.event_key)
          AND NOT EXISTS(SELECT FROM shadow_private_revision next WHERE next.target=r.target AND next.seq>r.seq)
          AND NOT EXISTS(SELECT FROM shadow_pending_revision p WHERE p.target=r.target)
    ) THEN RAISE EXCEPTION 'Unapproved or incomplete analytical receipt'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER verify_incident_ack BEFORE INSERT ON shadow_incident_ack
    FOR EACH ROW EXECUTE FUNCTION shadow_check_incident_ack();
CREATE TRIGGER immutable_incident_ack BEFORE UPDATE OR DELETE ON shadow_incident_ack
    FOR EACH ROW EXECUTE FUNCTION shadow_no_rewrite();

CREATE VIEW shadow_incident_state AS
    SELECT n.event_key,n.stream_key,n.kind,n.predecessor,n.source,n.issuer,n.available_at,
           i.target,r.revision_id,r.status,a.actor,a.acknowledged_at,
           CASE WHEN EXISTS (SELECT FROM shadow_input_evidence s WHERE s.predecessor=n.event_key)
                    THEN 'SUPERSEDED'
                WHEN NOT EXISTS (SELECT FROM shadow_notice_origin o WHERE o.event_key=n.event_key)
                    THEN 'UNVERIFIED_ORIGIN'
                WHEN i.target IS NULL THEN 'NO_MATCHED_TARGET'
                WHEN r.revision_id IS NULL OR EXISTS(SELECT FROM shadow_pending_revision p WHERE p.target=i.target)
                    THEN 'PENDING'
                WHEN r.status NOT IN ('RECALCULATED','WITHDRAWN') THEN 'QUARANTINED'
                WHEN a.revision_id IS NULL THEN 'AWAITING_CONSUMER'
                ELSE 'ACKNOWLEDGED' END AS disposition,
           false AS restores_authority
    FROM shadow_notice_principal n LEFT JOIN shadow_result_impact i USING(event_key)
    LEFT JOIN LATERAL (SELECT v.* FROM shadow_private_revision v WHERE v.target=i.target
                       ORDER BY seq DESC LIMIT 1) r ON r.notice_key=n.event_key
    LEFT JOIN shadow_incident_ack a ON a.revision_id=r.revision_id;
