-- Private scope. No default grant. A deployment DBA owns the reviewer registry.
CREATE TABLE shadow_review_authority (
    actor name NOT NULL, policy text NOT NULL, purpose text NOT NULL CHECK(purpose IN ('PLAN','REVIEW')),
    PRIMARY KEY(actor,policy,purpose)
);
CREATE TABLE shadow_result_target (
    target uuid PRIMARY KEY,
    family text NOT NULL CHECK(family IN ('WINDOW','CHAIN','CONTRACT','REALIZED')),
    original jsonb NOT NULL,
    captured_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE shadow_dependency (
    target uuid NOT NULL REFERENCES shadow_result_target(target),
    canonical uuid NOT NULL,
    segment text NOT NULL CHECK(segment IN ('NSE_FNO','NSE_EQUITY')),
    first_ns numeric NOT NULL, last_ns numeric NOT NULL CHECK(last_ns>=first_ns),
    root uuid, PRIMARY KEY(target,canonical,first_ns)
);
CREATE INDEX shadow_dependency_market ON shadow_dependency(canonical,first_ns,last_ns);
CREATE TABLE shadow_result_parent (
    target uuid NOT NULL REFERENCES shadow_result_target(target),
    -- Chain and contract partitions may commit in either order.
    parent uuid NOT NULL,
    PRIMARY KEY(target,parent)
);
CREATE INDEX shadow_result_parent_reverse ON shadow_result_parent(parent);

CREATE FUNCTION shadow_register_result() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE kind text;
BEGIN
  kind:=CASE WHEN TG_TABLE_NAME='shadow_chain_observation' THEN 'CHAIN' ELSE 'CONTRACT' END;
  IF NEW.payload->'eligibleForPointInTime' IS DISTINCT FROM 'true'::jsonb THEN RETURN NEW; END IF;
  INSERT INTO shadow_result_target(target,family,original) VALUES(NEW.event_id,kind,
      NEW.payload - 'payload' - 'contract');
  IF kind='CHAIN' THEN
      INSERT INTO shadow_dependency
        SELECT NEW.event_id,instrument::uuid,venue,since_ns,through_ns,NULL
          FROM shadow_chain_dependencies(NEW.payload) WHERE instrument IS NOT NULL;
      INSERT INTO shadow_result_parent
        SELECT DISTINCT NEW.event_id,(a->>'baselineChainEventId')::uuid
        FROM jsonb_array_elements(coalesce(nullif(NEW.payload#>'{payload,attributions}','null'),'[]')) a
        WHERE a->>'baselineChainEventId' IS NOT NULL;
  ELSE
      INSERT INTO shadow_result_parent VALUES (NEW.event_id,NEW.chain_event_id);
      INSERT INTO shadow_result_parent
        SELECT NEW.event_id,v::uuid FROM jsonb_array_elements_text(
          coalesce(nullif(NEW.payload#>'{ivHistory,inputChainEvents}','null'),'[]')) v
        ON CONFLICT DO NOTHING;
  END IF;
  RETURN NEW;
END $$;

-- Backfill eligible dependencies without rewriting a prior owner or financial row.
INSERT INTO shadow_result_target(target,family,original)
 SELECT event_id,'CHAIN',payload-'payload' FROM shadow_chain_observation WHERE payload->'eligibleForPointInTime'='true';
INSERT INTO shadow_dependency
 SELECT o.event_id,instrument::uuid,venue,since_ns,through_ns,NULL FROM shadow_chain_observation o
 JOIN shadow_result_target t ON o.event_id=t.target CROSS JOIN LATERAL shadow_chain_dependencies(o.payload) d
 WHERE instrument IS NOT NULL;
INSERT INTO shadow_result_parent
 SELECT DISTINCT o.event_id,(a->>'baselineChainEventId')::uuid FROM shadow_chain_observation o
 JOIN shadow_result_target t ON o.event_id=t.target
 CROSS JOIN LATERAL jsonb_array_elements(coalesce(nullif(o.payload#>'{payload,attributions}','null'),'[]')) a
 WHERE a->>'baselineChainEventId' IS NOT NULL;
INSERT INTO shadow_result_target(target,family,original)
 SELECT event_id,'CONTRACT',payload-'contract' FROM shadow_contract_observation WHERE payload->'eligibleForPointInTime'='true';
INSERT INTO shadow_result_parent
 SELECT o.event_id,o.chain_event_id FROM shadow_contract_observation o JOIN shadow_result_target t ON t.target=o.event_id
 UNION SELECT o.event_id,v::uuid FROM shadow_contract_observation o JOIN shadow_result_target t ON t.target=o.event_id
 CROSS JOIN LATERAL jsonb_array_elements_text(coalesce(nullif(o.payload#>'{ivHistory,inputChainEvents}','null'),'[]')) v;
CREATE TRIGGER shadow_watch_chain AFTER INSERT ON shadow_chain_observation FOR EACH ROW EXECUTE FUNCTION shadow_register_result();
CREATE TRIGGER shadow_watch_contract AFTER INSERT ON shadow_contract_observation FOR EACH ROW EXECUTE FUNCTION shadow_register_result();

-- History is an independently reviewed input inventory. Keep its wire bytes to
-- preserve the decimal determinants of the supplied pins. One plan per exact window.
CREATE TABLE shadow_research_plan (
    id uuid PRIMARY KEY, policy text NOT NULL, actor name NOT NULL,
    evidence text NOT NULL CHECK(length(trim(evidence))>0),
    plan text NOT NULL CHECK(octet_length(plan) BETWEEN 2 AND 8388608),
    recorded_at timestamptz NOT NULL,
    plan_digest text NOT NULL,
    UNIQUE(policy,plan_digest)
);
CREATE TABLE shadow_research_review (
    grant_id uuid PRIMARY KEY, plan_id uuid NOT NULL REFERENCES shadow_research_plan(id),
    event_key text NOT NULL REFERENCES shadow_input_evidence(event_key),
    actor name NOT NULL, plan_digest text NOT NULL, wire_digest text NOT NULL,
    evidence text NOT NULL CHECK(length(trim(evidence))>0),
    verdict text NOT NULL CHECK(verdict IN ('APPROVE','REJECT')),
    recorded_at timestamptz NOT NULL,
    UNIQUE(plan_id,event_key)
);
CREATE FUNCTION shadow_review_gate() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p shadow_research_plan%ROWTYPE; n shadow_input_evidence%ROWTYPE; doc jsonb;
BEGIN
    NEW.actor:=session_user;
    NEW.recorded_at:=clock_timestamp();
    IF TG_TABLE_NAME='shadow_research_plan' THEN
        IF NOT EXISTS (SELECT FROM shadow_review_authority WHERE actor=session_user AND policy=NEW.policy AND purpose='PLAN')
           THEN RAISE EXCEPTION 'Missing plan permission'; END IF;
        NEW.plan_digest:=encode(sha256(convert_to(NEW.plan,'UTF8')),'hex');
        doc:=NEW.plan::jsonb;
        IF jsonb_typeof(doc#>'{request,expected}') IS DISTINCT FROM 'array'
           OR jsonb_array_length(doc#>'{request,expected}') NOT BETWEEN 1 AND 4096
           OR shadow_ns(doc#>>'{request,knowledgeCut}')>extract(epoch FROM NEW.recorded_at)*1000000000
           OR doc#>>'{request,provider}' IS DISTINCT FROM 'kite'
           THEN RAISE EXCEPTION 'Unsupported replay plan'; END IF;
    ELSE
        SELECT * INTO STRICT p FROM shadow_research_plan WHERE id=NEW.plan_id;
        SELECT * INTO STRICT n FROM shadow_input_evidence WHERE event_key=NEW.event_key;
        PERFORM pg_advisory_xact_lock(hashtextextended(n.stream_key,11));
        IF EXISTS (SELECT FROM shadow_input_evidence successor WHERE successor.predecessor=n.event_key)
           OR NOT EXISTS (SELECT FROM shadow_review_authority WHERE actor=session_user AND policy=p.policy AND purpose='REVIEW')
           OR session_user IN (p.actor::text,n.body#>>'{review,actor}',n.body#>>'{review,submitter}')
           OR n.kind NOT IN ('HISTORY','QUARANTINE') OR n.body->>'action'<>'REPLACE'
           OR NOT EXISTS (SELECT FROM shadow_dependency d WHERE d.target=p.id AND d.canonical=n.canonical
                  AND d.root::text=n.body->>'root' AND d.first_ns=shadow_ns(n.body#>>'{request,bucket}'))
           OR NEW.plan_digest IS DISTINCT FROM p.plan_digest
           OR NEW.wire_digest IS DISTINCT FROM encode(sha256(convert_to(n.wire,'UTF8')),'hex')
           OR shadow_notice_ns(n.body,n.captured_at,n.available_at)>extract(epoch FROM NEW.recorded_at)*1000000000
           THEN RAISE EXCEPTION 'Unapproved analytical replacement'; END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER shadow_review_plan BEFORE INSERT ON shadow_research_plan FOR EACH ROW EXECUTE FUNCTION shadow_review_gate();
CREATE TRIGGER shadow_review_permission BEFORE INSERT ON shadow_research_review FOR EACH ROW EXECUTE FUNCTION shadow_review_gate();

CREATE FUNCTION shadow_register_window() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE doc jsonb; w jsonb;
BEGIN
    doc:=NEW.plan::jsonb;
    w:=doc->'request';
    INSERT INTO shadow_result_target(target,family,original) VALUES(NEW.id,'WINDOW',
       jsonb_build_object('logicalKey',NEW.id,'cutoffAt',w->'marketCut','calculationConfigHash',NEW.plan_digest,
             'referenceSnapshotId',w->'referenceGeneration','dataset',w->'datasetRevision','policy',NEW.policy));
    INSERT INTO shadow_dependency
      SELECT NEW.id,(w->>'instrument')::uuid,doc->>'segment',shadow_ns(slot->>'start'),
             shadow_ns(slot->>'end')-1,(doc->'roots'->>(slot->>'start'))::uuid
        FROM jsonb_array_elements(w->'expected') slot;
    RETURN NEW;
END $$;
CREATE TRIGGER shadow_capture_plan AFTER INSERT ON shadow_research_plan FOR EACH ROW EXECUTE FUNCTION shadow_register_window();

-- This is a durable relational work queue. The two orders of arrival have the
-- same effect. Neither a failed scheduler nor a race between two transactions
-- can hide a committed intersection. There is no volatile list of work.
CREATE VIEW shadow_direct_impact AS
SELECT DISTINCT d.target,n.event_key
 FROM shadow_dependency d JOIN shadow_result_target t ON t.target=d.target
 JOIN shadow_source_invalidations n
   ON (n.canonical IS NULL OR n.canonical=d.canonical)
 WHERE NOT (n.kind='SESSION_STATUS' AND EXISTS (
    SELECT FROM shadow_source_invalidations correction
    WHERE correction.predecessor=n.event_key AND correction.stream_key=n.stream_key
      AND shadow_notice_ns(correction.body,correction.captured_at,correction.available_at)
          <=extract(epoch FROM t.captured_at)*1000000000))
   AND CASE WHEN n.kind='HISTORY' OR (n.kind='QUARANTINE' AND d.root IS NOT NULL) THEN n.body->>'root'=d.root::text
              AND shadow_ns(n.body#>>'{request,bucket}')=d.first_ns
            ELSE shadow_affects_point(n.body,d.canonical::text,d.segment,d.first_ns,d.last_ns)
       END;

CREATE VIEW shadow_result_impact AS
 SELECT * FROM shadow_direct_impact
 UNION SELECT p.target,d.event_key FROM shadow_result_parent p JOIN shadow_direct_impact d ON d.target=p.parent
 UNION SELECT p.target,d.event_key FROM shadow_result_parent p JOIN shadow_contract_observation c
       ON c.event_id=p.target AND c.chain_event_id=p.parent
       JOIN shadow_result_parent b ON b.target=p.parent JOIN shadow_direct_impact d ON d.target=b.parent;

CREATE TABLE shadow_private_revision (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    target uuid NOT NULL REFERENCES shadow_result_target(target),
    revision_id uuid NOT NULL UNIQUE, previous_id uuid,
    cause text NOT NULL, notice_key text REFERENCES shadow_input_evidence(event_key),
    status text NOT NULL CHECK(status IN ('RECALCULATED','WITHDRAWN','WITHHELD','UNRESOLVED_DEPENDENCY','REJECTED','SUPERSEDED')),
    knowledge_ns numeric NOT NULL, payload jsonb NOT NULL,
    computed_at timestamptz NOT NULL DEFAULT clock_timestamp(), UNIQUE(target,cause)
);
CREATE INDEX shadow_reaction_head ON shadow_private_revision(target,seq DESC);
-- First visibility is witnessed by a separate transaction AFTER calculation
-- commit. Sink acknowledgement never serves as a source knowledge timestamp.
CREATE TABLE shadow_private_delivery (
    revision_id uuid PRIMARY KEY REFERENCES shadow_private_revision(revision_id),
    available_at timestamptz NOT NULL DEFAULT clock_timestamp(), wire text NOT NULL,
    topic text NOT NULL, partition_id integer, record_offset bigint, sent_at timestamptz
);
CREATE FUNCTION shadow_no_rewrite() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Immutable private evidence'; END $$;
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['shadow_research_plan','shadow_research_review','shadow_result_target',
             'shadow_result_parent','shadow_dependency','shadow_private_revision','shadow_input_evidence','shadow_input_position']
    LOOP
        EXECUTE format('CREATE TRIGGER evidence_immutable BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION shadow_no_rewrite()',t);
    END LOOP;
END $$;
CREATE VIEW shadow_required_revision AS
 SELECT p.id AS target, 'initial'::text AS cause, NULL::text AS notice_key, NULL::uuid AS grant_id,
        extract(epoch FROM p.recorded_at)*1000000000 AS known_ns,0 AS ordinal
   FROM shadow_research_plan p
 UNION ALL
 SELECT i.target,'notice/'||n.event_key,n.event_key,NULL::uuid,
        shadow_notice_ns(n.body,n.captured_at,n.available_at),
        coalesce((n.body->>'revision')::int,1)
   FROM shadow_result_impact i JOIN shadow_input_evidence n ON n.event_key=i.event_key
 UNION ALL
 SELECT plan_id,'decision/'||grant_id,event_key,grant_id,
        extract(epoch FROM recorded_at)*1000000000,2147483647 FROM shadow_research_review;
CREATE VIEW shadow_pending_revision AS
 SELECT a.*, 'PENDING'::text AS status FROM shadow_required_revision a
 WHERE NOT EXISTS(SELECT FROM shadow_private_revision r WHERE r.target=a.target AND r.cause=a.cause);
CREATE VIEW shadow_revision_history AS
 SELECT r.*,d.available_at,d.sent_at,CASE WHEN EXISTS(
   SELECT FROM shadow_private_revision successor WHERE successor.target=r.target AND successor.seq>r.seq)
   THEN 'SUPERSEDED' ELSE r.status END AS current_status
 FROM shadow_private_revision r LEFT JOIN shadow_private_delivery d USING(revision_id);

CREATE FUNCTION shadow_research_as_of(target_id uuid, knowledge_sec bigint, knowledge_ns integer)
RETURNS SETOF shadow_private_revision LANGUAGE sql STRICT STABLE AS $$
 WITH cut AS (SELECT knowledge_sec::numeric*1000000000+knowledge_ns AS t WHERE knowledge_ns BETWEEN 0 AND 999999999),
 selected AS (
     SELECT r.* FROM shadow_private_revision r JOIN shadow_private_delivery d USING(revision_id) CROSS JOIN cut
     WHERE r.target=target_id AND r.knowledge_ns<=cut.t AND extract(epoch FROM d.available_at)*1000000000<=cut.t
     ORDER BY seq DESC LIMIT 1
 )
 SELECT s.* FROM selected s CROSS JOIN cut
 WHERE s.status='RECALCULATED' AND NOT EXISTS (
     SELECT FROM shadow_required_revision a WHERE a.target=s.target AND a.known_ns<=cut.t
       AND NOT EXISTS(SELECT FROM shadow_private_revision applied WHERE applied.target=a.target
                      AND applied.cause=a.cause AND applied.seq<=s.seq))
$$;

-- IV comparisons refer to independently published earlier chain events as
-- well as to the selected parent. Keep the existing rate and revision fences.
ALTER FUNCTION shadow_immutable_contract_as_of(text,text,uuid,bigint,integer,bigint,integer)
  RENAME TO shadow_contract_before_notice_dependencies;
CREATE FUNCTION shadow_immutable_contract_as_of(request_scope text, request_policy text, request_contract uuid,
    market_sec bigint, market_ns integer, knowledge_sec bigint, knowledge_ns integer)
RETURNS SETOF shadow_contract_observation LANGUAGE sql STABLE STRICT AS $$
 SELECT c.* FROM shadow_contract_before_notice_dependencies(request_scope,request_policy,request_contract,
            market_sec,market_ns,knowledge_sec,knowledge_ns) c
 WHERE NOT EXISTS (
    SELECT FROM jsonb_array_elements_text(coalesce(nullif(c.payload#>'{ivHistory,inputChainEvents}','null'),'[]')) dep
    LEFT JOIN shadow_chain_observation parent ON parent.event_id=dep.value::uuid AND parent.scope=request_scope
    WHERE parent.event_id IS NULL OR shadow_source_impacted(parent.payload,knowledge_sec,knowledge_ns)
 )
$$;
