-- Follow only recorded financial parents. UNION deduplicates converging
-- paths (and terminates even if a malformed cycle is present). No candle
-- is promoted to a quote and no grant is inherited by a child calculation.
CREATE OR REPLACE VIEW shadow_result_impact AS
WITH RECURSIVE impacted(target,event_key) AS (
    SELECT target,event_key FROM shadow_direct_impact
    UNION
    SELECT p.target,i.event_key
    FROM impacted i JOIN shadow_result_parent p ON p.parent=i.target
)
SELECT target,event_key FROM impacted;

-- The same intersection must fence the selected immutable head immediately,
-- even during worker downtime. Walk up from that one result for point reads.
CREATE FUNCTION shadow_dependency_withheld(id uuid, knowledge_sec bigint, knowledge_ns integer)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    WITH RECURSIVE lineage(target) AS (
        SELECT id
        UNION
        SELECT p.parent FROM lineage a JOIN shadow_result_parent p ON p.target=a.target
    )
    SELECT EXISTS (
        SELECT FROM lineage a JOIN shadow_direct_impact d USING(target)
        JOIN shadow_input_evidence n USING(event_key)
        WHERE shadow_notice_ns(n.body,n.captured_at,n.available_at)
              <= knowledge_sec::numeric*1000000000 + knowledge_ns
    )
$$;

ALTER FUNCTION shadow_source_impacted(jsonb,bigint,integer) RENAME TO shadow_direct_source_impacted;
CREATE FUNCTION shadow_source_impacted(chain_payload jsonb, knowledge_sec bigint, knowledge_ns integer)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT shadow_direct_source_impacted(chain_payload,knowledge_sec,knowledge_ns)
        OR coalesce(shadow_dependency_withheld((chain_payload->>'eventId')::uuid,
                                              knowledge_sec,knowledge_ns),false)
$$;

ALTER FUNCTION shadow_immutable_contract_as_of(text,text,uuid,bigint,integer,bigint,integer)
    RENAME TO shadow_contract_before_transitive_fence;
CREATE FUNCTION shadow_immutable_contract_as_of(request_scope text, request_policy text, request_contract uuid,
    market_sec bigint, market_ns integer, knowledge_sec bigint, knowledge_ns integer)
RETURNS SETOF shadow_contract_observation LANGUAGE sql STABLE STRICT AS $$
    SELECT c.* FROM shadow_contract_before_transitive_fence(request_scope,request_policy,request_contract,
                     market_sec,market_ns,knowledge_sec,knowledge_ns) c
    WHERE NOT shadow_dependency_withheld(c.event_id,knowledge_sec,knowledge_ns)
$$;
