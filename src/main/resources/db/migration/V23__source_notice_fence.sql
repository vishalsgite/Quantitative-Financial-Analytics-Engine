-- Preserve immutable shadow outputs. Restrict reads of a selected head, never
-- search backwards for a more convenient head after learning of a notice.
-- HISTORY is versioned bar evidence. It cannot rewrite an observed quote cut.
CREATE FUNCTION shadow_source_impacted(chain_payload jsonb, knowledge_sec bigint, knowledge_ns integer)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    WITH dependency AS (
        SELECT (chain_payload ->> 'eventAt')::timestamptz AS finish,
          least((chain_payload ->> 'eventAt')::timestamptz,
                (SELECT min((value #>> '{}')::timestamptz)
                 FROM jsonb_path_query(chain_payload, '$.payload.**.eventAt') AS stamp(value))) AS start_at
    )
    SELECT EXISTS (
        SELECT FROM shadow_source_invalidations n CROSS JOIN dependency d
        WHERE n.kind <> 'HISTORY'
          AND extract(epoch FROM greatest(n.captured_at,n.available_at))*1000000000
                <= knowledge_sec::numeric*1000000000 + knowledge_ns
          AND (n.canonical IS NULL OR chain_payload -> 'expectedContracts' ? n.canonical::text
               OR chain_payload #>> '{payload,underlying}' = n.canonical::text
               OR EXISTS (SELECT FROM jsonb_path_query(chain_payload,'$.payload.**.instrumentId') v
                          WHERE v #>> '{}' = n.canonical::text))
          AND CASE n.kind
            -- The gateway's receipt interval has no inferred packet coordinates.
            WHEN 'COVERAGE_UNCONFIRMED' THEN (n.body ->> 'from')::timestamptz <= d.finish
                                             AND (n.body ->> 'until')::timestamptz >= d.start_at
            WHEN 'QUARANTINE' THEN (n.body #>> '{request,bucket}')::timestamptz <= d.finish
                            AND (n.body #>> '{request,bucket}')::timestamptz + interval '1 minute' > d.start_at
            WHEN 'CALENDAR_REVISION' THEN (n.body #>> '{schedule,day}')::date BETWEEN
                 (d.start_at AT TIME ZONE 'Asia/Kolkata')::date AND (d.finish AT TIME ZONE 'Asia/Kolkata')::date
            -- Preserve knowledge of every affected period. A resume bounds the
            -- open incident for later cuts. A withdrawal is not an all-clear.
            WHEN 'SESSION_STATUS' THEN (n.body #>> '{status,starts_at}')::timestamptz <= d.finish
                AND (coalesce((n.body #>> '{status,ends_at}')::timestamptz,
                    (SELECT (s.body #>> '{status,ends_at}')::timestamptz
                     FROM shadow_source_invalidations s
                     WHERE s.stream_key=n.stream_key AND s.body #>> '{status,action}'='RESUME'
                       AND s.predecessor=n.event_key AND extract(epoch FROM greatest(s.captured_at,s.available_at))
                           *1000000000 <= knowledge_sec::numeric*1000000000 + knowledge_ns),
                    'infinity'::timestamptz) > d.start_at)
            ELSE true END)
$$;

CREATE OR REPLACE FUNCTION shadow_chain_reference_corrected(request_scope text, chain_payload jsonb, knowledge_sec bigint, knowledge_ns integer)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT EXISTS (
        SELECT 1 FROM (
            SELECT chain_payload #>> '{carryEvidence,rateRef}' AS reference_id
            UNION ALL
            SELECT a.value #>> '{baselineCarry,rateRef}'
            FROM jsonb_array_elements(coalesce(nullif(chain_payload #> '{payload,attributions}', 'null'::jsonb), '[]'::jsonb)) a
        ) dependency
        WHERE shadow_reference_corrected(request_scope, dependency.reference_id, knowledge_sec, knowledge_ns))
    OR EXISTS (
        SELECT 1
        FROM jsonb_array_elements(coalesce(nullif(chain_payload #> '{payload,attributions}', 'null'::jsonb), '[]'::jsonb)) a
        JOIN shadow_chain_observation successor ON successor.supersedes_event_id =
            CASE WHEN a.value ->> 'baselineChainEventId' ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
                 THEN (a.value ->> 'baselineChainEventId')::uuid END
        WHERE successor.scope = request_scope AND (successor.knowledge_second, successor.knowledge_nano) <= (knowledge_sec, knowledge_ns)
          AND successor.payload -> 'revisionAuthority' IS DISTINCT FROM 'null'::jsonb
          AND successor.payload ? 'revisionAuthority')
    OR shadow_source_impacted(chain_payload,knowledge_sec,knowledge_ns);
$$;
