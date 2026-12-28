-- Use the exact source instant, including the sub-microsecond part discarded by
-- PostgreSQL casts. Restrict this parser to the ISO UTC/offset representation.
CREATE FUNCTION shadow_ns(s text) RETURNS numeric LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT extract(epoch FROM regexp_replace(s,'[.][0-9]+','')::timestamptz) * 1000000000
       + rpad(coalesce(substring(s from '[.]([0-9]{1,9})'),''),9,'0')::numeric
$$;

CREATE FUNCTION shadow_notice_ns(data jsonb, captured timestamptz, available timestamptz)
RETURNS numeric LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT greatest(extract(epoch FROM captured)*1000000000,
        coalesce(shadow_ns(CASE data->>'kind'
            WHEN 'SESSION_STATUS' THEN data#>>'{status,known_at}'
            WHEN 'CALENDAR_REVISION' THEN data#>>'{schedule,known_at}'
            WHEN 'COVERAGE_UNCONFIRMED' THEN data->>'until'
            ELSE data->>'availableAt' END), extract(epoch FROM available)*1000000000))
$$;

-- Current and predecessor observations have separate identities. Compare each
-- against its own interruption interval. An index source belongs to the cash scope.
CREATE FUNCTION shadow_chain_dependencies(doc jsonb)
RETURNS TABLE(instrument text, venue text, since_ns numeric, through_ns numeric)
LANGUAGE sql IMMUTABLE STRICT AS $$
 WITH c AS (
    SELECT shadow_ns(doc->>'eventAt') AS cut,doc#>>'{payload,underlying}' AS spot,
           CASE WHEN doc#>>'{payload,segment}' IN ('NSE_EQ','NSE_EQUITY','INDICES','INDEX','EQ')
              THEN 'NSE_EQUITY' ELSE 'NSE_FNO' END AS segment
 ), ids AS (
    SELECT v AS member,NULL::numeric AS start_ns
      FROM jsonb_array_elements_text(coalesce(nullif(doc->'expectedContracts','null'),'[]'::jsonb)) v
    UNION ALL SELECT i->>'instrumentId',shadow_ns(i->>'eventAt')
      FROM jsonb_path_query(doc,'$.payload.** ? (@.instrumentId != null)') i
    UNION ALL SELECT spot,NULL FROM c WHERE spot IS NOT NULL
    UNION ALL SELECT NULL,NULL FROM c WHERE spot IS NULL
 )
 SELECT member, CASE WHEN member=c.spot THEN 'NSE_EQUITY' ELSE c.segment END,
        least(min(start_ns),c.cut), c.cut
   FROM ids CROSS JOIN c GROUP BY member,c.spot,c.segment,c.cut
$$;

-- Closed source points intersect [from, until). A missing end represents
-- unresolved continuity, including withdrawal without replacement evidence.
CREATE FUNCTION shadow_affects_point(data jsonb, canonical_id text, market_segment text,
                                     since_ns numeric, through_ns numeric)
RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE data->>'kind'
        WHEN 'COVERAGE_UNCONFIRMED' THEN shadow_ns(data->>'from') <= through_ns
                                     AND shadow_ns(data->>'until') > since_ns
        WHEN 'CALENDAR_REVISION' THEN data#>>'{schedule,canonical}'=canonical_id AND
             (data#>>'{schedule,day}')::date BETWEEN
                ((to_timestamp(floor(since_ns/1000000000)::double precision) AT TIME ZONE 'Asia/Kolkata')::date)
             AND ((to_timestamp(floor(through_ns/1000000000)::double precision) AT TIME ZONE 'Asia/Kolkata')::date)
        WHEN 'SESSION_STATUS' THEN
             (data#>>'{status,canonical}' IS NULL OR data#>>'{status,canonical}'=canonical_id)
             AND data#>>'{status,segment}'=market_segment
             AND shadow_ns(data#>>'{status,starts_at}')<=through_ns
             AND (data#>>'{status,ends_at}' IS NULL OR shadow_ns(data#>>'{status,ends_at}')>since_ns)
        WHEN 'QUARANTINE' THEN data#>>'{request,canonical}'=canonical_id
             AND shadow_ns(data#>>'{request,bucket}')<=through_ns
             AND shadow_ns(data#>>'{request,bucket}')+60000000000>since_ns
        ELSE false END
$$;

CREATE OR REPLACE FUNCTION shadow_source_impacted(chain_payload jsonb, knowledge_sec bigint, knowledge_ns integer)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    WITH notices AS MATERIALIZED (
       SELECT body,kind,canonical,stream_key,event_key,predecessor FROM shadow_source_invalidations
        WHERE kind <> 'HISTORY' AND shadow_notice_ns(body,captured_at,available_at)
                      <= knowledge_sec::numeric*1000000000+knowledge_ns
    )
    SELECT EXISTS (
       SELECT FROM notices n
        WHERE NOT EXISTS(SELECT FROM notices newer WHERE newer.stream_key=n.stream_key
                         AND newer.predecessor=n.event_key)
          AND EXISTS(SELECT FROM shadow_chain_dependencies(chain_payload) d
                     WHERE (n.canonical IS NULL OR n.canonical::text=d.instrument)
                       AND shadow_affects_point(n.body || jsonb_build_object('kind',n.kind),
                                  d.instrument,d.venue,d.since_ns,d.through_ns)))
$$;
