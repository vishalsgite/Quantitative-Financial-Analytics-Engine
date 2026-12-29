-- Read only. Set search_path to this run's disposable application schema first.
SELECT 'dhan',count(*),count(DISTINCT i.event_key),sum(octet_length(wire)),
       sum(pg_column_size(evidence)),sum(pg_column_size(body))
FROM shadow_input_evidence i JOIN shadow_input_position p USING (event_key)
WHERE kind LIKE 'DHAN/%';

WITH timing(category,ms) AS (
    SELECT 'broker_to_first_dhan_storage',extract(epoch FROM i.captured_at)*1000-p.broker_time_ms
    FROM shadow_input_evidence i JOIN shadow_input_position p USING (event_key)
    WHERE kind LIKE 'DHAN/%'
    UNION ALL
    SELECT 'market_to_chain_calculation',1000*extract(epoch FROM
        ((payload->>'calculatedAt')::timestamptz-(payload->>'cutoffAt')::timestamptz)) FROM shadow_chain_observation
    UNION ALL
    SELECT 'calculation_to_chain_storage',1000*extract(epoch FROM
        (materialized_at-(payload->>'calculatedAt')::timestamptz)) FROM shadow_chain_observation
    UNION ALL
    SELECT 'market_to_chain_storage',1000*extract(epoch FROM
        (materialized_at-(payload->>'cutoffAt')::timestamptz)) FROM shadow_chain_observation
)
SELECT category,count(ms),percentile_disc(ARRAY[0.5,0.95,0.99,0.999]) WITHIN GROUP (ORDER BY ms),max(ms)
FROM timing GROUP BY category ORDER BY category;

SELECT relname,pg_total_relation_size(c.oid)
FROM pg_class c WHERE relnamespace=current_schema()::regnamespace
AND relname IN ('shadow_input_evidence','shadow_input_position','shadow_chain_observation','shadow_contract_observation')
ORDER BY relname;
