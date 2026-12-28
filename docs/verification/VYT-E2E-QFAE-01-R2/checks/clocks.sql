-- Fresh observer. Select only the generated private schema in qfae_application_test.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
WITH latency AS (
  SELECT r.status,r.revision_id,
         EXTRACT(epoch FROM (d.sent_at - d.available_at))*1000 AS seal_to_mark_ms,
         EXTRACT(epoch FROM d.available_at)*1000 - r.knowledge_ns / 1000000::numeric AS knowledge_to_seal_ms
  FROM shadow_private_revision r
  JOIN shadow_private_delivery d USING(revision_id)
)
SELECT count(*),count(distinct revision_id),
       min(knowledge_to_seal_ms),max(knowledge_to_seal_ms),
       percentile_disc(ARRAY[0.5,0.95,0.99,0.999,1]) WITHIN GROUP (ORDER BY seal_to_mark_ms)
FROM latency;
SELECT payload->>'formulaVersion',count(*),
       min(EXTRACT(epoch FROM (materialized_at - (payload->>'calculatedAt')::timestamptz))*1000),
       max(EXTRACT(epoch FROM (materialized_at - (payload->>'calculatedAt')::timestamptz))*1000)
FROM shadow_chain_observation GROUP BY 1;
COMMIT;
