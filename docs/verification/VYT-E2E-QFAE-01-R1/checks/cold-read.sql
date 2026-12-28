-- Open a fresh connection with search_path limited to the generated bridge schema.
-- Compare the first eligible nanosecond at durable seal and the earlier notice fence.
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
WITH windows AS (
  SELECT r.target,r.seq,r.revision_id,r.status,r.knowledge_ns,
         extract(epoch FROM d.available_at)*1000000000 AS sealed,
         d.wire::jsonb->>'family' AS family,
         lag(r.revision_id) OVER (PARTITION BY r.target ORDER BY r.seq) AS prior,
         lag(r.status) OVER (PARTITION BY r.target ORDER BY r.seq) AS prior_status
    FROM shadow_private_revision r JOIN shadow_private_delivery d USING(revision_id)
), cuts AS (
  SELECT w.*,boundary,delta,t+delta AS nanos
  FROM windows w
  CROSS JOIN LATERAL (VALUES ('known',w.knowledge_ns),('sealed',w.sealed)) b(boundary,t)
  CROSS JOIN (VALUES (-1),(0),(1)) d(delta)
  WHERE family='WINDOW'
), observed AS (
  SELECT c.*,
         CASE WHEN boundary='sealed' AND delta>=0 AND status='RECALCULATED' THEN revision_id
              WHEN boundary='known' AND delta<0 AND prior_status='RECALCULATED' THEN prior
              ELSE NULL END AS expected_id,
         (SELECT a.revision_id FROM shadow_research_as_of(c.target,
                   floor(c.nanos/1000000000)::bigint, mod(c.nanos,1000000000)::int) a) actual_id
    FROM cuts c
)
SELECT count(*) AS comparisons,count(*) FILTER (WHERE expected_id IS DISTINCT FROM actual_id) AS wrong,
       count(*) FILTER (WHERE actual_id IS NOT NULL) AS eligible
FROM observed;
SELECT (SELECT count(*) FROM shadow_pending_revision) AS pending,
       count(*) AS decisions,count(DISTINCT (d.topic,d.partition_id,d.record_offset)) AS distinct_positions,
       count(*) FILTER (WHERE d.sent_at IS NULL OR d.sent_at<d.available_at OR d.available_at<r.computed_at
             OR r.knowledge_ns>extract(epoch FROM r.computed_at)*1000000000
             OR (d.wire::jsonb - 'calculatedAt' - 'durableAvailability') IS DISTINCT FROM r.payload
             OR (d.wire::jsonb->>'predecessor')::uuid IS DISTINCT FROM
                  coalesce(r.previous_id,CASE WHEN r.payload->>'family'<>'WINDOW' THEN r.target END)) AS wrong
  FROM shadow_private_revision r LEFT JOIN shadow_private_delivery d USING(revision_id);
COMMIT;
