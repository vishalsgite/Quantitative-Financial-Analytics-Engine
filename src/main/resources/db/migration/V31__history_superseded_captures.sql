-- V28 could leave a checkpointed sibling in STAGING indefinitely. A durable
-- result for its exact competing branch is sufficient proof of supersession.
-- Projection is independent. Missing delivery must continue to fence reads.
UPDATE history_capture losing
SET state = 'SUPERSEDED'
FROM history_capture winner JOIN history_result r ON r.digest = winner.digest
WHERE losing.state = 'STAGING' AND winner.state = 'COMPLETE'
  AND losing.series = winner.series AND losing.view_name = winner.view_name
  AND losing.digest <> winner.digest
  AND losing.predecessor IS NOT DISTINCT FROM winner.predecessor
  AND winner.predecessor IS NOT DISTINCT FROM r.predecessor
  AND NOT EXISTS (SELECT 1 FROM history_result own WHERE own.digest = losing.digest);

CREATE INDEX history_visible_cut ON history_capture
    (series, view_name, knowledge_at DESC, created_at DESC, digest DESC)
    WHERE state <> 'SUPERSEDED';
