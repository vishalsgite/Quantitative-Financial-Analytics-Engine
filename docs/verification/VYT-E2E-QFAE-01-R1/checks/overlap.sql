-- Run only on an isolated test schema after migrations. All fixture changes roll back.
BEGIN;
SET LOCAL TIME ZONE 'UTC';
INSERT INTO shadow_input_evidence(event_key,stream_key,kind,available_at,captured_at,wire,evidence,body)
VALUES('scope-halt','status/one','SESSION_STATUS','2026-12-08 05:00Z','2026-12-08 05:00Z','fixture','{}',
       '{"status":{"segment":"NSE_FNO","action":"HALT","starts_at":"2026-12-08T04:00:00Z"}}');
-- Contract topic scopes reference an index, not an arbitrary unrelated equity.
SELECT 'unrelated segment',shadow_source_impacted(
 '{"eventAt":"2026-12-08T04:06:00Z","payload":{"segment":"NSE_EQ","exchange":"NSE","underlying":"00000000-0000-0000-0000-000000000010"}}',
 extract(epoch FROM '2026-12-08 05:01Z'::timestamptz)::bigint,0);
INSERT INTO shadow_input_evidence(event_key,stream_key,predecessor,kind,available_at,captured_at,wire,evidence,body)
VALUES('scope-correct','status/one','scope-halt','SESSION_STATUS','2026-12-08 05:02Z','2026-12-08 05:02Z','fixture','{}',
       '{"status":{"segment":"NSE_FNO","action":"CORRECT","starts_at":"2026-12-08T04:00:00Z","ends_at":"2026-12-08T04:05:00Z"}}');
SELECT 'before correction',shadow_source_impacted(
 '{"eventAt":"2026-12-08T04:06:00Z","payload":{"segment":"NFO-OPT","exchange":"NFO"}}',
 extract(epoch FROM '2026-12-08 05:01Z'::timestamptz)::bigint,0);
SELECT 'after correction',shadow_source_impacted(
 '{"eventAt":"2026-12-08T04:06:00Z","payload":{"segment":"NFO-OPT","exchange":"NFO"}}',
 extract(epoch FROM '2026-12-08 05:03Z'::timestamptz)::bigint,0);
SELECT 'within correction',shadow_source_impacted(
 '{"eventAt":"2026-12-08T04:04:59.999999999Z","payload":{"segment":"NFO-OPT","exchange":"NFO"}}',
 extract(epoch FROM '2026-12-08 05:03Z'::timestamptz)::bigint,0);
ROLLBACK;
