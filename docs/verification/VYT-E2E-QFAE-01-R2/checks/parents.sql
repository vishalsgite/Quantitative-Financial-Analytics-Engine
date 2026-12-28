-- Only on an isolated migrated schema. Roll back after reading the affected set.
BEGIN;
INSERT INTO shadow_result_target(target,family,original)
SELECT md5('node-'||i)::uuid, CASE WHEN i IN (4,5) THEN 'CONTRACT' ELSE 'CHAIN' END, '{}'::jsonb
FROM generate_series(1,6) i;
INSERT INTO shadow_result_parent(target,parent)
SELECT md5('node-'||child)::uuid, md5('node-'||parent)::uuid
FROM (VALUES (2,1),(3,2),(4,3),(4,1),(5,3)) edges(child,parent);
INSERT INTO shadow_dependency(target,canonical,segment,first_ns,last_ns)
SELECT md5('node-'||i)::uuid,md5('contract-'||i)::uuid,'NSE_FNO',
       shadow_ns('2026-12-08T04:00:00Z'), shadow_ns('2026-12-08T04:00:00Z')
FROM (VALUES (1),(6)) parents(i);
INSERT INTO shadow_input_evidence(event_key,stream_key,kind,available_at,captured_at,wire,evidence,canonical,body)
VALUES('cause','calendar/one','CALENDAR_REVISION','2026-12-08 05:00Z','2026-12-08 05:00Z','fixture','{}',
    md5('contract-1')::uuid,
    jsonb_build_object('kind','CALENDAR_REVISION','schedule',jsonb_build_object(
        'day','2026-12-08','canonical',md5('contract-1')::uuid,'known_at','2026-12-08T05:00:00.000000001Z')));
SELECT i FROM generate_series(1,6) i JOIN shadow_pending_revision p ON p.target=md5('node-'||i)::uuid
WHERE p.notice_key='cause' ORDER BY i;
ROLLBACK;
