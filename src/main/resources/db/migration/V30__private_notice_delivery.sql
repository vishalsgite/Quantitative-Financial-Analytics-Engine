-- No attribution of an invented receipt time to already retained deliveries.
ALTER TABLE shadow_input_position ADD COLUMN recorded_at timestamptz;
ALTER TABLE shadow_input_position ALTER COLUMN recorded_at SET DEFAULT clock_timestamp();

-- A committed row acknowledges local custody only. Reconnect and review never grant authority.
CREATE VIEW shadow_notice_delivery AS
SELECT n.event_key,n.stream_key,n.kind,n.predecessor,n.canonical,
       n.available_at,n.captured_at,p.topic,p.partition_id,p.physical_offset,
       p.broker_time_ms,p.recorded_at,
       CASE WHEN p.recorded_at IS NOT NULL THEN greatest(n.available_at,n.captured_at,p.recorded_at) END AS visible_at,
       n.body ->> 'sourceInstanceId' AS source_instance,
       n.body #>> '{status,incident}' AS incident,
       coalesce(n.body #>> '{status,source}',n.body #>> '{schedule,source}',n.body #>> '{request,source}') AS source,
       n.body #>> '{status,event_at}' AS status_event,
       n.body #>> '{status,starts_at}' AS starts_at,
       n.body #>> '{status,ends_at}' AS ends_at,
       n.body ->> 'exchangeTime' AS exchange_time,
       coalesce(n.body ->> 'receipt',n.body #>> '{status,received_at}',n.body #>> '{request,received}') AS source_receipt,
       'RECEIPT_ONLY'::text AS disposition,
       false AS restores_coverage
FROM shadow_source_invalidations n JOIN shadow_input_position p USING (event_key);
