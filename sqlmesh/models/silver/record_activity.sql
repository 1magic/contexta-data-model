MODEL (
  name silver.record_activity,
  kind FULL,
  description '记录活动明细：bronze.record_event 的每一行事件，LEFT JOIN 上记录当前态。',
  columns (
    event_id VARCHAR,
    schema_version VARCHAR,
    source_id VARCHAR,
    ingest_batch_id VARCHAR,
    record_id VARCHAR,
    event_type VARCHAR,
    tenant_id VARCHAR,
    priority VARCHAR,
    payload VARCHAR,
    occurred_at TIMESTAMP WITH TIME ZONE,
    ingested_at TIMESTAMP WITH TIME ZONE,
    pii VARCHAR,
    owner VARCHAR,
    event_status VARCHAR,
    event_assignee VARCHAR,
    record_current_status VARCHAR,
    record_current_priority VARCHAR,
    record_current_assignee VARCHAR,
    record_created_at TIMESTAMP WITH TIME ZONE,
    record_closed_at TIMESTAMP WITH TIME ZONE,
    record_event_count BIGINT,
    record_last_event_at TIMESTAMP WITH TIME ZONE,
    record_last_event_type VARCHAR,
    record_pii VARCHAR,
    event_seq BIGINT,
    is_latest_event BOOLEAN,
    seconds_since_created BIGINT
  ),
  audits (
    not_null(columns := (event_id, schema_version, source_id, ingest_batch_id, record_id, event_type, tenant_id, occurred_at, ingested_at, owner, event_seq, is_latest_event)),
    unique_combination_of_columns(columns := (source_id, event_id))
  )
);

WITH events AS (
  SELECT
    event_id,
    schema_version,
    source_id,
    ingest_batch_id,
    record_id,
    event_type,
    tenant_id,
    priority,
    payload,
    occurred_at,
    ingested_at,
    pii,
    owner
  FROM bronze.record_event
),

ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY source_id, tenant_id, record_id
      ORDER BY occurred_at DESC, ingested_at DESC, event_id DESC
    ) AS rn_desc,
    ROW_NUMBER() OVER (
      PARTITION BY source_id, tenant_id, record_id
      ORDER BY occurred_at ASC, ingested_at ASC, event_id ASC
    ) AS event_seq
  FROM events
)

SELECT
  -- 段一 + 段二：事件本体 + 从 payload 解析的字段
  r.event_id,
  r.schema_version,
  r.source_id,
  r.ingest_batch_id,
  r.record_id,
  r.event_type,
  r.tenant_id,
  r.priority,
  r.payload,
  r.occurred_at,
  r.ingested_at,
  r.pii,
  r.owner,
  json_extract_scalar(json_parse(r.payload), '$.status')   AS event_status,
  json_extract_scalar(json_parse(r.payload), '$.assignee') AS event_assignee,

  -- 段三：记录维度（与 silver.record_current 同义）
  rc.current_status        AS record_current_status,
  rc.current_priority      AS record_current_priority,
  rc.current_assignee      AS record_current_assignee,
  rc.created_at            AS record_created_at,
  rc.closed_at             AS record_closed_at,
  rc.event_count           AS record_event_count,
  rc.last_event_at         AS record_last_event_at,
  rc.last_event_type       AS record_last_event_type,
  rc.pii                   AS record_pii,

  -- 段四：派生列
  r.event_seq,
  (r.rn_desc = 1)          AS is_latest_event,
  CAST(DATE_DIFF('second', rc.created_at, r.occurred_at) AS BIGINT) AS seconds_since_created
FROM ranked AS r
LEFT JOIN silver.record_current AS rc
  ON  r.source_id = rc.source_id
 AND r.tenant_id = rc.tenant_id
 AND r.record_id = rc.record_id
