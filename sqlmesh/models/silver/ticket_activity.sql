MODEL (
  name silver.ticket_activity,
  kind FULL,
  description '工单活动明细：bronze.ticket_event 的每一行事件，LEFT JOIN 上工单当前态。',
  columns (
    event_id VARCHAR,
    schema_version VARCHAR,
    source_id VARCHAR,
    ingest_batch_id VARCHAR,
    ticket_id VARCHAR,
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
    ticket_current_status VARCHAR,
    ticket_current_priority VARCHAR,
    ticket_current_assignee VARCHAR,
    ticket_created_at TIMESTAMP WITH TIME ZONE,
    ticket_closed_at TIMESTAMP WITH TIME ZONE,
    ticket_event_count BIGINT,
    ticket_last_event_at TIMESTAMP WITH TIME ZONE,
    ticket_last_event_type VARCHAR,
    ticket_pii VARCHAR,
    event_seq BIGINT,
    is_latest_event BOOLEAN,
    seconds_since_created BIGINT
  ),
  audits (
    not_null(columns := (event_id, schema_version, source_id, ingest_batch_id, ticket_id, event_type, tenant_id, occurred_at, ingested_at, owner, event_seq, is_latest_event)),
    unique_combination_of_columns(columns := (source_id, event_id))
  )
);

WITH events AS (
  SELECT
    event_id,
    schema_version,
    source_id,
    ingest_batch_id,
    ticket_id,
    event_type,
    tenant_id,
    priority,
    payload,
    occurred_at,
    ingested_at,
    pii,
    owner
  FROM bronze.ticket_event
),

ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY source_id, tenant_id, ticket_id
      ORDER BY occurred_at DESC, ingested_at DESC, event_id DESC
    ) AS rn_desc,
    ROW_NUMBER() OVER (
      PARTITION BY source_id, tenant_id, ticket_id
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
  r.ticket_id,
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

  -- 段三：工单维度（与 silver.ticket_current 同义）
  tc.current_status        AS ticket_current_status,
  tc.current_priority      AS ticket_current_priority,
  tc.current_assignee      AS ticket_current_assignee,
  tc.created_at            AS ticket_created_at,
  tc.closed_at             AS ticket_closed_at,
  tc.event_count           AS ticket_event_count,
  tc.last_event_at         AS ticket_last_event_at,
  tc.last_event_type       AS ticket_last_event_type,
  tc.pii                   AS ticket_pii,

  -- 段四：派生列
  r.event_seq,
  (r.rn_desc = 1)          AS is_latest_event,
  CAST(DATE_DIFF('second', tc.created_at, r.occurred_at) AS BIGINT) AS seconds_since_created
FROM ranked AS r
LEFT JOIN silver.ticket_current AS tc
  ON  r.source_id = tc.source_id
 AND r.tenant_id = tc.tenant_id
 AND r.ticket_id = tc.ticket_id
