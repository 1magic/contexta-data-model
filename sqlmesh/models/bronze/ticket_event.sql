MODEL (
  name bronze.ticket_event,
  kind FULL,
  description '当前有效的事件：每个 (源, event_id) 取最新一次接入。事件流本身 append-only，这里只收掉重复接入。',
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
    owner VARCHAR
  ),
  audits (
    not_null(columns := (event_id, schema_version, source_id, ingest_batch_id, ticket_id, event_type, tenant_id, occurred_at, ingested_at, pii, owner)),
    unique_combination_of_columns(columns := (source_id, event_id)),
    forall(criteria := (event_type IN ('ticket_created', 'ticket_updated', 'ticket_closed', 'comment_added'))),
    forall(criteria := (priority IS NULL OR priority IN ('p1', 'p2', 'p3', 'p4'))),
    forall(criteria := (pii IN ('none', 'low', 'high')))
  )
);

-- ── 这张表和 bronze.doc_asset 的唯一区别，是「去重按什么」 ───────────────────
-- doc_asset：raw 里同一 (源, asset_id) 可能多行（重新接入过），bronze 取最新一次。
-- ticket_event：raw 里同一 (源, event_id) 理论上只有一行 —— land 的幂等键就是它。
-- 那为什么还要 ROW_NUMBER？
--   raw 是 append-only 的**外部表**。幂等只在「我们这个写入方」里成立：
--   补录脚本、手工 append、未来接一个 CDC 通道，都可能绕过 land 直接往里写。
--   bronze 是对外承诺的口径，不能把承诺建立在「每个写入方都守规矩」上。
--   代价是一次全表扫描（现在几十行；上量后要么加窗口，要么让写入方保证唯一）。
--
-- 为什么还是 FULL 而不是 INCREMENTAL_BY_TIME_RANGE：
--   和 doc_asset 同因 —— raw 是 EXTERNAL 表，SQLMesh 看不见它的内容变化，
--   「增量」需要一个能自我推进的水位，而水位一旦存在模型自己表里，
--   INCREMENTAL_BY_UNIQUE_KEY 重建时就会丢（这个坑 silver.doc_object 的注释里记着）。
--   事件表真正该增量的是**下游的事实表**（按 ticket 主键 upsert），不是这一层。
--
-- ⚠️ 分区轴与 raw 一致（occurred_at），但这里不声明 partitioned_by：
--   bronze 是 FULL 模型，分区由 raw 决定扫描范围；声明了反而会逼 SQLMesh
--   按事件时间切 backfill 区间，而上游是按接入时间流水写的 —— 两者对不齐。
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
FROM (
  SELECT
    r.*,
    ROW_NUMBER() OVER (
      PARTITION BY r.source_id, r.event_id
      ORDER BY r.ingested_at DESC
    ) AS row_rank
  FROM iceberg.raw.ticket_event AS r
) AS ranked
WHERE row_rank = 1
