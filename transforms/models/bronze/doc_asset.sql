MODEL (
  name bronze.doc_asset,
  kind FULL,
  description '当前有效的文档资产：每个 asset_id 取最新一次接入。不做业务加工（那是 silver 的事）。',
  columns (
    asset_id VARCHAR,
    schema_version VARCHAR,
    source_id VARCHAR,
    ingest_batch_id VARCHAR,
    object_uri VARCHAR,
    object_sha256 VARCHAR,
    object_size_bytes BIGINT,
    object_content_type VARCHAR,
    title VARCHAR,
    lang VARCHAR,
    pii VARCHAR,
    owner VARCHAR,
    ingested_at TIMESTAMP WITH TIME ZONE,
    source_updated_at TIMESTAMP WITH TIME ZONE
  )
);

-- bronze 只做两件事：把 append-only 的 raw 收成「一 asset 一行」，并把类型固化下来。
-- 不做：改名、拼业务字段、算指标 —— 那些是 silver，改动频繁，不该污染这一层。
--
-- 为什么按 ingested_at 取最新而不是 source_updated_at：
--   源侧时间会迟到、会补录、会乱序；接入时间是单调的。
--   「我最后看到的版本」才是 bronze 该给下游的答案，业务时间留给 silver 做窗口。
--
-- 用子查询 + ROW_NUMBER 而不是 QUALIFY：QUALIFY 在 Trino 各版本支持程度不一，
-- 而这段 SQL 要在 Trino 与 Iceberg 表之间长期跑，用最朴素的写法最省事。
SELECT
  asset_id,
  schema_version,
  source_id,
  ingest_batch_id,
  object_uri,
  object_sha256,
  object_size_bytes,
  object_content_type,
  title,
  lang,
  pii,
  owner,
  ingested_at,
  source_updated_at
FROM (
  SELECT
    raw_row.*,
    ROW_NUMBER() OVER (PARTITION BY raw_row.asset_id ORDER BY raw_row.ingested_at DESC) AS row_rank
  FROM iceberg.raw.doc_asset AS raw_row
) AS ranked
WHERE row_rank = 1
