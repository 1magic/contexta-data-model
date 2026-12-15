MODEL (
  name bronze.doc_asset,
  kind FULL,
  description '当前有效的文档资产：每个 (源, asset_id) 取最新一次接入。不做业务加工（那是 silver 的事）。',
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
  ),
  audits (
    not_null(columns := (asset_id, schema_version, source_id, ingest_batch_id, object_uri, object_sha256, object_size_bytes, object_content_type, title, lang, pii, owner, ingested_at)),
    unique_combination_of_columns(columns := (source_id, asset_id)),
    forall(criteria := (lang IN ('zh', 'en', 'zh_en', 'other'))),
    forall(criteria := (pii IN ('none', 'low', 'high'))),
    forall(criteria := (object_size_bytes BETWEEN 1 AND 209715200))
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
--
-- ⚠️ 分区键必须带上 source_id，不能只按 asset_id。
--    asset_id 是**内容指纹**（契约原话：「由 content 指纹派生，同一份文件重复接入必须得到同一个 id」），
--    所以两个源提供了**同一份文件**时，它们会算出完全相同的 asset_id —— 这是契约要的，不是 bug。
--    但 bronze 要是只按 asset_id 分区，就等于**跨源去重**：后接入的源会把先接入的源顶掉，
--    那份文档从 bronze 和 silver 里凭空消失。
--    实测过：两个源各放一份相同字节的 PDF，raw 里 2 行、bronze 里只剩 1 行（只剩后接入的那个源）。
--    正确粒度是「每个源内部对内容去重」，跨源各算各的 —— 所以分区键 = (source_id, asset_id)。
--
--    补充：land 的批前+批内两次幂等之后，raw 里其实不该出现同 (source_id, sha256) 的两行，
--    所以这个 ROW_NUMBER 在正常路径下**不会真的删掉什么** —— 它是防御，不是主逻辑。
--    留着它是因为 raw 是 append-only 的外部表：万一有别的写入方（补录脚本、手工 append、
--    未来的 CDC 通道），bronze 仍然得保证「一 asset 一行」。删掉它等于把这个保证交给
--    每个写入方的自觉。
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
    r.*,
    ROW_NUMBER() OVER (
      PARTITION BY r.source_id, r.asset_id
      ORDER BY r.ingested_at DESC
    ) AS row_rank
  FROM iceberg.raw.doc_asset AS r
) AS ranked
WHERE row_rank = 1
