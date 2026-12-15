MODEL (
  name silver.doc_object,
  kind INCREMENTAL_BY_UNIQUE_KEY (
    unique_key (source_id, object_uri)
  ),
  description '每个源对象的当前内容状态（一对象一行）。bronze 是内容版本流水，这里收成对象当前态。',
  columns (
    source_id VARCHAR,
    object_uri VARCHAR,
    current_asset_id VARCHAR,
    object_sha256 VARCHAR,
    object_size_bytes BIGINT,
    object_content_type VARCHAR,
    title VARCHAR,
    lang VARCHAR,
    owner VARCHAR,
    pii VARCHAR,
    current_ingested_at TIMESTAMP WITH TIME ZONE,
    current_batch_id VARCHAR,
    current_schema_version VARCHAR
  ),
  audits (
    not_null(columns := (source_id, object_uri, current_asset_id, object_sha256, object_size_bytes, object_content_type, title, lang, owner, pii, current_ingested_at, current_batch_id, current_schema_version)),
    unique_combination_of_columns(columns := (source_id, object_uri)),
    forall(criteria := (lang IN ('zh', 'en', 'zh_en', 'other'))),
    forall(criteria := (pii IN ('none', 'low', 'high')))
  )
);

-- ── 为什么 silver 必须自己有一张表，而不是 bronze 换个名字 ──────────────────
-- bronze 的主键是 asset_id，而 asset_id = doc_ + sha256[:16] —— 它是**内容指纹**。
-- 同一个文档改了内容，就是另一个 asset_id、bronze 里另一行。
-- 所以 bronze 回答的是「有哪些内容版本」，不是「现在有哪些文档」。
-- 业务要的是后者：一个文档一个当前状态，主键是 (source_id, object_uri)。
-- 两者关系：bronze 是 append-only 的版本流水，silver 是它按业务键的最新态投影。
-- 这张表只留**当前态**，不留版本历史 —— 要问「这个对象改过几版」，回 bronze 按
-- (source_id, object_uri) 分组去数，那里本来就是流水。
--
-- ── 为什么这里能上增量，bronze 不能 ────────────────────────────────────────
-- bronze 用 FULL：要给「每个 asset_id 取最新一次接入」，这个语义跨全表，
-- 新来一批也得重扫全部历史才能确认自己是更新的那个。
-- silver 用 upsert：新批次只影响**本批出现过的对象**，没出现的对象原样不动
-- （MERGE 规则三：目标表有、源表没有 → 不改）。
-- 「增量」在这里的真实收益不是「读得少」（结果集本来就小），而是**写变成 upsert**：
-- 表结构、主键、下游依赖都稳定，不会因为新数据进来而整表换一份。
--
-- ── 试过两个「只读新行」的过滤方案，都不成立，记录如下 ─────────────────────
--
-- 方案一：时间窗口 WHERE ingested_at BETWEEN @start_tstz AND @end_tstz
--   跑出来 0 行。原因不在 SQL，在时钟：SQLMesh 的 interval 只推进到**已结束**的周期，
--   今天进来的数据属于今天这个还没结束的 interval，plan 到不了、run 也拒绝
--   （No models are ready to run，下次 2026-12-04 08:00）。
--   结果是「当前态表」要等到第二天才看得见今天的数据 —— 对下游可用性这是硬伤。
--   附带踩到：@start_ts / @start_tstz 渲染出来都是 varchar（26 / 32 字符），跟
--   timestamp with time zone 比较会被 Trino 拒；且分隔符是空格不是 T，
--   from_iso8601_timestamp() 会报 malformed。真要按窗口过滤，正确写法是
--   CAST(@start_tstz AS TIMESTAMP WITH TIME ZONE)。
--
-- 方案二：自引用水位 WHERE ingested_at > (SELECT max(current_ingested_at) FROM @this_model)
--   **会丢数据**，实测：表先有 34 行，新来 18 行，重跑之后表里只剩 18 行。
--   原因是 @this_model 在 backfill 时解析成逻辑视图，指向的还是**旧**物理表 ——
--   于是「水位」读到旧表的 06:31:58，只捞出 18 行新数据，再写进**新**的空物理表，
--   旧的 34 行就留在已经被切走的旧表里，等于丢了。
--   教训：INCREMENTAL_BY_UNIQUE_KEY 是非幂等的，官方文档明确说不支持 partial restatement、
--   restate 一律全表重建。**任何存在模型自己表里的「已处理到哪儿」都会在重建时失效。**
--   增量进度只能存在调度器的 state 里（interval 机制），不能存在数据表里。
--
-- ── 所以：读全量，写入 upsert ─────────────────────────────────────────────
-- 当前场景是「一对象一行」的投影，结果集和源表同量级，读全量没有性能问题，
-- 而且它换来一个更重要的性质：**幂等**。不管 snapshot 重建、restate、还是换区间重跑，
-- 结果永远等于「bronze 里每个对象的最新一行」。宁可多读，不能算错。
--
-- 什么时候该加窗口：当 bronze 的体量涨到「全量扫一次要几分钟」的量级时，
-- 再引入按调度周期的窗口，并接受「数据可见延迟一个周期」。那是个容量问题，
-- 不是正确性问题，等它真的成为瓶颈再做 —— 现在加只会换来一个会丢数据的隐患。
WITH ranked AS (
  SELECT
    b.*,
    ROW_NUMBER() OVER (
      PARTITION BY b.source_id, b.object_uri
      ORDER BY b.ingested_at DESC
    ) AS row_rank
  FROM bronze.doc_asset AS b
)

SELECT
  r.source_id,
  r.object_uri,
  r.asset_id            AS current_asset_id,
  r.object_sha256,
  r.object_size_bytes,
  r.object_content_type,
  r.title,
  r.lang,
  r.owner,
  r.pii,
  r.ingested_at         AS current_ingested_at,
  r.ingest_batch_id     AS current_batch_id,
  r.schema_version      AS current_schema_version
FROM ranked AS r
WHERE r.row_rank = 1
