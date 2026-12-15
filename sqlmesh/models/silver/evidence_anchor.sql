MODEL (
  name silver.evidence_anchor,
  kind FULL,
  description '证据锚点：每个 chunk 在原文里的定位信息。P1 只有 chars 一种，P2 加 page/bbox（加 key 不改表结构）。',
  columns (
    anchor_id VARCHAR,
    chunk_id VARCHAR,
    kind VARCHAR,
    locator VARCHAR,
    resolved BOOLEAN,
    object_uri VARCHAR
  ),
  audits (
    not_null(columns := (anchor_id, chunk_id, kind, locator, resolved, object_uri)),
    unique_combination_of_columns(columns := (anchor_id)),
    forall(criteria := (kind = 'chars')),
    forall(criteria := (resolved))
  )
);

-- ════════════════════════════════════════════════════════════════════════════
-- 这张表存在的理由：锚点不能是 chunk 的一列。
--
-- ── 问题一：字符偏移不是所有格式的正确锚点 ────────────────────────────────
-- markdown / html / txt 归一化成纯文本之后，全局字符偏移是对的。
-- PDF 不是：它的正确锚点是**页码 + 页面坐标**。「第 186 个字符」取决于提取器
-- 怎么排的阅读顺序，换个提取器就变了。音视频更远，锚点是时间码。
--
-- 用一个字符串列承载三种语义，等于逼下游自己解析字符串来判断类型 ——
-- 下游一定会写成 LIKE '%#chars=%'，那是个已经决定了「以后不能加类型」的写法。
--
-- ── 问题二：一个 chunk 可能需要多个锚点 ──────────────────────────────────
-- 一个 chunk 跨 PDF 两页时需要两个 anchor（每页一个 bbox），才谈得上完整定位。
-- 字符串单列在结构上表达不了 N:1 —— 真要表达只能塞 JSON 数组进字符串，
-- 那就是在 VARCHAR 里重新发明 jsonb。
--
-- ── locator 为什么是 VARCHAR 而不是 jsonb ─────────────────────────────────
-- 计划 §4.3 写的是 jsonb，那是 **PG 的语法**。这张表在 Iceberg 上，
-- 而 Iceberg 的类型系统里没有 json：string / struct / list / map，仅此而已。
--
-- 三个选项，选了第三个：
--   ① PG 的 jsonb        —— 这张表不在 PG。PG 只放服务态，细节数据在 Iceberg。
--   ② Iceberg 的 struct  —— 类型安全，但 P2 要加 page/bbox 就得 ALTER TABLE，
--                           那就违背了「加 key 不改表结构」这个初衷。
--   ③ Iceberg 的 string  —— 存 JSON 文本。代价是没有类型安全（写错 key 不报错，
--                           只会静默变成「解析不了」）。
--
-- 选 ③ 的代价用两道闸兜：写入侧只有这一个模型（别处不许造 locator），
-- 以及 verify 里断言 JSON 合法 + key 集合正确。没有闸的裸 JSON 才是坑。
--
-- ── resolved 为什么现在就真算，不填占位 ───────────────────────────────────
-- 对 chars 型锚点，resolved 的定义是**可执行**的：按区间截回原文，逐字相同。
-- 而原文就在 bronze.doc_text 里（归一化正文），所以纯 SQL 算得出来，不用回 S3。
--
-- 这条正是计划 P2 硬指标「锚点可解析率 100%」的口径。如果 P1 填个 true 占位，
-- 到 P2 才第一次真跑，等于把风险推到最难改的时候。
--
-- ── anchor_id 为什么把 kind 和序号也编进去 ────────────────────────────────
-- 同 chunk_id 的理由：FULL 重算必须得到同一个 id，否则历史引用（评测集、
-- 答案里的 citation）会静默指错。带上 kind 和序号是为了 P2 跨页时能长出
-- 第二个锚点而不碰第一个：已存在的 anc_xxx:chars:0 保持不变，新的才是 :pdf:1。
--
-- ── 为什么没有「锚点建立时间」这一列 ─────────────────────────────────────
-- 第一版有 located_at = NOW()，结果是**每次 apply 都会重建这张视图**：
-- Nessie 的 commit 历史里连着两条 `Update ICEBERG_VIEW silver.evidence_anchor`，
-- 而数据一行没变。
--
-- 原因：模型里的非确定性函数，每次渲染都得到不同的 SQL 文本，于是指纹每次都变，
-- SQLMesh 每次都认为需要重算。它做的是对的 —— 是我们给了它错误的输入。
--
-- 这不是「多重建一次视图而已」：它让每小时的全量重算里永远多一张表；
-- 更要命的是它会让 m3 的「没有改动时不该重刷」那条断言变红，
-- 而那条断言红了，指向的是「state 库没起作用」—— 一个完全不相干的问题。
-- **一个模型的非确定性，会伪装成另一个模块的 bug。**
--
-- 所以直接删列，而不是换 @execution_time：换宏只是把「每次不同」包装起来。
-- 锚点的建立时间本来也没有消费者 —— chunk 表同样没有「切分时间」。
-- 真要溯源「这份数据哪天进的湖」，看 bronze.doc_text.parsed_at。
--
-- ── 为什么 FULL ───────────────────────────────────────────────────────────
-- 锚点是从 chunk 派生的，chunk 一变锚点就该跟着变。增量补锚点会在 chunk 重建时
-- 留下新旧混排的锚点，而那些锚点指向的 char 区间已经对不上了。同 doc_chunk。
-- ════════════════════════════════════════════════════════════════════════════

WITH chunks AS (
  SELECT
    c.chunk_id,
    c.object_uri,
    c.char_start,
    c.char_end,
    c.char_count,
    c.text,
    t.text AS doc_text
  FROM iceberg.silver.doc_chunk AS c
  -- 按 (asset_id, parsed_hash) 回连，不是只按 asset_id：
  -- 同一份文档被改过内容时 asset_id 会变，只按 asset_id 连会在历史版本之间连错，
  -- 于是 resolved 算的是「新正文里截出来的旧片段」，结果 false 但不说明任何问题。
  JOIN iceberg.bronze.doc_text AS t
    ON  t.asset_id  = c.asset_id
    AND t.parsed_hash = c.parsed_hash
)

SELECT
  'anc_' || SUBSTR(TO_HEX(MD5(TO_UTF8(chunk_id || ':chars:0'))), 1, 16) AS anchor_id,
  chunk_id,
  'chars'                                       AS kind,
  -- 手拼 JSON 而不是 cast(ROW AS JSON)：Trino 里 row→json 要显式列名映射，
  -- 写出来的 SQL 比这行还长。JSON 的合法性交给 verify 的 json_parse 断言。
  '{"kind":"chars","start":' || CAST(char_start AS VARCHAR)
    || ',"end":' || CAST(char_end AS VARCHAR) || '}'
                                                AS locator,
  -- 锚点能不能解析回原文 —— 这是这张表存在的意义，不是一个装饰性字段。
  -- COALESCE 兜底：join 不到（理论上不该发生，doc_chunk 已过滤 parse_status='ok'）
  -- 时给 false 而不是 NULL，因为 NULL 会让「可解析率」的分母悄悄变大。
  COALESCE(SUBSTR(doc_text, char_start + 1, char_count) = text, false)
                                                AS resolved,
  object_uri
FROM chunks
