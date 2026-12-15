MODEL (
  name silver.doc_chunk,
  kind FULL,
  description '文档切片：一份内容版本 → 若干块。P1 薄切按空行分段，每块带可回指原文的 char 区间。只切 doc_object 当前指向的那一版内容。',
  columns (
    source_id VARCHAR,
    asset_id VARCHAR,
    object_uri VARCHAR,
    parsed_hash VARCHAR,
    chunk_id VARCHAR,
    chunk_no BIGINT,
    char_start BIGINT,
    char_end BIGINT,
    char_count BIGINT,
    anchor VARCHAR,
    heading_level BIGINT,
    text VARCHAR,
    quality_flags VARCHAR
  ),
  audits (
    not_null(columns := (source_id, asset_id, object_uri, parsed_hash, chunk_id, chunk_no, char_start, char_end, char_count, text)),
    unique_combination_of_columns(columns := (chunk_id)),
    forall(criteria := (char_end = char_start + char_count)),
    forall(criteria := (heading_level IS NULL OR heading_level BETWEEN 1 AND 6)),
    forall(criteria := (quality_flags IN ('', 'very_short')))
  )
);

-- ════════════════════════════════════════════════════════════════════════════
-- 这张表补的是「链在 bronze 就断了」那一截：正文有了，但没人把它切成检索单位。
--
-- ── 为什么 P1 按空行切，而不是按标题树切 ─────────────────────────────────
-- 计划把「结构感知切片 + 证据锚点」放在 P2，P1 只要求「一条假数据 raw → chunk →
-- 索引 → answer 全通」。先按空行切的价值不在于切得好，在于**把链路接通**：
-- 后面的索引、检索、拒答全都能真跑起来，P2 换切法时只换这一张模型。
--
-- 现在就做标题树切分的代价是具体的：Stage 0 的假数据是一句话一份文档，
-- 拿它调「标题层级正确率」等于拿噪声调参。P2 要的是真实 PDF + docling 的版面还原，
-- 那是另一件事（见 parse/extract.py 头部的支持面说明）。
--
-- ── 为什么 char_range 必须真算，不能只存块序号 ───────────────────────────
-- 「锚点可解析率 100%」是 P2 的硬指标，它的前提就是此刻这一列是对的：
-- 给一个 chunk，必须能回到原文的**确切区间**。只存段序号的话，一旦切分规则变了
-- （P2 换成标题树），旧锚点全部失效 —— 而 char 区间换切法也照样指得回去。
--
-- ── 为什么这里的窗口函数在过滤空块之前算 ─────────────────────────────────
-- 偏差链：split 之后如果有空串（连续空行 / 行首空行），先滤掉再累加 offset，
-- 后面每一块的 char_start 都会偏「那两个换行符」。原文归一化已经把连续空行压成一个
-- （parse/extract.normalize），所以空块很少 —— 但「很少」不是「没有」，
-- 而这类偏差不会报错，只会让锚点慢慢错位。所以顺序是：先定位，再滤空。
--
-- ── 为什么是 FULL，不是增量 ───────────────────────────────────────────────
-- 切片的正确性依赖「整篇文档一起看」。增量补切片会在文档更新时留下新旧混排的 chunk：
-- 同一份文档既有旧切法的块、又有新切法的块，而两种切法算出的 char 区间互相对不上。
-- Stage 0 只有几十份文档，全量重算几秒钟，用 FULL 换「任何时刻都能重放出一样的结果」
-- 是划算的。这正是计划 §4.2 对 silver 切片表的原话。
-- ════════════════════════════════════════════════════════════════════════════

WITH blocks AS (
  SELECT
    t.source_id,
    t.asset_id,
    t.object_uri,
    t.parsed_hash,
    b.block                                AS block,
    CAST(b.idx AS BIGINT)                  AS block_no,
    -- 该块在归一化正文里的起始偏移 = 它前面所有块的 (长度 + 2 个换行符) 之和。
    -- 窗口帧用「到前一行」而不是「到当前行」：当前行要减去自己的长度，多一次心算就多一次错。
    COALESCE(
      SUM(CHAR_LENGTH(b.block) + 2) OVER (
        PARTITION BY t.source_id, t.asset_id
        ORDER BY b.idx
        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
      ),
      0
    )                                      AS char_start
  FROM iceberg.bronze.doc_text AS t
  -- ── 只切**当前版本** ───────────────────────────────────────────────────
  -- `bronze.doc_text` 是版本流水：一个对象改一次内容就是新的一行（asset_id 是内容指纹）。
  -- 直接切它，同一份文档的每一版都会变成 chunk —— 于是语料里同时存在
  -- 「ramp 10,50,100」和「ramp 5,25,100」两段互相矛盾的操作步骤，检索到哪一段看运气。
  --
  -- 这个错误在合成语料上是看不见的：那些文档从来不更新（或是更新成完全不同的
  -- 第 N 号文档，肉眼一看就是两条）。真实手册改一段之后，两版并存的样子
  -- 非常像「正常的两条不同内容」，**没有一条断言会红** —— 它只是让答案可能过时。
  --
  -- `silver.doc_object` 就是「一对象一行、当前态」的那张表（INCREMENTAL_BY_UNIQUE_KEY
  -- (source_id, object_uri)）。历史没有丢，还在 bronze 里；要它回来，把
  -- current_asset_id 指回去就行 —— 和「退役而非删除」是同一个思路。
  JOIN iceberg.silver.doc_object AS o
    ON o.source_id   = t.source_id
   AND o.object_uri  = t.object_uri
   AND o.current_asset_id = t.asset_id
  CROSS JOIN UNNEST(SPLIT(t.text, CHR(10) || CHR(10))) WITH ORDINALITY AS b(block, idx)
  -- parse_status 不是 ok 的行 text 本来就是 NULL，这里显式过滤是为了让意图可读：
  -- 只有解析成功的文档才切片，其余（pdf/docx/对象已删/内容对不上）在 doc_text 里留痕。
  WHERE t.parse_status = 'ok' AND t.text IS NOT NULL
),

clean AS (
  SELECT * FROM blocks WHERE TRIM(block) <> ''
)

SELECT
  source_id,
  asset_id,
  object_uri,
  parsed_hash,
  -- chunk_id 的组成是刻意的：内容版本（asset_id）+ 块序号 + 块内容。
  -- 只用 (asset_id, 序号) 的话，切分规则一改，同一个 id 就指向了不同的文字，
  -- 而历史引用（评测集、答案里的 citation）会静默指错。带上内容 hash 之后，
  -- 切法变了 = id 变了 = 旧引用自然失效，失效比指错好。
  'chk_' || SUBSTR(TO_HEX(MD5(TO_UTF8(ASSET_ID || ':' || CAST(block_no AS VARCHAR) || ':' || block))), 1, 16)
    AS chunk_id,
  block_no                               AS chunk_no,
  char_start,
  char_start + CHAR_LENGTH(block)        AS char_end,
  CHAR_LENGTH(block)                     AS char_count,
  -- 锚点：对象地址 + 字符区间。**已废弃，P2 拆完删。**
  -- 正版的定位信息在 silver.evidence_anchor（独立表，locator 是 JSON）。
  -- 这里保留一列不是图方便，是因为 m9 的断言在验它，一次性删掉会让回归红 ——
  -- 而「回归红了就改断言」这条纪律不能用在「产品本来就要改」的地方，
  -- 那会让人分不清是断言不严还是结构在变。先并存一个发布周期。
  -- 为什么不直接沿用这一列当终态：PDF 的正确锚点是页码 + 坐标，不是全局字符偏移；
  -- 而且一个 chunk 跨两页时需要两个锚点，字符串单列表达不了。详见 ADR 0002。
  object_uri || '#chars=' || CAST(char_start AS VARCHAR) || '-' || CAST(char_start + CHAR_LENGTH(block) AS VARCHAR)
    AS anchor,
  -- 标题层级先探出来但不建树：P2 要做 section 树时，这一列就是它的输入。
  -- 探不出来给 NULL，不给 0 —— 0 会被误当成「正文块」，而 NULL 明确说「不知道」。
  CASE
    WHEN REGEXP_LIKE(block, '^#{1,6} ') THEN CAST(CHAR_LENGTH(REGEXP_EXTRACT(block, '^(#+)', 1)) AS BIGINT)
    ELSE NULL
  END                                    AS heading_level,
  block                                  AS text,
  -- 质检门是 P2 的事。这里先只标一件与阈值无关的事实：块太短。
  -- 阈值 20 是暂定值，**不要拿它当验收标准** —— Stage 0 的假数据一句话一份文档，
  -- 几乎全会被标上，那说明的是假数据的形状，不是切片的质量。
  CASE WHEN CHAR_LENGTH(block) < 20 THEN 'very_short' ELSE '' END
    AS quality_flags
FROM clean
