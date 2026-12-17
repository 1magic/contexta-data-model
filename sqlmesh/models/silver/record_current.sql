MODEL (
  name silver.record_current,
  kind INCREMENTAL_BY_UNIQUE_KEY (
    unique_key (source_id, tenant_id, record_id)
  ),
  description '每个记录的当前状态（一记录一行）。bronze 是事件流水，这里按 occurred_at 收成记录当前态。',
  columns (
    source_id VARCHAR,
    tenant_id VARCHAR,
    record_id VARCHAR,
    current_status VARCHAR,
    current_priority VARCHAR,
    current_assignee VARCHAR,
    created_at TIMESTAMP WITH TIME ZONE,
    closed_at TIMESTAMP WITH TIME ZONE,
    last_event_at TIMESTAMP WITH TIME ZONE,
    last_event_type VARCHAR,
    current_event_id VARCHAR,
    current_batch_id VARCHAR,
    event_count BIGINT,
    pii VARCHAR,
    owner VARCHAR,
    current_schema_version VARCHAR
  ),
  audits (
    not_null(columns := (source_id, tenant_id, record_id, current_event_id, current_batch_id, last_event_at, last_event_type, event_count, owner, current_schema_version)),
    unique_combination_of_columns(columns := (source_id, tenant_id, record_id)),
    forall(criteria := (current_status IS NULL OR current_status IN ('new', 'open', 'pending', 'resolved', 'closed'))),
    forall(criteria := (current_priority IS NULL OR current_priority IN ('p1', 'p2', 'p3', 'p4'))),
    forall(criteria := (last_event_type IN ('record_created', 'record_updated', 'record_closed', 'comment_added'))),
    forall(criteria := (created_at IS NULL OR created_at <= last_event_at, closed_at IS NULL OR closed_at <= last_event_at))
  )
);

-- ── 这张表回答什么 ────────────────────────────────────────────────────────
-- bronze.record_event 是 append-only 的事件流：一条记录会有 created / updated /
-- comment_added / closed 多条事件，同一个事件被上游重新导出也不会多一行（幂等键是 event_id）。
-- 所以 bronze 回答的是「发生过哪些事件」，**不是**「这条记录现在是什么状态」。
-- 业务（业务看板、SLA 统计、按状态堆队列）要的是后者：一条记录一行。
-- 两者关系和 doc_asset → doc_object 完全同构：流水 → 当前态投影。
--
-- ── 「哪几种事件合成一条记录」= 全部四种，口径只有一条 ────────────────────
-- 当前态**只由 occurred_at 最大的那条事件决定**。不是「created 说了算」，也不是
-- 「最后一个 record_closed 说了算」—— 后者会让「关闭后又收到新评论」的记录永远显示已关闭。
-- 排序键写全三档：occurred_at DESC, ingested_at DESC, event_id DESC。
--   第二档：同一时刻的两条不同事件（比如补录），按接入时间新的那条算；
--   第三档：**必须有个最终 tie-break**，否则 ROW_NUMBER 结果不稳定，restate 一次当前态
--   就可能翻转 —— 那会让 m8 的「重建安全」时绿时红，比直接错更难查。
--
-- ── 主键为什么是三层，不是只有 record_id ─────────────────────────────────
--   tenant_id：契约里 record_id 只在租户内唯一（REC-000123 在两个租户都可能有）。
--     跨租户串数是这个项目最贵的一类事故，所以租户必须进键 —— 宁可多一行，不许合并。
--   source_id：沿用 bronze 那条已经用血换来的原则「跨源不合并」。两个记录系统里
--     同号记录是两条记录，把 source_id 放进键就不会被合成一条；和 silver.doc_object 一致。
--
-- ── created_at / closed_at 的口径（都允许 NULL，NULL 是有意义的）────────────
-- created_at：**只**取真的存在 record_created 事件的最早时间。没有就是 NULL。
--   不拿 min(occurred_at) 冒充 —— 那会让「这条记录的创建事件丢了」看起来像「创建了」，
--   而补录/漏采本来就是要被看见的事。
-- closed_at：**只在当前处于终态时才填**，取最晚一条「关闭类」事件的时间；
--   如果后来又来了把状态改回 open 的事件，这一格自动变回 NULL。
--   关闭类 = event_type = 'record_closed' 或 payload.status ∈ (resolved, closed)。
--   为什么不只看 event_type：记录系统里 status 是业务真相，event_type 是动作类型，
--   动作和状态不必一一对应（一次 record_updated 也可能直接把状态改成 resolved）。
--
-- ── pii 只升不降 ─────────────────────────────────────────────────────────
-- 一条记录只要有一条事件是 high，整条记录就按 high 对待（组内取最高）。
-- 降级必须是显式动作（改契约 / 改源声明），不能因为「最后一条恰好是条评论」就自动降下来。
--
-- ── ⚠️ payload 取字段必须用 json_parse，不能用 CAST(... AS JSON) ──────────
-- 实测（Trino 475）：CAST(payload AS JSON) 之后 json_extract_scalar(..., '$.status')
-- **恒为 NULL**，而且不报错 —— 因为 CAST 把整串当成一个 JSON *字符串值*，根节点不是对象。
-- 更阴的是把它 CAST 回 VARCHAR 看，内容长得一模一样，肉眼查不出问题。
-- 正确写法是 json_parse(payload)。这个坑只在「全表 status 都是 NULL」时才暴露，
-- 而下游如果只做 coalesce 兜底就会一直拿默认值跑，完全静默。
--
-- ── 为什么读全量、写 upsert（和 doc_object 同一个理由，不是偷懒）──────────
-- INCREMENTAL_BY_UNIQUE_KEY 是非幂等的：restate 一律全表重建，所以任何「已处理到哪儿」
-- 的水位一旦存在模型自己表里，重建时就失效（doc_object 的注释里记着那次丢 34 行的实测）。
-- 这里是「一记录一行」的投影，结果集比事件表小一个量级，读全量没有性能问题，
-- 换来的是幂等：不管重建、restate、还是换区间重跑，结果永远等于
-- 「bronze 里每条记录按 occurred_at 最大的那条」。
--
-- **迟到事件正是靠这个才对**：补录一条 occurred_at 在十天前的事件，它不会改写当前态
-- （不该改写），但必须进 event_count、也可能前移 created_at。只有整组重算才能同时满足
-- 这两条；按「只读新行」的增量做，迟到事件会被当成新状态写进去 —— 那就是拿旧状态覆盖当前态。
--
-- 什么时候该加窗口：同 doc_object，等事件表涨到「全量扫一次要几分钟」再说。那是容量问题，
-- 不是正确性问题。

WITH ranked AS (
  SELECT
    e.*,
    -- 同一条记录内按发生时间取最新；三档排序的理由见上面「口径只有一条」那段。
    ROW_NUMBER() OVER (
      PARTITION BY e.source_id, e.tenant_id, e.record_id
      ORDER BY e.occurred_at DESC, e.ingested_at DESC, e.event_id DESC
    ) AS row_rank
  FROM bronze.record_event AS e
),

-- 组内聚合。单独一个 CTE 而不是全用窗口函数：FILTER (WHERE ...) 的写法比
-- max(CASE WHEN ... THEN x END) 意图更清楚，而且这里本来就要按同一组 key 汇一次。
agg AS (
  SELECT
    source_id,
    tenant_id,
    record_id,
    count(*)                                                              AS event_count,
    min(occurred_at) FILTER (WHERE event_type = 'record_created')         AS created_at,
    max(occurred_at) FILTER (
      WHERE event_type = 'record_closed'
         OR json_extract_scalar(json_parse(payload), '$.status') IN ('resolved', 'closed')
    )                                                                     AS last_close_at,
    -- 只升不降：none(1) < low(2) < high(3)；全组都没有 pii 时是 0 → 最终输出 NULL
    max(
      CASE pii
        WHEN 'high' THEN 3
        WHEN 'low'  THEN 2
        WHEN 'none' THEN 1
        ELSE 0
      END
    )                                                                     AS pii_rank
  FROM bronze.record_event
  GROUP BY 1, 2, 3
)

SELECT
  r.source_id,
  r.tenant_id,
  r.record_id,
  json_extract_scalar(json_parse(r.payload), '$.status')      AS current_status,
  r.priority                                                  AS current_priority,
  json_extract_scalar(json_parse(r.payload), '$.assignee')    AS current_assignee,
  a.created_at,
  -- 当前仍是终态才填关闭时间；被重开之后自动变 NULL（见上面 closed_at 的口径）
  CASE
    WHEN r.event_type = 'record_closed'
      OR json_extract_scalar(json_parse(r.payload), '$.status') IN ('resolved', 'closed')
    THEN a.last_close_at
    ELSE NULL
  END                                                         AS closed_at,
  r.occurred_at                                               AS last_event_at,
  r.event_type                                                AS last_event_type,
  r.event_id                                                  AS current_event_id,
  r.ingest_batch_id                                           AS current_batch_id,
  a.event_count,
  CASE a.pii_rank
    WHEN 3 THEN 'high'
    WHEN 2 THEN 'low'
    WHEN 1 THEN 'none'
    ELSE NULL
  END                                                         AS pii,
  r.owner,
  r.schema_version                                            AS current_schema_version
FROM ranked AS r
JOIN agg AS a
  ON  a.source_id = r.source_id
  AND a.tenant_id = r.tenant_id
  AND a.record_id = r.record_id
WHERE r.row_rank = 1
