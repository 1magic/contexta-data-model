"""带 join 的真实清洗：`raw.ticket_event` → `mig.ticket_activity`。

这是本层第一个 **join** 作业，也是后续迁移「旧平台里那些多表关联脚本」的样板。
输出是**事件粒度**的明细，每条事件带上它所属工单的当前态 —— 一个事件流
LEFT JOIN 一个一工单一行的维度。这在数仓里是最常见的一种形态，也最能代表
旧平台那批清洗脚本长什么样（流水 + 主档关联 + 派生指标）。

── 为什么挑这张表 ────────────────────────────────────────────────────────
不是因为它简单（它比上一个作业难得多），是因为它**有两个相互独立的对照物**：

  ① 事件侧前 13 列与 `raw.ticket_event` 同序同名 → 可以 EXCEPT 直接比
     「搬没搬错」。join 不该改变左侧的行数和内容，这是可判定的。
  ② 工单维度那 9 列与 `silver.ticket_current` 同义 → 取 DISTINCT 后可以
     逐列比「聚合口径有没有漂」。ticket_current 是 SQLMesh 用 Trino 算的，
     和这里用 Spark 独立算一遍，两套实现同一口径，比「跑绿了」有力得多。

这就是要 expose 自己写一份聚合、而不是从 silver 读的原因：**抄答案验不出本事**。
如果从 silver.ticket_current 读维度，只会证明 SQL 的 join 语法没写错，
证明不了「迁移后的清洗逻辑和原口径一致」——而后者才是迁移要验的东西。

── 三个必须守住的语义（都来自 ticket_current 的口径注释）───────────────
1. join 键是 (source_id, tenant_id, ticket_id) 三列，**不是只有 ticket_id**。
   ticket_id 只在租户内唯一，跨租户串数在这个项目里是最贵的一类事故。
   source_id 同理：「两个工单系统里的同号工单是两张单」。
2. `ticket_created_at` 只在真有 `ticket_created` 事件时才有值，不拿 min 冒充 ——
   「创建事件丢了」必须看得见，不能被一个看似合理的默认值盖住。
3. `ticket_closed_at` 只在当前处于终态时才有值。工单被重开之后，
   这一格要自动回到 NULL，而不是留着上次的关闭时间。

── 时间列：一个必须写下来的实测结论 ─────────────────────────────────────
Iceberg 的 `timestamptz` 在 Spark 这边显示成会话时区（Asia/Shanghai）的无时区
timestamp，Trino 那边显示 UTC —— **同一个时刻，显示差 8 小时**。
实测往返是无损的（Spark 写入后 Trino 读回原值 08:00 UTC），所以两件事要分开说：
  · 存储安全：Spark 的 TIMESTAMP 落 Iceberg 就是 timestamptz，往返不变形；
  · 比对危险：对拍时不能直接比显示字符串，会看到整体差 8 小时。
对拍用 Trino 侧统一取（`make verify-mig-ticket`），不要在两边各看各的。

用法：
    cd data-model
    python -m mig.clean_ticket_activity              # 宿主机
    python -m mig.clean_ticket_activity --dry-run    # 只跑清洗、不写表
    python -m mig.clean_ticket_activity --json-out /tmp/x.json   # 编排层用

退出码：
    0  成功
    2  raw 层是空的 —— 拒绝执行（写空表会报成功，见 clean_doc_asset 的同类注释）
    3  Spark 起不来
    4  行数异常（join 把行数放大了 = join 键不唯一 = 出现笛卡尔积）
    5  写完回读对不上
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from mig import spark

RAW_TABLE = "iceberg.raw.ticket_event"
TARGET_TABLE = "iceberg.mig.ticket_activity"

# 输出列顺序，与 `lakehouse/mig_tables.py` 的 _ticket_activity 严格一致。
# 四段分开写，是为了让「哪一段出错」一眼可辨：
#   段一 事件本体 / 段二 解析出的 / 段三 工单维度 / 段四 派生
EVENT_COLUMNS = (
    "event_id", "schema_version", "source_id", "ingest_batch_id", "ticket_id",
    "event_type", "tenant_id", "priority", "payload", "occurred_at", "ingested_at",
    "pii", "owner",
)
PARSED_COLUMNS = ("event_status", "event_assignee")
TICKET_COLUMNS = (
    "ticket_current_status", "ticket_current_priority", "ticket_current_assignee",
    "ticket_created_at", "ticket_closed_at", "ticket_event_count",
    "ticket_last_event_at", "ticket_last_event_type", "ticket_pii",
)
DERIVED_COLUMNS = ("event_seq", "is_latest_event", "seconds_since_created")

COLUMNS = EVENT_COLUMNS + PARSED_COLUMNS + TICKET_COLUMNS + DERIVED_COLUMNS

# 左侧原样搬的那部分列，先算好再插进 SQL —— 嵌在 f-string 里做两层 join
# 可读性太差，而且引号嵌套容易出错。
_PASSTHROUGH = ",\n  ".join(f"r.{c}" for c in EVENT_COLUMNS + PARSED_COLUMNS)

# ── 清洗逻辑 ────────────────────────────────────────────────────────────────
# 四段 CTE，每一步只干一件事，出问题时能单独拎出来验：
#   events     解 payload（只解一次，避免下游重复解析出不一致的结果）
#   ranked     两个方向各排一次序：倒序定「最新」，正序定「事件序号」
#   ticket_dim 工单级聚合（对应 ticket_current 的 agg CTE）
#   ticket_cur 工单当前态（对应 ticket_current 的 ranked + row_rank = 1）
CLEAN_SQL = f"""
WITH events AS (
  SELECT
    e.event_id, e.schema_version, e.source_id, e.ingest_batch_id, e.ticket_id,
    e.event_type, e.tenant_id, e.priority, e.payload, e.occurred_at, e.ingested_at,
    e.pii, e.owner,
    -- 实测确认 Spark 3.5 支持 GET_JSON_OBJECT；这也是 sqlglot 把 Trino 的
    -- json_extract_scalar(json_parse(x), '$.k') 翻译成的目标函数。
    GET_JSON_OBJECT(e.payload, '$.status')   AS event_status,
    GET_JSON_OBJECT(e.payload, '$.assignee') AS event_assignee
  FROM {RAW_TABLE} AS e
),

ranked AS (
  SELECT
    *,
    -- 三档排序，理由同 ticket_current：同一时刻两条事件按接入时间排，
    -- 最后必须有个 event_id 兜底，否则 restate 一次结果就可能翻转。
    ROW_NUMBER() OVER (
      PARTITION BY source_id, tenant_id, ticket_id
      ORDER BY occurred_at DESC, ingested_at DESC, event_id DESC
    ) AS rn_desc,
    ROW_NUMBER() OVER (
      PARTITION BY source_id, tenant_id, ticket_id
      ORDER BY occurred_at ASC, ingested_at ASC, event_id ASC
    ) AS event_seq
  FROM events
),

ticket_dim AS (
  SELECT
    source_id, tenant_id, ticket_id,
    COUNT(*)                                          AS event_count,
    MIN(occurred_at) FILTER (WHERE event_type = 'ticket_created') AS created_at,
    MAX(occurred_at) FILTER (
      WHERE event_type = 'ticket_closed' OR event_status IN ('resolved', 'closed')
    )                                                 AS last_close_at,
    MAX(occurred_at)                                  AS last_event_at,
    -- pii 只升不降：none(1) < low(2) < high(3)；全组都没有 pii 时是 0 → 输出 NULL
    MAX(
      CASE pii
        WHEN 'high' THEN 3
        WHEN 'low'  THEN 2
        WHEN 'none' THEN 1
        ELSE 0
      END
    )                                                 AS pii_rank
  FROM events
  GROUP BY source_id, tenant_id, ticket_id
),

ticket_cur AS (
  SELECT
    source_id, tenant_id, ticket_id,
    event_status    AS current_status,
    priority        AS current_priority,
    event_assignee  AS current_assignee,
    event_type      AS last_event_type,
    (event_type = 'ticket_closed' OR event_status IN ('resolved', 'closed')) AS is_terminal
  FROM ranked
  WHERE rn_desc = 1
)

SELECT
  -- 段一 + 段二：左侧原样搬（join 不该改变事件本体，这一点靠 EXCEPT 对拍来验）
  {_PASSTHROUGH},
  -- 段三：工单维度（join 来的；同一工单的所有事件行上必须完全相同）
  c.current_status    AS ticket_current_status,
  c.current_priority  AS ticket_current_priority,
  c.current_assignee  AS ticket_current_assignee,
  d.created_at        AS ticket_created_at,
  CASE WHEN c.is_terminal THEN d.last_close_at ELSE NULL END AS ticket_closed_at,
  d.event_count       AS ticket_event_count,
  d.last_event_at     AS ticket_last_event_at,
  c.last_event_type   AS ticket_last_event_type,
  CASE d.pii_rank
    WHEN 3 THEN 'high'
    WHEN 2 THEN 'low'
    WHEN 1 THEN 'none'
    ELSE NULL
  END                 AS ticket_pii,
  -- 段四：派生
  r.event_seq,
  (r.rn_desc = 1)     AS is_latest_event,
  -- 距建单秒数：工单没有创建事件时 created_at 是 NULL → 这一格也是 NULL，
  -- 而不是 0。0 会被读成「建单即发生」，那是伪造出来的精确。
  CAST(UNIX_TIMESTAMP(r.occurred_at) - UNIX_TIMESTAMP(d.created_at) AS BIGINT)
                      AS seconds_since_created
FROM ranked AS r
LEFT JOIN ticket_dim AS d
  ON  r.source_id = d.source_id
  AND r.tenant_id = d.tenant_id
  AND r.ticket_id = d.ticket_id
LEFT JOIN ticket_cur AS c
  ON  r.source_id = c.source_id
  AND r.tenant_id = c.tenant_id
  AND r.ticket_id = c.ticket_id
"""


def run(dry_run: bool = False) -> dict:
    """执行清洗，返回统计。抛异常 = 失败，不吞。"""
    started = time.monotonic()
    sess = spark.session(app_name="contexta-mig-clean-ticket-activity")

    raw_rows = sess.sql(f"SELECT COUNT(*) AS n FROM {RAW_TABLE}").collect()[0]["n"]

    # 同 clean_doc_asset：写空表会「成功」，下游读 0 行，而且不留痕迹。
    if raw_rows == 0:
        raise RuntimeError(
            f"{RAW_TABLE} 是空的。拒绝写空表：写空表会报成功、下游读 0 行且不留痕迹。"
            "先确认接入作业跑过、且连的是正确环境。"
        )

    clean_df = sess.sql(CLEAN_SQL)
    clean_rows = clean_df.count()

    # ── join 作业的专属守卫：行数只准持平，不准放大 ──────────────────────
    # LEFT JOIN 一个「一工单一行」的维度，输出必须正好等于左侧行数。
    # 一旦放大，就是维度侧按 join 键不唯一 —— 典型成因是聚合的 GROUP BY
    # 漏了 tenant_id 或 source_id，于是两个租户/两个源的工单被当成一张，
    # 维度行数变多，join 出来就是笛卡尔积。这种错误在数据上表现为
    # 「某些事件出现两次」，肉眼极难发现，而 COUNT 一比就现形。
    if clean_rows != raw_rows:
        raise RuntimeError(
            f"join 后行数异常：raw {raw_rows} 行 → 输出 {clean_rows} 行。"
            "LEFT JOIN 一工单一行的维度不该改变行数。"
            "检查 ticket_dim / ticket_cur 的 GROUP BY 是否漏了 tenant_id 或 source_id。"
        )

    stats = {
        "table": TARGET_TABLE,
        "raw_rows": raw_rows,
        "cleaned_rows": clean_rows,
        "dry_run": dry_run,
    }

    if dry_run:
        # dry-run 也顺手把规模报出来：工单数和对拍强相关，
        # 没有它，正式跑完之后对拍发现工单数不对，还得重新跑一遍才知道差异在哪。
        tiles = sess.sql(f"""
            SELECT COUNT(*) AS tickets FROM (
              SELECT DISTINCT source_id, tenant_id, ticket_id FROM ({CLEAN_SQL})
            )
        """).collect()[0]["tickets"]
        stats["tickets"] = tiles
        stats["elapsed_ms"] = round((time.monotonic() - started) * 1000)
        sess.stop()
        return stats

    # 表结构不在作业里定义 —— 唯一真相是 lakehouse/mig_tables.py。
    from lakehouse import mig_tables

    mig_tables.ensure_all()

    sess.sql(f"INSERT OVERWRITE TABLE {TARGET_TABLE} " + CLEAN_SQL)

    # 写完立刻回读。INSERT 返回成功和表里有数据是两件事。
    written = sess.sql(f"SELECT COUNT(*) AS n FROM {TARGET_TABLE}").collect()[0]["n"]
    if written != clean_rows:
        raise RuntimeError(
            f"写完回读对不上：期望 {clean_rows} 行，{TARGET_TABLE} 实际 {written} 行。"
        )

    stats["rows_written"] = written
    stats["elapsed_ms"] = round((time.monotonic() - started) * 1000)
    sess.stop()
    return stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="raw.ticket_event → mig.ticket_activity（Spark）")
    parser.add_argument("--dry-run", action="store_true", help="只跑清洗，不写表")
    parser.add_argument(
        "--json-out", default=None, metavar="PATH",
        help="把结构化结果写进这个文件（编排层读它，不读 stdout）",
    )
    args = parser.parse_args(argv)

    try:
        stats = run(dry_run=args.dry_run)
        code, payload = 0, {"ok": True, **stats}
    except ImportError as exc:
        print(f"Spark 运行时缺失：{exc}", file=sys.stderr)
        print(
            "宿主机先跑 `make -C data-platform/infra spark-setup`；容器看镜像是否含 pyspark。",
            file=sys.stderr,
        )
        code, payload = 3, {"ok": False, "stage": "runtime", "error": str(exc)}
    except Exception as exc:  # noqa: BLE001 —— 顶层要判类型，不该按消息文本猜
        print(f"作业失败：{exc}", file=sys.stderr)
        if "是空的" in str(exc):
            code, stage = 2, "input"
        elif "join 后行数异常" in str(exc):
            code, stage = 4, "join"
        else:
            code, stage = 5, "write"
        payload = {"ok": False, "stage": stage, "error": str(exc)}

    if args.json_out:
        Path(args.json_out).write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")

    if code != 0:
        return code

    print(f"目标表        {stats['table']}")
    print(f"raw 事件数    {stats['raw_rows']}")
    print(f"输出事件数    {stats['cleaned_rows']}（join 后应持平）")
    if "tickets" in stats:
        print(f"涉及工单数    {stats['tickets']}")
    if stats["dry_run"]:
        print("模式          dry-run（未写表）")
    else:
        print(f"已写入        {stats['rows_written']} 行")
    print(f"耗时          {stats['elapsed_ms']} ms")
    return 0


if __name__ == "__main__":
    sys.exit(main())
