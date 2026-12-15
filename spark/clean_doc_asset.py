"""最小 Spark 清洗作业：`raw.doc_asset` → `mig.doc_asset`。

清洗规则和 `sqlmesh/models/bronze/doc_asset.sql` **等价**：按
`(source_id, asset_id)` 取 `ingested_at` 最新的那一行，收成「一 asset 一行」。
选它作为第一个 Spark 作业，是因为它有三个好处：

  ① 有现成的对照物 —— `bronze.doc_asset`（Trino 版）。**对拍是这个作业唯一的
     正确性证据**。跑绿只证明「写进去了」，而 SQLMesh Spark 网关那次恰好就是
     「跑绿、有表、0 行」（见 data-platform/infra/ROADMAP.md §5.3）。
  ② 是真实的清洗（窗口去重，不是 SELECT 1），能验出 shuffle / 分区 / 类型映射。
  ③ 输出结构不变，所以 mig 表可以逐列照抄 raw，对拍时能直接比行。

用法：
    cd data-model
    python -m mig.clean_doc_asset                 # 宿主机
    python -m mig.clean_doc_asset --dry-run       # 只跑清洗、不写表（看行数）
    python -m mig.clean_doc_asset --json-out /tmp/x.json   # 编排层用

为什么编排层要的是 `--json-out` 文件而不是 stdout：Spark 会往 stdout 刷进度条
（`[Stage 3:====> (154 + 2) / 157]`，用 \r 回车），最后一行谁也不知道是什么。
把结果写进文件，比从几百行进度条里扒一行可靠得多。

退出码：
    0  成功
    2  raw 层是空的 —— 拒绝执行（见下面「为什么宁可失败也不写空表」）
    3  Spark 起不来
    4  清洗后行数异常（去重后比原文多，或掉了超过一半）
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path


RAW_TABLE = "iceberg.raw.doc_asset"
TARGET_TABLE = "iceberg.mig.doc_asset"

# 清洗后的列，顺序与 `lakehouse/raw_tables.py` 的 doc_asset 一致。
COLUMNS = (
    "asset_id", "schema_version", "source_id", "ingest_batch_id", "object_uri",
    "object_sha256", "object_size_bytes", "object_content_type", "title", "lang",
    "pii", "owner", "ingested_at", "source_updated_at",
)

CLEAN_SQL = f"""
SELECT
  {", ".join(COLUMNS)}
FROM (
  SELECT
    r.*,
    ROW_NUMBER() OVER (
      PARTITION BY r.source_id, r.asset_id
      ORDER BY r.ingested_at DESC
    ) AS row_rank
  FROM {RAW_TABLE} AS r
) AS ranked
WHERE row_rank = 1
"""


def run(sess, dry_run: bool = False) -> dict:
    """执行清洗，返回统计。抛异常 = 失败，不吞。"""
    started = time.monotonic()

    raw_rows = sess.sql(f"SELECT COUNT(*) AS n FROM {RAW_TABLE}").collect()[0]["n"]

    # 为什么宁可失败也不写空表：写空表会「成功」，下游视图指过去，生产读 0 行，
    # 而 state 里记着「这段算过了」。SQLMesh Spark 网关那次就是这么骗过所有人的。
    # raw 为空只可能是接入作业没跑或连错了环境 —— 那是要人看的问题，不是要静默覆盖的问题。
    if raw_rows == 0:
        raise RuntimeError(
            f"{RAW_TABLE} 是空的。拒绝写空表：写空表会报成功、下游读 0 行且不留痕迹。"
            "先确认接入作业跑过、且连的是正确环境。"
        )

    clean_df = sess.sql(CLEAN_SQL)
    clean_rows = clean_df.count()

    # 清洗只做去重，行数只该减不该增。掉太多或反弹都说明 SQL 偏离了预期
    # （最常见的成因是分区键写错，比如只按 asset_id 分区 → 跨源误去重）。
    if clean_rows > raw_rows or clean_rows < raw_rows // 2:
        raise RuntimeError(
            f"清洗结果行数异常：raw {raw_rows} → cleaned {clean_rows}。"
            "预期只会略少于 raw（去重）。检查 PARTITION BY 是否带上了 source_id。"
        )

    stats = {
        "table": TARGET_TABLE,
        "raw_rows": raw_rows,
        "cleaned_rows": clean_rows,
        "deduped": raw_rows - clean_rows,
        "dry_run": dry_run,
    }

    if dry_run:
        stats["elapsed_ms"] = round((time.monotonic() - started) * 1000)
        return stats


    sess.sql(f"INSERT OVERWRITE TABLE {TARGET_TABLE} " + CLEAN_SQL)

    # 写完立刻回读：**不复读就不算写完**。这一条同样是被那次 bug 教出来的 ——
    # INSERT 返回成功和表里有数据是两件事，中间隔着一整个 bug。
    written = sess.sql(f"SELECT COUNT(*) AS n FROM {TARGET_TABLE}").collect()[0]["n"]
    if written != clean_rows:
        raise RuntimeError(
            f"写完回读对不上：期望 {clean_rows} 行，{TARGET_TABLE} 实际 {written} 行。"
        )

    stats["rows_written"] = written
    stats["elapsed_ms"] = round((time.monotonic() - started) * 1000)
    return stats
