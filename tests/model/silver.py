"""模型行为验证：silver.doc_object 口径与唯一性（从 platform verify/data/m5 拆分）。

平台侧 fixture 负责 upsert/重建等数据变异；本脚本只做模型语义断言：
  ① 口径：silver 当前态 == bronze 按 (source_id, object_uri) 取 ingested_at 最新
  ② 唯一性：一个 (source_id, object_uri) 只有一行

退出码：0 全过 / 3 环境没起 / 4 断言失败。
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import Checker, preflight, scalar  # noqa: E402

SILVER = "iceberg.silver.doc_object"
BRONZE = "iceberg.bronze.doc_asset"


def expected_current_state_sql() -> str:
    """用独立 Trino SQL 算对照答案，不 import 模型定义（避免循环论证）。"""
    return (
        "SELECT source_id, object_uri, asset_id AS current_asset_id "
        f"FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY source_id, object_uri "
        f"ORDER BY ingested_at DESC) AS rn FROM {BRONZE}) WHERE rn = 1"
    )


def main() -> int:
    c = Checker("silver 模型行为：对象当前态口径与唯一性")
    rc = preflight(BRONZE, SILVER, need_sqlmesh=False)
    if rc:
        return rc

    print("\n① 口径：silver 的当前态 == bronze 按对象取最新")
    got = scalar(f"SELECT count(*) FROM {SILVER}")
    want = scalar(f"SELECT count(DISTINCT (source_id, object_uri)) FROM {BRONZE}")
    c.check(
        "对象数等于 bronze 里不同 (source_id, object_uri) 的个数",
        got == want,
        f"silver={got} bronze_distinct={want}",
    )
    expect = expected_current_state_sql()
    only_silver = scalar(
        f"SELECT count(*) FROM (SELECT source_id, object_uri, current_asset_id FROM {SILVER} "
        f"EXCEPT {expect})"
    )
    only_bronze = scalar(
        f"SELECT count(*) FROM ({expect} EXCEPT "
        f"SELECT source_id, object_uri, current_asset_id FROM {SILVER})"
    )
    c.check(
        "逐对象的当前内容版本都对得上（双向 EXCEPT 为空）",
        only_silver == "0" and only_bronze == "0",
        f"silver 多 {only_silver} / bronze 多 {only_bronze}；不为 0 说明取的不是最新那条",
    )

    print("\n② 一个对象只有一行")
    dup = scalar(f"SELECT count(*) - count(DISTINCT (source_id, object_uri)) FROM {SILVER}")
    c.check("无重复 (source_id, object_uri)", dup == "0", f"重复 {dup} 行" if dup != "0" else "")
    return c.finish()


if __name__ == "__main__":
    sys.exit(main())
