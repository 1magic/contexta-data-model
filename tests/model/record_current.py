"""模型行为验证：silver.record_current 对外形态、口径与唯一性（从 platform verify/data/m8 拆分）。

平台侧 fixture 负责造记录生命周期事件并触发接入/重算；本脚本只对结果做模型语义断言：
  ① silver.record_current 是对外的稳定 VIEW，物理表在 sqlmesh__silver
  ② 口径：current_event_id == bronze 里该记录按 (occurred_at, ingested_at, event_id) 最新那条
  ③ 唯一性：无重复 (source_id, tenant_id, record_id)

退出码：0 全过 / 3 环境没起 / 4 断言失败。
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import Checker, preflight, rows, scalar  # noqa: E402

BRONZE = "iceberg.bronze.record_event"
SILVER = "iceberg.silver.record_current"
PHYSICAL_SCHEMA = "sqlmesh__silver"


def main() -> int:
    c = Checker("record_current 模型行为：当前态口径与唯一性")
    rc = preflight(BRONZE, SILVER, need_sqlmesh=False)
    if rc:
        return rc

    print("\n① silver.record_current 对外是稳定的名字")
    kinds = dict(
        (name, kind)
        for name, kind in rows(
            "SELECT table_name, table_type FROM iceberg.information_schema.tables "
            "WHERE table_schema = 'silver'"
        )
    )
    c.check(
        "silver.record_current 存在且是 VIEW（下游只认这个名字）",
        kinds.get("record_current") == "VIEW",
        f"实际 {kinds.get('record_current')}",
    )
    phys = rows(
        "SELECT table_name, table_type FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{PHYSICAL_SCHEMA}'"
    )
    c.check(
        f"物理表在 {PHYSICAL_SCHEMA} 里、是带版本号的 BASE TABLE",
        len(phys) >= 1 and all(k == "BASE TABLE" for _, k in phys),
        f"{[n for n, _ in phys]}",
    )

    print("\n② 口径：silver 的 current_event_id == bronze 里该记录最晚那条")
    expect = (
        "SELECT source_id, tenant_id, record_id, event_id FROM ("
        " SELECT source_id, tenant_id, record_id, event_id,"
        " ROW_NUMBER() OVER (PARTITION BY source_id, tenant_id, record_id"
        " ORDER BY occurred_at DESC, ingested_at DESC, event_id DESC) AS rn"
        f" FROM {BRONZE}) WHERE rn = 1"
    )
    only_silver = scalar(
        f"SELECT count(*) FROM (SELECT source_id, tenant_id, record_id, current_event_id FROM {SILVER} "
        f"EXCEPT {expect})"
    )
    only_bronze = scalar(
        f"SELECT count(*) FROM ({expect} EXCEPT "
        f"SELECT source_id, tenant_id, record_id, current_event_id FROM {SILVER})"
    )
    c.check(
        "逐记录的当前事件都对得上（双向 EXCEPT 为空）",
        only_silver == "0" and only_bronze == "0",
        f"silver 多 {only_silver} / bronze 多 {only_bronze}；不为 0 说明取的不是最晚那条",
    )
    got_n = scalar(f"SELECT count(*) FROM {SILVER}")
    want_n = scalar(f"SELECT count(DISTINCT (source_id, tenant_id, record_id)) FROM {BRONZE}")
    c.check(
        "记录数 == bronze 里不同 (source_id, tenant_id, record_id) 的个数",
        got_n == want_n,
        f"silver={got_n} bronze_distinct={want_n}",
    )

    print("\n③ 一条记录只有一行")
    dup = scalar(f"SELECT count(*) - count(DISTINCT (source_id, tenant_id, record_id)) FROM {SILVER}")
    c.check("无重复 (source_id, tenant_id, record_id)", dup == "0", f"重复 {dup} 行" if dup != "0" else "")
    return c.finish()


if __name__ == "__main__":
    sys.exit(main())
