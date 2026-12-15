"""模型行为验证：bronze.doc_asset 口径与唯一性（从 platform verify/data/m3 拆分）。

平台侧 fixture 已保证 raw/bronze 有数据；本脚本只做模型语义断言：
  ① 口径：bronze 的 (source_id, asset_id) 集合 == raw 的 distinct (source_id, asset_id)
  ② 唯一性：bronze 里一个 (source_id, asset_id) 只有一行

退出码：0 全过 / 3 环境没起 / 4 断言失败。
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import Checker, preflight, scalar  # noqa: E402

BRONZE = "iceberg.bronze.doc_asset"
RAW = "iceberg.raw.doc_asset"


def main() -> int:
    c = Checker("bronze 模型行为：口径与唯一性")
    rc = preflight(BRONZE, RAW, need_sqlmesh=False)
    if rc:
        return rc

    print("\n① 口径：bronze 的 asset 集合 == raw 的 distinct (源, asset) 集合")
    got = scalar(f"SELECT count(*) FROM {BRONZE}")
    want = scalar(f"SELECT count(*) FROM (SELECT DISTINCT source_id, asset_id FROM {RAW})")
    c.check(
        "行数等于 raw 里不同 (source_id, asset_id) 的个数",
        got == want,
        f"bronze={got} raw_distinct={want}",
    )
    missing = scalar(
        f"SELECT count(*) FROM (SELECT DISTINCT source_id, asset_id FROM {RAW} "
        f"EXCEPT SELECT source_id, asset_id FROM {BRONZE})"
    )
    c.check("raw 里的每个 (源, asset) 都在 bronze 里（不是只对齐了个数）", missing == "0", f"缺 {missing} 个")

    print("\n② bronze 里一个 (源, asset) 只有一行")
    dup = scalar(
        f"SELECT count(*) FROM (SELECT source_id, asset_id FROM {BRONZE} "
        f"GROUP BY source_id, asset_id HAVING count(*) > 1)"
    )
    c.check("无重复 (source_id, asset_id)", dup == "0", f"重复 {dup} 组" if dup != "0" else "")
    return c.finish()


if __name__ == "__main__":
    sys.exit(main())
