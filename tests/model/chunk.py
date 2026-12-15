"""模型行为验证：silver.doc_chunk 切片口径、锚点回指与 chunk_id 稳定（从 platform verify/data/m9 拆分）。

平台侧 fixture 负责解析正文、造探针文档；本脚本对切片结果做模型语义断言：
  ① 每份当前版本文档的 block_count == chunk 行数（两处实现同口径）
  ② 被顶替的历史版本一条 chunk 都没有
  ③ 每个 chunk 都能找到原文版本，且按 char 区间截回与正文逐字相同
  ④ restate 后 chunk_id 集合不变、锚点仍逐字对得上
  ⑤ 非 ok 的文档一条 chunk 都没有

退出码：0 全过 / 3 环境没起 / 4 断言失败 / 5 SQLMesh 失败。
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import Checker, apply_sqlmesh, preflight, rows, scalar  # noqa: E402

TEXT = "iceberg.bronze.doc_text"
CHUNK = "iceberg.silver.doc_chunk"


def main() -> int:
    c = Checker("doc_chunk 模型行为：切片口径与锚点回指")
    rc = preflight(TEXT, CHUNK)
    if rc:
        return rc

    print("\n① 一致：解析层算的块数 == SQLMesh 切出的块数（只对当前版本）")
    diff = rows(
        f"SELECT t.asset_id, t.block_count, count(c.chunk_id) AS chunks FROM {TEXT} t "
        f"JOIN iceberg.silver.doc_object o "
        f"  ON o.source_id = t.source_id AND o.object_uri = t.object_uri "
        f" AND o.current_asset_id = t.asset_id "
        f"LEFT JOIN {CHUNK} c ON c.asset_id = t.asset_id AND c.parsed_hash = t.parsed_hash "
        f"WHERE t.parse_status = 'ok' GROUP BY 1, 2 HAVING t.block_count <> count(c.chunk_id)"
    )
    c.check(
        "每份文档的 block_count 都等于它的 chunk 行数",
        not diff,
        f"{len(diff)} 份对不上：{diff[:3]}" if diff else "（两处实现：parse/extract.block_count 与 SQL 的 split 口径）",
    )
    stale_chunks = scalar(
        f"SELECT count(*) FROM {CHUNK} c "
        f"LEFT JOIN iceberg.silver.doc_object o "
        f"  ON o.source_id = c.source_id AND o.object_uri = c.object_uri "
        f"WHERE o.current_asset_id IS DISTINCT FROM c.asset_id"
    )
    c.check(
        "被顶替的历史版本一条 chunk 都没有（旧内容不会和新内容一起进索引）",
        stale_chunks == "0",
        f"{stale_chunks} 条块来自非当前版本 —— 检索会同时返回 v1 和 v2 两段互相矛盾的正文",
    )

    print("\n② 锚点可回指：substr(原文, char_start+1, char_count) == chunk 正文")
    joined = scalar(
        f"SELECT count(*) FROM {CHUNK} c JOIN {TEXT} t "
        f"ON t.asset_id = c.asset_id AND t.parsed_hash = c.parsed_hash"
    )
    chunk_total = scalar(f"SELECT count(*) FROM {CHUNK}")
    c.check(
        "每个 chunk 都能找到它的原文版本",
        joined == chunk_total,
        f"chunk {chunk_total} / 能对上原文 {joined} —— 对不上说明 parsed_hash 断了",
    )
    bad = scalar(
        f"SELECT count(*) FROM {CHUNK} c JOIN {TEXT} t "
        f"ON t.asset_id = c.asset_id AND t.parsed_hash = c.parsed_hash "
        f"WHERE SUBSTR(t.text, c.char_start + 1, c.char_count) <> c.text"
    )
    c.check(
        "全部 chunk 按锚点截回来与正文逐字相同",
        bad == "0",
        f"{bad} 条对不上 —— 锚点是索引与引用契约的地基，这里错一位后面全错",
    )

    print("\n③ chunk_id 稳定：切片全量重算之后 id 集合不变")
    ids_before = {r[0] for r in rows(f"SELECT DISTINCT chunk_id FROM {CHUNK}")}
    rc, out = apply_sqlmesh("--restate-model", "silver.doc_chunk")
    if rc != 0:
        print(f"  [FATAL] restate silver.doc_chunk 失败：\n{out[-800:]}")
        return 5
    ids_after = {r[0] for r in rows(f"SELECT DISTINCT chunk_id FROM {CHUNK}")}
    c.check(
        "重算前后 chunk_id 集合逐条相同",
        ids_before == ids_after,
        f"{len(ids_before)} → {len(ids_after)}｜新增 {len(ids_after - ids_before)} 消失 {len(ids_before - ids_after)}",
    )
    bad2 = scalar(
        f"SELECT count(*) FROM {CHUNK} c JOIN {TEXT} t "
        f"ON t.asset_id = c.asset_id AND t.parsed_hash = c.parsed_hash "
        f"WHERE SUBSTR(t.text, c.char_start + 1, c.char_count) <> c.text"
    )
    c.check("重算之后锚点依然逐字对得上", bad2 == "0", f"{bad2} 条对不上")

    print("\n④ 边界：只有 ok 的文档能进切片")
    leaked = scalar(
        f"SELECT count(*) FROM {CHUNK} c JOIN {TEXT} t ON t.asset_id = c.asset_id AND t.parsed_hash = c.parsed_hash "
        f"WHERE t.parse_status <> 'ok'"
    )
    c.check("非 ok 的文档一条 chunk 都没有", leaked == "0", f"{leaked} 条来自解不出的文档")
    return c.finish()


if __name__ == "__main__":
    sys.exit(main())
