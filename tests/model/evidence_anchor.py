"""模型行为验证：silver.evidence_anchor（从 platform verify/data/m10 整份迁来）。

断言锚点是「算出来的」而不是标的：
  ① 覆盖双向：没有锚点的 chunk、没有 chunk 的锚点都为 0
  ② anchor_id 唯一，且全量重算后集合不变
  ③ resolved 全 true
  ④ resolved 有判别力：起点偏移 / 长度减一 / 0-based 三种改坏方式都失配
  ⑤ locator 结构受控：JSON 合法、key 恰 3 个、kind=chars、整数区间
  ⑥ locator 区间与 chunk.char_start/end 一致
  ⑦ 跨实现：Python 独立解析 locator 回原文与 SQL 的 resolved 互为证据

退出码：0 全过 / 3 环境没起 / 4 断言失败 / 5 SQLMesh 失败。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import Checker, apply_sqlmesh, preflight, query, scalar  # noqa: E402

ANCHOR = "iceberg.silver.evidence_anchor"
CHUNK = "iceberg.silver.doc_chunk"
TEXT = "iceberg.bronze.doc_text"


def main() -> int:
    c = Checker("证据锚点验证：每个 chunk 都能被定位回原文")
    rc = preflight(CHUNK, ANCHOR, TEXT)
    if rc:
        return rc

    n_chunk = int(scalar(f"SELECT count(*) FROM {CHUNK}"))
    n_anchor = int(scalar(f"SELECT count(*) FROM {ANCHOR}"))
    print(f"  chunk {n_chunk} 行 / anchor {n_anchor} 行")
    if n_chunk == 0:
        print("  [FATAL] chunk 表是空的，先跑数据准备（verify-parse / ctx dev run）")
        return 3

    # 先让锚点跟上 chunk（前置 fixture 可能新增了 chunk）；FULL 模型不重算会停在旧行数。
    rc, out = apply_sqlmesh()
    if rc != 0:
        print(f"  [FATAL] 刷新锚点失败：\n{out[-800:]}")
        return 5
    n_anchor = int(scalar(f"SELECT count(*) FROM {ANCHOR}"))
    n_chunk = int(scalar(f"SELECT count(*) FROM {CHUNK}"))
    print(f"  收敛后 chunk {n_chunk} 行 / anchor {n_anchor} 行")

    print("\n① 覆盖：没有锚点的 chunk、没有 chunk 的锚点，都必须是 0")
    orphan_chunk = int(scalar(f"""
        SELECT count(*) FROM {CHUNK} c
         WHERE NOT EXISTS (SELECT 1 FROM {ANCHOR} a WHERE a.chunk_id = c.chunk_id)
    """))
    c.check(
        "每个 chunk 至少有一个锚点",
        orphan_chunk == 0,
        f"{orphan_chunk} 个 chunk 没有锚点" if orphan_chunk else f"{n_chunk} 个 chunk 全被覆盖",
    )
    orphan_anchor = int(scalar(f"""
        SELECT count(*) FROM {ANCHOR} a
         WHERE NOT EXISTS (SELECT 1 FROM {CHUNK} c WHERE c.chunk_id = a.chunk_id)
    """))
    c.check(
        "每个锚点都指向真实存在的 chunk",
        orphan_anchor == 0,
        f"{orphan_anchor} 个锚点指向不存在的 chunk" if orphan_anchor else "无孤儿锚点",
    )

    print("\n② anchor_id：唯一，且全量重算后不变")
    dup = int(scalar(f"SELECT count(*) - count(DISTINCT anchor_id) FROM {ANCHOR}"))
    c.check("anchor_id 无重复", dup == 0, f"重复 {dup} 行" if dup else f"{n_anchor} 个 id 全唯一")
    before = {r[0] for r in query(f"SELECT anchor_id FROM {ANCHOR}")}
    rc, out = apply_sqlmesh("--restate-model", "silver.evidence_anchor")
    if rc != 0:
        print(f"  [FATAL] restate 失败：\n{out[-800:]}")
        return 5
    after = {r[0] for r in query(f"SELECT anchor_id FROM {ANCHOR}")}
    c.check(
        "重算前后 anchor_id 集合逐条相同",
        before == after,
        f"{len(before)} → {len(after)}，仅新增 {len(after - before)} / 仅消失 {len(before - after)}",
    )

    print(f"\n③ resolved：{n_anchor} 个锚点是否都能解析回原文")
    bad = int(scalar(f"SELECT count(*) FROM {ANCHOR} WHERE NOT resolved"))
    c.check(
        "全部 resolved = true",
        bad == 0,
        f"{bad} 个锚点解析不了" if bad else f"{n_anchor} 个全部可解析",
    )

    print("\n④ 判别力：故意改坏区间，resolved 必须跟着失败")
    got = query(f"""
        SELECT count(*),
               sum(CASE WHEN SUBSTR(t.text, c.char_start + 2, c.char_count) = c.text THEN 1 ELSE 0 END),
               sum(CASE WHEN SUBSTR(t.text, c.char_start + 1, c.char_count - 1) = c.text THEN 1 ELSE 0 END),
               sum(CASE WHEN SUBSTR(t.text, c.char_start,     c.char_count) = c.text THEN 1 ELSE 0 END)
          FROM {CHUNK} c
          JOIN {TEXT} t ON t.asset_id = c.asset_id AND t.parsed_hash = c.parsed_hash
    """)[0]
    total, shift1, short1, zero_based = int(got[0]), int(got[1] or 0), int(got[2] or 0), int(got[3] or 0)
    c.check(
        "起点偏移 +1 → 全部失配",
        shift1 == 0,
        f"{shift1}/{total} 仍然匹配；为 0 才说明没有 chunk 靠「邻居位置字符恰好重复」侥幸蒙对",
    )
    c.check("长度 -1 → 全部失配", short1 == 0, f"{short1}/{total} 仍然匹配")
    c.check(
        "改成 0-based（不加 1）→ 全部失配",
        zero_based == 0,
        f"{zero_based}/{total} 仍然匹配；为 0 才说明 SUBSTR 的 +1 是被验证过的，不是习惯写法",
    )

    print("\n⑤ locator：JSON 合法，key 恰好 {kind, start, end}")
    ok_json = int(scalar(f"""
        SELECT count(*) FROM {ANCHOR}
         WHERE json_format(json_parse(locator)) IS NOT NULL
           AND json_size(json_parse(locator), '$') = 3
           AND json_extract_scalar(locator, '$.kind') = 'chars'
           AND TRY_CAST(json_extract_scalar(locator, '$.start') AS BIGINT) IS NOT NULL
           AND TRY_CAST(json_extract_scalar(locator, '$.end')   AS BIGINT) IS NOT NULL
    """))
    c.check(
        "每个 locator 结构正确（3 个 key + kind=chars + 整数区间）",
        ok_json == n_anchor,
        f"{ok_json}/{n_anchor} 合规" if ok_json != n_anchor else f"{n_anchor} 个全合规",
    )
    kinds = [r[0] for r in query(f"SELECT DISTINCT kind FROM {ANCHOR} ORDER BY 1")]
    c.check("P1 只有 chars 一种锚点类型（P2 才加 pdf/av）", kinds == ["chars"], f"实际 {kinds}")

    print("\n⑥ locator 与 chunk 的 char 区间一致（冗余列不许各说各话）")
    drift = int(scalar(f"""
        SELECT count(*) FROM {ANCHOR} a
          JOIN {CHUNK} c ON c.chunk_id = a.chunk_id
         WHERE CAST(json_extract_scalar(a.locator, '$.start') AS BIGINT) <> c.char_start
            OR CAST(json_extract_scalar(a.locator, '$.end')   AS BIGINT) <> c.char_end
    """))
    c.check("locator.start/end == chunk.char_start/char_end", drift == 0, f"{drift} 行漂移" if drift else "无漂移")

    print("\n⑦ 跨实现：Python 独立解析 locator 回原文，与 SQL 的 resolved 互为证据")
    sample = query(f"""
        SELECT a.anchor_id, a.locator, c.text, t.text
          FROM {ANCHOR} a
          JOIN {CHUNK} c ON c.chunk_id = a.chunk_id
          JOIN {TEXT}  t ON t.asset_id = c.asset_id AND t.parsed_hash = c.parsed_hash
    """)
    mismatch = []
    for anchor_id, locator, chunk_text, doc_text in sample:
        loc = json.loads(locator)
        if doc_text[loc["start"]:loc["end"]] != chunk_text:
            mismatch.append(anchor_id)
    c.check(
        "Python 切片结果与 chunk 正文逐字相同",
        not mismatch,
        f"{len(sample) - len(mismatch)}/{len(sample)} 一致" + (f"；不一致 {mismatch[:3]}" if mismatch else ""),
    )
    return c.finish()


if __name__ == "__main__":
    sys.exit(main())
