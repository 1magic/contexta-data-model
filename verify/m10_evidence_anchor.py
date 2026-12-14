"""DoD：证据锚点 —— 每个 chunk 都能被定位回原文，且这个「能」是算出来的，不是标的。

这张表存在的唯一理由是：`resolved` 必须是**可执行的判断**，不是一个填进去的常量。
所以这份 DoD 的重点不是「表建好了」，而是三件容易假装做到的事：

  ① **覆盖是双向的**：没有锚点的 chunk（等于这句话无法被引用）和没有 chunk 的锚点
     （等于指向空气）都必须为零。只查一个方向，另一种会静默存在。
  ② **resolved 有判别力**：如果它恒为 true，那它就是个装饰字段。所以这里做反事实：
     把区间偏移一位、长度减一、或者按 0-based 改成不加 1，都必须几乎全变 false。
     最后那一条顺带证明了 `char_start + 1` 不是随手加的。
  ③ **locator 受控**：JSON 必须合法，key 集合必须恰好 {kind, start, end}。
     P1 只有 chars 一种锚点，多一个 key 就意味着有人提前加了 P2 的东西却没实现它 ——
     那会让「加 key 不改表结构」这句话变成空头支票。

另外两条工程性质：
  ④ anchor_id 确定性：FULL 重算之后 id 集合不变（id 里绑了 chunk_id + kind + 序号，
     切法或定位方式一变 id 就该变，旧引用自然失效）。
  ⑤ 跨实现取证：Python 独立解析 locator 再回原文切片，与 SQL 的 resolved 互为独立证据。
     两边都错成一样的概率，比一边错低得多。

退出码：
  0  全过
  3  环境没起来（Trino 不通 / 表读不到）
  4  DoD 有条目没通过
  5  执行链路失败（SQLMesh 报错）
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

DATA_MODEL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DATA_MODEL))

import trino  # noqa: E402

COMPOSE = DATA_MODEL.parent / "data-platform" / "infra" / "docker-compose.yml"
TRANSFORMS = DATA_MODEL / "transforms"
SQLMESH = Path(sys.executable).parent / "sqlmesh"

ANCHOR = "iceberg.silver.evidence_anchor"
CHUNK = "iceberg.silver.doc_chunk"
TEXT = "iceberg.bronze.doc_text"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def connect():
    # 端口跟栈走：测试栈的 Trino 在 8081。写死 8080 会让 `make verify-anchor STACK=test`
    # 去读生产的数据，然后拿它跟测试栈的对照 —— 两边都对不上，报一个假的不一致。
    return trino.dbapi.connect(
        host=os.environ.get("CONTEXTA_TRINO_HOST", "localhost"),
        port=int(os.environ.get("CONTEXTA_TRINO_PORT", "8080")),
        user=os.environ.get("CONTEXTA_TRINO_USER", "contexta"),
        catalog=os.environ.get("CONTEXTA_TRINO_CATALOG", "iceberg"),
    )


def query(sql: str) -> list[tuple]:
    """直接走 trino 客户端，不套 docker exec。

    不是图省事：chunk 正文里带换行，用 CLI 的 TSV 输出会被行分隔符切碎，
    于是「跨实现取证」这一项会拿到残文然后报一个假的不一致。
    """
    with connect() as conn:
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchall()


def scalar(sql: str):
    got = query(sql)
    return got[0][0] if got else None


def apply_sqlmesh(*args: str) -> tuple[int, str]:
    p = subprocess.run(
        [str(SQLMESH), "plan", "prod", "--auto-apply", "--no-prompts", *args],
        cwd=str(TRANSFORMS),
        capture_output=True,
        text=True,
        timeout=900,
    )
    return p.returncode, (p.stdout or "") + (p.stderr or "")


def main() -> int:
    print("=" * 62)
    print("证据锚点 DoD：每个 chunk 都能被定位回原文")

    # ---------- ⓪ 预检 ----------
    print("\n⓪ 预检")
    if not SQLMESH.exists():
        print(f"  [FATAL] 找不到 sqlmesh：{SQLMESH}")
        return 3
    try:
        n_chunk = int(scalar(f"SELECT count(*) FROM {CHUNK}"))
        n_anchor = int(scalar(f"SELECT count(*) FROM {ANCHOR}"))
    except Exception as e:  # noqa: BLE001
        print(f"  [FATAL] 读不到表：{type(e).__name__}: {e}")
        return 3
    print(f"  chunk {n_chunk} 行 / anchor {n_anchor} 行")
    if n_chunk == 0:
        print("  [FATAL] chunk 表是空的，先跑 verify-parse")
        return 3

    # 先让锚点跟上 chunk。前面的 verify（m2/m5/m6/m9）会往 _verify/ 里造对象，
    # chunk 因此增长，而 evidence_anchor 是 FULL 模型 —— 不重算就还停在旧行数上。
    # 那种情况下 ① 会红成「有 chunk 没有锚点」，看着像产品 bug，实际是
    # 「断言假设了自己是第一个跑的」。m9 踩过同一个坑（它的幂等断言拿到的其实是别人造的对象）。
    rc, out = apply_sqlmesh()
    if rc != 0:
        print(f"  [FATAL] 刷新锚点失败：\n{out[-800:]}")
        return 5
    n_anchor = int(scalar(f"SELECT count(*) FROM {ANCHOR}"))
    n_chunk = int(scalar(f"SELECT count(*) FROM {CHUNK}"))
    print(f"  收敛后 chunk {n_chunk} 行 / anchor {n_anchor} 行")

    # ---------- ① 覆盖必须双向 ----------
    print("\n① 覆盖：没有锚点的 chunk、没有 chunk 的锚点，都必须是 0")
    orphan_chunk = int(scalar(f"""
        SELECT count(*) FROM {CHUNK} c
         WHERE NOT EXISTS (SELECT 1 FROM {ANCHOR} a WHERE a.chunk_id = c.chunk_id)
    """))
    check("每个 chunk 至少有一个锚点", orphan_chunk == 0,
          f"{orphan_chunk} 个 chunk 没有锚点" if orphan_chunk else f"{n_chunk} 个 chunk 全被覆盖")

    orphan_anchor = int(scalar(f"""
        SELECT count(*) FROM {ANCHOR} a
         WHERE NOT EXISTS (SELECT 1 FROM {CHUNK} c WHERE c.chunk_id = a.chunk_id)
    """))
    check("每个锚点都指向真实存在的 chunk", orphan_anchor == 0,
          f"{orphan_anchor} 个锚点指向不存在的 chunk" if orphan_anchor else "无孤儿锚点")

    # ---------- ② id 唯一 + 重算确定 ----------
    print("\n② anchor_id：唯一，且全量重算后不变")
    dup = int(scalar(f"SELECT count(*) - count(DISTINCT anchor_id) FROM {ANCHOR}"))
    check("anchor_id 无重复", dup == 0, f"重复 {dup} 行" if dup else f"{n_anchor} 个 id 全唯一")

    before = {
        r[0] for r in query(f"SELECT anchor_id FROM {ANCHOR}")
    }
    rc, out = apply_sqlmesh("--restate-model", "silver.evidence_anchor")
    if rc != 0:
        print(f"  [FATAL] restate 失败：\n{out[-800:]}")
        return 5
    after = {r[0] for r in query(f"SELECT anchor_id FROM {ANCHOR}")}
    check(
        "重算前后 anchor_id 集合逐条相同",
        before == after,
        f"{len(before)} → {len(after)}，仅新增 {len(after - before)} / 仅消失 {len(before - after)}",
    )

    # ---------- ③ resolved 全 true ----------
    print(f"\n③ resolved：{n_anchor} 个锚点是否都能解析回原文")
    bad = int(scalar(f"SELECT count(*) FROM {ANCHOR} WHERE NOT resolved"))
    check("全部 resolved = true", bad == 0,
          f"{bad} 个锚点解析不了" if bad else f"{n_anchor} 个全部可解析")

    # ---------- ④ resolved 有判别力（反事实） ----------
    print("\n④ 判别力：故意改坏区间，resolved 必须跟着失败")
    # 用同一份 join 重算，只是区间故意错位。如果这些还大量为 true，
    # 说明 resolved 根本没有在检查什么 —— 那它就是个装饰字段。
    got = query(f"""
        SELECT count(*),
               sum(CASE WHEN SUBSTR(t.text, c.char_start + 2, c.char_count) = c.text THEN 1 ELSE 0 END),
               sum(CASE WHEN SUBSTR(t.text, c.char_start + 1, c.char_count - 1) = c.text THEN 1 ELSE 0 END),
               sum(CASE WHEN SUBSTR(t.text, c.char_start,     c.char_count) = c.text THEN 1 ELSE 0 END)
          FROM {CHUNK} c
          JOIN {TEXT} t ON t.asset_id = c.asset_id AND t.parsed_hash = c.parsed_hash
    """)[0]
    total, shift1, short1, zero_based = int(got[0]), int(got[1]), int(got[2]), int(got[3])
    check("起点偏移 +1 → 全部失配", shift1 == 0,
          f"{shift1}/{total} 仍然匹配；为 0 才说明没有 chunk 靠「邻居位置字符恰好重复」侥幸蒙对")
    check("长度 -1 → 全部失配", short1 == 0, f"{short1}/{total} 仍然匹配")
    check(
        "改成 0-based（不加 1）→ 全部失配",
        zero_based == 0,
        f"{zero_based}/{total} 仍然匹配；为 0 才说明 SUBSTR 的 +1 是被验证过的，不是习惯写法",
    )

    # ---------- ⑤ locator 结构受控 ----------
    print("\n⑤ locator：JSON 合法，key 恰好 {kind, start, end}")
    # 能解析成 JSON 对象、key 数恰为 3、kind 对、start/end 能取成整数 —— 四个条件一起查，
    # 因为单看任何一个都会漏：key 数对但 key 名错、kind 对但 start 是字符串，都能混过去。
    ok_json = int(scalar(f"""
        SELECT count(*) FROM {ANCHOR}
         WHERE json_format(json_parse(locator)) IS NOT NULL
           AND json_size(json_parse(locator), '$') = 3
           AND json_extract_scalar(locator, '$.kind') = 'chars'
           AND TRY_CAST(json_extract_scalar(locator, '$.start') AS BIGINT) IS NOT NULL
           AND TRY_CAST(json_extract_scalar(locator, '$.end')   AS BIGINT) IS NOT NULL
    """))
    check("每个 locator 结构正确（3 个 key + kind=chars + 整数区间）", ok_json == n_anchor,
          f"{ok_json}/{n_anchor} 合规" if ok_json != n_anchor else f"{n_anchor} 个全合规")

    kinds = [r[0] for r in query(f"SELECT DISTINCT kind FROM {ANCHOR} ORDER BY 1")]
    check("P1 只有 chars 一种锚点类型（P2 才加 pdf/av）", kinds == ["chars"], f"实际 {kinds}")

    # ---------- ⑥ locator 与 chunk 区间不许漂 ----------
    print("\n⑥ locator 与 chunk 的 char 区间一致（冗余列不许各说各话）")
    drift = int(scalar(f"""
        SELECT count(*) FROM {ANCHOR} a
          JOIN {CHUNK} c ON c.chunk_id = a.chunk_id
         WHERE CAST(json_extract_scalar(a.locator, '$.start') AS BIGINT) <> c.char_start
            OR CAST(json_extract_scalar(a.locator, '$.end')   AS BIGINT) <> c.char_end
    """))
    check("locator.start/end == chunk.char_start/char_end", drift == 0,
          f"{drift} 行漂移" if drift else "无漂移")

    # ---------- ⑦ 跨实现取证 ----------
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
        # Python 切片是 0-based 且左闭右开，正好是 Trino substr(start+1, count) 的等价形式。
        # 两个语言在这里必须得到同一个答案 —— 得到的不是一个就说明口径有隐含约定。
        if doc_text[loc["start"]:loc["end"]] != chunk_text:
            mismatch.append(anchor_id)
    check(
        "Python 切片结果与 chunk 正文逐字相同",
        not mismatch,
        f"{len(sample) - len(mismatch)}/{len(sample)} 一致" + (f"；不一致 {mismatch[:3]}" if mismatch else ""),
    )

    # ---------- 汇总 ----------
    print("\n" + "=" * 62)
    passed = sum(1 for _, ok, _ in results if ok)
    print(f"{passed}/{len(results)} 通过")
    if passed != len(results):
        print("\n未通过：")
        for label, ok, detail in results:
            if not ok:
                print(f"  · {label}　{detail}")
        return 4
    return 0


if __name__ == "__main__":
    sys.exit(main())
