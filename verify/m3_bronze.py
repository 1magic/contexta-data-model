"""DoD：G1 薄切下游 —— SQLMesh 从 raw 产出的 bronze，是不是真的「别处读得到」。

「SQLMesh 跑成功了」不算成立。真正要证的是五件事：
  ① bronze 对外是个稳定的名字（视图），不是一串带版本号的物理表；
  ② 口径对：transform 之后，bronze 的 asset_id 集合 == raw 的 distinct asset_id；
  ③ bronze 里一个 asset 只有一行；
  ④ **去重真的在工作**：raw 里同一个 asset_id 出现两次，bronze 只剩一行；
  ⑤ 状态库真的在记事：没有改动的第二次 apply 不该动 Nessie 一个 commit。

注意 ② 前面那句「transform 之后」不是废话：bronze 是 FULL 模型、raw 是 EXTERNAL 表，
SQLMesh 看不见 raw 的内容变化。**数据进了 raw 而没人触发 transform，bronze 就是旧的** ——
所以本脚本第一步就是显式触发一次，再拿结果对口径。这条流水线事实写在这里，
是为了避免有人把「bronze 和 raw 对不上」当成 SQLMesh 的 bug 去查。

第 ③ 条是这张表的全部价值所在，所以不许拿「行数恰好相等」糊过去 ——
造一个跨源同内容的对象（同一份文件被两个源各自接入一次），raw 必然两行，
bronze 必须一行。造不出来就等于没测。

第 ④ 条测的是「计算的记忆」：SQLMesh 的 state 决定谁要重跑。如果它记不住，
每跑一次就全量重刷，那它和定时跑一段 SQL 没区别。

关于 bronze 的物理布局（读完这个脚本再看 SQLMesh 的输出就不会困惑）：
    bronze.doc_asset            ← VIEW，对外稳定名，下游只认它
    sqlmesh__bronze.bronze__doc_asset__<版本号>   ← 物理表，真正存数据的地方
    每次变更生成新的物理表 + 把视图指过去。回滚 = 把视图指回去，旧表还在。
    推论：**读 bronze 必须经 Trino / SQLMesh，不要用 pyiceberg 直连** ——
    物理表名带版本号，没人该去猜它。

退出码：
  0  全过
  3  连不上 Trino / 湖仓 / SQLMesh
  4  DoD 有条目没通过
"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

DATA_MODEL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DATA_MODEL))

from ingest import fetch, registry, run as runner  # noqa: E402
from lakehouse.catalog import current_commit  # noqa: E402
from lakehouse.raw_tables import NAMESPACE, RAW_TABLES  # noqa: E402
from seeds import make_seed  # noqa: E402

COMPOSE = DATA_MODEL.parent / "data-platform" / "infra" / "docker-compose.yml"
TRANSFORMS = DATA_MODEL / "transforms"
SQLMESH = Path(sys.executable).parent / "sqlmesh"

BRONZE = "iceberg.bronze.doc_asset"
RAW = "iceberg.raw.doc_asset"
PHYSICAL_SCHEMA = "sqlmesh__bronze"

# 两个源共用同一份内容 = 同一个 asset_id 进 raw 两次。这就是去重的体检样本。
DUP_SOURCE_A = "seed_verify"
DUP_SOURCE_B = "seed_s3_apac"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def trino(sql: str) -> tuple[int, str]:
    """走 Trino 查 —— 这条链路本身就是被测对象（跨引擎读得到才算数）。"""
    p = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "exec", "-T", "trino",
         "trino", "--execute", sql, "--output-format", "TSV"],
        capture_output=True,
        text=True,
        timeout=180,
    )
    return p.returncode, (p.stdout.strip() if p.returncode == 0 else (p.stderr or p.stdout).strip())


def scalar(sql: str) -> str | None:
    rc, out = trino(sql)
    return out.splitlines()[0].strip() if rc == 0 and out else None


def rows(sql: str) -> list[list[str]]:
    rc, out = trino(sql)
    if rc != 0 or not out:
        return []
    return [line.split("\t") for line in out.splitlines()]


def apply_sqlmesh(restate: bool = False) -> tuple[int, str]:
    """跑一次 SQLMesh。restate=True 时强制重算 bronze。

    为什么需要 restate：bronze 是 FULL 模型，上游 raw 是 **EXTERNAL** 表。
    SQLMesh 的 state 只记得「模型文件有没有变」「自己的 cron 到点没有」，
    看不见外部表里的内容变化 —— 所以 raw 进了新数据，plan --auto-apply 会说
    "No changes to plan"，一行都不刷。
    这不是缺陷：它让「什么时候重算」变成显式决策，而不是赌它自动跑。
    真正的自动触发属于编排层（Dagster 的 asset 依赖），那是后面的事。
    """
    cmd = [str(SQLMESH), "plan", "prod", "--auto-apply", "--no-prompts"]
    if restate:
        cmd += ["--restate-model", "bronze.doc_asset"]
    p = subprocess.run(
        cmd,
        cwd=TRANSFORMS,
        capture_output=True,
        text=True,
        timeout=900,
    )
    return p.returncode, (p.stdout + p.stderr)


def upload_same_body(specs: list[Any], stamp: str) -> list[str]:
    """往两个源各塞一份**字节完全相同**的对象，返回 key（给清理用）。

    内容里拌时间戳，保证每次 verify 造出来的是新 asset_id，断言始终盯着「本次新造的」，
    不会因为历史上已经有一条同 id 的记录而假通过。
    """
    fs = fetch.client()
    body = f"# 跨源同内容探针 {stamp}\n\n用于证明 bronze 按 asset_id 去重。\n".encode()
    keys: list[str] = []
    for spec in specs:
        key = f"{spec.root}{stamp}/dup.md"
        fs.pipe(
            key,
            body,
            ContentType="text/markdown",
            # 标题要百分号编码：S3 的自定义元数据只收 ASCII，中文直接塞会被 boto 拒。
            # 解码发生在 gate 那一层，所以 raw 里看到的是中文原文。
            Metadata={"owner": "data-platform@contexta", "title": quote(f"去重探针 {stamp}", safe="")},
        )
        keys.append(key)
    return keys


def main() -> int:
    print("=" * 62)
    print("G1 薄切下游 DoD：raw → SQLMesh → bronze → Trino")

    # ---------- ⓪ 预检 ----------
    print("\n⓪ 预检")
    if not SQLMESH.exists():
        print(f"  [FATAL] 找不到 {SQLMESH}，先 make env")
        return 3
    if scalar("SELECT 1") != "1":
        print("  [FATAL] Trino 连不上，先 make up")
        return 3
    if scalar(f"SELECT count(*) FROM {RAW}") is None:
        print(f"  [FATAL] {RAW} 读不到，先 make raw")
        return 3
    check("SQLMesh CLI 在、Trino 连得上、raw 读得到", True)

    # ---------- ① 数据到达 → 触发重算 ----------
    # 这一步是 DoD 的一部分，不是准备工作：它证明了「不触发就不会更新」这条事实，
    # 而触发之后才谈得上校验口径。顺序反过来（先断言后刷新）会得到一个必然失败的假断言。
    print("\n① 数据到达后触发一次 transform")
    rc, out = apply_sqlmesh(restate=True)
    if rc != 0:
        print(f"  [FATAL] transform 失败：\n{out[-1500:]}")
        return 5
    check("transform 跑通（raw 有新数据 → 显式重算 bronze）", True)

    # ---------- ② 对外是稳定名字 ----------
    print("\n② bronze 对外是稳定的名字")
    kinds = dict(
        (name, kind)
        for name, kind in rows(
            "SELECT table_name, table_type FROM iceberg.information_schema.tables "
            f"WHERE table_schema = 'bronze'"
        )
    )
    check(
        "bronze.doc_asset 存在且是 VIEW（下游只认这个名字）",
        kinds.get("doc_asset") == "VIEW",
        f"实际 {kinds.get('doc_asset')}；若变成 BASE TABLE，说明 SQLMesh 的布局变了，回读本脚本头部的说明",
    )
    phys = rows(
        "SELECT table_name, table_type FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{PHYSICAL_SCHEMA}'"
    )
    check(
        f"物理表在 {PHYSICAL_SCHEMA} 里，且是带版本号的 BASE TABLE",
        len(phys) >= 1 and all(k == "BASE TABLE" for _, k in phys),
        f"{[n for n, _ in phys]}（名字里的数字是快照版本，不是时间戳）",
    )

    cols = {
        name.lower()
        for name, _ in rows(
            "SELECT column_name, data_type FROM iceberg.information_schema.columns "
            "WHERE table_schema = 'bronze' AND table_name = 'doc_asset'"
        )
    }
    expect = {f.name for f in RAW_TABLES["doc_asset"].schema.fields}
    check(
        "列与 raw 对齐（14 列，名字一个不差）",
        cols == expect,
        f"缺 {sorted(expect - cols)}，多 {sorted(cols - expect)}" if cols != expect else f"{len(cols)} 列",
    )
    types = dict(
        (name.lower(), typ)
        for name, typ in rows(
            "SELECT column_name, data_type FROM iceberg.information_schema.columns "
            "WHERE table_schema = 'bronze' AND table_name = 'doc_asset'"
        )
    )
    check(
        "关键类型没有被隐式降级",
        types.get("object_size_bytes") == "bigint" and "timestamp" in types.get("ingested_at", ""),
        f"object_size_bytes={types.get('object_size_bytes')}, ingested_at={types.get('ingested_at')}",
    )

    # ---------- ② 口径 ----------
    print("\n③ 口径：bronze 的 asset 集合 == raw 的 distinct asset 集合")
    got = scalar(f"SELECT count(*) FROM {BRONZE}")
    want = scalar(f"SELECT count(DISTINCT asset_id) FROM {RAW}")
    check("行数等于 raw 里不同 asset_id 的个数", got == want, f"bronze={got} raw_distinct={want}")

    missing = scalar(
        f"SELECT count(*) FROM (SELECT DISTINCT asset_id FROM {RAW} "
        f"EXCEPT SELECT asset_id FROM {BRONZE})"
    )
    check("raw 里的每个 asset 都在 bronze 里（不是只对齐了个数）", missing == "0", f"缺 {missing} 个")

    # ---------- ③ 唯一性 ----------
    print("\n④ bronze 里一个 asset 只有一行")
    dup = scalar(f"SELECT count(*) - count(DISTINCT asset_id) FROM {BRONZE}")
    check("无重复 asset_id", dup == "0", f"重复 {dup} 行" if dup != "0" else "")

    # ---------- ④ 去重真的在工作（造跨源同内容） ----------
    print("\n⑤ 去重真的在工作：同内容进两个源")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    batch = datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%MZ")
    spec_a, spec_b = registry.load(DUP_SOURCE_A), registry.load(DUP_SOURCE_B)
    keys: list[str] = []
    try:
        keys = upload_same_body([spec_a, spec_b], stamp)
        print(f"  两个源各塞一份同字节对象（{stamp}）")

        for spec in (spec_a, spec_b):
            code = runner.run(spec.source_id, batch_id=batch, ignore_cursor=True)
            if code != 0:
                print(f"  [FATAL] {spec.source_id} 接入失败，退出码 {code}")
                return 5

        hash_before = current_commit()
        rc, out = apply_sqlmesh(restate=True)
        if rc != 0:
            print(f"  [FATAL] sqlmesh plan 失败：\n{out[-1500:]}")
            return 5
        hash_after = current_commit()

        # asset_id 由内容指纹派生 → 同字节必然同 id，从 raw 里把它查出来
        # 按 object_uri 定位，不按 title：uri 里带着本次的时间戳目录，定位不会撞上历史数据
        target = scalar(
            f"SELECT asset_id FROM {RAW} WHERE object_uri LIKE '%{stamp}%' LIMIT 1"
        )
        if not target:
            check("能在 raw 里定位到刚造的那份内容", False, "查不到，说明接入没落盘")
        else:
            raw_rows = scalar(f"SELECT count(*) FROM {RAW} WHERE asset_id = '{target}'")
            raw_srcs = scalar(f"SELECT count(DISTINCT source_id) FROM {RAW} WHERE asset_id = '{target}'")
            check(
                "raw 里同一个 asset_id 出现了两次、来自两个源（样本造对了）",
                raw_rows == "2" and raw_srcs == "2",
                f"raw 行数={raw_rows} 源数={raw_srcs}",
            )
            b_rows = scalar(f"SELECT count(*) FROM {BRONZE} WHERE asset_id = '{target}'")
            check("bronze 里只剩一行（去重生效）", b_rows == "1", f"实际 {b_rows} 行")
            latest = scalar(
                f"SELECT max(ingested_at) FROM {RAW} WHERE asset_id = '{target}'"
            )
            b_time = scalar(f"SELECT ingested_at FROM {BRONZE} WHERE asset_id = '{target}'")
            check(
                "留下的那行是最近一次接入的（按 ingested_at 取最新）",
                b_time is not None and latest is not None and b_time == latest,
                f"bronze={b_time} raw_max={latest}",
            )
        check(
            "这次 apply 推进了 Nessie 的 main（bronze 写入真的落库了）",
            hash_before != hash_after,
            f"{hash_before[:12]} → {hash_after[:12]}",
        )
    finally:
        for k in keys:
            try:
                fetch.client().rm(k)
            except Exception as e:  # noqa: BLE001
                print(f"  [warn] 清理 {k} 失败：{type(e).__name__}")

    # ---------- ⑤ 状态库在记事（无改动不动库） ----------
    print("\n⑥ 没有改动时，SQLMesh 不该重刷")
    before = current_commit()
    n_before = scalar(f"SELECT count(*) FROM {BRONZE}")
    rc, out = apply_sqlmesh()
    after = current_commit()
    n_after = scalar(f"SELECT count(*) FROM {BRONZE}")
    check("第二次 apply 正常退出", rc == 0, "" if rc == 0 else out[-600:])
    check(
        "Nessie main 没动（state 记住了「无事可做」）",
        before == after,
        f"{before[:12]} → {after[:12]}；若变了，说明状态库没起作用，每次都在全量重刷",
    )
    check("行数不变", n_before == n_after, f"{n_before} → {n_after}")

    # ---------- 收尾 ----------
    failed = [r for r in results if not r[1]]
    print("\n" + "=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        return 4
    print("薄切下游成立：raw 有数据、bronze 去重正确、Trino/下游按稳定名读得到、无改动不重刷。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
