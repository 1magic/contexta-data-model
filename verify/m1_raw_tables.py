"""DoD：raw 层是否真的成立。

「能建表」不算成立。这张表要证明四件事，少一件都不算：

  ① 结构对      —— raw.doc_asset 的字段数、必填列、分区键与定义一致
  ② 写得进去    —— 追加后行数正确、数据真的进了对象存储
  ③ 有版本      —— 版本锚点是 Nessie 的 commit/ref，**不是 Iceberg snapshot**
  ④ 别人读得到  —— Trino 立即可读同一张表且行数一致（跨引擎）

④ 是最容易被跳过、也最关键的一条：PyIceberg 写进去只有 PyIceberg 能看见，
那就等于没有湖仓。Trino 读到 = 这份数据「对外成立」。

③ 的说明（重要，别当 bug 修）：
    Nessie 的 Iceberg REST catalog **只返回当前快照**，表的历史在 Nessie 自己的
    commit log 里。这是设计，不是缺陷（官方文档 «Time travel with Iceberg REST»）。
    所以「按 snapshot_id 回放」这条路在 Nessie 下**不存在**，回放的单位只能是
    Nessie 的 branch / tag（REST 前缀），或记录 commit hash。
    这里用一条断言把这个语义**钉住**：哪天换了 catalog 真出现多个快照，这条会 FAIL，
    提醒你「时间旅行的实现方式变了，去重审锚点设计」。

写入验证跑在 raw.doc_asset_verify 上，不污染真表；跑完删掉，可重复执行。

退出码：
  0  全过
  3  连不上（容器没起 / endpoint 配错）
  4  结构不符（raw_tables.py 被改了但没 ensure，或者表被手改过）
  5  写入或读回失败
"""

from __future__ import annotations

import json
import subprocess
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa

DATA_MODEL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DATA_MODEL))

from lakehouse.catalog import arrow_schema_for, catalog, config, load_table  # noqa: E402
from lakehouse.raw_tables import NAMESPACE, RAW_TABLES  # noqa: E402

COMPOSE = DATA_MODEL.parent / "data-platform" / "infra" / "docker-compose.yml"
VERIFY_NAME = "doc_asset_verify"
NESSIE_API = "http://localhost:19120/api/v1"

results: list[tuple[str, bool, str]] = []


def nessie_hash(branch: str = "main") -> str:
    """当前 Nessie 分支的 commit hash —— Nessie 下这才是真正的「版本锚点」。"""
    with urllib.request.urlopen(f"{NESSIE_API}/trees/tree/{branch}", timeout=10) as resp:
        return json.loads(resp.read())["hash"]


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def trino(sql: str) -> tuple[int, str]:
    proc = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "exec", "-T", "trino",
         "trino", "--execute", sql, "--output-format", "TSV"],
        capture_output=True, text=True,
    )
    return proc.returncode, (proc.stdout + proc.stderr).strip()


def sample_batch(day: int, count: int, batch_tag: str) -> pa.Table:
    """造 count 行测试数据。asset_id 带批次标记，方便在 MinIO/Trino 里认出来。

    必须显式传 schema：`pa.table({...})` 默认全部列 nullable，
    而 Iceberg 里 required 的列要求 Arrow 侧 nullable=False，否则 append 直接报
    "Mismatch in fields"。arrow_schema_for() 就是干这个的。
    """
    ts = datetime(2026, 12, day, 2, 0, tzinfo=timezone.utc).timestamp()
    micros = int(ts * 1_000_000)
    schema = arrow_schema_for(RAW_TABLES["doc_asset"].schema)
    return pa.table(
        {
            "asset_id": [f"doc_{batch_tag}{i:014d}" for i in range(count)],
            "schema_version": ["1.0.0"] * count,
            "source_id": ["seed_s3_apac"] * count,
            "ingest_batch_id": [f"batch_202612{day:02d}T0200Z"] * count,
            "object_uri": [f"s3://contexta/seed_s3_apac/2026-12-{day:02d}/{i:064d}" for i in range(count)],
            "object_sha256": [f"{i:064d}" for i in range(count)],
            "object_size_bytes": [1024] * count,
            "object_content_type": ["application/pdf"] * count,
            "title": [f"验证样本 {i}" for i in range(count)],
            "lang": ["zh"] * count,
            "pii": ["low"] * count,
            "owner": ["data-platform@contexta"] * count,
            "ingested_at": pa.array([micros] * count, type=pa.timestamp("us", tz="UTC")),
            "source_updated_at": pa.array([micros] * count, type=pa.timestamp("us", tz="UTC")),
        },
        schema=schema,
    )


def main() -> int:
    print(f"湖仓: {config().catalog_uri}  warehouse={config().warehouse}\n")

    try:
        cat = catalog()
        cat.list_namespaces()
    except Exception as e:  # noqa: BLE001 - 这里就是要抓住一切连不上的情况
        print(f"[FATAL] 连不上 catalog：{type(e).__name__}: {str(e)[:300]}")
        print("        先 `make up`，再看 `make health`。")
        return 3

    spec = RAW_TABLES["doc_asset"]

    # ---------- ① 结构 ----------
    print("① raw.doc_asset 结构")
    try:
        real = load_table((NAMESPACE, "doc_asset"))
    except Exception as e:  # noqa: BLE001
        print(f"  [FATAL] 表不存在：{str(e)[:200]}")
        print("        先跑 `make raw`（python -m lakehouse.raw_tables ensure）。")
        return 4

    got_fields = {f.name for f in real.schema().fields}
    want_fields = {f.name for f in spec.schema.fields}
    check(
        "字段集合与定义一致",
        got_fields == want_fields,
        f"多了 {sorted(got_fields - want_fields)} 少了 {sorted(want_fields - got_fields)}"
        if got_fields != want_fields
        else f"{len(got_fields)} 个字段",
    )
    required_now = {f.name for f in real.schema().fields if f.required}
    required_def = {f.name for f in spec.schema.fields if f.required}
    check("必填列与定义一致", required_now == required_def, f"{len(required_now)} 个必填")

    part = real.spec()
    part_desc = ", ".join(f"{p.name}:{p.transform}" for p in part.fields)
    check(
        "分区键 = days(ingested_at)",
        len(part.fields) == 1
        and part.fields[0].name == "ingested_day"
        and str(part.fields[0].transform) == "day",
        part_desc,
    )
    print()

    # ---------- ②③ 写入 + 时间旅行（在 verify 表上做） ----------
    print(f"② 写入 raw.{VERIFY_NAME}（不污染真表）")
    if cat.table_exists((NAMESPACE, VERIFY_NAME)):
        cat.drop_table((NAMESPACE, VERIFY_NAME))
    cat.create_table(
        (NAMESPACE, VERIFY_NAME),
        schema=spec.schema,
        partition_spec=spec.spec,
        properties={"comment": "DoD 验证用，随建随删"},
    )

    try:
        t = load_table((NAMESPACE, VERIFY_NAME))
        t.append(sample_batch(day=1, count=2, batch_tag="a"), snapshot_properties={"batch": "first"})
        hash_after_first = nessie_hash()

        t = load_table((NAMESPACE, VERIFY_NAME))
        t.append(sample_batch(day=2, count=1, batch_tag="b"), snapshot_properties={"batch": "second"})
        t = load_table((NAMESPACE, VERIFY_NAME))
    except Exception as e:  # noqa: BLE001
        print(f"  [FATAL] 写入失败：{type(e).__name__}: {str(e)[:400]}")
        cat.drop_table((NAMESPACE, VERIFY_NAME))
        return 5

    rows = t.scan().to_arrow().num_rows
    check("两次追加后共 3 行（数据没丢）", rows == 3, f"实际 {rows} 行")

    # ---------- ③ 版本锚点 ----------
    print("\n③ 版本锚点（Nessie 语义）")
    n_snap = len(t.metadata.snapshots)
    check(
        "catalog 只暴露当前快照 —— 这是 Nessie 的语义，不是缺陷",
        n_snap == 1,
        f"实际暴露 {n_snap} 个。若 >1，说明 catalog 行为变了，"
        f"去重审「时间旅行靠 snapshot_id 还是 Nessie ref」这个结论。",
    )
    check("能拿到 Nessie commit hash 作为回查锚点", len(hash_after_first) == 64, hash_after_first[:16] + "…")
    print(
        "        回放方式：Nessie ref（branch/tag）+ REST 前缀，"
        "不是 snapshot_id。当前 main = " + nessie_hash()[:16] + "…"
    )

    # ---------- ④ 跨引擎 ----------
    print("\n④ Trino 能否立即读到")
    code, out = trino(f"SELECT count(*) FROM iceberg.{NAMESPACE}.{VERIFY_NAME}")
    if code != 0:
        check("Trino 读 raw 表", False, out[:300])
    else:
        got = out.strip().splitlines()[-1].strip()
        check("Trino 行数与 PyIceberg 一致", got == "3", f"Trino={got} 期望=3")

    # ---------- 清理 ----------
    cat.drop_table((NAMESPACE, VERIFY_NAME))
    print(f"\n已清理 raw.{VERIFY_NAME}（真表 raw.doc_asset 未被动过）")

    failed = [r for r in results if not r[1]]
    print("=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        return 4 if any("字段" in r[0] or "必填" in r[0] or "分区" in r[0] for r in failed) else 5
    print("raw 层成立：结构对、写得进、有版本锚点、Trino 读得到。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
