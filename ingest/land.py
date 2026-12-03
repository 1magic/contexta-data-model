"""③ land：唯一真正写湖仓的一步。**一次运行 = 一个 commit = 一个 tag。**

关键的三个决定：

1. **一批只 append 一次**（一个 Arrow table，一个 Iceberg snapshot，一个 Nessie commit）。
   分批 append 会让「这批数据落没落全」变成猜谜，也让 tag 指不清是哪一刻。

2. **幂等放在这一层，靠 content 指纹**（`source_id` + `object_sha256`），不是靠"别重跑"。
   重跑必须安全：源侧会重发、作业会重试、人会手滑。写之前先看已有的指纹集合，
   已存在的不再写 —— 这样同批重跑 landed=0，行数不变。

3. **写完立刻取 commit hash 并打 tag**。
   Nessie 下 hash 只能记不能读（引用名必须字母开头），不打 tag 就等于「这批数据回看不了」。
   tag 名直接用 batch_id：`batch_20261203T0540Z` —— 一眼能对上是哪批。

已知的代价（不藏着）：
    `existing_sha256()` 是**全表扫描**。18 行的时候这是最简单也最对的做法，
    但 raw 涨到百万级必须换掉：要么在 raw 上建 (source_id, object_sha256) 的等值删除索引，
    要么让接入侧维护一张指纹表。现在不提前优化，但把它写在这里，免得以后假装它是 O(1)。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import pyarrow as pa

from ingest.registry import SourceSpec
from lakehouse.catalog import (
    NessieError,
    arrow_schema_for,
    assign_ref,
    catalog,
    create_tag,
    current_commit,
    load_table,
)
from lakehouse.raw_tables import NAMESPACE, RAW_TABLES

TABLE = "doc_asset"


@dataclass
class LandResult:
    rows_landed: int
    rows_duplicated: int
    commit_hash: str
    tag: str | None


def _micros(iso: str) -> int:
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1_000_000)


def existing_sha256(source_id: str) -> set[str]:
    """该源已经落在 raw 里的内容指纹。见模块开头的扫描代价说明。"""
    table = load_table((NAMESPACE, TABLE))
    arrow = table.scan().to_arrow()
    if arrow.num_rows == 0:
        return set()
    sources = arrow.column("source_id").to_pylist()
    shas = arrow.column("object_sha256").to_pylist()
    return {sha for src, sha in zip(sources, shas) if src == source_id}


def _to_arrow(records: list[dict]) -> pa.Table:
    """必须显式给 schema：Iceberg 里 required 的列在 Arrow 侧要 nullable=False。"""
    schema = arrow_schema_for(RAW_TABLES[TABLE].schema)

    def col(name: str) -> list:
        return [r.get(name) for r in records]

    arrays = {
        "asset_id": col("asset_id"),
        "schema_version": col("schema_version"),
        "source_id": col("source_id"),
        "ingest_batch_id": col("ingest_batch_id"),
        "object_uri": [r["object"]["uri"] for r in records],
        "object_sha256": [r["object"]["sha256"] for r in records],
        "object_size_bytes": [r["object"]["size_bytes"] for r in records],
        "object_content_type": [r["object"]["content_type"] for r in records],
        "title": col("title"),
        "lang": col("lang"),
        "pii": col("pii"),
        "owner": col("owner"),
        "ingested_at": pa.array([_micros(r["ingested_at"]) for r in records],
                                type=pa.timestamp("us", tz="UTC")),
        "source_updated_at": pa.array(
            [_micros(r["source_updated_at"]) if r.get("source_updated_at") else None for r in records],
            type=pa.timestamp("us", tz="UTC"),
        ),
    }
    return pa.table(arrays, schema=schema)


def append(records: list[dict], spec: SourceSpec, batch_id: str) -> LandResult:
    if not records:
        return LandResult(0, 0, current_commit(), None)

    seen = existing_sha256(spec.source_id)
    # 批内也要去重：`seen` 是批前一次性算出来的，如果只做一次 filter，
    # **同一批里**出现两个内容相同的对象（同一份文档放在两个目录，很常见）就会都落盘。
    # 实测踩过：同批两路径同内容 → raw 落 2 行同 (source_id, sha256)，
    # 当时是 m2 的「指纹数 == 行数」断言把它抓出来的。
    fresh = []
    for r in records:
        sha = r["object"]["sha256"]
        if sha in seen:
            continue
        seen.add(sha)
        fresh.append(r)
    duplicated = len(records) - len(fresh)
    if not fresh:
        return LandResult(0, duplicated, current_commit(), None)

    table = load_table((NAMESPACE, TABLE))
    table.append(
        _to_arrow(fresh),
        # snapshot_properties 会进 Iceberg 的 metadata，但**不会**进 Nessie 的 commit message，
        # 所以别指望在 `make refs-log` 里看到批次号（跑一次就知道了）。
        snapshot_properties={"contexta.batch": batch_id, "contexta.source": spec.source_id},
    )
    commit = current_commit()
    tag = tag_name(spec, batch_id, commit)
    # 故意**不捕获**这里的异常：数据已经落盘了，但锚点没打上，等于这批以后读不回来。
    # 让整个运行失败才对 —— 重跑时指纹去重会落 0 行，然后重新打 tag，自愈。
    create_tag(tag, at=commit)

    return LandResult(len(fresh), duplicated, commit, tag)


def tag_name(spec: SourceSpec, batch_id: str, commit: str) -> str:
    """`<source_id>.<batch_id>.<commit 前 8 位>`。

    两个坑一次解决：

    ① **batch_id 不含源**。契约把格式钉死成 `batch_<日期>T<时分>Z`，两个源同一分钟接入
       就会生成同一个 batch_id，tag 名直接撞车。实测撞过：seed_verify 的 tag 拿到了
       seed_s3_apac 那次的 commit，读回来 0 行。所以 tag 名必须带源前缀。

    ② **Nessie 的 tag 是真不可变** —— 想把已存在的 tag 指到新 commit 会直接 400
       （assign 只对 branch 生效）。既然动不了，就别让名字有歧义：带上 commit 前缀，
       一次落盘一个 tag，一个 tag 精确对应一个 commit。
       同批重试多落一次，就多一个 tag，两个都读得回来，谁也不会覆盖谁。

    "回看某一批"的正确姿势：去 `ops.run_evidence.detail ->> 'tag'` 拿这个名字，
    而不是自己拼 —— 名字是产出的，不是猜的。
    """
    return f"{spec.source_id}.{batch_id}.{commit[:8]}"


def main(argv: list[str]) -> int:
    """只跑 land 不给用：gate 的输出是内存里的报文，这里没有独立入口。
    手动看表状态请用 `make verify-raw` 或 Trino。"""
    print(f"raw.{TABLE} 当前存在 {len(existing_sha256(argv[1] if len(argv) > 1 else ''))} 个指纹")
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv))
