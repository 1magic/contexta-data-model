"""mig 层的表定义：**Spark 清洗作业的出口**。这里同样是「结构的唯一真相」。

谁写：data-model 的 Spark 作业（`python -m mig.clean_doc_asset`），由 Dagster asset 触发。
谁读：SQLMesh —— 在 `transforms/external_models.yaml` 里声明只读，接下下游 DAG。
      **SQLMesh 看不见这张表的内容变化**（EXTERNAL 不执行查询），
      所以「有新数据了」这个信号必须由编排层显式传（`--restate-model`）。
      这正是 Dagster 存在于这条链上的理由，不是冗余。

为什么单独一个 schema，而不是写进 bronze：
  bronze / silver 归 SQLMesh 管（网关 = Trino，kind FULL / INCREMENTAL）。
  Spark 作业写进 bronze 就成了「同一张表两个写入者」—— infra/ROADMAP §4 的红线。
  名字上把写入者分开，谁写哪张表不用查文档、也不用猜。同理，反方向也不许：
  不许给 mig 层的表加 SQLMesh 的 kind，那会让两个引擎写同一张表。

列与分区**逐项照抄 `raw.doc_asset`**，刻意的，不是偷懒：
  本层第一个作业只做「append-only 收成一 asset 一行」这一件清洗，不改结构
  （改名、拼业务字段、算指标都是 silver 的事，不该在这一层发生）。
  结构一致才能拿 `bronze.doc_asset` 对拍 —— **对拍是这条链路唯一的正确性证据**。
  没有它，作业跑绿只证明「写进去了」，证明不了「写得对」，
  而那正是 SQLMesh Spark 网关那次踩的坑：跑绿、有表、0 行。

复用 `RAW_TABLES["doc_asset"]` 的 schema 对象而不是重写 14 行，是因为重复的
结构定义一定会漂移，而列名漂移的表现是「对拍差几行」，查起来极贵。

用法：
    python -m lakehouse.mig_tables ensure   # 建 namespace + 建表（幂等）
    python -m lakehouse.mig_tables list     # 打出所有定义
"""

from __future__ import annotations

import sys
from dataclasses import dataclass

from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema

from lakehouse.catalog import catalog
from lakehouse.raw_tables import RAW_TABLES

NAMESPACE = "mig"


@dataclass(frozen=True)
class MigTable:
    name: str
    schema: Schema
    # 复用上游同类表的分区 spec 时，schema 必须也一并复用 —— 分区字段是按
    # field_id 引用的，换了 schema 而 spec 没换，会指到别的列上（且不报错）。
    spec: PartitionSpec | None
    comment: str
    written_by: str


def _doc_asset() -> MigTable:
    """Spark 版 `bronze.doc_asset`：按 (source_id, asset_id) 取最新一次接入。

    对拍对象就是 `bronze.doc_asset`。两者应该在同样的输入上给出同样的行，
    差一行都说明清洗逻辑迁移得不对。
    """
    raw = RAW_TABLES["doc_asset"]
    return MigTable(
        name="doc_asset",
        schema=raw.schema,
        spec=raw.spec,
        comment=(
            "当前有效的文档资产（Spark 清洗作业产出）。"
            "写入者=data-model 的 mig 作业；读者=SQLMesh（EXTERNAL 只读）。"
        ),
        written_by="mig.clean_doc_asset",
    )


MIG_TABLES: dict[str, MigTable] = {
    "doc_asset": _doc_asset(),
}


def ensure_all(namespace: str = NAMESPACE) -> list[str]:
    cat = catalog()
    cat.create_namespace_if_not_exists(namespace)
    created: list[str] = []
    for table in MIG_TABLES.values():
        ident = (namespace, table.name)
        if cat.table_exists(ident):
            print(f"  [exists] {namespace}.{table.name}")
            continue
        cat.create_table(
            ident,
            schema=table.schema,
            partition_spec=table.spec,
            properties={
                "comment": table.comment,
                "contexta.owner": "data-model@contexta",
                # 写进表属性，是为了让「这张表谁写」在 Iceberg 元数据里就答得出来，
                # 而不是必须翻到 external_models.yaml 去看。
                "contexta.written_by": table.written_by,
            },
        )
        print(f"  [create] {namespace}.{table.name}")
        created.append(table.name)
    return created


def main(argv: list[str]) -> int:
    cmd = argv[1] if len(argv) > 1 else "list"
    if cmd == "ensure":
        print(f"namespace = {NAMESPACE}")
        created = ensure_all()
        print(f"完成：新建 {len(created)} 张，其余已存在。")
        return 0
    if cmd == "list":
        for t in MIG_TABLES.values():
            print(f"{NAMESPACE}.{t.name}  ← 写入者 {t.written_by}")
            print(f"  字段 {len(t.schema.fields)} 个，分区 {t.spec or '（无）'}")
        return 0
    print("用法：python -m lakehouse.mig_tables [ensure|list]")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
