"""raw 层的表定义。**这里是 raw 结构的唯一真相**，SQLMesh 的 EXTERNAL 模型只能跟着它走。

为什么现在只有一张表：
    契约是「一次写一个」写出来的，raw 表也一样。`raw_doc_asset` 有契约撑腰
    （contracts/data/doc_asset.schema.json），所以它可以直接建。
    `raw_ticket_event` 的契约还没写——先建表等于先定接口后想清楚，改起来更贵。
    加第二张表的正确顺序：写契约 → 加一条 RAW_TABLES 记录。不需要改任何逻辑代码。

分区键统一用 `days(ingested_at)`（接入时间）而不是源侧业务时间：
    源侧时间会迟到、会补录、还会乱序；接入时间是单调的，回填时按它切分区才对得上。
    业务时间已经在列里（source_updated_at），SQLMesh 那层再拿它做增量窗口。

用法：
    python -m lakehouse.raw_tables ensure     # 建 namespace + 建表（幂等）
    python -m lakehouse.raw_tables list       # 打出所有定义
"""

from __future__ import annotations

import sys
from dataclasses import dataclass

from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import LongType, NestedField, StringType, TimestamptzType

from lakehouse.catalog import catalog

NAMESPACE = "raw"

# 分区字段的 field_id 从 1000 起，避开普通列的 1..N —— 这是 Iceberg 的惯例，
# 混用会导致 schema evolution 时字段 id 冲突。
PARTITION_FIELD_ID_BASE = 1000


@dataclass(frozen=True)
class RawTable:
    name: str
    contract: str
    schema: Schema
    spec: PartitionSpec
    comment: str


def _doc_asset() -> RawTable:
    """对应 contracts/data/doc_asset.schema.json。

    列的顺序和契约一致；嵌套的 object 拍平成 object_* 三列 + uri：
    raw 层不做查询优化，拍平是为了让下游 SQL 少写一次 struct 解包，
    而结构校验在入湖之前已经由契约做过了（门禁阶段）。
    """
    schema = Schema(
        NestedField(1, "asset_id", StringType(), required=True, doc="doc_<16位hex>，由内容指纹派生"),
        NestedField(2, "schema_version", StringType(), required=True, doc="契约版本，如 1.0.0"),
        NestedField(3, "source_id", StringType(), required=True, doc="溯源：来自哪个源"),
        NestedField(4, "ingest_batch_id", StringType(), required=True, doc="溯源：哪一批，按批可回滚"),
        NestedField(5, "object_uri", StringType(), required=True),
        NestedField(6, "object_sha256", StringType(), required=True, doc="内容指纹，也是幂等键的一部分"),
        NestedField(7, "object_size_bytes", LongType(), required=True),
        NestedField(8, "object_content_type", StringType(), required=True),
        NestedField(9, "title", StringType(), required=False),
        NestedField(10, "lang", StringType(), required=True, doc="zh / en / zh_en / other，决定分词策略"),
        NestedField(11, "pii", StringType(), required=True, doc="none / low / high；无默认值，漏标按 high 处理"),
        NestedField(12, "owner", StringType(), required=True, doc="团队标识，不是个人"),
        NestedField(13, "ingested_at", TimestamptzType(), required=True, doc="接入时间（UTC）"),
        NestedField(14, "source_updated_at", TimestamptzType(), required=False, doc="源侧最后修改时间"),
    )
    spec = PartitionSpec(
        PartitionField(
            source_id=13,
            field_id=PARTITION_FIELD_ID_BASE,
            transform=DayTransform(),
            name="ingested_day",
        )
    )
    return RawTable(
        name="doc_asset",
        contract="doc_asset@1.0.0",
        schema=schema,
        spec=spec,
        comment="原始文档资产。写入者=data-model 接入作业；读者=SQLMesh bronze/解析层。",
    )


RAW_TABLES: dict[str, RawTable] = {"doc_asset": _doc_asset()}


def ensure_all(namespace: str = NAMESPACE) -> list[str]:
    cat = catalog()
    cat.create_namespace_if_not_exists(namespace)
    created: list[str] = []
    for table in RAW_TABLES.values():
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
                "contexta.contract": table.contract,
                "contexta.owner": "data-model@contexta",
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
        for t in RAW_TABLES.values():
            print(f"{NAMESPACE}.{t.name}  ← 契约 {t.contract}")
            print(f"  字段 {len(t.schema.fields)} 个，分区 {t.spec}")
        return 0
    print("用法：python -m lakehouse.raw_tables [ensure|list]")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
