"""连湖仓（Iceberg REST catalog）的唯一入口。

所有要碰 Iceberg 的代码都从这里拿 catalog / table，**不要自己 load_catalog**：
下面那两处坑不知道的人一定会再踩一遍。

坑 1｜服务端会改写你的 S3 endpoint
    Nessie 在 load_table 的响应里下发一份 "client config"，里面带着它自己配的
    S3 endpoint（容器内网 `http://minio:9000`）。PyIceberg 的合并顺序是
    `{**表属性, **服务端 config}` —— 服务端优先，所以你在 catalog 属性里写的
    `s3.endpoint` 会被**静默覆盖**，然后宿主机上就报
    "Cannot connect to host minio:9000"。这里在加载后按本进程的网络位置重建 FileIO。

坑 2｜Arrow 侧的 nullable 必须跟 Iceberg 的 required 对齐
    Iceberg 里 `required` 的列，传进来的 Arrow 列必须是 `nullable=False`，
    否则 append 报 "Mismatch in fields: Table field required / Dataframe field optional"。
    而 `schema.as_arrow()` 一律生成 nullable 列，所以不能直接用，要用 arrow_schema_for()。

环境变量（data-model 自己的 .env，不读 data-platform 的文件——两仓不互相依赖）：
    CONTEXTA_CATALOG_URI   默认 http://localhost:19120/iceberg/
    CONTEXTA_WAREHOUSE     默认 s3://contexta/warehouse
    S3_ENDPOINT            默认 http://localhost:9000
    S3_ACCESS_KEY / S3_SECRET_KEY / S3_REGION
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.io import load_file_io
from pyiceberg.schema import Schema
from pyiceberg.table import Table


@dataclass(frozen=True)
class LakehouseConfig:
    catalog_uri: str
    warehouse: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str

    @classmethod
    def from_env(cls) -> "LakehouseConfig":
        return cls(
            catalog_uri=os.environ.get("CONTEXTA_CATALOG_URI", "http://localhost:19120/iceberg/"),
            warehouse=os.environ.get("CONTEXTA_WAREHOUSE", "s3://contexta/warehouse"),
            s3_endpoint=os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
            s3_access_key=os.environ.get("S3_ACCESS_KEY", "minioadmin"),
            s3_secret_key=os.environ.get("S3_SECRET_KEY", "minioadmin"),
            s3_region=os.environ.get("S3_REGION", "us-east-1"),
        )

    def io_properties(self) -> dict[str, str]:
        return {
            "s3.endpoint": self.s3_endpoint,
            "s3.access-key-id": self.s3_access_key,
            "s3.secret-access-key": self.s3_secret_key,
            "s3.region": self.s3_region,
            "s3.path-style-access": "true",
        }


@lru_cache(maxsize=1)
def config() -> LakehouseConfig:
    return LakehouseConfig.from_env()


@lru_cache(maxsize=1)
def catalog() -> Catalog:
    cfg = config()
    return load_catalog(
        "contexta",
        type="rest",
        uri=cfg.catalog_uri,
        warehouse=cfg.warehouse,
        **cfg.io_properties(),
    )


def load_table(identifier: str | tuple[str, ...]) -> Table:
    """加载表，并把 FileIO 换成本进程真正能连到的那一个（见模块开头坑 1）。"""
    ident = (identifier,) if isinstance(identifier, str) else identifier
    table = catalog().load_table(ident)
    cfg = config()
    # Nessie 下发的 config 覆盖了 endpoint，这里重新按本地网络位置组一份。
    io = load_file_io({**table.metadata.properties, **cfg.io_properties()}, table.metadata_location)
    return Table(
        identifier=ident,
        metadata=table.metadata,
        metadata_location=table.metadata_location,
        io=io,
        catalog=table.catalog,
        config={},
    )


def arrow_schema_for(schema: Schema) -> pa.Schema:
    """按 Iceberg 的 required 生成 Arrow schema（见模块开头坑 2）。"""
    arrow = schema.as_arrow()
    nullable = {f.name: not f.required for f in schema.fields}
    return pa.schema([pa.field(f.name, f.type, nullable=nullable[f.name]) for f in arrow])
