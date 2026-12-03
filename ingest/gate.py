"""② gate：拿契约当门禁。**过了才允许谈落盘。**

这一阶段只做两件事，但两件都不能省：

  ① 把「源上的对象」翻译成契约规定的报文形状（八件套）；
  ② 拿 JSON Schema 逐条校验，坏的就地判死，**并把失败字段路径写进 gov.contract_violation**。

一个容易做错的细节：`owner` / `pii` 这类字段**不许给隐式缺省**。
    owner 必须由源侧逐个声明（每份文档归谁，只有源知道）；
    pii 允许源级策略（整个源同一敏感级别是常见的），但那条策略必须显式写在 YAML 的
    defaults 里 —— 写出来才是决策，藏在代码里的 `or "low"` 只是运气。
    「漏标按 high 处理」是消费侧的兜底，不是这里的默认值。

另一个细节：`content_type` 取 S3 的 Content-Type 头（事实），不取源侧元数据里的声明（说法）。
    事实和说法不一致的时候，事实优先 —— 这份对象到底是不是 PDF，字节说了算。
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from urllib.parse import unquote

from jsonschema import Draft202012Validator, FormatChecker

from ingest.fetch import FetchedObject
from ingest.registry import SourceSpec

DATA_MODEL = Path(__file__).resolve().parents[1]
CONTRACTS_DIR = DATA_MODEL / "contracts" / "data"


@dataclass(frozen=True)
class Violation:
    asset_ref: str
    failed_field: str
    message: str


@dataclass
class GateOutcome:
    accepted: list[dict] = field(default_factory=list)
    rejected: list[Violation] = field(default_factory=list)


def iso_utc(dt: datetime) -> str:
    """契约里所有时间都要求 UTC + Z，且不带微秒（不然两个序列化实现会产出两种字符串）。"""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@lru_cache(maxsize=4)
def validator(contract_name: str) -> Draft202012Validator:
    path = CONTRACTS_DIR / f"{contract_name}.schema.json"
    if not path.exists():
        raise FileNotFoundError(f"找不到契约：{path}")
    schema = json.loads(path.read_text())
    # FormatChecker 必须显式传：jsonschema 默认**不校验** format，
    # 不传的话 date-time 写错也能过，等于这条约束白写。
    return Draft202012Validator(schema, format_checker=FormatChecker())


def _field_of(error) -> str:
    """把 jsonschema 的 error 变成「字段路径」—— 契约违规表里存的是路径，不是整份报文。"""
    path = ".".join(str(p) for p in error.absolute_path)
    if error.validator == "required":
        matched = re.search(r"'([^']+)'", error.message)
        name = matched.group(1) if matched else "?"
        return f"{path}.{name}".lstrip(".")
    return path or "<root>"


def build_record(
    obj: FetchedObject,
    spec: SourceSpec,
    batch_id: str,
    ingested_at: datetime,
) -> dict:
    """把源对象翻译成 doc_asset 契约报文。

    只放契约里有的键（`additionalProperties: false`），缺的键直接不放 ——
    让「缺字段」由 schema 的 required 报出来，而不是被我们填空成 None 蒙过去。
    """
    owner = obj.meta.get("owner") or spec.defaults.get("owner")
    pii = obj.meta.get("pii") or spec.defaults.get("pii")
    lang = obj.meta.get("lang") or spec.defaults.get("lang")
    # S3 自定义元数据只能是 ASCII，中文标题在源侧一定是百分号编码过的 —— 这里解回来。
    # 顺带说明：这条链路里「源侧怎么写」和「契约要什么」不是同一件事，翻译发生在 gate。
    title = unquote(obj.meta["title"]) if obj.meta.get("title") else None

    record: dict = {
        "schema_version": spec.contract_version,
        # 内容指纹派生 id：同一份文件重复接入必须得到同一个 id，这样「重复接入」是幂等的
        "asset_id": f"doc_{obj.sha256[:16]}",
        "source_id": spec.source_id,
        "ingest_batch_id": batch_id,
        "object": {
            "uri": obj.uri,
            "sha256": obj.sha256,
            "size_bytes": obj.size,
            "content_type": obj.content_type,
        },
        "ingested_at": iso_utc(ingested_at),
    }
    if title:
        record["title"] = title
    if lang:
        record["lang"] = lang
    if pii:
        record["pii"] = pii
    if owner:
        record["owner"] = owner
    if obj.last_modified:
        record["source_updated_at"] = iso_utc(obj.last_modified)
    return record


def decide(objects: list[FetchedObject], spec: SourceSpec, batch_id: str) -> GateOutcome:
    """批量判定。一次运行内 ingested_at 取同一个值 —— 这批就是这一刻接进来的。"""
    now = datetime.now(timezone.utc).replace(microsecond=0)
    check = validator(spec.contract_name)
    outcome = GateOutcome()

    for obj in objects:
        record = build_record(obj, spec, batch_id, now)
        errors = sorted(
            check.iter_errors(record),
            key=lambda e: (".".join(str(p) for p in e.absolute_path), e.message),
        )
        if errors:
            first = errors[0]
            outcome.rejected.append(
                Violation(
                    asset_ref=record.get("object", {}).get("uri", obj.uri),
                    failed_field=_field_of(first),
                    message=first.message,
                )
            )
        else:
            outcome.accepted.append(record)
    return outcome


def main(argv: list[str]) -> int:
    from ingest import fetch
    from ingest.registry import load

    if len(argv) < 2:
        print("用法：python -m ingest.gate <source_id> [batch_id]")
        return 1
    spec = load(argv[1])
    batch_id = argv[2] if len(argv) > 2 else f"batch_{datetime.now(timezone.utc):%Y%m%dT%H%MZ}"
    outcome = decide(fetch.discover(spec), spec, batch_id)
    print(f"过门 {len(outcome.accepted)} 条，拒 {len(outcome.rejected)} 条")
    for v in outcome.rejected:
        print(f"  REJECT  {v.failed_field:24} {v.message[:80]}")
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv))
