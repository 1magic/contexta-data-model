"""源注册表：`sources/*.yaml` → SourceSpec。

为什么要有这一层（而不是把 bucket/prefix 写进代码）：
    加第二个源的正确成本应该是「写一个 YAML + 跑一次」，不是「改代码 + 测试 + 发版」。
    这也是 data-model 里唯一允许「配置驱动」的地方 —— 契约、raw 表结构仍然是代码。

刻意不放的东西：
    · endpoint / access key —— 那些是环境，不是源属性。换环境（本地 MinIO → 真 S3）
      不该改源定义，否则同一份 YAML 在两个环境里含义不同，最容易被误会。
    · owner / pii 的缺省 —— owner 必须源侧逐个声明（没声明就是坏数据）。
      pii 可以在源级给策略（整个源都是同一敏感级别是常见的），但必须显式写在 defaults 里。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import yaml

SOURCES_DIR = Path(__file__).resolve().parents[1] / "sources"


class SourceSpecError(ValueError):
    """注册表写错了。这条错误要一眼看出是 YAML 的问题，不是代码的问题。"""


@dataclass(frozen=True)
class SourceSpec:
    source_id: str
    contract: str
    bucket: str
    prefix: str
    defaults: dict[str, str] = field(default_factory=dict)
    display_name: str = ""
    notes: str = ""

    @property
    def contract_name(self) -> str:
        return self.contract.split("@", 1)[0]

    @property
    def contract_version(self) -> str:
        return self.contract.split("@", 1)[1]

    @property
    def root(self) -> str:
        """s3fs 用的路径：`bucket/prefix/`。prefix 允许为空（= 整个桶）。"""
        prefix = self.prefix.strip("/")
        return f"{self.bucket}/{prefix}/" if prefix else f"{self.bucket}/"


def _require(data: dict, path: str) -> str:
    node: object = data
    for part in path.split("."):
        if not isinstance(node, dict) or part not in node:
            raise SourceSpecError(f"注册表缺字段 {path}")
        node = node[part]
    return str(node)


def load(source_id: str) -> SourceSpec:
    path = SOURCES_DIR / f"{source_id}.yaml"
    if not path.exists():
        known = ", ".join(list_sources()) or "(空)"
        raise SourceSpecError(f"没有这个源：{source_id}；已知源：{known}")

    data = yaml.safe_load(path.read_text()) or {}
    if data.get("source_id") != source_id:
        raise SourceSpecError(
            f"{path.name} 里的 source_id（{data.get('source_id')}）跟文件名不一致 —— "
            f"两处必须同名，否则溯源时会找错源"
        )

    contract = _require(data, "contract")
    if "@" not in contract:
        raise SourceSpecError(f"contract 要写成 name@version，现在是 {contract!r}")

    return SourceSpec(
        source_id=source_id,
        contract=contract,
        bucket=_require(data, "s3.bucket"),
        prefix=_require(data, "s3.prefix"),
        defaults={str(k): str(v) for k, v in (data.get("defaults") or {}).items()},
        display_name=str(data.get("display_name") or ""),
        notes=str(data.get("notes") or ""),
    )


def list_sources() -> list[str]:
    if not SOURCES_DIR.exists():
        return []
    return sorted(p.stem for p in SOURCES_DIR.glob("*.yaml"))


def main(argv: list[str]) -> int:
    cmd = argv[1] if len(argv) > 1 else "list"
    if cmd == "list":
        for sid in list_sources():
            spec = load(sid)
            print(f"{spec.source_id:16} {spec.contract:20} s3://{spec.root}")
            print(f"{'':16} 缺省策略 {spec.defaults or '(无)'}")
        return 0
    if cmd == "show" and len(argv) > 2:
        spec = load(argv[2])
        print(f"source_id  {spec.source_id}")
        print(f"contract   {spec.contract}")
        print(f"root       s3://{spec.root}")
        print(f"defaults   {spec.defaults}")
        return 0
    print("用法：python -m ingest.registry [list|show <source_id>]")
    return 1


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv))
