"""源注册表：`sources/*.yaml` → SourceSpec。

为什么要有这一层（而不是把 bucket/prefix 写进代码）：
    加第二个源的正确成本应该是「写一个 YAML + 跑一次」，不是「改代码 + 测试 + 发版」。
    这也是 data-model 里唯一允许「配置驱动」的地方 —— 契约、raw 表结构仍然是代码。

刻意不放的东西：
    · endpoint / access key —— 那些是环境，不是源属性。换环境（本地 MinIO → 真 S3）
      不该改源定义，否则同一份 YAML 在两个环境里含义不同，最容易被误会。
    · owner / pii 的缺省 —— owner 必须源侧逐个声明（没声明就是坏数据）。
      pii 可以在源级给策略（整个源都是同一敏感级别是常见的），但必须显式写在 defaults 里。

`serving` 为什么必填、且没有缺省值：
    「这个源的文档要不要出现在用户能检索到的答案里」是一个**业务决定**，
    不是配置细节。给它一个默认值（无论 true 还是 false）等于替人做了这个决定，
    而两种默认都会出事：默认 true → 测试源漏进生产索引，索引悄悄变成一半假数据；
    默认 false → 新接的真源静默不被检索，用户问什么都说「没找到」。
    所以缺这一项直接报错，让人在写 YAML 的那一刻就回答它。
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
    # **没有缺省值，也不许有。** 曾经写成 `serving: bool = True`，而 `load()` 里
    # 同时有一道「缺 serving 就报错」的校验 —— 两道门看起来都在，实际上只有一道：
    # 任何人绕开 `load()` 直接构造 SourceSpec（测试、迁移脚本、将来的 V2 加载器），
    # 都会拿到 True，而 True 恰好是「静默把测试源放进生产索引」那一侧。
    # 这是本地最常见的那种错：**闸门修了，闸门后面的默认值没修**。
    serving: bool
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

    if "serving" not in data:
        raise SourceSpecError(
            f"{path.name} 缺 serving —— 这个源的文档要不要进生产检索？"
            f"必须写 true 或 false：不给默认值，因为这个决定不该由默认值替你做"
        )
    if not isinstance(data["serving"], bool):
        raise SourceSpecError(
            f"{path.name} 的 serving 要写布尔值（true/false），现在是 {data['serving']!r} —— "
            f"写成 \"false\" / \"no\" 会被当成非空字符串，也就是真值"
        )

    return SourceSpec(
        source_id=source_id,
        contract=contract,
        serving=data["serving"],
        bucket=_require(data, "s3.bucket"),
        prefix=_require(data, "s3.prefix"),
        defaults={str(k): str(v) for k, v in (data.get("defaults") or {}).items()},
        display_name=str(data.get("display_name") or ""),
        notes=str(data.get("notes") or ""),
    )


def serving_sources() -> list[str]:
    """能进生产检索的源。索引层按这个白名单取数（见 serve/lexical_index.read_chunks）。"""
    return [sid for sid in list_sources() if load(sid).serving]


def test_sources() -> list[str]:
    """明确标了 serving: false 的源 —— 只有 DoD 会碰它们。"""
    return [sid for sid in list_sources() if not load(sid).serving]


def list_sources() -> list[str]:
    if not SOURCES_DIR.exists():
        return []
    return sorted(p.stem for p in SOURCES_DIR.glob("*.yaml"))


def main(argv: list[str]) -> int:
    cmd = argv[1] if len(argv) > 1 else "list"
    if cmd == "list":
        for sid in list_sources():
            spec = load(sid)
            mark = "生产" if spec.serving else "测试"
            print(f"{spec.source_id:16} {spec.contract:20} s3://{spec.root}  [{mark}]")
            print(f"{'':16} 缺省策略 {spec.defaults or '(无)'}")
        return 0
    if cmd == "show" and len(argv) > 2:
        spec = load(argv[2])
        print(f"source_id  {spec.source_id}")
        print(f"contract   {spec.contract}")
        print(f"root       s3://{spec.root}")
        print(f"serving    {spec.serving}")
        print(f"defaults   {spec.defaults}")
        return 0
    print("用法：python -m ingest.registry [list|show <source_id>]")
    return 1


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv))
