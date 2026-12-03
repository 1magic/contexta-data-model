"""造假数据源：把 N 份文档塞进 landing 桶，当作"外部源"。

为什么要有它：
    接入作业不能拿真源来开发 —— 真源会变、会限流、会要凭证，而且出问题分不清是我们的
    bug 还是源的问题。所以先有一个我们完全控制的假源：内容、元数据、坏样本都是已知的。

刻意做坏的两份（不是意外，是设计）：
    ① 一份对象声明 `Content-Type: application/zip` —— 契约的 enum 里没有它。
    ② 一份不声明 owner —— 归属必须源侧逐个声明，没声明就是坏数据，不许有"猜"的余地。
    这两份必须在 gate 阶段被拦下，落进 gov.contract_violation。它们就是门禁的体检样本。

内容确定性：
    同样的 (序号, 扩展名, tag) 生成同样的字节 → sha256 稳定 → 重跑造数不会造出"新数据"，
    「幂等」这件事才测得出来。需要每次都不一样时（verify 用），传 tag 把时间戳拌进内容。

用法：
    python -m seeds.make_seed                      # 造 seed_s3_apac 的 20 份
    python -m seeds.make_seed --source seed_verify --tag 20261203T1200
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from urllib.parse import quote

from ingest.fetch import client
from ingest.registry import SourceSpec, load

# 18 份好数据按这四种类型分布。四种都要出现，否则 content_type 的 enum
# 只有三个值被测过，第四个（docx）哪天写错了没人知道。
LAYOUT = (
    [("pdf", "application/pdf")] * 8
    + [("html", "text/html")] * 5
    + [("md", "text/markdown")] * 3
    + [("docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document")] * 2
)


def make_body(seq: int, ext: str, tag: str, label: str = "亚太资料库") -> bytes:
    """够用的假内容：不追求格式正确，只要求「非空 + 每份不同 + 同输入同输出」。

    `label` 必须从 SourceSpec 传进来，**不能在这里写死源的名字**。
    第一版就是写死的「亚太资料库」，结果加第二个源时，欧非源造出来的文档标题
    还叫「亚太资料库 第 01 号文档」—— 数据看着像新的，其实还是第一个源的烙印。
    """
    stamp = tag or "fixed"
    title = f"{label} 第 {seq:02d} 号文档（{stamp}）"
    if ext == "pdf":
        return (
            b"%PDF-1.4\n1 0 obj<</Type/Catalog>>endobj\n"
            + f"% contexta seed {stamp} #{seq:02d} {title}\n".encode()
            + b"trailer<</Root 1 0 R>>\n%%EOF\n"
        )
    if ext == "html":
        return (
            f"<!doctype html><html><head><title>{title}</title></head>"
            f"<body><h1>{title}</h1><p>seed {stamp} #{seq:02d}</p></body></html>\n"
        ).encode()
    if ext == "md":
        return f"# {title}\n\nseed {stamp} #{seq:02d}\n".encode()
    # docx：不造真 zip 结构，只保证字节非空、类型由 Content-Type 声明（gate 认声明+大小，不解析字节）
    return f"PK\x03\x04 contexta seed {stamp} #{seq:02d} {title}\n".encode("utf-8", "ignore")


def upload(
    spec: SourceSpec,
    *,
    good: int = 18,
    bad: int = 2,
    tag: str = "",
) -> list[str]:
    """往 `s3://{bucket}/{prefix}/{tag}/` 上传 good+bad 份。返回 key 列表（给清理用）。

    元数据里的 lang / pii **从 spec.defaults 派生**，不写死。
    写死会造成一个很难查的假象：新源明明在 YAML 里声明了 `lang: en`，
    落进 raw 却全是 zh —— 因为 gate 是 `obj.meta.get("lang") or spec.defaults.get("lang")`，
    对象元数据优先，defaults 永远轮不到。看起来像"defaults 没生效"，实际是造数工具
    把自己的假设当成了源的事实。
    """
    fs = client()
    folder = f"{spec.root}{tag + '/' if tag else ''}"
    keys: list[str] = []

    # 源自己的名字，从 display_name 取第一段（"欧非资料库（假数据源…）" → "欧非资料库"）。
    # 没有 display_name 就退回 source_id —— 总之不许再出现写死的中文名。
    label = spec.display_name.split("（")[0].split("(")[0].strip() or spec.source_id

    base_lang = spec.defaults.get("lang", "zh")
    base_pii = spec.defaults.get("pii", "low")
    # pii 在一个源内要有多值（下游按它分流），所以每 3 份换一个不同的：
    # 基础值取 defaults，交替值取"另一个合法枚举"，不写死成 none。
    alt_pii = "high" if base_pii == "none" else "none"

    layout = (LAYOUT * ((good // len(LAYOUT)) + 1))[:good]
    for seq, (ext, content_type) in enumerate(layout, start=1):
        key = f"{folder}{seq:02d}.{ext}"
        fs.pipe(
            key,
            make_body(seq, ext, tag, label),
            ContentType=content_type,
            Metadata={
                "owner": "data-platform@contexta",
                # S3 的自定义元数据**只允许 ASCII**，中文标题必须百分号编码后再放。
                # 这是 S3 的硬限制（boto 直接拒），不是 MinIO 的怪癖 —— 别想着绕过，
                # 想放中文标题只有三条路：编码、放 manifest、或者从对象键派生。
                "title": quote(f"{label} 第 {seq:02d} 号文档", safe=""),
                "lang": base_lang,
                "pii": base_pii if seq % 3 else alt_pii,
            },
        )
        keys.append(key)

    # 坏样本 ①：非法 content_type
    bad_key = f"{folder}bad_ct.pdf"
    fs.pipe(bad_key, make_body(99, "pdf", tag, label), ContentType="application/zip",
            Metadata={"owner": "data-platform@contexta", "title": quote("坏样本：非法 content_type", safe="")})
    keys.append(bad_key)

    # 坏样本 ②：不声明 owner
    bad_key = f"{folder}bad_owner.md"
    fs.pipe(bad_key, make_body(98, "md", tag, label), ContentType="text/markdown",
            Metadata={"title": quote("坏样本：没声明 owner", safe="")})
    keys.append(bad_key)

    if bad > 2:
        print(f"  [warn] 只准备了 2 份坏样本，其余 {bad - 2} 份按好数据造")
    return keys


def delete(spec: SourceSpec, keys: list[str]) -> int:
    fs = client()
    for key in keys:
        try:
            fs.rm(key)
        except FileNotFoundError:
            pass
    return len(keys)


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(prog="python -m seeds.make_seed", description="造假数据源")
    ap.add_argument("--source", default="seed_s3_apac")
    ap.add_argument("--good", type=int, default=18)
    ap.add_argument("--bad", type=int, default=2)
    ap.add_argument("--tag", default="", help="放进子目录，并把 tag 拌进内容（让 sha 变化）")
    args = ap.parse_args(argv[1:])

    spec = load(args.source)
    keys = upload(spec, good=args.good, bad=args.bad, tag=args.tag)
    print(f"已造 {len(keys)} 个对象 → s3://{spec.root}{args.tag + '/' if args.tag else ''}")
    print(f"  好数据 {args.good} 份；坏样本 2 份（非法 content_type / 缺 owner）")
    print(f"  时间 {datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
