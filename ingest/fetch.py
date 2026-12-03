"""① fetch：把「源上有什么」变成一张确定的清单。**这一阶段不搬数据，也不写任何东西。**

三条刻意的选择：

1. **只取元数据，不取内容**。
   raw 层存的是「对象引用 + 完整性三元组」，不是文件本身。搬内容进湖仓是另一件事
   （解析层的事），混在接入里会让接入变贵十倍，也让「回滚一批」变成回滚几个 GB。

2. **sha256 一定要自己算，不能拿 ETag 顶替**。
   S3 的 ETag 对非分片上传恰好等于 MD5，看起来能用；一旦对象是分片上传的，
   ETag 变成 `xxx-N` 的复合串，拿它当内容指纹会得到「同一份文件、不同指纹」，
   幂等直接失效。所以这里老老实实读一遍内容算 sha256（代价是带宽）。
   源侧如果能 out-of-band 给 checksum，那是另一条路，以后再说。

3. **时间游标用 LastModified，不用"第几页"**。
   水位是按时间推进的：只有 `LastModified > since` 的对象算新。
   同一个时间戳的并列用 key 做二次比较（`ops.ingest_state.cursor_id` 就是为这个存在的）。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime

import s3fs

from ingest.registry import SourceSpec
from lakehouse.catalog import config

CHUNK = 1024 * 1024


class FetchError(RuntimeError):
    """源不可达 / 路径不存在。跟「数据坏了」是两回事，别混成一个错误码。"""


@dataclass(frozen=True)
class FetchedObject:
    key: str
    uri: str
    size: int
    content_type: str
    sha256: str
    last_modified: datetime
    meta: dict[str, str]


_client: s3fs.S3FileSystem | None = None


def client() -> s3fs.S3FileSystem:
    """凭证与 endpoint 复用湖仓那份配置 —— S3 只该有**一处**真相。"""
    global _client
    if _client is None:
        cfg = config()
        _client = s3fs.S3FileSystem(
            key=cfg.s3_access_key,
            secret=cfg.s3_secret_key,
            client_kwargs={"endpoint_url": cfg.s3_endpoint, "region_name": cfg.s3_region},
        )
    return _client


def _sha256_of(fs: s3fs.S3FileSystem, path: str) -> str:
    digest = hashlib.sha256()
    with fs.open(path, "rb") as fh:
        while chunk := fh.read(CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def _head(fs: s3fs.S3FileSystem, bucket: str, key: str) -> tuple[str, dict[str, str]]:
    resp = fs.call_s3("head_object", Bucket=bucket, Key=key)
    # MinIO 会把自定义元数据的键原样返回；大小写统一按小写处理，免得上游换个写法就失配。
    meta = {str(k).lower(): str(v) for k, v in (resp.get("Metadata") or {}).items()}
    return str(resp.get("ContentType") or "binary/octet-stream"), meta


def discover(spec: SourceSpec, since: datetime | None = None) -> list[FetchedObject]:
    """列出 `since` 之后的对象。`since=None` = 全量（首次接入 / 验证重放）。"""
    fs = client()
    root = spec.root
    if not fs.exists(root):
        raise FetchError(
            f"源路径不存在：s3://{root}\n"
            f"        本地环境先 `make up`（会建桶），再造数据：`make seed`"
        )

    found: list[FetchedObject] = []
    for path, info in sorted(fs.find(root, detail=True).items()):
        if info.get("type") != "file":
            continue
        modified = info["LastModified"]
        if since is not None and modified <= since:
            continue
        key = path.split("/", 1)[1]
        content_type, meta = _head(fs, spec.bucket, key)
        found.append(
            FetchedObject(
                key=key,
                uri=f"s3://{spec.bucket}/{key}",
                size=int(info["size"]),
                content_type=content_type,
                sha256=_sha256_of(fs, path),
                last_modified=modified,
                meta=meta,
            )
        )
    return found


def read_bytes(obj: FetchedObject) -> bytes:
    """读对象正文。**只有契约需要报文内容时才用**。

    文档契约不需要：它靠 S3 元数据 + 对象头就能拼出八件套，正文是解析层的事。
    事件契约需要：事件本体（工单号、事件类型、发生时间）就在正文 JSON 里。
    这就是「换一张表 = 换一套报文」的具体含义 —— 连「要不要读正文」都不一样。

    路径用 `obj.uri` 而不是 `obj.key`：**key 里没有桶名**（discover 里把桶剥掉了），
    拿 key 去 open 会打到不存在的桶，MinIO 回一个 `[Errno 22] Bad Request` ——
    报错信息完全不提桶，会让人以为是权限或网络问题。
    """
    with client().open(obj.uri.removeprefix("s3://"), "rb") as fh:
        return fh.read()


def main(argv: list[str]) -> int:
    from ingest.registry import load

    if len(argv) < 2:
        print("用法：python -m ingest.fetch <source_id>")
        return 1
    spec = load(argv[1])
    objs = discover(spec)
    print(f"{spec.source_id}：发现 {len(objs)} 个对象（s3://{spec.root}）")
    for o in objs:
        print(f"  {o.sha256[:12]}  {o.size:>8}B  {o.content_type:28} {o.key}")
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv))
