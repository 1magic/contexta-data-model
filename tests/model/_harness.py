"""模型行为验证的共享工具（ADR 0014）。

只依赖两样东西：
- 平台注入的环境变量（连接地址，默认值面向本地 prod 栈）；
- 工作区 `.venv` 里的 SQLMesh CLI。

**不 import data-platform 的任何模块**。数据准备（造数 / 接入 / 解析）由平台侧的
fixture 脚本负责；这些脚本只对已经准备好的沙箱/测试数据做模型断言。
阶段 3 起由 `ctx model test` 注入环境并调用；当前由平台 Makefile 串行调用。
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

DATA_MODEL = Path(__file__).resolve().parents[2]
_PROJECT = os.environ.get("CONTEXTA_SQLMESH_PROJECT")
TRANSFORMS = Path(_PROJECT) if _PROJECT else DATA_MODEL / "sqlmesh"


def sqlmesh_bin() -> Path:
    return Path(
        os.environ.get("CONTEXTA_SQLMESH_BIN", str(Path(sys.executable).parent / "sqlmesh"))
    )


def connect():
    import trino

    return trino.dbapi.connect(
        host=os.environ.get("CONTEXTA_TRINO_HOST", "localhost"),
        port=int(os.environ.get("CONTEXTA_TRINO_PORT", "8080")),
        user=os.environ.get("CONTEXTA_TRINO_USER", "contexta"),
        catalog=os.environ.get("CONTEXTA_TRINO_CATALOG", "iceberg"),
    )


def query(sql: str) -> list[tuple[Any, ...]]:
    with connect() as conn:
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchall()


def rows(sql: str) -> list[list[str]]:
    out: list[list[str]] = []
    for row in query(sql):
        out.append(["NULL" if v is None else str(v) for v in row])
    return out


def scalar(sql: str) -> str | None:
    got = rows(sql)
    return got[0][0] if got else None


def apply_sqlmesh(*args: str) -> tuple[int, str]:
    p = subprocess.run(
        [str(sqlmesh_bin()), "plan", "prod", "--auto-apply", "--no-prompts", *args],
        cwd=str(TRANSFORMS),
        capture_output=True,
        text=True,
        timeout=900,
    )
    return p.returncode, (p.stdout or "") + (p.stderr or "")


class Checker:
    def __init__(self, title: str) -> None:
        print("=" * 62)
        print(title)
        self.results: list[tuple[str, bool, str]] = []

    def check(self, label: str, ok: Any, detail: str = "") -> bool:
        passed = bool(ok)
        self.results.append((label, passed, detail))
        print(f"  {'PASS' if passed else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
        return passed

    def finish(self) -> int:
        print("\n" + "=" * 62)
        passed = sum(1 for _, ok, _ in self.results if ok)
        print(f"{passed}/{len(self.results)} 通过")
        if passed != len(self.results):
            print("\n未通过：")
            for label, ok, detail in self.results:
                if not ok:
                    print(f"  · {label}" + (f"\n    {detail}" if detail else ""))
            return 4
        return 0


def preflight(*tables: str, need_sqlmesh: bool = True) -> int | None:
    """就绪返回 None；否则打印原因并返回退出码 3。"""
    if need_sqlmesh and not sqlmesh_bin().exists():
        print(f"  [FATAL] 找不到 sqlmesh：{sqlmesh_bin()}")
        return 3
    if need_sqlmesh and not (TRANSFORMS / "config.py").exists():
        print(f"  [FATAL] 缺少可运行的 SQLMesh 工程：{TRANSFORMS}（需设置 CONTEXTA_SQLMESH_PROJECT）")
        return 3
    try:
        if scalar("SELECT 1") != "1":
            print("  [FATAL] Trino 连不上")
            return 3
    except Exception as exc:  # noqa: BLE001
        print(f"  [FATAL] Trino 连不上：{type(exc).__name__}: {exc}")
        return 3
    for table in tables:
        try:
            if scalar(f"SELECT count(*) FROM {table}") is None:
                print(f"  [FATAL] {table} 读不到")
                return 3
        except Exception as exc:  # noqa: BLE001
            print(f"  [FATAL] {table} 读不到：{type(exc).__name__}: {exc}")
            return 3
    return None
