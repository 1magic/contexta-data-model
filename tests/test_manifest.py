"""模型包静态契约测试（ADR 0014）。

只验声明层自洽，不需要服务栈；栈级验证在 `tests/model/` 的脚本里。
"""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def _manifest() -> dict:
    return yaml.safe_load((ROOT / "manifest.yaml").read_text(encoding="utf-8"))


def test_manifest_schema_version_and_paths():
    m = _manifest()
    assert m["schema_version"] == 1
    assert m["project"]
    assert m["inputs"]
    assert m["outputs"]
    for model in m["models"]:
        assert (ROOT / model["path"]).exists(), model["path"]
    for test in m.get("tests", []):
        assert (ROOT / test["path"]).exists(), test["path"]
    for job in m.get("spark_jobs", []):
        assert (ROOT / job["path"]).exists(), job["path"]


def test_outputs_have_schemas_with_columns():
    m = _manifest()
    for out in m["outputs"]:
        schema = yaml.safe_load((ROOT / out["schema"]).read_text(encoding="utf-8"))
        assert schema["name"] == out["name"]
        cols = schema.get("columns")
        assert isinstance(cols, list) and cols, out["name"]
        assert all("name" in c and "type" in c for c in cols)
