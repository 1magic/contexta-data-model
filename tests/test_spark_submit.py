from pathlib import Path
import sys

from mig import submit

DATA_MODEL = Path(__file__).resolve().parents[1]


def test_local_command(monkeypatch):
    monkeypatch.setenv("CONTEXTA_SPARK_SUBMIT_MODE", "local")
    cmd, env = submit.build_command(
        "mig.clean_doc_asset", ["--json-out", "/tmp/x.json"], cwd=DATA_MODEL
    )
    assert cmd[:3] == [sys.executable, "-m", "mig.clean_doc_asset"]
    assert cmd[3:] == ["--json-out", "/tmp/x.json"]
    assert env["CONTEXTA_SPARK_SUBMIT_MODE"] == "local"
    assert str(DATA_MODEL) in env["PYTHONPATH"]


def test_k8s_command(monkeypatch):
    monkeypatch.setattr(submit, "_spark_submit", lambda: "spark-submit")
    monkeypatch.setenv("CONTEXTA_SPARK_SUBMIT_MODE", "k8s")
    monkeypatch.setenv("CONTEXTA_SPARK_IMAGE", "registry.local/contexta/spark:3.5.10")
    monkeypatch.setenv(
        "CONTEXTA_SPARK_K8S_MASTER", "k8s://https://kubernetes.default.svc"
    )
    monkeypatch.setenv("CONTEXTA_SPARK_NAMESPACE", "contexta")
    monkeypatch.setenv("CONTEXTA_SPARK_SERVICE_ACCOUNT", "contexta-spark")
    monkeypatch.setenv("CONTEXTA_SPARK_DRIVER_HOST", "10.0.0.10")
    monkeypatch.setenv("CONTEXTA_SPARK_DYNAMIC_MAX", "4")

    cmd, env = submit.build_command(
        "mig.clean_doc_asset", ["--json-out", "/tmp/x.json"], cwd=DATA_MODEL
    )
    joined = " ".join(cmd)
    assert cmd[0] == "spark-submit"
    assert "--master" in cmd and "k8s://https://kubernetes.default.svc" in cmd
    assert "--deploy-mode" in cmd and "client" in cmd
    assert "spark.kubernetes.container.image=registry.local/contexta/spark:3.5.10" in joined
    assert "spark.kubernetes.namespace=contexta" in joined
    assert "spark.kubernetes.authenticate.executor.serviceAccountName=contexta-spark" in joined
    assert "spark.dynamicAllocation.enabled=true" in joined
    assert "spark.dynamicAllocation.shuffleTracking.enabled=true" in joined
    assert "spark.dynamicAllocation.maxExecutors=4" in joined
    assert "spark.driver.host=10.0.0.10" in joined
    assert cmd[-3:] == [
        str(DATA_MODEL / "mig" / "clean_doc_asset.py"),
        "--json-out",
        "/tmp/x.json",
    ]
    assert "S3_SECRET_KEY" not in joined
    assert env["CONTEXTA_SPARK_SUBMIT_MODE"] == "k8s"


def test_k8s_requires_image(monkeypatch):
    monkeypatch.setenv("CONTEXTA_SPARK_SUBMIT_MODE", "k8s")
    monkeypatch.delenv("CONTEXTA_SPARK_IMAGE", raising=False)
    try:
        submit.build_command("mig.clean_doc_asset", [], cwd=DATA_MODEL)
    except RuntimeError as exc:
        assert "CONTEXTA_SPARK_IMAGE" in str(exc)
    else:
        raise AssertionError("k8s 模式缺镜像应该直接报错")


def test_unknown_mode(monkeypatch):
    monkeypatch.setenv("CONTEXTA_SPARK_SUBMIT_MODE", "yarn")
    try:
        submit.build_command("mig.clean_doc_asset", [], cwd=DATA_MODEL)
    except ValueError as exc:
        assert "local|k8s" in str(exc)
    else:
        raise AssertionError("未知模式应该被拒绝")
