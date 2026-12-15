# contexta-data-model

Contexta 的**模型包**（ADR 0014）。这里只放数据转换模型、输出契约声明与模型测试；
接入、解析提取、目录建表、SQLMesh/Spark 运行时、编排、发布与观测都在
[`contexta-data-platform`](https://github.com/1magic/contexta-data-platform)。

## 目录

```text
manifest.yaml          # 模型包契约（MPC v1）：inputs / outputs / models / spark_jobs / tests
schemas/*.yaml         # 输出表列 / 主键 / 材料化声明
sqlmesh/
├─ models/             # SQLMesh 模型（文件路径决定模型名）
├─ audits/             # 模型级质量断言
├─ macros/             # 宏
├─ seeds/              # seed 数据
└─ tests/              # SQLMesh 单元测试
spark/                 # 独立 Spark 作业（只暴露 run(sess, dry_run=False) -> dict）
tests/
├─ test_manifest.py    # 静态契约测试（不需要栈）
├─ model/              # 连接共享测试湖仓的模型行为验证脚本
└─ conftest.py
docs/                  # 模型口径说明
```

`sqlmesh/config.py`、`external_models.yaml` 由平台运行时生成（`ctx model compose`），模型仓不保存。
凭据、连接地址也不进本仓；本地连接放在用户级 profile（`~/.config/contexta/profiles.json`）。

## 常用命令

```bash
# 静态检查：manifest / 模型 / 输出 schema / 布局（不需要服务栈）
cd ../data-platform && python -m cli model check --repo ../data-model

# 用户级连接 profile（共享测试湖仓 / 测试业务库）
python -m cli profile set test-lake CONTEXTA_TRINO_HOST=... CONTEXTA_TRINO_PORT=... \
  CONTEXTA_CATALOG_URI=... CONTEXTA_CRED_BIZ_TEST_DSN=env:CONTEXTA_CRED_BIZ_TEST_DSN --use
python -m cli profile show

# 合成运行时工程并做 plan / apply
python -m cli model plan --repo ../data-model --env dev
python -m cli model plan --repo ../data-model --env dev --apply

# 模型行为测试（需要已准备好的共享测试湖仓数据）
python -m cli model test --repo ../data-model

# 本地链路：接入 / 解析（写 profile 指向的环境；沙箱隔离待阶段 3 后续接入）
python -m cli dev ingest --source seed_s3_apac
python -m cli dev parse
```

`ctx` CLI 由 `contexta-data-platform` 发布：`pip install contexta-runtime`（wheel）或固定 digest 镜像。
当前工作区可直接从平台仓运行（`cd ../data-platform && python -m cli ...`）。

## 开发约定

- 加模型：在 `sqlmesh/models/<layer>/<name>.sql` 写 `MODEL (...)`，并在 `manifest.yaml` 的 `models` /
  `outputs` 与 `schemas/` 声明；
- 外部表输入：在 `manifest.yaml` 的 `inputs` 写逻辑表名，平台从 catalog 生成外部表声明；
- 测试：模型停用期不依赖平台 fixture 的静态/单元测试放在 `sqlmesh/tests/`；连接共享湖仓的模型行为断言放在
  `tests/model/`；平台侧 fixture 驱动 mark 为集成测试；
- 不在本仓提交 `.env`、连接串、`config.py`、`external_models.yaml`、Dagster 定义或平台 DoD 脚本。
