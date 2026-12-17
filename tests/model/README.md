# 模型行为验证（ADR 0014）

这些脚本只验证**模型语义**（bronze / silver / record_current / doc_chunk / evidence_anchor），
不 import `data-platform` 的任何模块。

## 运行前提

- 平台/测试编排已经把数据准备进沙箱（造数、接入、解析）；
- 环境变量注入连接信息：`CONTEXTA_TRINO_HOST/PORT/USER/CATALOG`（默认 `localhost:8080`）；
- 工作区 `.venv` 里有 `sqlmesh` 与 `trino` 客户端；可用 `CONTEXTA_SQLMESH_BIN` 覆盖 CLI 路径。

当前由平台 `infra/Makefile` 的 `verify-bronze / verify-silver / verify-record-silver /
verify-parse / verify-anchor` 串行调用（平台 fixture 脚本在前、模型断言在后）。
阶段 3 起由 `ctx model test` 注入环境并统一调用，这些脚本不再依赖平台 Makefile。

## 脚本

| 脚本 | 断言 |
| --- | --- |
| `bronze.py` | bronze.doc_asset 口径 == raw distinct、唯一性 |
| `silver.py` | silver.doc_object 当前态口径、唯一性 |
| `record_current.py` | record_current 稳定 VIEW、当前事件口径、唯一性 |
| `chunk.py` | block_count 同口径、只切当前版本、锚点逐字回指、chunk_id 重算稳定、非 ok 不进切片 |
| `evidence_anchor.py` | 覆盖双向、anchor_id 确定、resolved 判别力、locator 结构、跨实现取证 |

退出码：`0` 全过 / `3` 环境没起 / `4` 断言失败 / `5` SQLMesh 执行失败。
