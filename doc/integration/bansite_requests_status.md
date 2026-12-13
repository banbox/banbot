# bansite 对接请求处理状态

来源：`bansite/doc/bridge_integration/banbot_requests.md`（20 项）。本表随 banbot bridge 分支进度更新；“将做（W14-x）”表示已在第 14 波由对应任务实现中，合并后改为“已有”并写明命令/接口与文档位置。

用户已确认的取舍（2026-12-13）：保留“与旧引擎结果一致”所需的全部开关（归入一个有文档、有测试的兼容组）；保留旧结果文件（`orders.gob`/`detail.json`/`engine_report.json`）与旧配置快照（`config.ParseStored`）的读取兼容并补夹具测试。其余遗留包袱照常清理。

| # | 优先级 | 状态 | 说明 |
|---|---|---|---|
| 1 | P1 | 已有（W14-REPORT） | `SignalOrderMsg` 仅追加 `sid/market/venue/asset/kind/scope/base/quote/multiplier/signal_version`（当前 2），旧字段 JSON 逐字节不变（`TestSignalOrderMsgGoldenJSON`）；`symbol` 为品种规范代码，仅在同一 `scope` 内唯一，须以 `sid` 或 `(scope, symbol)` 识别。文档：bandoc 通知页「消息格式」、doc/project/05 |
| 2 | P0 | 将做（W14-CLI） | `tool validate-config --json`：`{schema_version, ok, problems:[{code,field,message,severity}]}`，脱敏；`--skip-strategy-names` |
| 3 | P0 | 将做（W14-CLI） | `banbot version --json`：版本、`BtFeatureLevel`、`WireVersion`、执行库 schema、PG/QuestDB 迁移版本、构建信息；不连库 |
| 4 | P1 | 已有（W14-CATALOG，W15-NAMES） | 无 `RuntimeDeps` 的只读读模型包 `orm/readmodel`（`Connect` 经只读 `Storage` 打开，写入以 `orm.ErrReadOnly` 失败，不自动拉起 QuestDB、不迁移）；`tool symbols`（`--exchange` 可选，加 `--market/--asset/--kind/--q/--cursor/--limit`）、`tool markets/calendar/ranges --json`；两种数据库均实现；稳定列清单与兼容承诺见 bandoc 数据库页「只读目录与覆盖」、doc/project/02 §15 |
| 5 | P1 | 已有（W14-REPORT） | `detail.json` 顶层 `schema_version`（当前 1）与 `marketGrps/assetGrps/settleGrps/policyGrps`（行含 `profitShare`），`pairGrps` 行带 `market/asset/settle`；旧字段不改名。文档：bandoc 报告页「分组明细」、doc/project/08 |
| 6 | P1 | 将做（W14-CLI） | JSON lines 进度（`--progress-format json`）；JSON 模式下致命错误 stderr 单行 `{schema_version,code,message}` + 退出码表 |
| 7 | P0 | 将做（W14-UPGRADE） | `config upgrade --json`（新 YAML + applied/removed/review）；官方策略源码迁移器（go/ast，实现迁移表全部机械行，`manual:` 行报告不改，幂等，带编译测试） |
| 8 | P0 | 待用户决定 | 发版、tag（banbot 与 banexg v1.0.0）、go.mod 去 `replace` 需用户明确授权后执行；当前 bridge 的 `go.mod` 用本地 `replace` 指向 banexg bridge，CI 已能在 CI 内改写为检出版本。`compile_version` 语义随发版方案一并给出 |
| 9 | P0/P1 | 已有（W14-REPORT） | 注册表即进程级默认 `runner.Default()`（模板在策略包 `init` 里传它；测试隔离才用 `runner.NewDefaultRegistry()` + `Config.Registry`）。稳定 import 集合（`strat`、`strat/kit`、`config.RunPolicyConfig`、`cli.RunCmd`、`factor/core`、`factor/runner`、`factor/stat`、`factor/strategies/statarb`、`banta`）见 bandoc 自定义策略页，`TestSDKImportSetSurface` 守卫导出名 |
| 10 | P0 | 将做（W14-DBSAFE） | Storage 只读打开；迁移计划/dry-run（列出 RENAME/DROP/DELETE 与影响行数，计划与执行共用同一步骤表）；破坏性步骤需显式 `--migrate`；回滚说明与脚本（含 `adj_factors` 重建） |
| 11 | P0 | 将做（W14-COMPAT） | 旧 `orders.gob`/`detail.json`/`engine_report.json` 与旧配置快照读取兼容，夹具测试与覆盖清单 |
| 12 | P1 | 后续（W15） | 站点所用 Dashboard/统计接口载荷版本化与文档化 |
| 13 | P2 | 将做（W14-CATALOG） | `tool sid export/verify`；`sid_registry_url` 使用指南 |
| 14 | P0 | 将做（W14-COMPAT） | 旧引擎等价开关归入一个兼容组（含 `bt_legacy_*`、`bt_bar_order_seed`、`bt_fresh_equity` 等）+ 各 `BtFeatureLevel` 差异清单 + 金样测试 |
| 15 | P1 | 后续（W15，文档答复） | 混合回放跨场所限制、`env: test` 测试网、受管模拟盘单一 linear 市场限制的现状与路线图 |
| 16 | P2 | 后续（W15） | `venues.<id>` 密钥 `${VAR}` 展开的正式承诺与文档；用户 YAML 只含 `markets/run_policy`、`venues/accounts` 放 worker 本地 `config.local.yml` 的支持与文档 |
| 17 | P1 | 已有（W15-NAMES） | 品种中英文显示名：banexg `Market.Names`（lang → 名称）由 tushare（`name`/`enname`）、longbridge、tiger、eodhd、alpaca、massive、saxo、webull、zerodha、tradovate、ig、ctrader（en）、kis（ko）、tqsdk（zh）等适配器按各自 API 填写；banbot 侧表 `instrument_name`（键 `(sid, lang, source)`，两个后端同一 `TableSpec`）在市场同步时写入变化的名称；读模型与 `tool symbols` 的每个品种带 `names:[{lang,name,source}]`（`schema_version` 仍为 1），`--q` 匹配名称。未做：用户名称导入命令（`source=user` 只能经 `SaveInstrumentNames` 写入）。文档：bandoc 数据库页「品种显示名」、cli_json、doc/project/02 §15 |
| 18 | P1 | 后续（W15） | 单因子分析（IC/RankIC、分层收益、换手）结构化输出现状核查与补齐 |
| 19 | P0 | 已有（W13-SDK）+ 校验（W14-UPGRADE） | W13-SDK 已把 `strat_api_migration.md` 按 `| Old | New |` 两列格式从 v0.9.6 串联到当前，需人工判断的行以 `manual:` 开头并写原因；W14-UPGRADE 加测试保证每条机械行都有迁移器规则 |
| 20 | P1 | 后续（W15，文档答复） | A 股/港股/期货纸面交易能力矩阵 |
