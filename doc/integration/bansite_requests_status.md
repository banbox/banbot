# bansite 对接请求处理状态

来源：`bansite/doc/bridge_integration/banbot_requests.md`（20 项）。“已有”表示已实现并合入 bridge，列出命令/接口与文档位置；“将做”表示尚未合入；“待用户决定”需用户明确授权后执行。

保留的兼容范围：与旧引擎结果一致所需的全部开关归入一个有文档、有测试的兼容组（`bt_compat`）；旧结果文件（`orders.gob`/`detail.json`）与旧配置快照（`config.ParseStored`）保持读取兼容并有夹具测试。`engine_report.json` 属 bansite，banbot 不读写。

| # | 优先级 | 状态 | 命令/接口 | 文档位置 |
|---|---|---|---|---|
| 1 | P1 | 已有 | `SignalOrderMsg` 仅追加 `sid/market/venue/asset/kind/scope/base/quote/multiplier/signal_version`（当前 2），旧字段 JSON 逐字节不变（`TestSignalOrderMsgGoldenJSON`）；`symbol` 为品种规范代码，仅在同一 `scope` 内唯一，须以 `sid` 或 `(scope, symbol)` 识别 | bandoc 通知页「消息格式」、doc/project/05 |
| 2 | P0 | 已有 | `banbot tool validate-config --json`：`{schema_version, ok, problems:[{code,field,message,severity}]}`（类型化 `config.Issue`，稳定规则码 + 字段路径，脱敏）；`--skip-strategy-names` | bandoc「CLI JSON 契约」`cli_json.md`、doc/project/01、08 |
| 3 | P0 | 已有 | `banbot version --json`：`version/ui_version/bt_feature_level/wire_version/exec_schema/migrations/go_version/os/arch/build`，只含编译期常量，不连库 | 同上 |
| 4 | P1 | 已有 | 无 `RuntimeDeps` 的只读读模型包 `orm/readmodel`（`Connect` 经只读 `Storage` 打开，写入以 `orm.ErrReadOnly` 失败，不自动拉起 QuestDB、不迁移）；`tool symbols`（`--exchange` 可选，另有 `--market/--asset/--kind/--q/--cursor/--limit`）、`tool markets/calendar/ranges --json`；两个数据库后端均实现 | bandoc 数据库页「只读目录与覆盖」、doc/project/02 §15 |
| 5 | P1 | 已有 | `detail.json` 顶层 `schema_version`（当前 1）与 `marketGrps/assetGrps/settleGrps/policyGrps`（行含 `profitShare`），`pairGrps` 行带 `market/asset/settle`；旧字段不改名 | bandoc 报告页「分组明细」、doc/project/08 |
| 6 | P1 | 已有 | `--progress-format json`（JSON lines 进度，`--progress-fd` 指定输出描述符）；JSON 模式下致命错误经 `--error-format json` 在 stderr 输出单行 `{schema_version,code,message}`，退出码表见文档 | `cli_json.md` |
| 7 | P0 | 将做（W14-UPGRADE，分支 `refactor/w14-upgrade` 未合并） | `config upgrade --json`（旧 YAML → 新 YAML，列出 applied/removed/review）；官方策略源码迁移器。当前仅有手工迁移表，没有对应命令 | 现有手工迁移：bandoc `strat_api_migration.md`、`upgrade_0_4.md` |
| 8 | P0 | 待用户决定 | 发版、tag（banbot 与 banexg v1.0.0）、go.mod 去 `replace` 需用户明确授权后执行；`go.mod` 用本地 `replace` 指向 banexg，CI 内改写为检出版本；`compile_version` 语义随发版方案一并给出 | doc/contribute.md「如何发布 go 模块新版本」 |
| 9 | P0/P1 | 已有 | 注册表即进程级默认 `runner.Default()`（模板在策略包 `init` 里传它；测试隔离才用 `runner.NewDefaultRegistry()` + `Config.Registry`）。稳定 import 集合（`strat`、`strat/kit`、`config.RunPolicyConfig`、`cli.RunCmd`、`factor/core`、`factor/runner`、`factor/stat`、`factor/strategies/statarb`、`banta`）由 `TestSDKImportSetSurface` 快照守卫（`internal/archtest/testdata/sdk_import_set.txt`） | bandoc 自定义策略页 `strat_custom.md` |
| 10 | P0 | 已有 | Storage 只读打开（`storage.ReadOnly()`，写、`EnsureSchema`、迁移均被拒绝）；`banbot tool db-migrate --plan/--apply --json`（统一步骤列表，列出 RENAME/DROP/DELETE 与行数估计，计划与执行共用）；破坏性步骤须配置 `database.migrate: true`（否则 `orm.ErrMigrationRequired`）；回滚脚本 `scripts/db_rollback_0_4.sh`（含 `adj_factors` 重建） | bandoc `upgrade_0_4.md`「回退」、`database.md`、doc/project/02 |
| 11 | P0 | 已有 | 旧 `orders.gob`/`detail.json` 与旧配置快照读取兼容，v0.9.7 夹具测试与覆盖清单 | doc/project/01（历史文件兼容清单）、bandoc `upgrade_0_4.md` |
| 12 | P1 | 已有 | `/api/login` 与 `/api/bot/{bot_info,balance,account_snapshot,stg_jobs,today_num,statistics,task_pairs,group_sta,performance}` 响应为类型化结构体，顶层 `schema_version`（当前均为 1，常量在 `web/live/common/schema.go`）、不套信封、字段名不变（`balance` 为 `BalancePayload`，账本账户的 `rate` 为空时省略而非 `null`）；golden：`web/live/portfolio/testdata/golden/*.json`、`web/live/access/testdata/golden/login.json`。站点实际只调用 `/api/login` 与 `/api/bot/today_num` | bandoc `dashboard_api.md`、doc/project/08 |
| 13 | P2 | 已有 | `banbot tool sid export/verify`（`(scope, symbol)` 到 sid 的映射导出与核对，不一致时退出码 1）；`database.sid_registry_url`（QuestDB 多写入方 SID 分配） | bandoc `database.md`「SID 注册表」、`configuration.md` |
| 14 | P0 | 已有 | `bt_compat: v0.9` 预设与 `bt_bar_order`，将旧引擎等价开关（`bt_legacy_*`、`bt_bar_order_seed`、`bt_fresh_equity` 等）归为一组；各 `BtFeatureLevel` 差异清单有金样测试 | doc/project/01（开关与级别差异清单）、bandoc `configuration.md`、`upgrade_0_4.md` |
| 15 | P1 | 将做（W15-CONFIG） | 混合回放跨场所限制、`env: test` 测试网（实盘路径拒绝，见 `live_trading.md` 能力表）与受管模拟盘市场限制（单一市场；不再限 `type: linear`）的现状已分散记载，路线图与集中答复待 W15-CONFIG | bandoc `live_trading.md`、`paper_matrix.md` |
| 16 | P2 | 将做（W15-CONFIG） | `venues.<id>` 密钥 `${VAR}` 展开的正式承诺；用户 YAML 只含 `markets/run_policy`、`venues/accounts` 放 worker 本地 `config.local.yml` 的支持与文档。现状：`${VAR}`/`$VAR` 在 YAML 解码前展开，配置按 `config.yml`、`config.local.yml`、`--config` 顺序分层 | bandoc `configuration.md`、`bot_usage.md` |
| 17 | P1 | 已有 | 品种中英文显示名：banexg `Market.Names`（lang → 名称）由各适配器按其 API 填写；banbot 侧表 `instrument_name`（键 `(sid, lang, source)`，两个后端同一 `TableSpec`）在市场同步时写入变化的名称；读模型与 `tool symbols` 的每个品种带 `names:[{lang,name,source}]`（`schema_version` 仍为 1），`--q` 匹配名称。未做：用户名称导入命令（`source=user` 只能经 `SaveInstrumentNames` 写入） | bandoc 数据库页「品种显示名」、`cli_json.md`、doc/project/02 §15 |
| 18 | P1 | 已有 | `banbot tool factor-analysis RUN_DIR --json`（`research.Analysis`，`schema_version` 1，逐策略/因子列/标签的 IC、RankIC、IR、五分位均值、逐决策序列与最高分位换手；复用同一 `Accumulator`，不另起引擎）；`events.jsonl` 的 `evaluation` 事件带 `StrategyID`；golden `cli/tool/testdata/factor_analysis.golden.json` | bandoc `cli_json.md`、`factor.md`、doc/project/07、08 |
| 19 | P0 | 部分（迁移表已有；迁移器随 #7） | `strat_api_migration.md` 按 `| Old | New |` 两列格式从 v0.9.6 串联到当前，需人工判断的行以 `manual:` 开头并写原因；机械改写的官方迁移器随 #7（W14-UPGRADE）提供 | bandoc `strat_api_migration.md` |
| 20 | P1 | 已有 | 能力矩阵（订单类型、做空、T+N、手数、涨跌停、时段、费用、保证金、资金费/换月、公司行为；纸面与回测逐格核对）。结论：受管模拟盘只支持唯一的、写明 `type` 且带下单场所的市场；A 股、港股只能经 `dry_run` 账户且依赖场所下单能力（端到端未核实）；纸面成交与回测共用时段/涨跌停/停牌守卫（`paperMarketSink` 与 Hub `settle-market` 路由），永续资金费取场所真实费率（`funding_policy: venue-rate`，缺省）或显式 `explicit-zero`；期货涨跌停带与维持保证金规则与回测一致 | bandoc `paper_matrix.md`、doc/project/06「纸面交易与回测能力矩阵」 |
