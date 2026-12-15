# bansite 对接请求处理状态

本文按请求编号给出当前状态与文档位置。来源：登记请求 `bansite/doc/bridge_integration/banbot_requests.md`（20 项），探测报告 `probe/8714231a.md`、`probe/f4f66a1b.md`、`probe/38be625f.md`，以及第 3、4、5、7 封来信（第 5 封的条目按甲/乙/丙分组，第 7 封按 F/P/A/W 分组）和其后的一组补充请求（补1–补4）。

状态用词：**已有** = 已实现并合入 `bridge`；**未做** = 评估后未实现（原因与工作量见 §3）；**待用户决定** = 需用户明确授权。

通用约定（细节见 bandoc `guide/cli_json.md`）：

- 带 `--json` 的命令在 stdout 只输出一个信封：成功 `{"version":1,"data":{...}}`，查询失败 `{"version":1,"error":{"code","message"}}`；下文所列字段都在 `data` 内，各自带 `schema_version`。日志一律走 stderr。
- `--error-format json`（根级参数，子命令前后均可，或环境变量 `BANBOT_ERROR_FORMAT=json`）使失败的命令在 stderr 输出单行 `{schema_version, code, message[, detail, field]}` 并以分类退出码结束。
- 长参数只接受双横线（`--config`）；旧的单横线写法（`-config` 等 18 项）不再被改写。
- 保留的兼容范围：与旧引擎结果一致所需的开关归入一个有文档、有测试的兼容组（`bt_compat`）；旧结果文件（`orders.gob`、`detail.json`）与旧配置快照（`config.ParseStored`）保持读取兼容并有夹具测试。`engine_report.json` 属 bansite，banbot 不读写。
- 目录重组后的包路径对照见 [../arch_review/SUMMARY.md](../arch_review/SUMMARY.md) §5「包路径」；迁移器输出新路径。

## 1. 登记请求（#1–#20）

| # | 优先级 | 状态 | 现状（命令/接口） | 文档位置 |
|---|---|---|---|---|
| 1 | P1 | 已有 | `SignalOrderMsg` 只追加字段：`sid/market/venue/asset/kind/scope/base/quote/multiplier/signal_version`，以及平仓判定 `is_exit`、`position_side`（见 乙25）；`signal_version` 当前为 3（`notify.SignalVersion`），旧字段 JSON 逐字节不变（`TestSignalOrderMsgGoldenJSON`）。`symbol` 为品种规范代码，仅在同一 `scope` 内唯一，须以 `sid` 或 `(scope, symbol)` 识别 | bandoc `notifications.md`「消息格式」、doc/project/05 |
| 2 | P0 | 已有 | `banbot tool validate-config --json`：`{schema_version, ok, engines, strategy_count, problems:[{code,field,message,severity}]}`（类型化 `config.Issue`，稳定规则码 + 字段路径，脱敏）；`ok` 为 false 时退出码 2。`--for backtest\|live\|config`（见 乙23）、`--skip-strategy-names`、`--user-level`、`--no-env-expand` | bandoc `cli_json.md`、doc/project/01、08 |
| 3 | P0 | 已有 | `banbot version --json`：`version/ui_version/bt_feature_level/wire_version/exec_schema/migrations/go_version/os/arch/build`，只含编译期常量，不连库 | 同上 |
| 4 | P1 | 已有 | 无 `RuntimeDeps` 的只读读模型包 `orm/readmodel`（`Connect` 经只读 `Storage` 打开，写入以 `orm.ErrReadOnly` 失败，不自动拉起 QuestDB、不迁移；两个数据库后端均实现）；`tool symbols`（`--scope/--exchange/--venue/--market/--asset/--kind/--q/--sid/--cursor/--limit`）、`tool markets/calendar/ranges --json`。后续扩充的读取见 §2.4 | bandoc `database.md`「只读目录与覆盖」、doc/project/02 |
| 5 | P1 | 已有 | `detail.json` 顶层 `schema_version`（当前 1）与 `marketGrps/assetGrps/settleGrps/policyGrps`（行含 `profitShare`），`pairGrps` 行带 `market/asset/settle`；旧字段不改名。后续新增字段见 §2.1、§2.2、§2.7 | bandoc `reports.md`「分组明细」、doc/project/08 |
| 6 | P1 | 已有 | `backtest --progress-format json`（JSON lines 进度 `{schema_version, ts, phase, done, total, pct, message}`，`--progress-fd` 指定输出描述符，写入其私有副本）；最后阶段完成时必定输出 `pct=1` 的收尾行，`--separate` 也输出进度。致命错误经 `--error-format json` 输出，退出码表见文档 | `cli_json.md` |
| 7 | P0 | 已有 | `banbot tool config-upgrade FILE\|- [--out F] [--json]`：基于 yaml.Node 改写（保留注释与键序），报告 `{schema_version, changed, valid, applied, removed, review, yaml}`（只含键路径与原因，不含值），`valid` 与 `validate-config` 同一校验，幂等，`${VAR}` 原样保留，报告内容与顺序确定。`banbot tool migrate-strategy PATH... [--out] [--dry-run] [--diff] [--bt-compat] [--json]`（批量转换旧 `.go` 策略与旧 `.yml` 配置，`--json` schema 3：每文件 `status`/`sites`（行号或键路径、规则、建议），有 `manual` 位置或失败时退出码 1，幂等）：策略按迁移表做机械改写，旧回测配置追加 `bt_compat: v0.9`（`config-upgrade` 报告升到 schema 2 增 `notes`）；旧配置键 `timeframes`/`kline_source`/`bt_legacy_wallet_price` 运行时不再兼容，只由转换器处理；`tool compare-orders` 逐单比较新旧回测；现状见 §2.5 | bandoc `upgrade_guide.md`、`cli_json.md`；doc/project/01、04 |
| 8 | P0 | 待用户决定 | 发版、tag（banbot 与 banexg v1.0.0）、go.mod 去 `replace` 需用户明确授权后执行；`go.mod` 用本地 `replace` 指向 banexg，CI 内改写为检出版本；`compile_version` 语义随发版方案一并给出 | doc/contribute.md「如何发布 go 模块新版本」 |
| 9 | P0/P1 | 已有 | 注册表即进程级默认 `runner.Default()`（模板在策略包 `init` 里传它；测试隔离才用 `runner.NewDefaultRegistry()` + `Config.Registry`）。稳定 import 集合为符号级，唯一定义在 `internal/sdkset`（快照 `internal/sdkset/sdk_import_set.txt`，守卫 `TestSDKImportSetSurface`），用 `banbot tool sdk-imports --json` 导出；范围与信任边界见 §2.5 | bandoc `strat_custom.md`、`cli_json.md`；doc/project/01、04 |
| 10 | P0 | 已有 | Storage 只读打开（`storage.ReadOnly()`，写、`EnsureSchema`、迁移均被拒绝）；`banbot tool db-migrate --plan/--apply --json`（统一步骤列表，列出 RENAME/DROP/DELETE 与行数估计，计划与执行共用；`--apply` 从品种名补齐沿用品种的 base/quote/settle，结果含 `instruments_completed`）；破坏性步骤须配置 `database.migrate: true`（否则 `orm.ErrMigrationRequired`）；库里没有 banbot schema 且 `database.auto_create: false` 时报 `db_migration_required`；回滚脚本 `scripts/db_rollback_0_4.sh`（含 `adj_factors` 重建） | bandoc `upgrade_0_4.md`「回退」、`database.md`、`cli_json.md`；doc/project/02 |
| 11 | P0 | 已有 | 旧 `orders.gob`/`detail.json` 与旧配置快照读取兼容，v0.9.7 夹具测试与覆盖清单 | doc/project/01（历史文件兼容清单）、bandoc `upgrade_0_4.md` |
| 12 | P1 | 已有 | `/api/login` 与 `/api/bot/{bot_info,balance,account_snapshot,stg_jobs,today_num,statistics,task_pairs,group_sta,performance}` 响应为类型化结构体，顶层 `schema_version`（当前均为 1，常量在 `web/live/common/schema.go`）、不套信封、字段名不变（`balance` 为 `BalancePayload`，账本账户的 `rate` 为空时省略而非 `null`）；`fxUnavailable`、`rejectCounts` 与各列表字段恒输出。golden：`web/live/portfolio/testdata/golden/*.json`、`web/live/access/testdata/golden/login.json`。站点实际只调用 `/api/login` 与 `/api/bot/today_num` | bandoc `dashboard_api.md`、doc/project/08 |
| 13 | P2 | 已有 | `banbot tool sid export/verify`（`(scope, symbol)` 到 sid 的映射导出与核对，不一致时退出码 1）；`database.sid_registry_url`（QuestDB 多写入方 SID 分配） | bandoc `database.md`「SID 注册表」、`configuration.md` |
| 14 | P0 | 已有 | `bt_compat: v0.9` 预设与 `bt_bar_order`，把旧引擎等价开关（`bt_legacy_*`、`bt_bar_order_seed`、`bt_fresh_equity` 等）归为一组；预设只设 `bt_legacy_exit_price`、`bt_legacy_open_equity`、`bt_legacy_stability`、`bt_legacy_tf_score`、`bt_legacy_date_groups`（不含 `bt_legacy_intrabar`），与 v0.9.7 的对照结果见 §2.2；各 `BtFeatureLevel` 差异清单有金样测试 | doc/project/01（开关与级别差异清单）、bandoc `configuration.md`、`upgrade_0_4.md` |
| 15 | P1 | 已有（(1) 除外） | (1) 混合回放（`replayMixedEngines`）只允许一个市场（`Markets.Sole`，多市场返回 `CodeNotSupport` 并提示只配置要回放的市场），无排期，见 §3；(2) `env: test` 的实盘/Hub/`tool check-account` 走同一条下单路径连场所测试网，见 §2.6；(3) 受管模拟盘接受多个市场（每个下单场所一个模拟账户），见 §2.6 | bandoc `factor.md`（时序与截面混合）、`live_trading.md`（能力表）、`paper_matrix.md`；doc/project/06、08「已知限制」 |
| 16 | P2 | 已有 | 任一层字符串值内 `${VAR}` / `${VAR:-默认}` 在 YAML 解码后展开，未设置或为空报 `env_var_missing`、语法错报 `env_var_invalid`（类型化 `config.Issue`，只含字段与变量名），`$${` 转义，键/注释不展开，裸 `$VAR` 不展开。展开受 `config.EnvPolicy` 控制（见 §2.3）。用户 YAML 可只含 `markets/run_policy`，`venues/accounts/database/通知` 放 worker 本地 `config.local.yml`；层顺序 `config.yml` → `config.local.yml` → `--config`（按序）→ `--config-data` → CLI。`tool validate-config --user-level --json` 把 `--config`/`--config-data` 视为用户级，字面凭据报警告 `secret_in_user_config`（`${VAR}`、`*_env`/`*_file` 不报）；结果目录配置快照经 `Config.Desensitize` 脱敏（含通知渠道 url/proxy/收件人） | bandoc `configuration.md`（凭据与环境变量）、`cli_json.md`；doc/project/01 |
| 17 | P1 | 已有 | 品种显示名：banexg `Market.Names`（lang → 名称）由各适配器按其 API 填写；banbot 侧表 `instrument_name`（键 `(sid, lang, source)`，两个后端同一 `TableSpec`）在市场同步时写入变化的名称；读模型与 `tool symbols` 的每个品种带 `names:[{lang,name,source}]`（`schema_version` 仍为 1），`--q` 匹配名称。用户名称用 `tool instrument-names import --file FILE\|- [--format auto\|csv\|json] [--dry-run] [--json]` 导入（`source=user`，按 `(scope, symbol)` 或 `sid`，全有或全无，输出不回显名称） | bandoc `database.md`「品种显示名」、`cli_json.md`；doc/project/02、08 |
| 18 | P1 | 已有 | `banbot tool factor-analysis RUN_DIR --json`（`research.Analysis`，`schema_version` 1：逐策略/因子列/标签的 IC、RankIC、IR、五分位均值、逐决策序列与最高分位换手；复用同一 `Accumulator`，不另起引擎）；`events.jsonl` 的 `evaluation` 事件带 `StrategyID`；golden `cli/tool/testdata/factor_analysis.golden.json`。多 horizon 与追加输出见 §2.7 | bandoc `cli_json.md`、`factor.md`；doc/project/07、08 |
| 19 | P0 | 已有 | `strat_api_migration.md` 按 `\| Old \| New \|` 两列从 v0.9.6 串联到当前（含第 4 步包搬迁与已移除全局量）；`manual:` 行写明原因，`info:` 行为纯行为说明；`TestEveryTableRowHasARule` 保证每条机械行都有迁移器规则，`TestGuideLanguagesAgree` 保证中英表逐行一致 | bandoc `strat_api_migration.md`、`upgrade_guide.md` |
| 20 | P1 | 已有 | 能力矩阵（订单类型、做空、T+N、手数、涨跌停、时段、费用、保证金、资金费/换月、公司行为；纸面与回测逐格核对）。受管模拟盘接受写明 `type` 且带下单场所的全部市场（1–16 个，见 §2.6 #15(3)）；A 股、港股只能经 `dry_run` 账户且依赖场所下单能力。纸面成交与回测共用时段/涨跌停/停牌守卫（`paperMarketSink` 与 Hub `settle-market` 路由），永续资金费取场所真实费率（`funding_policy: venue-rate`，缺省）或显式 `explicit-zero`；期货涨跌停带与维持保证金规则与回测一致。A 股有端到端纸面测试 `TestPaperAShareEndToEndGuards`（集合竞价、午休、停牌、涨跌停、整手、T+1、费用），登记在规则 profile 的 `evidence.paper`；未核实的部分见 §4。按市场的只读能力声明用 `tool capabilities --json` 读取（§2.4） | bandoc `paper_matrix.md`、doc/project/06「纸面交易与回测能力矩阵」 |

## 2. 探测与来信中的追加条目

条目编号沿用来源：`探1` = 第一份探测报告（`8714231a`），`探2-n` = 第二份探测报告（`f4f66a1b`）第 n 项，`复n` = 第 3 封来信（复测 `38be625f`）第 n 项，`安全n` = 第 4 封来信，甲/乙/丙 = 第 5 封，F/P/A/W = 第 7 封。

### 2.1 CLI 与输出契约

| 条目 | 状态 | 现状 |
|---|---|---|
| 探2-2 进度只有 init 一行 | 已有 | 最后阶段完成时必定输出 `pct=1` 的收尾行；`--separate` 也输出进度。只有 `backtest` 接受 `--progress-format` |
| 探2-3 `--json` 的 stdout 混有日志 | 已有 | 任何 `--json` 命令的日志都走 stderr，stdout 只有一个 JSON 文档 |
| 探2-5 `detail.json` 省略 `fxUnavailable`、`rejectCounts` | 已有 | 两者及各列表字段恒输出（`[]`/`{}`）；文档标明“仅在相关时出现”的字段（`liquidated*`、`fundShortage` 等）仍可缺省 |
| 复6 CLI | 已有 | `--error-format json` 在子命令前后均可；空库（`auto_create: false`）报 `db_migration_required`；`tool validate-config --for config` 不要求 `time_start` |
| 复7 `card.json` | 已有 | 稳定产物，带 `schema_version: 1`（`opt/report.CardSchemaVersion`），见 bandoc `reports.md` |
| 补2 致命错误码表 | 已有 | `ErrFactsMissing` 报 `facts_missing`（退出码 4）。此前 banexg 的 `errs.Code*`（57 个）全部落到 `internal_error`，现各有稳定码，新增 `invalid_param`、`invalid_data`、`not_supported`、`data_not_found`（退出码 3）、`rate_limited`（5）、`order_rejected`（9）；`config.RunPlanError`、`qdbx.TimeoutError`、`qdbx.SwapError`、`orm.SeriesByteLimitError`、`readmodel.ConnectError`、`readmodel.ErrArgument`、`ledger.ErrUnsupported`、`fsroot.ErrEscape` 也有对应码。守卫枚举每个错误码常量、每个错误类型与包级 error 值，未归类即失败（`cli/cmdkit/fatal_audit_test.go`，清单 `cli/cmdkit/testdata/error_classes.txt`）。码表见 bandoc `cli_json.md`、doc/project/08 |
| 探1 `bt-opt --out` | 不提供 | `bt-opt` 没有 `--out`（旧版同样未绑定）：结果写入 `<datadir>/backtest/bt_opt_<hash>/`，启动日志打印该路径；用 `--datadir` 控制位置 |

### 2.2 回测等价与选品

| 条目 | 状态 | 现状 |
|---|---|---|
| 探2-1 `bt_compat: v0.9` 与 v0.9.7 价格不一致 | 已有 | 预设不再打开 `bt_legacy_intrabar`（v0.9.7 不使用该路径）。同一用例逐单字段超容差 496 → 0，资金曲线最大偏差 2.156 → 2.78e-08。`maxFundOccup`/`maxOccupForPair` 仍高约 0.865%：v0.9.7 取旧钱包的可变状态，新账本按“权益 − 按标记价的保证金”计算，无法复现，对照时需豁免这两项 |
| 探2-9 纯 Stop 入场单的 `StopBars` | 已有 | 实盘一直生效；回测现在也生效（`TestBacktestPureStopEntryHonorsStopBars`）。使用该组合的策略回测结果会变化 |
| 甲21 无 `market_snapshot` 的非加密回测 | 已有 | 离线且场所无法自行给出市场表时，市场表从库内品种主表构建（规则按时点取）；事实缺失时报 `ErrFactsMissing` 并逐项列出。`tool market-snapshot --venue --type [--out]` 导出快照与 sha256 |
| 甲22 固定池被周期得分清空 | 已有 | WARN 给出阈值与各周期得分，`detail.json` 增 `tfScoreMisses`，全部被剔除时报错并列出得分。固定池且只有一个候选周期时不再按得分剔除（`bt_legacy_tf_score` 与 `bt_compat: v0.9` 保留旧行为） |
| 甲23 日历回退 | 已有 | `detail.json` 增 `annualDaysSource`（恒输出）；日历 id 解析不到时按品种 WARN 一次 |
| F9 显式品种池 | 已有 | 权重回放下未配过滤器时显式 `pairs` 即品种集合，不依赖 `bt_strict` |

### 2.3 配置与安全

| 条目 | 状态 | 现状 |
|---|---|---|
| 复1 配置解析展开宿主环境变量并回显取值 | 已有 | 解析函数（`ParseRaw/ParseSpec/ParseSpecFiles/ParseStored/UpgradeConfig`，`LoadOptions.Env`）须传 `config.EnvPolicy`：零值即禁用，另有 `EnvExpandAll()`、`EnvAllow(names...)`、`EnvLookup(fn)`、`EnvKeepLiteral()`。禁用时 `${VAR}` 报 `env_expand_disabled`。展开得到的值在错误、警告、报告中以 `***` 遮蔽。CLI 默认展开（`--no-env-expand` 关闭）；web 请求携带的配置默认不展开（`web --env-expand` 开启） |
| 复5 `UpgradeConfig` 报告不稳定 | 已有 | 校验改为有序遍历，报告内容与顺序确定 |
| 安全1 `strathooks.Token` 可在包外构造 | 已有 | 令牌不可伪造，零值 panic；`strat.Kernel`、`UnregisterStrategy`、`ReplaceStrategy`、`RegisterStrategyResolver` 均须令牌 |
| 安全2 `RuntimeConfigFor` 返回完整配置 | 已有 | 不再导出 |
| 安全3 `factor/runner` 任意路径读写 | 已有 | 经 `os.Root`（`internal/fsroot`）限定在数据目录与配置文件所在目录 |
| 安全4–6 符号清单、关闭展开、文本脱敏 | 已有 | `tool sdk-imports --json`、`EnvPolicy`、`config.RedactConfigText` |
| 丙24 `RedactConfigText` 掩掉键名 | 已有 | 只掩标量取值，保留键名与结构；非 YAML 或校验失败的文本走逐行处理并失败即关闭 |
| 丙25 占位符保留原文 | 已有 | `config.EnvKeepLiteral()` 保留 `${...}` 原文；这样解析出的配置不可运行（`env_literal_not_runnable`）。`env_*` 问题均带字段路径与变量名，不带取值 |
| A2 记账币种 | 已有 | 一个市场声明多个 `quote`、或 `type: inverse` 市场未写 `base_currency` 时报 `base_currency_ambiguous` |

### 2.4 只读读模型与目录

读模型是契约，表结构属内部实现；全部经只读 `Storage`，两个后端均实现。

| 条目 | 状态 | 现状 |
|---|---|---|
| 复2 K 线只读读模型 | 已有 | `tool bars`（`--unfinished/--coverage/--factors`，`--adjust none\|pre\|post`，默认 `none`）与 `readmodel.Reader` 的 `ReadBars/UnfinishedBar/BarCoverage/AdjustFactors`；行为 `orm.DataSeries`，保留自定义列与 NULL；连续合约不支持。缺口回补仍由 worker 执行：`kline down`、`kline repair-ranges` |
| 复3 schema 版本、全表读、scope | 已有 | `Reader.SchemaStatus` 与 `version --json` 给出期望与当前版本；`ListInstrumentsByIDs` 等为按键查询；`scope` 取 `exg_real`（非空时）属有意，原 `exchange` 保留为别名并经 `venues[]` 给出 |
| 复4 市场规则只读字段 | 已有 | `tool markets --json` 给出 profile 名称、说明、时区、时段模式；时段钟点来自 `tool calendar --json` |
| 复·能力矩阵 按市场的只读声明 | 已有 | `tool capabilities --json`（无需数据库）给出时区、说明、验证状态与各能力；`--coverage` 查询基本面、成分、汇率的已存覆盖 |
| 探2-6 迁移后 instrument 的 quote/settle 为空 | 已有 | `db-migrate --apply` 从品种名补齐 base/quote/settle（`instruments_completed`）。tick、lot、日历等需场所市场表，首次同步前为空，读模型以 `facts_pending` 标明 |
| 丙26 读模型 | 已有 | `ReadCloses`（闭区间）、`BarStats`、`InstrumentQuery.Venues`、`MarketFilter.Venues()`、`Reader.InMarket` |
| 丙28 `tool symbols --exchange` | 已有 | 与 `--scope` 等价：上市品种为上市交易所 MIC，加密与场外为场所 id。`--venue` 按承载该品种的场所过滤 |
| 乙22 场所目录 | 已有 | `tool venues --json [--venue]`（事实来自 banexg）。`default_markets` 只是适配器默认值，不是支持范围的保证 |
| F3 行级读取 | 已有 | `tool fin-rows`、`tool constituents`、`tool yield-curve`（基本面按公布时间，`--as-of-ms` 时点正确） |
| P1 汇率 | 已有 | `tool fx-rates [--engine]`；引擎口径：取查询时刻及之前最新一行，先直接币对、再反向、再经账户本位币，缺失不视为 1 或 0 |

### 2.5 策略 SDK 与迁移器

| 条目 | 状态 | 现状 |
|---|---|---|
| 复10 稳定 import 清单 | 已有 | `banbot tool sdk-imports --json`（按包给出 `mode` 与符号），与守卫同源。`strat`、`orm`、`orm/ormo`、`orm/fin`、`orm/catalog`、`factor/runner`、`banexg`、`banexg/errs`、`banexg/log`、`zap` 只放行所列符号；`internal/archtest` 的可达面守卫（`sdk_reach_test.go`）保证这些符号到不了交易所句柄、完整配置、凭据、数据库句柄与执行写入方。编译进引擎的 Go 策略与引擎同进程，`os`、`net`、`reflect`、`unsafe` 等只能由宿主的 import 检查禁止，进程隔离才是真正的边界 |
| 探2-8 策略代码的日志入口 | 已有 | `banexg/log` 与 `go.uber.org/zap` 在稳定集合内；示例与文档中的 Go 代码块由守卫测试校验只用稳定包 |
| 丙27 gonum 与 `PortfolioDefinition` | 已有 | `gonum` 的 `floats`、`floats/scalar`、`mat`、`mathext`、`stat`、`stat/distuv` 整包在稳定集合内，`optimize` 按符号收窄（见下一行）；`factor/research.PortfolioDefinition` 及收窄后的组合构建接口已开放；策略工厂路径不开放 |
| 探2-7 `strat/engine` 文档矛盾 | 已有 | `RebalanceBatchWeights`、`InverseVolWeights` 等在 `strat` 包，`strat/engine` 为引擎内部包；kb 已更正 |
| 探1、探2-4、复9 `tool migrate-strategy` | 已有 | 不可读、不可解析或不可写的文件逐个记入报告（`status: failed`）并跳过，其余继续，命令以退出码 1 结束。77 个真实旧策略作为回归语料（`strat/migrate/testdata/corpus`），迁移后可编译数的下限 `corpusCompileFloor` 为 53（只升不降；每个编译单元按包编译：`ma`、`grid` 各一个包，`repo/*`、`tl/*` 每文件一个包）；其余样本为自身缺陷（缺 import、重复声明、缺 return、`strat/migrate/testdata/corpus/old/repo/repo01.go.txt` 不可解析）或含需人工处理的位置，`--json` 逐处给出 file:line、规则与原因。每条规则须在语料或夹具上命中（`TestEveryRuleFires`）；所有可输出的导入路径与符号都由测试校验存在。机械规则包括：`entry.RunCmd` → `cli.RunCmd`；`s.Symbol` → `s.Ins`；`len(s.Entrys)`/`len(s.Exits)` → `s.Orders().PendingEntries()`/`PendingExits()`；`btime` 会话/日历函数 → `calendar.X`；`DataSub{ExSymbol:}` → `Ins:`；已解散 `utils` 包的 125 个符号；`Short: expr` 提前为 `side` 变量；顶层 `WsSubs` 入 `Spec`；`Infos: 变量`、`OnPairInfos: nil`/`WsSubs: nil`、`core.LiveMode`。函数字面量形态的 `OnWs*` 并入 `OnData` 角色、`env.Data` 改 `sync.Map` 调用、批量权重键改 sid、持有 job 的函数内 `orm.GetExSymbolCur`/`core.MinStakeAmount`、`orm.ExSymbol` 类型已自动改写。仍需人工（每处带建议替换）：`s.MaxOpenLong/Short` 的写入、`exg.Default`、对 `s.Entrys` 的遍历或切片、`OnWs*` 的非字面量形态、再平衡函数里读键的写法；转换后仍无法编译的 24 个语料文件中 17 个是样本自身缺陷（v0.6.0、v0.7.0、v0.8.0、v0.9.0、v0.9.7 各版都不能编译），其余 7 个含上述需人工决策的位置；可转换的 60 个中 53 个转换后可编译。指引见迁移表“Step 4” |
| 补3 稳定集合与迁移器的缺口（`core.OdDirtShort`、`core.SplitSymbol`、`core.MinStakeAmount`、`orm.GetExSymbolCur`） | 已有 | `core` 的稳定名单增加下单词汇常量 `OdDirtShort/OdDirtBoth/OdDirtLong`、`OrderTypeEmpty/Market/Limit/LimitMaker`、`AmtDust` 与纯函数 `IsLimitOrder`、`SplitSymbol`（稳定面里 `ExitReq.Dirt`、`strat.OrderType(t)` 的取值词汇；常量与纯函数，可达面守卫零发现）。需要 `strat.Side` 的位置迁移器仍改写为 `strat.Long/Short/Both`，包在 `float64(...)` 里的方向常量也直接改写。`core.MinStakeAmount`、`orm.GetExSymbolCur` 已删除且没有等价的机械改写，为 `manual` 站点，逐处报告并给出稳定集合内的替代（`s.Facts().Rules().MinNotional/MinQty/Lot`；`OnDataSubs` 里的 `s.Feeds().Ref(symbol, tf, warmup)`）。迁移后文件里其余稳定集合之外的 `pkg.Name` 逐处以规则 `outside-stable-set` 报告（`--json` 的 `sites[]`，`severity: manual`，每次运行都报告）。77 个语料迁移后仍在集合外的名字由 `TestCorpusStaysInStableSet` 按次数列出（当前 10 个名字共 15 处：`orders.ProcessJobOrders` 4、`exg.Default` 3，`btime.ToDateStr`/`UTCStamp`、`core.DefaultDateFmt`/`LiveMode`、`colls.KeysOfMap`、`corr.CalcCorrMat`、banexg `utils.PopMapVal` 各 1；`strat.BarEvent` 1 是夹具引用了不存在的名字）；可编译数为 53/77，其中可编译且全部在稳定集合内的为 46（下限 `corpusStableFloor`）。`OnPostApi` 回调的参数类型改为稳定集合内的 `strat.ApiCaller{User, Roles}`（不含令牌、客户端地址与其他账户的角色；`core.ApiClient` 已删除），迁移器把 `*core.ApiClient` 改写为 `*strat.ApiCaller`、`AccRoles` 改写为 `Roles`，`Token`/`IP`/`UserAgent` 为 `manual`；可达面守卫新增凭据规则（策略可取得的值上名字或类型像凭据的字段与方法结果即为发现，当前零发现）。未解决：辅助回调里处理下单请求的 `orders.ProcessJobOrders` 在稳定集合内没有对应入口，见 §3 |
| 补3 gonum `optimize.NewPrinter`/`Printer` 的写句柄 | 已有 | `gonum.org/v1/gonum/optimize` 由整包改为按符号收窄（`tool sdk-imports --json` 中 `mode` 由 `module` 变为 `symbols`，列出除 `Printer`、`NewPrinter` 之外的全部导出名）：`Printer.Writer` 持有进程标准输出的写句柄。可达面守卫的禁止项增加流句柄（`io.Writer`/`io.Reader` 系接口、`io/fs.FS`、`bufio`、`log.Logger`、`os.Process`），对全部稳定集合（banbot 各包、banta、gonum、banexg/zap 名单）重新求值只有这一处发现；其余整包条目（`strat`、`strat/kit`、`factor/core`、`factor/stat`、`factor/strategies/statarb`、banta、gonum 的 `floats`、`floats/scalar`、`mat`、`mathext`、`stat`、`stat/distuv`）不 import `os`、`net`、`os/exec`、`syscall`，没有文件、网络、进程或环境变量访问（`mat` 的 `MarshalBinaryTo`/`UnmarshalBinaryFrom` 只使用调用方传入的 `io.Writer`/`io.Reader`） |
| 探1 `tool config-upgrade` | 已有 | 与 bansite 自研转换器在 21 份配置上一致；`${VAR}` 原样保留 |

### 2.6 实盘与账户

| 条目 | 状态 | 现状 |
|---|---|---|
| #40 按 client id 查单的声明（binance、aster、全场所） | 已有 | banexg `ClientOrderTraits` 的 `Lookup` 取代两个 bool：`any`（任何状态的订单都能查到）、`unspecified`（能查，文档未写返回哪些状态）、`open`（只查到未结订单，或适配器只扫描未结与有限历史）、`none`（官方 API 没有按 client id 查单：明确为否）、空（未知：适配器没做或文档没写，`LookupNote` 说明是哪一种）；`LookupWindow` 是有成交的已结订单的最短官方保留期（0 = 文档未写保留期，不等于“无限期”；`LookupWindowUnlimited` = 文档明确写了无期限，目前没有场所）；`LookupEvidence`（`documented`/`inferred`/`unknown`）与 `LookupSource`/`LookupRetrieved`/`LookupNote` 单独记录。判断函数：`CanLookupByClientID()`（`any`/`unspecified`/`open`），`NotFoundProvesAbsent(age)`（仅 `any` 且 `documented` 且保留期有文档（正的 `LookupWindow` 且 `age` 不超过它，或 `LookupWindowUnlimited`）时，“无此订单”能证明场所没有该 id 的在途或已成交订单，没有成交的已结订单可能更早被清除，对重发无影响）。35 个场所：`any` 13（binance 90 天、aster、bitget、bybit 7 天、cryptocom、extended、htx 2 小时、hyperliquid、kucoin 7 天、mexc 7 天、oanda、okx、webull）、`unspecified` 4（alpaca、bingx、edgex、grvt）、`open` 5（backpack、gate、lighter、pacifica、paradex）、`none` 6（ctrader、dydx、longbridge、saxo、tiger、zerodha）、未知 7（coinbase、deribit、ig、kis、kraken、tqsdk、tradovate）；证据 `documented` 17、`inferred` 11、`unknown` 7。其中只有 bybit（`any`、`documented`、7 天）在 `age` ≤ 7 天时满足 `NotFoundProvesAbsent`；aster、hyperliquid 虽为 `any`+`documented`，但文档未写保留期，不满足；其余场所“无此订单”不能证明原单不存在。binance/aster 的 `FetchOrder` 只给 client id 时只发 `origClientOrderId`（期权 `clientOrderId`），不再带空 `orderId`，都缺则 `CodeParamRequired`；二者按 `any` 声明（binance 的现货/保证金页未写范围与保留期，整体 `inferred`）。全部依据官方文档与适配器代码，没有带凭据的真实请求验证。依据与来源见 banexg `docs/error_codes.md` 的表与各适配器 `client_order_traits.go`。banbot 不读这些字段（`CodeDuplicateRequest` 仍按“订单可能已存在”处理） |
| 乙21、补4 账户体检 | 已有 | `tool check-account --json [--account NAME] [--env prod\|test] [--type TYPE,…\|all]`：只读、不占租约、不下单；`--env` 缺省跟随配置的 `env`；退出码 0 全部通过、2 有失败。按市场类型逐个体检与报告（`schema_version` 3：`accounts[].market_types[]`，账户层的 `position_mode`、`errors` 等字段在其中，新增 `selection`；合约类型带 `position_policy`/`position_issue`，见 §4）：缺省为配置给该账户声明的市场类型（不是适配器默认类型），`--type linear` 等指定类型，`--type all` 取场所适配器单独读取账户的全部类型（banexg `Describe(venue).AccountMarkets`）；同一账户绑定多个市场类型时不再整体以 `no_trading_venue` 跳过。实盘启动（`preflight.VerifyLiveAccounts`）与本命令共用同一实现（`checkAccountTypes`）：市场集合绑定的每个账户的每个市场类型都检查，任一类型失败即整个账户失败，无法检查（场所不可达、凭据被拒、市场表或余额读不到、运行时状态缺失）一律阻止启动而不是跳过；`wallet_amounts` 下限在多类型账户上取各声明类型中余额最大的钱包比较；同一次运行的各账户全部通过之前没有机器人越过检查阶段 |
| 乙23 实盘静态校验 | 已有 | `tool validate-config --for live`：不要求时间范围、不联网；需联网的检查由 `check-account` 覆盖 |
| 乙24 只平不开 | 已有 | `GET/POST /api/bot/open_gate`，启动键 `entry_gate.allow_open`；关闭后新开仓以 `entries_closed` 拒绝，平仓与止损止盈照常；状态见 `exec_status.entry_gate`；操作员关闭重启后保持 |
| 乙25 平仓判定 | 已有 | `bot_orders`（`enter_intent`/`exit_intent`）与 `SignalOrderMsg`（`signal_version` 3）给出 `is_exit` 与 `position_side`。不提供 `reduce_only`：引擎不记录是否带场所的只减仓标志 |
| A3 风险摘要 | 已有 | `GET /api/bot/risk_summary`（MCP `get_risk_summary`）；`exec_status` 含开仓闸门、冻结与熔断状态 |
| W1 拒单原因 | 已有 | `rule.RejectCodes()`（`market/rule/reject_codes.go`）为唯一来源，bandoc `reports.md` 的拒单表由测试与代码对齐 |
| 复8 banexg | 已有 | grvt、longbridge、okx 查不到订单统一返回 `CodeOrderNotFound`；`Status` 为 suspended 时 `Active` 置 false；可选能力 `ClientOrderTraitsCapability`（重复 clientOrderId 的行为与按 client id 查单的能力 `Lookup`，后者另有 `LookupEvidence`/`LookupSource`/`LookupWindow`，见 #40；每项带 `Scope`/`Window`、`Evidence`（`documented`/`inferred`/`unknown`）、`Source`/`Retrieved`、`MaxLen`/`Charset`；35 个场所中 7 个 `documented`、14 个 `inferred`、14 个 `unknown`；各场所拒绝重复订单号的错误统一为 `CodeDuplicateRequest`）；`CodeExecutionUnknown` 的处理规则见 banexg `docs/error_codes.md`。banbot 对该码不重发、按 client order id 对账 |
| A1 多账户 `api_server` | 已有 | 一个机器人的所有账户（实盘 `prod` 与模拟盘 `dry_run`）共用一个 `api_server`：一个端口、一套登录与 JWT、一个 WebSocket 枢纽、一条网关链路，账户相关接口按请求头 `X-Account`（`/api/inspect_result` 取查询参数 `account`）分发到该账户自己的运行时，路径、参数、载荷与单账户时完全相同。`POST /api/login` 的 `accounts` 是该用户在 `api_server.users[].acc_roles` 的授权映射，切换账户只换 `X-Account`。错误：缺 `X-Account` 为 400；无授权或账户不存在为 403（不泄露账户是否存在）；该账户的运行时尚未启动为 403，稍后重试；无令牌 401；只读角色调用写接口 403。`/api/bot/ws` 的账户走子协议 `account.<base64url 账户名>`。每个账户各有审批服务（规则按 `rules[].account` 加载，日志按账户分目录 `<数据目录>/approvals/<账户>`，真实账户同样可用），批准一个账户的申请不会放行另一个账户的。`gateway_link` 一次 hello 上报全部账户（节点令牌与 `grants` 须覆盖），`gateway_read` 按 `X-Account` 选读取器。`dry_run` 下没有 `account` 的策略仍只用一个账户（默认账户，否则按名称第一个，启动时警告），多账户模拟盘须给每个策略写 `run_policy[].account`。实现：`web/live/main.go` 的 `apiServer.Attach`、`web/live/common/fleet.go`；Dash UI 的账户切换沿用登录的 `accounts`；单账户机器人行为不变。守护：`TestMultiAccountServerEntryReadExit`（dry_run 与 prod）、`TestMultiAccountDashboardWebSocketFollowsAccount`、`TestMultiAccountGatewayLinkAnnouncesEveryAccount`、`TestMultiAccountApprovalsAreIsolatedPerAccount`、`TestLiveRunServesTwoAccountsFromOneDashboard`。脚本宿主（`scriptShared`）按账户登记运行时，脚本通知与预授权消息经各自账户的通知会话发出。Telegram：一个 bot token 只允许一个命令监听，仍只在第一个可交易账户上运行，但服务进程内全部账户，命令按 `/switch` 所选账户转到该账户自己的运行时，多账户且未选择时改变交易的命令被拒绝；非监听账户的消息不经 Telegram 发出。 |
| #15(2) 测试网（`env: test`）实盘接线 | 已有 | `env: test` 的实盘、Hub 机器人、启动检查（含持仓模式策略）、`tool check-account`/`tool position-mode` 与多账户 Dashboard 走与 `prod` 同一条代码路径，连场所的测试网/沙盒/模拟盘：下单先持久化后发送、对账与重启恢复不变。凭据取 `accounts.<名>.test`，生产密钥不发往测试主机，反之亦然（banexg 传输断言覆盖每个场所）；缺失时 `account_credentials`（字段 `accounts.<名>.test`，消息带 `TESTNET`）。测试网账户是独立身份：场所会话身份 `venue/type/test`，账户目录、发送者租约、审批、journal、Dashboard 环境徽标与通知（`[TESTNET]`）都与生产分开，并持有围栏发送者租约。交易场所没有测试环境（`tool venues` 的 `modes.testnet` 为 `false`）时启动失败，问题码 `venue_no_testnet`（字段 `markets.<标签>.venue\|broker`），绝不回落到生产主机；`env: test` 下 K 线与品种库读生产公共数据（无凭据），只有下单会话连测试网；回测等非实盘运行里 `env: test` 按 `dry_run`。只凭文档、未经真实测试网验证的场所见 banexg `docs/support.md` 的验证记录（目前核实过的有 binance 现货、okx 模拟盘现货、gate USDT 永续、deribit、alpaca paper、saxo SIM）；Binance 合约测试网有可选联网测试 `TestBinanceFuturesTestnetCheckAccount`（`BANBOT_TESTNET_BINANCE_KEY/SECRET`，缺失时跳过） |
| #15(3) 多市场受管模拟盘 | 已有 | 开发端受管模拟盘接受配置里的全部市场（1–16 个，每个写明 `type` 与下单场所，可属于不同场所、日历和币种）：每个下单场所一个无凭据的模拟账户。`POST /api/dev/deploy/preview` 请求 `account`（各市场默认）与可选 `accounts`（市场标签→账户），响应增 `markets[]`（`label venue type account`）；`GET deploy/options` 增 `markets[]`。运行记录按市场分节：`GET deploy/run(s)` 的 `markets[]`（`label venue type account lifecycle`），顶层 `account`/`lifecycle` 是第一节的；每个市场的日净值用机器人自己的 `GET /api/bot/strategy_equity`（按 `X-Account` 取账户）。转实盘评审 `POST deploy/live-preview` 请求 `account` 与可选 `accounts`，响应 `markets[]`（`label venue type account ready checks`）与总检查单，检查项带 `market`/`account`；每个市场各自检查执行声明与该场所凭据，多市场时 `deploy_live_markets_ready` 在任一市场不满足时失败，整个部署不可转实盘。旧单市场运行记录仍可读取，只写新形态。受管模拟盘仍是 `env: dry_run`（无凭据的纸面账户，不向场所下单），与测试网实盘（#15(2)）是两件事 |
| 45 账户与场所会话绑定 | 已有 | 一个账户只驱动一个场所会话（下单场所 + 市场类型）。`accounts.<名>.venue` 选场所，新键 `accounts.<名>.market_type`（`spot`/`margin`/`linear`/`inverse`/`option`）选市场类型；只有一个会话时两者都可省略。(a) 多场所 `dry_run` 的最小写法：每个场所一个无凭据账户 `accounts.<名>: {venue: <场所>}`，一份无 `account` 的 `run_policy` 就在所有账户上运行（`config.PolicyAccounts` 对所有环境同一规则，此前 `dry_run` 与回测只用 `default` 或排序第一个账户，这是行为变化）；只写 `accounts.default: {}` 现在被 `validate-config --for live` 报 `account_venue_invalid`（字段 `accounts.default.venue`）。(b) 同一场所现货加合约：每个市场类型一个账户并写 `market_type`，两个账户可用同一组 API 凭据；不写时报 `account_market_type_invalid`（字段 `accounts.<名>.market_type`），同类型因 `options`/`kind` 分成多个会话报 `account_session_ambiguous`，写了但场所没有该类型的市场在加载时报同一代码；运行中没有账户交易的下单市场为 `market_without_account`：有 `run_policy` 运行其上为错误，否则警告。静态检查与启动共用 `config.Config.BindAccount`，表驱动测试 `TestStaticBindingAndStartResolveTheSameWay` 断言二者一致；文档示例由 `TestDocBindExamplesPassLiveValidation` 逐个过 `validate-config --for live`。统一账户的场所（现货与合约共用一份交易所钱包）不由 banbot 拆分，各账户用自己的 `execution` 资本与风险上限划分额度；banexg 没有声明“统一账户”的能力，未新增。受管模拟盘仍是每个场所一个市场类型（同一场所现货加合约返回 `deploy_market_accounts`） |

### 2.7 因子研究与报告

| 条目 | 状态 | 现状 |
|---|---|---|
| F1 结构化校验错误 | 已有 | `validate`/`explain` 返回 `{severity,code,path,line,column,message}`，进程内函数 `expr.Diagnose`。没有 PIT 警告（编译器无此信息） |
| F2 元数据 | 已有 | `tool expr-catalog --json`：函数调用形式、各类 K 线字段、标准基本面字段的单位/符号/说明。`extra` 长尾字段无元数据 |
| F4 分析输出 | 已有 | `factor-analysis` 含多空序列、组合毛/净收益与单边换手、相关矩阵（`schema_version` 仍为 1） |
| F5 多 horizon | 已有 | 每个 horizon 只丢弃自身未成熟的截面并计数，按 horizon 输出 IC |
| F10 `in_index` 入参 | 已有 | `in_index`/`has_flag`/`member` 的组参数在编译期校验，回放与实盘在成分库不存在该组时报错 |
| 日线当地零点与因子决策网格 | 已有 | 约定：会话日历市场的日线标签是首个交易日的当地零点、`EndMS` 是收盘（`09_calendar.md`），不要平移到 UTC 零点；因子引擎的决策网格改为日历 bar 结束时刻（含夏令时），日线在收盘可见；网格错位时运行以 `factor_grid_misaligned` 错误（`incomplete`）结束，`events.jsonl` 的 `run-completed` 行与 `factor-analysis --json` 的 `issues` 给出代码、路径、期望/实际相位和样本时间；跨市场时网格跟随多数日历，其他日历的流用 `asof`（`07_factor_engine.md`） |
| P2 年化 | 已有 | 引擎按 `annualDays` 年化；`detail.json` 增 `dailyReturns`，`metrics.MeasuresByReturns(returns, annualDays)`。Web UI 的 `web/ui/src/lib/results/return-stats.ts` 用同一公式和报告的 `annualDays`（共享夹具 `opt/metrics/testdata/return_measures.json`） |
| 补1 年化收益 | 已有 | `detail.json` 增 `annualReturnPct`（百分数，可为 `null`）、`annualReturnDays`、`annualReturnMethod`（`cagr_observation_days`）、`annualReturnReason`，均恒输出，`schema_version` 仍为 1。定义：观测日几何收益按 `annualDays` 折算，`(∏(1+r))^(annualDays/n) − 1`，与夏普/索提诺同一组观测日与年化因子。观测日少于 30（`too_short`）、权益归零（`total_loss`，含爆仓）、没有观测日（`no_observations`）时为 `null` 并给出原因。文本报告恒有 `Annual Return %` 行；`metrics.MeasuresByReturns` 返回 `ReturnMeasures{Sharpe, Sortino, AnnualReturn}`，`metrics.AnnualReturnOf` 单独可用。`card.json` 只有曲线，没有指标；分组行不输出年化收益（分组曲线只覆盖该组订单的时间段）。见 bandoc `reports.md`「年化与风险指标的采样单位」 |
| P4 分项费用 | 已有 | `detail.json` 增 `feeBreakdown`（六项之和等于 `totFee`，另有逐交易日 `daily[]`） |
| F6 研究输出目录 | 已有 | `research --out DIR` 写与 `backtest --out` 同一布局的运行目录，并写 `run-manifest.json`（`schema_version` 1、`kind` `factor_run`、`command`、`status`、`strategies[]`、`artifacts[]{role,path}`，role 取 `config`/`resolved_config`/`events`/`result`/`strategy`/`account`，路径为目录内相对路径）。`backtest --out` 同样写清单。`factor-analysis` 经清单找 `events.jsonl`，清单损坏或版本不识别报 `invalid_artifact`，无清单的旧目录回退到 `events.jsonl`。布局见 bandoc `factor.md`。`research` 的工作流子命令（`init`/`status`/`advance` 等）用自己的 `RUN_DIR` 工作区，不属本布局，未接 `--out` |
| F7 选股漏斗 | 已有 | 因子策略配置 `run_policy[].factor.screen: {steps:[{name,expr}], rank:{expr,order}, top, detail}`：条件（表达式 > 0 且有效才保留）→ 排名 → 前 N，表达式用 `factor/expr`（含 `in_index`/`has_flag`/`member`），不引入第二种语言。漏斗编进因子计划的 `screen_*` 列，决策时收窄 `Investable`/`Tradable`，并写 `screen-funnel` 诊断（每步 `remaining`/`dropped`/`invalid` 与名单）。`bot screen --policy P --asof T [--from T] --json` 返回 `{schema_version,policy,as_of_ms,decision_time_ms,steps[{name,kind,expr,remaining,dropped,invalid,names[{sid,symbol}]}],selected[]}`；预览是到 as-of 决策为止的只读回放，不看未来，退市/未上市品种取值无效被计入 `invalid`；测试断言预览与运行逐决策选同一批品种。不是 goods 的 `markets.<label>.universe` 生成器，只用于因子策略；递归指标（如 ema）依赖回放起点，要与运行逐位一致须用 `--from` 等于运行起点。缺省起点向下对齐到该策略决策周期的边界（日频 UTC 零点；请求 41），`no_decision` 的 `error.details` 带 `reason`/`earliest_from`/`earliest_from_ms`/`decision_interval_ms`；没有因子策略的配置先于回放返回 `no_factor_policy`，`factor-values` 同（请求 43） |
| F8 因子值预览 | 已有 | `bot factor-values --policy P --spec FILE --sid N... --from T --to T [--max-rows N] [--max-days N] --json`，经与运行相同的因子会话回放，只读。返回 `{schema_version,policy,from_ms,to_ms,sids,symbols,missing_sids,columns,rows[{time_ms,sid,column,value,validity}]}`；硬上限 sid 100 个、区间默认 400 天/上限 3660 天、行数默认 2 万/上限 20 万，超出是 `bounds_exceeded`（`details{bound,limit,got}`）。回放从 `--from` 往前留一个预热段，所以值与完整运行逐位相同（测试与回放副产物 panel 比较）；截面列仍看整个池 |
| W2 markets 块生成 | 已有 | `tool market-block [--item FILE｜--label --profile --data --broker --type --asset --kind --quote --settle] --json`：输入是 `tool markets --json` 的条目，输出 `{schema_version,item,block,yaml}` 的最小合法 `markets.<label>` 块（数据与下单同场所写 `venue`，否则 `data`+`broker`；`profile` 等于标签时省略；空过滤和空 `type` 省略），经配置加载器同一套校验（场所注册表、profile、type、asset/kind/quote/settle），失败为 `invalid_market` 并带 `issues[]`。函数 `config.MarketBlock`/`MarketBlockYAML`。测试遍历目录中每个 profile × 数据场所 × 下单场所 × type × 标签的组合，生成块过校验并经加载器往返为同一条目 |
| W4 非加密建议值 | 已有 | `tool suggest-values --sid N (--profile P｜--market L) [--timeframe 1d] [--asof-ms T] [--lots 10] --json`，只读已存数据：`{schema_version,backend,note,sid,symbol,profile,kind,quote,settle,lots,inputs,items[]}`。`inputs` 含已存乘数、`lot_qty`、最小量/最小名义、保证金率、最新已存收盘价、其 bar 时间与 `as_of_ms`；`items[]{name,value,currency,formula,reason}` 为 `lot_notional`（一手名义 = 手量 × 乘数 × 价，反向合约按面值/价）、`min_order_notional`、`stake_amount`、`lot_margin`（规则集 `InitMargin`）、`wallet`（`lots` × 一手保证金）。算术用规则集自己的 `Notional`/`QuoteValue`/`InitMargin`，场所事实只来自已存元数据与 profile，banbot 无场所专属代码。数据不足时 `value` 为 `null` 并给类型化 `reason`（`no_price`/`missing_multiplier`/`missing_lot`/`missing_margin`/`missing_input`），绝不猜数；金额以计价币计（`items[].currency`），不折算为 `base_currency`；这些是建议值，不是场所限制，也不是投资建议 |
| P3 分策略、分市场日净值 | 已有 | 回测：`detail.json` 增 `strategyEquity`（缺省省略，旧文件没有）；实盘/模拟盘：`GET /api/bot/strategy_equity?start_ms=&end_ms=`（MCP `get_strategy_equity`，`read` 级，按 `X-Account` 取账户；起点晚于终点 400；无历史时返回空数组）。同一形状：`{schema_version:1, currency, initial, dates:[UTC 日结束 ms…], equity:[…], strategies:{series:{名称:[累计贡献…]}, unattributed:[…]}, markets:{同左}, sum_rule}`。口径：序列是累计贡献不是净值，等于该策略（市场）当日结束前已平订单的净盈亏（含手续费、资金费）加当日持仓订单的浮动盈亏；每天、每个维度 `equity[i] = initial + Σseries[*][i] + unattributed[i]` 严格成立，`unattributed` 是余数，只含没有订单归属的部分：回测为入金/出金/转账、闲置利息、不在订单上的费用与资金费、汇率重估、缺汇率币种、强平清零、浮点舍入；实盘/模拟为浮点舍入、订单库里已不存在或事后改写的订单、以及改动前写入且没有持仓拆分的快照里多策略（市场）同时持仓的日子；无策略名/市场的订单归名称 `unknown`。`dates` 与 `dailyEquity` 第一列同一网格。实盘/模拟盘读 `equity_snapshot` 与订单，不读 K 线；每个 `equity_snapshot` 行（每 5 分钟）带 `open_attr`（持仓订单盈亏按策略、按市场的和，同一趟遍历得到），往日持仓盈亏据此逐日归到各策略与市场；改动前的旧行没有拆分，仅当日持仓全属一个策略（市场）时归入，否则留在 `unattributed`。按订单币种直接求和不换汇。JSON 形状不变（`schema_version` 仍为 1，只是值变化）。回测每个 bar 只多一次整数判断，日末快照遍历新平订单与持仓。 |

### 2.8 第 8 批请求（40–46，来自 bansite 登记表）

| 条目 | 状态 | 现状 |
|---|---|---|
| 41 `screen` 默认回放起点 | 已有 | 无 `--from` 时起点 = as-of 减预热段再减 30 天，并向下对齐到该策略决策网格的周期边界（日频 UTC 零点、小时频整点、多日线引擎原点，由策略的决策周期推出，不写死一天）；as-of 可以是任意时刻。真库复现：日线存储 + 不在零点的 as-of，默认起点不对齐时 `no_decision`，对齐后选出当日决策（TimescaleDB 与 QuestDB 同结果）。仍无决策时 `error.details` 带 `reason`（`from_after_asof`、`from_not_aligned`、`incomplete_inputs`、`window_no_decision`）、`from_ms`、`decision_interval_ms`、`earliest_from_ms` 与 RFC 3339 的 `earliest_from`（对齐到周期边界、可重试的最早起点），用它重试在真库测试里有决策。显式给的 `--from` 不改写，应落在决策周期边界上。站点场景（只存小时线、日频决策）已在真库复现并通过（两库同结果）：日线是存储周期，读取时不由小时线现算，下载器写小时线时 `AggBig` 会刷新日线表；若日线表未刷新（只写了小时线），任何起点都无决策，此时 reason = `incomplete_inputs`，消息指向 `kline agg`（该情形不是起点问题，`earliest_from` 无助）。此前“对齐起点仍无决策”的疑点即由此而来 |
| 42 `check-account` 持仓模式样例 | 已有 | 样例文件由引擎自己的检查路径对离线场所替身生成：`entry/preflight/testdata/check_account_position_mode/{oneway_account,hedge_account,position_mode_mismatch,position_mode_unsupported,position_mode_unknown}.golden.json`（`schema_version` 3 的 `data`），测试 `TestCheckAccountPositionModeSamples` 逐字节比对并另断言关键字段，`UPDATE_GOLDEN=1` 重新生成。CLI 没有离线模式（`tool check-account` 总是连场所；不为生产二进制加假交易所），这些 golden 文件就是契约样例。真实账户的持仓模式仍只由离线替身验证（见 §4） |
| 43 `screen`/`factor-values` 的 `no_factor_policy` | 已有 | 没有因子策略的配置在任何回放阶段之前由 `buildFactorConfigs` 返回 `ErrNoFactorPolicy`：`screen` 与 `factor-values` 都得到 `no_factor_policy`（此前泛码 `query_failed`），`research` 的错误文本不变但可用 `errors.Is` 识别；纯时序配置的单元测试与真二进制各跑过一次 |
| 46 `migrate-strategy` 站点行号 | 已有 | `--json` `schema_version` 4：`sites[].line` 恒为**原文件**（转换前）的行号，新增 `new_line`（转换后文件里同一处的行号；仅当转换删除了该处代码时省略；配置站点只有 `key`）。此前 `manual` 站点是转换后行号、`review` 站点是发现它的那一轮改写的中间源码行号，已统一。跨多轮改写、代码被移动（函数字面量并入 `OnData`）后仍正确，测试逐站点核对原文件与转换后文件的对应行都含该符号；`--help`、bandoc `cli_json.md`/`upgrade_guide.md`、doc/project/04 已写明 |

## 3. 未做的条目

| 条目 | 结论 | 原因 | 工作量评估 |
|---|---|---|---|
| W3 策略 lint | 未做，不建议做 | 静态检查不可靠；运行期的前视对照更可靠 | — |
| W5 非加密 PIT 宇宙 | 未做 | 成分已按时点、`top_by` 只读历史 K 线；建议先用 A 股端到端验证缺口 | 未评估 |
| 稳定集合内的“辅助回调处理下单请求”入口（现为引擎 API `orders.ProcessJobOrders`） | 未做 | 需在 `strat` 增加作者侧入口并经 `strat.Host` 接到运行时订单处理器，属新 API 且在下单路径上；迁移器目前逐处以 `outside-stable-set` 报告 | 约 1 天（含基准对照） |
| 乙25 `reduce_only` | 不提供 | 引擎不记录是否带场所的只减仓标志 | — |
| #15(1) 跨场所/多市场混合回放 | 无排期 | 混合回放只允许一个市场 | — |

## 4. 未决与未核实

- **#8 发版**：待用户决定（tag、go.mod 去 `replace`、`compile_version` 语义）。
- **#20 纸面交易未核实的部分**：真实券商下 A 股/港股单、真实行情驱动的纸面交易、港股端到端。
- **`bt_compat: v0.9` 残差**：`maxFundOccup`/`maxOccupForPair` 比 v0.9.7 高约 0.865%，无法复现，对照时豁免。
- **实盘账户检查的两项决策**：持仓模式已统一（`accounts.<名>.position_mode`，默认 `oneway`；内嵌启动、Hub 注册与 `tool check-account` 同一判定，输出 `position_policy`/`position_issue`，`schema_version` 3；Dashboard 面板与 `tool position-mode` 提供显式切换）。原生双向持仓执行只有 Binance 系（Binance、Aster）实现，OKX、BingX 只有持仓模式的读写接口（依据文档）；切换与错误码（-4059/-4067/-4068、OKX 59000）只用离线替身验证，未在真实账户上验证；`tool position-mode` 取的账户租约（键含 `--env` 对应的会话身份）覆盖嵌入式的生产与测试网机器人，不覆盖 Hub 机器人（Hub 机器人没有场所会话）。场所不报告交易权限时（无 `AccountAccessFetcher`）仍放行，记 `trade_permission_unknown` 告警，只有余额读取验证了凭据；实盘有账户时合约杠杆分档加载失败不再回退默认分档，启动失败（回测、数据命令、无凭据不变）。
- **banexg `ClientOrderTraits`**：14 个场所（ctrader、deribit、dydx、edgex、extended、gate、htx、hyperliquid、ig、mexc、tiger、tqsdk、tradovate、zerodha）的重复 clientOrderId 语义为 `unknown`（未找到可靠官方说明），另有 14 个只是 `inferred`（由官方错误码推断）；按 client id 查单的 `Lookup` 另有独立的未知/证据记录（#40）；只有 `documented` 且作用域为 `forever`/`window` 的拒绝/幂等场所的 `ResendDetectable()` 为真，其余场所按“重发不安全”处理（banbot 不重发，按 client order id 对账）。
