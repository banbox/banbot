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
| 7 | P0 | 已有（W14-UPGRADE；W18-MIGRATE：逐文件容错，77 个真实旧策略语料回归 22→36（第二轮：`Orders().PendingEntries/PendingExits`） 个可编译，`--json` 逐处列出全部 `manual` 站点） | `banbot tool config-upgrade FILE|- [--out F] [--json]`：基于 yaml.Node 改写（保留注释与键序），报告 `{schema_version, changed, valid, applied, removed, review, yaml}`（只含键路径与原因，不含值），`valid` 与 `validate-config` 同一校验，幂等；`banbot tool migrate-strategy [--dry-run] [--json] DIR`（`strat/migrate`）：按迁移表做 AST 机械改写，gofmt 与 import 修正，幂等，`manual:` 行与无法改写处以 file:line 报告 | bandoc `upgrade_guide.md`、`cli_json.md`；`doc/project/01`、`04` |
| 8 | P0 | 待用户决定 | 发版、tag（banbot 与 banexg v1.0.0）、go.mod 去 `replace` 需用户明确授权后执行；`go.mod` 用本地 `replace` 指向 banexg，CI 内改写为检出版本；`compile_version` 语义随发版方案一并给出 | doc/contribute.md「如何发布 go 模块新版本」 |
| 9 | P0/P1 | 已有 | 注册表即进程级默认 `runner.Default()`（模板在策略包 `init` 里传它；测试隔离才用 `runner.NewDefaultRegistry()` + `Config.Registry`）。稳定 import 集合（`strat`、`strat/kit`、`config.RunPolicyConfig`、`cli.RunCmd`、`factor/core`、`factor/runner`、`factor/stat`、`factor/strategies/statarb`、`banta`）由 `TestSDKImportSetSurface` 快照守卫（`internal/archtest/testdata/sdk_import_set.txt`） | bandoc 自定义策略页 `strat_custom.md` |
| 10 | P0 | 已有 | Storage 只读打开（`storage.ReadOnly()`，写、`EnsureSchema`、迁移均被拒绝）；`banbot tool db-migrate --plan/--apply --json`（统一步骤列表，列出 RENAME/DROP/DELETE 与行数估计，计划与执行共用）；破坏性步骤须配置 `database.migrate: true`（否则 `orm.ErrMigrationRequired`）；回滚脚本 `scripts/db_rollback_0_4.sh`（含 `adj_factors` 重建） | bandoc `upgrade_0_4.md`「回退」、`database.md`、doc/project/02 |
| 11 | P0 | 已有 | 旧 `orders.gob`/`detail.json` 与旧配置快照读取兼容，v0.9.7 夹具测试与覆盖清单 | doc/project/01（历史文件兼容清单）、bandoc `upgrade_0_4.md` |
| 12 | P1 | 已有 | `/api/login` 与 `/api/bot/{bot_info,balance,account_snapshot,stg_jobs,today_num,statistics,task_pairs,group_sta,performance}` 响应为类型化结构体，顶层 `schema_version`（当前均为 1，常量在 `web/live/common/schema.go`）、不套信封、字段名不变（`balance` 为 `BalancePayload`，账本账户的 `rate` 为空时省略而非 `null`）；golden：`web/live/portfolio/testdata/golden/*.json`、`web/live/access/testdata/golden/login.json`。站点实际只调用 `/api/login` 与 `/api/bot/today_num` | bandoc `dashboard_api.md`、doc/project/08 |
| 13 | P2 | 已有 | `banbot tool sid export/verify`（`(scope, symbol)` 到 sid 的映射导出与核对，不一致时退出码 1）；`database.sid_registry_url`（QuestDB 多写入方 SID 分配） | bandoc `database.md`「SID 注册表」、`configuration.md` |
| 14 | P0 | 已有 | `bt_compat: v0.9` 预设与 `bt_bar_order`，将旧引擎等价开关（`bt_legacy_*`、`bt_bar_order_seed`、`bt_fresh_equity` 等）归为一组；各 `BtFeatureLevel` 差异清单有金样测试 | doc/project/01（开关与级别差异清单）、bandoc `configuration.md`、`upgrade_0_4.md` |
| 15 | P1 | 已有（W15-CONFIG） | 三项限制的现状与路线集中答复：(1) 混合回放（`replayMixedEngines`）只允许一个市场（`Markets.Sole`，多市场返回 `CodeNotSupport` 并提示只配置要回放的市场），跨场所无排期；(2) `env: test` 在实盘/模拟盘路径被 `config.ValidateLiveEnv` 拒绝，无测试网接线、无排期，验证用 `env: dry_run` 或小额 `prod`；(3) 受管模拟盘要求恰有一个写明 `type` 且带下单场所的市场，不再限 `linear`（任意市场类型，能否纸面交易由预检决定），多市场无排期 | bandoc `factor.md`（时序与截面混合）、`live_trading.md`（能力表）、`paper_matrix.md`；doc/project/06、08「已知限制」 |
| 16 | P2 | 已有（W15-CONFIG） | 正式承诺：任一层字符串值内 `${VAR}` / `${VAR:-默认}` 在 YAML 解码后展开，未设置或为空报 `env_var_missing`、语法错报 `env_var_invalid`（类型化 `config.Issue`，只含字段与变量名），`$${` 转义，键/注释不展开，`$VAR` 不再展开；用户 YAML 可只含 `markets/run_policy`，`venues/accounts/database/通知` 放 worker 本地 `config.local.yml`；层顺序 `config.yml` → `config.local.yml` → `--config`（按序）→ `--config-data` → CLI。守卫：`banbot tool validate-config --user-level --json` 把 `--config`/`--config-data` 视为用户级，字面凭据报警告 `secret_in_user_config`（`${VAR}`、`*_env`/`*_file` 不报）；结果目录配置快照经 `Desensitize` 脱敏（含通知渠道 url/proxy/收件人）；`tool config-upgrade` 保留 `${VAR}` 原文 | bandoc `configuration.md`（凭据与环境变量）、`cli_json.md`；doc/project/01 |
| 17 | P1 | 已有 | 品种中英文显示名：banexg `Market.Names`（lang → 名称）由各适配器按其 API 填写；banbot 侧表 `instrument_name`（键 `(sid, lang, source)`，两个后端同一 `TableSpec`）在市场同步时写入变化的名称；读模型与 `tool symbols` 的每个品种带 `names:[{lang,name,source}]`（`schema_version` 仍为 1），`--q` 匹配名称。未做：用户名称导入命令（`source=user` 只能经 `SaveInstrumentNames` 写入） | bandoc 数据库页「品种显示名」、`cli_json.md`、doc/project/02 §15 |
| 18 | P1 | 已有 | `banbot tool factor-analysis RUN_DIR --json`（`research.Analysis`，`schema_version` 1，逐策略/因子列/标签的 IC、RankIC、IR、五分位均值、逐决策序列与最高分位换手；复用同一 `Accumulator`，不另起引擎）；`events.jsonl` 的 `evaluation` 事件带 `StrategyID`；golden `cli/tool/testdata/factor_analysis.golden.json` | bandoc `cli_json.md`、`factor.md`、doc/project/07、08 |
| 19 | P0 | 已有（W13-SDK + W14-UPGRADE + W18-MIGRATE：第 4 步包搬迁与已移除全局量） | `strat_api_migration.md` 按 `| Old | New |` 两列从 v0.9.6 串联到当前；`manual:` 行写明原因，`info:` 行为纯行为说明；`TestEveryTableRowHasARule` 保证每条机械行都有迁移器规则，`TestGuideLanguagesAgree` 保证中英表逐行一致 | bandoc `strat_api_migration.md`、`upgrade_guide.md` |
| 20 | P1 | 已有 | 能力矩阵（订单类型、做空、T+N、手数、涨跌停、时段、费用、保证金、资金费/换月、公司行为；纸面与回测逐格核对）。结论：受管模拟盘只支持唯一的、写明 `type` 且带下单场所的市场；A 股、港股只能经 `dry_run` 账户且依赖场所下单能力（端到端未核实）；纸面成交与回测共用时段/涨跌停/停牌守卫（`paperMarketSink` 与 Hub `settle-market` 路由），永续资金费取场所真实费率（`funding_policy: venue-rate`，缺省）或显式 `explicit-zero`；期货涨跌停带与维持保证金规则与回测一致 | bandoc `paper_matrix.md`、doc/project/06「纸面交易与回测能力矩阵」 |

## 对 bansite 实测反馈的答复（探测报告 `probe/8714231a.md`）

- `tool config-upgrade`：与 bansite 自研转换器在 21 份配置上一致，无需改动。配置中的 `${VAR}` 在升级输出里原样保留。
- `tool migrate-strategy`：
  - 不可读、不可解析或不可写的文件逐个记入报告的 `failed` 列表并跳过，其余文件继续，命令最终以退出码 1 结束；`--json` 的数组为 `[]`（不再是 `null`）。
  - 77 个样本已作为回归语料（`strat/migrate/testdata/corpus`），迁移后可编译数 22 → 36，并作为只升不降的下限（`corpusCompileFloor`）。其余 41 个中 16 个是样本自身缺陷（缺 import、重复声明、缺 return、`repo01.go` 不可解析），25 个含需人工处理的位置，`--json` 逐处给出 file:line、规则与原因。
  - 新增机械规则：`s.Symbol` → `s.Ins`；`len(s.Entrys)`/`len(s.Exits)` → `s.Orders().PendingEntries()`/`PendingExits()`（SDK 新增的只读计数）；`btime` 会话/日历函数 → `calendar.X`；`DataSub{ExSymbol:}` → `Ins:`；已解散 `utils` 包的 125 个符号；`Short: expr` 提前为 `side` 变量；顶层 `WsSubs` 入 `Spec` 等。
  - 仍需人工：`s.MaxOpenLong/Short` 的运行期读写、`orm.GetExSymbolCur`、`s.OpenOrder` 的 `Infos: 变量`、`core.MinStakeAmount`、`exg.*`、`OnWs*` 处理器、对 `s.Entrys` 的遍历或切片。指引见迁移表“Step 4”。
- 包路径变化（目录重组后）：`colls fsx textx sysx cliui banio sched stats` → `pkg/<name>`；`calendar rule pricing` → `market/<name>`；`rpc` → `notify/channel`；`runtimeplan` → `runtime/plan`；`tools` → `cli/tool/offline`；`derive` → `orm/derive`；`control audit` → `biz/<name>`；`preflight` → `entry/preflight`。迁移器的目标路径已按新路径。
- `bt-opt` 没有 `--out`（旧版同样未绑定）：结果写入 `<datadir>/backtest/bt_opt_<hash>/`，启动日志打印该路径；用 `--datadir` 控制位置。

## 对第二份探测报告的答复（`probe/f4f66a1b.md`）

| # | 反馈 | 结论 |
|---|---|---|
| 1 | `bt_compat: v0.9` 与 v0.9.7 价格不一致 | 已修。预设原先错误地打开了 `bt_legacy_intrabar`（v0.9.7 并不使用该路径）；现在只设 `bt_legacy_exit_price`、`bt_legacy_open_equity`、`bt_legacy_stability`。同一用例逐单字段超容差 496 → 0，资金曲线最大偏差 2.156 → 2.78e-08。`maxFundOccup`/`maxOccupForPair` 仍高约 0.865%：v0.9.7 取旧钱包的可变状态，新账本按“权益 − 按标记价的保证金”计算，无法复现，对照时需豁免这两项。 |
| 2 | `--progress-format json` 只有 init 一行 | 已修。最后阶段完成时必定输出 `pct=1` 的收尾行；`--separate` 也输出进度。只有 `backtest` 接受该参数。 |
| 3 | `db-migrate --apply --json` 的 stdout 混有日志 | 已修。任何 `--json` 命令的日志都改走 stderr，stdout 只有一个 JSON 文档。 |
| 4 | `migrate-strategy` 不改写 `entry.RunCmd`；产物出现 `banbot/calendar` | `entry.RunCmd` → `cli.RunCmd` 已修（此前跳过不导入 `strat` 的文件）。`banbot/calendar` 未复现：迁移器一直输出 `market/calendar`，新增测试校验所有可输出的导入路径与符号都存在。另修 `s.SetData`/`s.InitBar` 的错误目标。 |
| 5 | `detail.json` 省略 `fxUnavailable`、`rejectCounts` | 已修。两者及各列表字段恒输出（`[]`/`{}`）；文档标明“仅在相关时出现”的字段（`liquidated*`、`fundShortage` 等）仍可缺省。 |
| 6 | 迁移后 instrument 的 quote/settle 为空 | 已修。`db-migrate --apply` 从品种名补齐 base/quote/settle（结果新增 `instruments_completed`）。tick、lot、日历等需场所市场表，首次同步前为空，读模型以 `facts_pending` 标明。 |
| 7 | `strat/engine` 文档矛盾 | kb 有误。`RebalanceBatchWeights`、`InverseVolWeights` 等已移入 `strat` 包，`strat/engine` 仍为引擎内部包。 |
| 8 | 策略代码的日志入口 | `banexg/log` 与 `go.uber.org/zap` 已列入稳定 import 集合；示例与文档中的 Go 代码块由守卫测试校验只用稳定包。 |
| 9 | 纯 Stop 入场单的 `StopBars` | 实盘一直生效；回测此前不生效，已修。使用该组合的策略回测结果会变化。 |

单横线长参数（`-config` 等 18 项）不再支持，需改用双横线。

## 对第三、四封反馈的答复（复测 `38be625f` 与安全反馈）

| # | 反馈 | 结论 |
|---|---|---|
| 1 | 配置解析展开宿主环境变量并回显取值 | 已修。解析函数（`ParseRaw/ParseSpec/ParseSpecFiles/ParseStored/UpgradeConfig`，`LoadOptions.Env`）须传 `config.EnvPolicy`：零值即禁用，另有 `EnvExpandAll()`、`EnvAllow(names...)`、`EnvLookup(fn)`。禁用时 `${VAR}` 报 `env_expand_disabled`。展开得到的值在错误、警告、报告中以 `***` 遮蔽。CLI 默认展开（`--no-env-expand` 关闭）；web 请求携带的配置默认不展开（`web --env-expand` 开启）。 |
| 2 | K 线只读读模型 | 新增 `tool bars` 与 `readmodel.Reader` 的 `ReadBars/UnfinishedBar/BarCoverage/AdjustFactors`（两个后端；行为 `orm.DataSeries`，保留自定义列与 NULL）。`--adjust none|pre|post`，默认 `none`；连续合约不支持。缺口回补仍由 worker 执行：`kline down`、`kline repair-ranges`。表结构属内部实现，读模型为契约。 |
| 3 | schema 版本、全表读、scope | `Reader.SchemaStatus` 与 `version --json` 给出期望与当前版本；`ListInstrumentsByIDs` 等改为按键查询；`scope` 取 `exg_real`（非空时）属有意，原 `exchange` 保留为别名并经 `venues[]` 给出。 |
| 4 | 市场规则只读字段 | `tool markets --json` 给出 profile 名称、说明、时区、时段模式；时段钟点来自 `tool calendar --json`。 |
| 5 | `UpgradeConfig` 报告不稳定 | 已修（五处校验改为有序遍历）。 |
| 6 | CLI | `--error-format json` 在子命令前后均可；空库（`auto_create: false`）报 `db_migration_required`；`tool validate-config --for config` 不要求 `time_start`。 |
| 7 | `card.json` | 属稳定产物，带 `schema_version: 1`，见 bandoc reports。 |
| 8 | banexg | grvt、longbridge、okx 查不到订单统一返回 `CodeOrderNotFound`；`Status` 为 suspended 时 `Active` 置 false；新增 `ClientOrderTraitsCapability`（重复 clientOrderId 的行为与能否按其查询；35 个场所中约 17 个为 `unknown`）；`CodeExecutionUnknown` 的处理规则见 banexg `docs/error_codes.md`。banbot 对该码不重发、按 client order id 对账。 |
| 9 | `migrate-strategy` | `engine-types` 应用数 2 → 0 属预期（再平衡函数已移入 `strat`）；可编译数 36 → 38；每条规则须在语料或夹具上命中。 |
| 10 | 稳定 import 清单 | `banbot tool sdk-imports --json`（按包给出 `mode` 与符号），与守卫同源。 |
| 安全 1 | `strathooks.Token` 可在包外构造 | 已修。令牌不可伪造，零值 panic；`Kernel`、注销与替换策略、注册解析器均须令牌。 |
| 安全 2 | `RuntimeConfigFor` 返回完整配置 | 已改为不导出（示例、文档与样本均未使用）。 |
| 安全 3 | `factor/runner` 任意路径读写 | 已修。经 `os.Root` 限定在数据目录与配置文件所在目录。 |
| 安全 4–6 | 符号清单、关闭展开、文本脱敏 | 见上（`tool sdk-imports`、`EnvPolicy`）；脱敏为 `config.RedactConfigText`。 |
| 能力矩阵 | 按市场的只读声明 | `tool capabilities --json`（无需数据库）给出时区、说明、验证状态与各能力；`--coverage` 查询基本面、成分、汇率的已存覆盖。 |

稳定集合现为符号级：`strat`、`orm`、`orm/ormo`、`orm/fin`、`orm/catalog`、`factor/runner`、`banexg`、`banexg/errs`、`banexg/log`、`zap` 均只放行所列符号；`internal/archtest` 的可达面守卫保证这些符号到不了交易所句柄、完整配置、凭据、数据库句柄与执行写入方。编译进引擎的 Go 策略与引擎同进程，`os`、`net`、`reflect`、`unsafe` 等只能由宿主的 import 检查禁止，进程隔离才是真正的边界。

## 对第五封反馈及其补充的答复

编号沿用来信的分组（甲/乙/丙）。

| 条目 | 结论 |
|---|---|
| 丙24 `RedactConfigText` 掩掉键名 | 已修：只掩标量取值，保留键名与结构；非 YAML 或校验失败的文本走逐行处理并失败即关闭。 |
| 丙25 占位符保留原文 | 新增 `config.EnvKeepLiteral()`：保留 `${...}` 原文；这样解析出的配置不可运行（`env_literal_not_runnable`）。`env_*` 问题均带字段路径与变量名，不带取值。 |
| 丙26 读模型 | 新增 `ReadCloses`（闭区间）、`BarStats`、`InstrumentQuery.Venues`、`MarketFilter.Venues()`；`MarketFilter` 原已公开。 |
| 丙27 gonum 与 `PortfolioDefinition` | `gonum` 的 `floats`、`floats/scalar`、`mat`、`mathext`、`optimize`、`stat`、`stat/distuv` 纳入稳定集合；`factor/research.PortfolioDefinition` 及收窄后的组合构建接口已开放；策略工厂路径仍不开放。 |
| 丙28 `tool symbols --exchange` | 与 `--scope` 等价：上市品种为上市交易所 MIC，加密与场外为场所 id。新增 `--venue` 按承载该品种的场所过滤。 |
| 甲21 无 `market_snapshot` 的非加密回测 | 离线且场所无法自行给出市场表时，从库内主表构建（规则按时点取）；事实缺失时报 `ErrFactsMissing` 并逐项列出。`tool market-snapshot` 导出快照与 sha256。 |
| 甲22 固定池被周期得分清空 | WARN 给出阈值与各周期得分，`detail.json` 增 `tfScoreMisses`，全部被剔除时报错并列出得分。固定池且只有一个周期时不再按得分剔除（`bt_compat: v0.9` 与 `bt_legacy_tf_score` 保留旧行为）。 |
| 甲23 日历回退 | `detail.json` 增 `annualDaysSource`；日历 id 解析不到时 WARN 一次。 |
| 乙21 账户体检 | `tool check-account --json [--account NAME] [--env prod\|test]`：只读、不占租约、不下单；退出码 0 全部通过、2 有失败。 |
| 乙22 场所目录 | `tool venues --json`（事实来自 banexg）。`default_markets` 只是适配器默认值，不是支持范围的保证。 |
| 乙23 实盘静态校验 | `tool validate-config --for live`：不要求时间范围、不联网；需联网的检查由 `check-account` 覆盖。 |
| 乙24 只平不开 | `GET/POST /api/bot/open_gate`，启动键 `entry_gate.allow_open`；关闭后新开仓以 `entries_closed` 拒绝，平仓与止损止盈照常；状态见 `exec_status.entry_gate`；重启后保持。 |
| 乙25 平仓判定 | `bot_orders` 与 `SignalOrderMsg`（`signal_version` 3）给出 `is_exit` 与 `position_side`。不提供 `reduce_only`：引擎不记录是否带场所的只减仓标志。 |
| 8 发版 | 仍待用户决定。 |
| 17 品种显示名 | 新增 `tool instrument-names import`（CSV/JSON，`--dry-run`）。 |
| 20 纸面交易 | A 股已有端到端纸面测试（集合竞价、午休、停牌、涨跌停、整手、T+1、费用）。未核实：真实券商下 A 股/港股单、真实行情驱动的纸面交易、港股端到端。 |
| F1 结构化校验错误 | `validate`/`explain` 返回 `{severity,code,path,line,column,message}`，进程内函数 `expr.Diagnose`。无 PIT 警告。 |
| F2 元数据 | `tool expr-catalog`：函数调用形式、各类 K 线字段、标准基本面字段的单位/符号/说明。`extra` 长尾字段无元数据。 |
| F3 行级读取 | `tool fin-rows`、`tool constituents`、`tool yield-curve`（两个后端；基本面按公布时间）。汇率见 P1。 |
| F4 分析输出 | `factor-analysis` 增多空序列、组合毛/净收益与单边换手、相关矩阵。 |
| F5 多 horizon | 每个 horizon 只丢弃自身未成熟的截面并计数，按 horizon 输出 IC。 |
| F9 显式品种池 | 权重回放下未配过滤器时显式 `pairs` 即品种集合，不再依赖 `bt_strict`。 |
| F10 `in_index` 入参 | 参数在编译期校验，组不存在时报错。 |
| P1 汇率 | `tool fx-rates [--engine]`；口径：取查询时刻及之前最新一行，先直接币对、再反向、再经账户本位币，缺失不视为 1 或 0。 |
| P2 年化 | 引擎一直按 `annualDays` 年化；`detail.json` 增 `dailyReturns`，新增 `metrics.MeasuresByReturns(returns, annualDays)`。前端 `return-stats.ts` 仍用 365。 |
| P4 分项费用 | `detail.json` 增 `feeBreakdown`（含按交易日）。 |
| A2 记账币种 | 多个 `quote` 或币本位市场未写 `base_currency` 时报 `base_currency_ambiguous`。 |
| A3 风险摘要 | 已有：`GET /api/bot/risk_summary`，`exec_status` 含开仓闸门、冻结与熔断状态。 |
| W1 拒单原因 | `rule.RejectCodes()` 为唯一来源，文档表与代码由测试对齐。 |
| A1 多账户 `api_server` | 未做：Web 层一套处理器绑定单账户，需前置分发，约 5–8 人日。 |
| P3 分策略日净值 | 未做：现有分组曲线逐组读 K 线盯市，成本不可控；可改给“按策略的每日已实现盈亏”，但口径不同。 |
| F6 `research --out`、F7 选股漏斗、F8 因子值预览 | 未做（新功能）。评估：各约 1–2 天。 |
| W2 markets 块生成、W4 建议值 | 未做（新功能）。评估：各约 1–2 天，可做。 |
| W3 策略 lint | 未做，不建议做静态检查；运行期的前视对照更可靠。 |
| W5 非加密 PIT 宇宙 | 未做：成分已按时点、`top_by` 只读历史 K 线，建议先用 A 股端到端验证缺口。 |
