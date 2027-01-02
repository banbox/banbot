# 08 应用编排与接口模块：entry / opt / web / notify/channel

> 本文描述 entry/opt/web/notify/channel（含模型访问包 `llm`）的当前实现。

## 1. 定位与职责

| 包 | 职责 |
| --- | --- |
| `cli` | 命令行前端。`cli.App`（`NewApp`）拥有命令注册表（`AddGroup`/`AddCommand`/`AddCommandFactory`）与进程根 `entry.Root`；包级 `RunCmd`/`Execute`/`ExecuteContext`/`NewRootCommand` 各用一个新 App，没有包级注册表或默认 Process。每个命令组一个子包（`cli/data`、`cli/kline`、`cli/series`、`cli/tick`、`cli/instrument`、`cli/tool`、`cli/live`、`cli/opt`、`cli/research`、`cli/mcp`），命令各自定义 `Options` 结构（`Bind(*pflag.FlagSet)`、`Validate()`），公共 flag 组与 JSON/错误输出在 `cli/cmdkit`。`cli` 位于 `entry` 之上：`cli` 导入 `entry`，`entry` 与 `web` 不得导入 `cli`（`internal/archtest` 的 `sidewaysForbidden`，由 `TestLayerRules` 检查）。`main.go` 只调用 `cli.RunCmd()`。 |
| `entry` | 组合根：显式会话装配（`explicitEntrySession` 持有 Process/Runtime/存储/交易所）、按 `run_policy.engine` 把请求分派到时序或因子路径、Hub 守护进程、因子与混合策略的回测/实盘装配。对外接收类型化的 `Process`/`RunOptions` 与各工具的请求结构；不读 flag，也没有全局参数结构。 |
| `opt` | 回测引擎 `BackTest` / `BackTestLite`、超参优化（bayes / goptuna 系列 / grid）、滚动优化（bt-opt）、回测报告 `BTResult`、工具（订单对比、bt-factor、由订单重建报告、回放）；子包 `opt/search`（采样器与选择器注册表）、`opt/metrics`（纯指标）、`opt/report`（输出写入器）、`opt/tools`（资产曲线合并、结果压缩）、`opt/repro`（确定性结果比对）。 |
| `web` | `web/base` 共享 API（K 线、CSV、指标、WebSocket、HTTP 守卫）；`web/wshub` 泛型 WebSocket Hub；`web/op` 操作层与 OpenAPI；`web/mcp` MCP 注册表与传输；`web/dev/{common,data,editor,backtest,research,tasks,deploy}` 开发 Web UI（领域包共享 `common.Core`）；`web/live/{common,access,safeguard,portfolio,orders,dashboard,gwlink}` 实盘 API（JWT、账户/订单/收益/配置接口）；`web/workspace/*` 与传输无关的工作区业务包；`web/approval` 实盘审批；`web/agent` 浏览器助手（模型经 `llm`）；`web/scriptmcp` 脚本 MCP 工具（`BanScriptManaged` 时拒绝写入，停用除外；机器人规则 API 在 `web/live/safeguard/rules_api.go`，见 `05`）；`web/inspect` 巡检；`web/connect` 开发端与实盘端共用的配对与 API 密钥服务；`web/credential` 凭据生成；`web/opgen` 由操作层生成前端 TypeScript 类型的命令；`web/ui` 前端静态资源下载与服务。 |
| `notify/channel` | 通知会话（包名 `channel`；`Session` 实现 `notify.Notifier`）、渠道注册表、Webhook 渠道（企业微信、通用 Webhook）、Email（发件实现 `notify/mail` 见 [01](01_foundation.md)）、Telegram（通知 + 远程命令）、异常日志通知。 |
| `notify` | 叶子端口包：`Notifier`、`Message`、消息类型常量与 bot 命令端口（订单、钱包、脚本）、`SignalOrderMsg`；biz 只依赖它，不导入 `notify/channel`。 |
| `llm` | 模型访问：聊天模型（`model.ToolCallingChatModel`，OpenAI 兼容与 GLM）与结构化调用（Claude、OpenAI 兼容、GLM）。模型配置类型与继承、环境变量替换位于 `config/llm_models.go`，`llm` 依赖 `config`，`config` 不依赖它。 |

前端 `web/ui` 使用 SvelteKit 3、Vite 8、TypeScript 6、Svelte 5、Tailwind 4、DaisyUI 5 和 klinecharts，构建要求 Node.js 22.17 或更高版本。`vite.config.ts` 配置 SvelteKit、`$lib` 别名和静态适配器，`npm run build` 将中英文页面预渲染到 `dist/`。设计约定见 `web/ui/README.md`。

**前端重建与打包**（命令都在 `web/ui` 下执行，Node.js 22.17 及以上）

1. `npm ci` 安装依赖（`package-lock.json` 为准，约 690 MB `node_modules`）。
2. `npm run check`（生成文案、`svelte-kit sync`、`svelte-check`，须 0 错误）、`npm run lint`（`prettier --check .` 加 `eslint .`）、`npm test`（`node --test "src/**/*.test.mjs" "scripts/*.test.*"`）。这三条命令都先运行 `npm run messages`（`scripts/compile-messages.mjs`），新检出的仓库 `npm ci` 后可直接运行。`messages/*.json` 与源码同样受 prettier 约束，改完文案用 `npx prettier --write messages` 整理。
3. `npm run build`：`vite build` 经 `paraglideVitePlugin` 先把 `messages/` 编译到 `src/lib/paraglide`（已忽略，不入库；单独编译用 `npm run messages`，编译选项都在 `paraglide.config.js`；inlang 插件是本地开发依赖，不从 CDN 拉取，缺失时构建报错），再由 `@sveltejs/adapter-static` 预渲染中英文页面，输出到 `web/ui/dist/`（约 10 MB，`web/ui/.gitignore` 已忽略，**不提交**）。
4. 冒烟：把 `dist/` 内容复制到某个数据目录的 `uidist/`，写入 `uidist/version.txt`（内容等于 `core.UIVersion`），用 `banbot web --datadir <目录> --open=false --mcp=false --port <端口>` 启动（数据目录的 `config.yml` 要有 `database`、`time_start`、`time_end`，否则只起配置向导的 setup 模式，`GET /api/dev/setup/mode` 返回 `setup_only: true`，没有 `bt_options` 等路由），逐页打开 `/`、`/backtest`、`/backtest/new`、`/backtest/compare`、`/factor`、`/data`、`/optimize`、`/trade`、`/strategy`、`/kline`、`/setting`、`/script`、`/agent`、`/ai`、`/tasks`、`/dash`，浏览器控制台不应有 `[error]`。
5. 打包与发布（仅发版时做）：先把 `core/data.go` 的 `UIVersion` 改成新版本号，再 `npm run build`，把 `dist/` 压成 `dist.zip`（可含一层 `dist/` 根目录，`run.go` 解压时会去掉它；`index.html` 必须在根或在 `dist/` 下），作为发布附件上传到 `UIVersion` 同名标签的 GitHub Release（`https://github.com/banbox/banbot/releases/download/{tag}/dist.zip`；简体中文环境先取 Gitee 对应地址，404 时回退 GitHub）。`ServeStaticAt` 发现 `<数据目录>/uidist/version.txt` 与 `UIVersion` 不同就下载并解压，成功后写入 `version.txt`。上传 Release 需要对仓库有写权限的 GitHub（及 Gitee）账号凭证（例如 `gh release upload <tag> dist.zip`），仓库内没有自动化脚本；`.github/workflows/node.js.yml` 只在 `web/ui/**` 或 `core/data.go` 变动时执行 `npm ci` 与 `npm run build` 并把 `dist` 作为 7 天构建物上传，不发布 Release。日常改动只重建不改 `UIVersion`；打好的 `dist/` 与 `dist.zip` 都不入库。

前端的后端同步守护（`npm test` 与 `go test ./web/ui`）：`scripts/api-payload.test.mjs` 要求读取 `result.data` 的调用点，其操作输出（`api.gen.ts` 类型）确有 `data` 成员（操作直接返回输出对象，无包装的须经 `withData`）；`scripts/api-routes.test.mjs` 要求 UI 里每个 `getApi`/`postApi`/`getAccApi`/`postAccApi` 字面路径都是后端路由（`api.gen.ts` 的操作，或 `web/` 下手工登记的路径）；`scripts/sdk-symbols.test.mjs` 校验在线策略编辑器的 `包名.` 补全表 `src/lib/dev/sdk_symbols.gen.ts` 与 `internal/sdkset/sdk_import_set.txt` 一致（重新生成：`node scripts/gen-sdk-symbols.mjs`），`ban_hints.ts` 手写的说明不得指向 SDK 里没有的符号，`web/ui/ta_hints_test.go` 要求 `ta`/`banta` 指标表的每个名字仍是 banta 的导出；`web/ui/config_examples_test.go` 用 `config.LoadSpec` 严格解析 `AllConfig.svelte` 的 `cfgYml` 与 `workbench.ts` 的 `sampleConfig`，出现错误或被忽略键的告警即失败；`web/ui/reject_codes_test.go` 要求 `rejectCodes`（`src/lib/dash/account-snapshot.ts`）覆盖 Hub 与规则的全部拒单原因码。

前端 `package.json` 为 `@typescript-eslint/typescript-estree` 单独指定 `minimatch` 11.0.7 或更高的 11.x 版本。

## 2. 目录与文件地图

### 2.0 cli

| 包 | 文件 | 作用 |
| --- | --- | --- |
| `cli` | `cli.go` | `RunCmd`（进程入口：`entry.SetupProcess`、信号处理、panic 分类、退出码）、`Execute`/`ExecuteContext`、隐式 web 判断（`isImplicitWebInvocation`：首个参数以 `--` 开头且不是 `--help`/`--version`，先由 `stripRootFlags` 去掉前导的 `--error-format`）、`NewRootCommand`、`registerBuiltInCommands`（命令表：每个内置命令所属的组）。根命令只有持久 flag `--error-format text|json`；无参数运行等同 `web`。 |
| | `registry.go` | `App`（`NewApp`）：持有 `entry.Root` 与扩展命令注册表；`AddGroup`/`AddCommand`/`AddCommandFactory` 供嵌入应用注册命令组与命令（同一进程构建多棵命令树时用 `AddCommandFactory`，已挂载的命令再次挂载会 panic）。 |
| `cli/cmdkit` | `common.go`、`envflag.go`、`jsonshape.go` | `Options`（`Bind`/`Validate`）；`Common`（进程级 flag：`--datadir`/`--config`/`--no-default`/`--config-data`/`--logfile`/`--level`/`--tz`/`--max-pool-size`/`--cpu-profile`/`--mem-profile`/`--net-off`/`--no-env-expand`；`Capture` 记录显式给出的 flag，`Process()` 产出 `entry.Process`，`--no-env-expand` 决定配置的 `config.EnvPolicy`，见 [01](01_foundation.md)）；`EnvFlag`（`envflag.go`：`--no-env-expand` 的唯一定义，`Common` 与 `ConfigSourceFlags` 内嵌，`Env()` 经 `config.EnvForCommand` 得 `config.EnvPolicy`；`cli/env_flag_test.go` 的 `TestEveryConfigCommandOffersNoEnvExpand` 枚举所有带 `--config`/`--config-data` 的命令，`TestEnvPolicyIsChosenInOnePlace` 禁止 cli 源码直接调用 `config.EnvExpandAll()`）；`NormalizeEmptyCollections`（`jsonshape.go`：`--json` 的 `data` 中值为 nil 的切片/映射字段输出为 `[]`/`{}`，只有带 `nullable:"true"` tag、`omitempty`/`omitzero`、`json:"-"`、`[]byte` 或自带 marshaler 的字段例外；`TestNormalizeEmptyCollections`、`TestValidateConfigListsAreAlwaysArrays`）；`Deadlock`（`--dlock`）；`Applier` 与 `Build`（把带 `Apply` 的 flag 组写入 `config.LoadOptions`）；`Split`。 |
| | `groups.go` | 可嵌入的 flag 组：`TimeRangeFlags`（`--timerange`/`--timestart`/`--timeend`）、`PairFlags`、`TimeFrameFlags`、`StakeFlags`、`BTStrictFlag`、`MarketFlag`（`--market`）、`InputFlag`、`OutputFlag`、`NoLifecycleFlag`（隐藏的 `--no-lifecycle`）、`ProgressFlag`（`--prg`、`--progress-format text|json`、`--progress-fd`）、`ConcurFlag`、`ParallelFlag`。 |
| | `command.go` | 泛型命令构造 `Command`/`CommandOut`/`CommandArgs`（`Validate` 的错误包成 `UsageError`）；`Err`（`*errs.Error` → `error` 的 nil 安全转换）。 |
| | `fatal.go` | `--error-format json` 的致命错误行：`FatalError`、`ClassifyError`、`WriteFatalJSON`/`WriteFatalLine`、`ErrorFormatJSON`、`UsageError`、`FatalCodes`（稳定错误码 → 退出码 `ExitInternal`…`ExitTrading`，`TestEveryDocumentedCodeHasAnExitStatus` 校验每个码都有退出码）。契约见 §4.1「机器可读的进度与错误」。；`account.UnmanagedPositionsError` 按原因分类并置 `detail: positions_unmanaged`、消息带未看护持仓数。下单租约被取代为 `lease_superseded`（退出码 `ExitConfig`，不带 `--error-format json` 时同样退出 3） |
| | `jsonquery.go` | CLI JSON v1 输出：`AddJSONQuery`（`--json`）、`QueryError`/`Fail`/`FailWith`、`QueryExit`、`ExitError`、`SetJSONQueryInvocation`、`WithProcessStreams`/`ReserveJSONStdout`。契约见 §4.1「CLI 查询的 JSON 契约」。 |
| | `marketquery.go`、`dbconfig.go` | 只读查询的配置来源 `ConfigSourceFlags`（`--datadir`/`--config`/`--no-default`）；`QueryMarket`（直连数据库）与 `QueryCatalog`（经 `orm/readmodel`，见 [02](02_data_storage.md)），都不触发运行时装配；`LoadDatabaseConfig`。 |
| `cli/data` | `data.go`、`archive.go`、`archive_types.go` | `data export`/`import`/`archive`（归档字段类型恢复）。 |
| `cli/kline` | `kline.go`、`ranges.go` | `kline down/repair-ranges/load/agg/export/purge/correct/verify/adj-calc/adj-export`；`kline ranges`（按 SID 读取持久化的覆盖元数据）。 |
| `cli/series` | `series.go` | `series down/list/fin-down/ref-sync`（`fin-down` 别名 `sync-fin`，`ref-sync` 别名 `sync-ref`）。 |
| `cli/tick`、`cli/instrument` | `tick.go`、`instrument.go` | `tick convert/to-kline`（实现在 `cli/tool/offline`）；`instrument import-rules`。 |
| `cli/live` | `live.go` | `trade`、`hub`（别名 `spider`）、`tool cmp-orders`、`live down-order`/`close-order`。 |
| `cli/opt` | `opt.go` | `optimize`、`bt-opt`、`tool collect-opt/sim-bt/test-pickers/bt-result/bt-factor`；flag 组装配成 `opt.Options`。 |
| `cli/research` | `research.go`、`expression.go`、`workflow.go`、`session_commands.go` | `factor-values`/`screen`（`session_commands.go`，`AddFactorSessionCommands` 注册；错误码 `bounds_exceeded`/`no_decision`（`error.details`：`reason`（含 `from_after_asof`，`QueryScreen` 在回放前判定 `--from` 晚于 as-of）、`from_ms`、`earliest_from_ms`、`earliest_from`、`decision_interval_ms`）/`no_screen`/`no_factor_policy`/`invalid_arguments`/`invalid_expression`，`screen` 无 `--json` 时输出文本表）、`backtest`（`ParseBacktestTask` 供 Web 工作台进程内执行器解析持久化的任务参数）、`research`（含研究工作流子命令）、`validate`/`explain`。 |
| `cli/tool` | `runtime.go`、`version.go`、`inspect.go`、`internal.go` | 根命令 `init`（`entry.RunInit` 结束时打印下一步命令）、`version`、`inspect`、隐藏的 `internal inspect-data-plan`；`tool data-server/calc-perfs/corr/merge-assets`。 |
| | `catalog_commands.go`、`symbols.go`、`venues.go`、`market_snapshot.go`、`instrument_names.go`、`capabilities.go` | 目录与场所查询：`tool markets/calendar/ranges/sid`（`sid export`/`verify`）、`symbols`、`venues`、`market-snapshot`、`instrument-names import`、`capabilities`。 |
| | `market_block.go`、`suggest_values.go` | `tool market-block`（`config.MarketBlockYAML`，离线）与 `tool suggest-values`（`readmodel.SuggestValues`，只读已存数据）。 |
| | `bars_commands.go`、`fx_commands.go`、`reference_rows.go`、`expr_catalog.go` | 存储数据的只读查询：`tool bars`、`fx-rates`、`fin-rows`/`constituents`/`yield-curve`、`expr-catalog`。 |
| | `db_migrate.go`、`query_commands.go`、`validate_config.go`、`check_account.go`、`check_ledger.go`、`release_lease.go`、`position_mode.go`、`config_upgrade.go`、`migrate_strategy.go`、`sdk_imports.go`、`list_strats.go` | 环境、配置与策略工程：`tool db-migrate`、`install-questdb`/`install-ui`（`install_questdb.go`、`install_ui.go`：仅有的下载安装入口，见 02「后端判定」与 ServeStaticAt）、`doctor`、`task-status`、`validate-config`、`check-account`、`check-ledger`（`entry/ledger_check.go:CheckLedgers`：只读判断账本启动时是否会被拒，并报告账本大小与过大账本的主要表，见 [upgrading.md](../upgrading.md)）、`new-ledger`（`new_ledger.go`，`entry/new_ledger.go:StartNewLedger`：机器人停止时把账本、进程记录、订单库一起归档，见 [upgrading.md](../upgrading.md)）、`config-upgrade`、`migrate-strategy`、`sdk-imports`、`list-strats`。；`new_ledger.go`＝`tool new-ledger`（`entry/new_ledger.go:StartNewLedger`：归档停机机器人的账本、进程记录与订单库；账本有未平 lot 或可能在场所的订单时拒绝并列出，`--force-with-open-positions` 强制） |
| | `query_report.go`、`backtest_compare.go`、`factor_analysis.go`、`factor_snapshot.go`、`audit.go` | 结果与审计：`tool backtest-summary`、`compare-backtests`（见「确定性结果比对」）、`factor-analysis`、`data-audit`（子命令 `refresh-review`、`funding`）。 |
| `cli/tool/offline` | `perf.go`、`tick.go`、`xlsx.go` | 不依赖运行时的离线工具（`internal/archtest` 的 L0 包）：`CalcFilePerfs`（`tool calc-perfs`）、Tick 格式转换与 Tick 合成 1m K 线（`tick convert/to-kline`）。说明见 [02](02_data_storage.md)。 |
| `cli/mcp` | `mcp.go`、`mcp_{config,install,connect,doctor,gateway,skills}.go`、`access{,_cmd,_print}.go`、`setup{,_patch}.go`（及 `mcp_doctor_http.go`、`mcp_install_{unix,other}.go`） | `mcp` stdio 服务；`mcp config/scaffold/install/connect/token/doctor/gateway/skills`：客户端配置与受管条目安装、诊断、脚手架、远程配对与令牌、只读网关、技能安装；`mcp status/setup`：按实盘配置判断并写入 AI 客户端的访问权限（经 `entry` 的实盘加载与预检）。 |

带下划线的旧命令名（`bt_opt`、`cmp_orders`、`down_order` 等）保留为别名（`TestLegacyUnderscoreCommandsRemainAliases`）；命令树的形状由 `TestCLISurfaceGolden` 固定。

### 2.1 entry

| 主题 | 文件 | 作用 |
| --- | --- | --- |
| 参数与工具入口 | `options.go` | `Process`：命令的进程级输入（`Load config.LoadOptions`、`Log config.LogOptions`、`NetOff`、`CPUProfile`/`MemProfile`、`NoLifecycle`、`Root`、`RequestEnv`）。`NoLifecycle` 由隐藏的 `trade`/`hub --no-lifecycle` 设置，不记录机器人生命周期 journal；`Root` 指向进程所有者（见 `root.go`），为 nil 时该次运行自建一个；`RequestEnv` 是 Web 请求所带配置的 `${VAR}` 策略，零值拒绝引用。`RunOptions` = `Process` + `Out`/`Progress`/`ProgressJSON`/`ProgressFD`/`Separate`/`OrderLifecycle`，回测、实盘、研究共用。命令行层与嵌入宿主构造它们，`openExplicitEntrySession(p Process)` 以此装配会话。 |
| | `entry.go` | 类型化的运行入口，参数为 `Process` 与各工具自己的选项。K 线维护：`RunExportKlines`/`RunPurgeKlines`/`RunExportAdjFactors`/`RunKlineAdjFactors`/`RunKlineCorrect`/`RunVerifyData`/`RunRepairKlineRanges`/`AggKlineBigs`/`LoadKLinesToDB`（`market` 参数选择市场，选项为 `dataio`/`orm/series`/`orm/archive` 的 `*Options`）；`RunInit`；嵌入宿主使用的 `RunBackTest`、`RunTrade`/`RunTradeWith`（带启动回调）、`RunDownData`。 |
| | `runtime_maintenance.go` | `RunDataExport`/`RunDataImport`（protobuf 导出导入）；区间修复与校验的实现（`runExplicitRepairKlineRanges`、`runExplicitVerifyData`）。 |
| | `runtime_tools.go` | `RunDataServer`（`tool data-server`）、`RunCorrelation`（`tool corr`）。 |
| | `runtime_orders.go` | 订单对账 `RunCompareOrders`（`tool cmp-orders`）、下载交易所订单 `RunDownOrders`（`live down-order`）、平仓 `RunCloseOrders`（`live close-order`）。 |
| | `instrument_rules.go` | `RunImportRules(ctx, p, ImportRulesRequest, out)`：解析文件或经 `venue.MarketHistoryProvider` 取历史市场表，调用 `ImportRuleVersions` 写入历史规则版本，格式见 §4.1。 |
| | `series.go`、`refseries_sync.go`、`fin_down.go` | `RunSeriesDown`（`series down`，第三方时序覆盖范围补齐）与 `RegisteredSeriesSources`（`series list`）；`RunRefSync`（`series ref-sync`）：成员关系（指数成分、行业）、汇率、收益率曲线、隔夜融资利率（`--swap`）与债券条款（`--bonds`）的同步；`RunFinDown`（`series fin-down`）：下载配置品种或 `--pairs` 的基本面，`--statements`、`--since`、`--force`，输出按报表汇总（`fundamentals.DownFundamentals`）。 |
| | `runtime_web.go`、`inprocess_backtest.go` | 开发 Web 与 MCP 的运行时工厂 `NewDevWebServer`/`NewDevMCPServer`。`InProcessBacktests`（`sched.Executor` 的进程内实现）：解析任务 `Args`，按“市场/场所/数据目录/数据库”分组各开一个 session 与共享 `opt.TrialRunner`，每个回测在基础运行时的 fork 上运行，`opt.BacktestOptions.Logger` 提供任务自己的 logger（`openLogger(..., toStdout=false)` 只写任务 `out.log`）；`newBacktestExecutor` 按 `BANBOT_BACKTEST_EXECUTOR` 选择子进程（默认，返回 nil 执行器）或进程内（`inprocess`/`in-process`）。`rebuilt.go`：Web 编译会替换正在运行的可执行文件，进程里编译进来的策略随之过时；此后进程内执行器返回 `ErrNotInProcess`（回测改由子进程跑新程序），回测预检对本进程未注册的时序策略名改用新程序的 `tool list_strats`；策略参数查询（`get_strategy_params`，`web/workspace/strategy.Describe`）改为调用新程序的 `tool list_strats --describe`。paper/live 部署不自动换用：程序版本与启动时不同即拒绝（`deploy_revision_changed`），须重启开发服务后重新预检。 |
| | `runtime_logger.go`、`buffered_log.go`、`profiles.go` | 日志装配（`openEntryLogger`/`openLogger`）；`config.LogOptions.Buffered`（显式回测会话与进程内回测任务置位）经 `bufferedLogSyncer` 把日志行批量成 ≤4 KiB 的写入，行序与内容不变，满块、100 ms 定时、`Sync`（错误级日志、关闭）时落盘（`TestBufferedLogSyncerKeepsAllLinesInOrder`、`TestBufferedLogSyncerFlushesByTimer`）；`startProfilesFor`（CPU/内存 profile）。实盘/模拟盘命令默认日志文件为 `<数据目录>/logs/<name>-<命令>-<pid>.log`；拥有进程的命令行运行期间把进程级 banexg 日志器（spider、trader、撮合等库日志）也接到同一组输出（`captureGlobalLog`），仪表盘“日志”页读的就是该文件，返回前按配置凭据脱敏（`config.Scrub`），开发端的 `/api/dev/logs`、`bt_logs` 与 `search_backtest_logs` 同样按运行配置脱敏；嵌入宿主保留自己的日志器。 |
| 会话与运行时 | `runtime_entry.go` | `explicitEntrySession`（持有 Process/存储/场所会话）与 `openExplicitEntrySession*`。`marketsFor` 按配置的 `markets`/`venues`/`accounts`、环境与是否实盘账户调用 `market.NewMarkets`，相同指纹的 Runtime 共享同一组场所会话，会话由 session 关闭。`newRuntime`（`composeRuntime` 后执行 `syncRuntime`：`Runtime.SyncMarkets` 与各场所杠杆档位初始化）与 `newStorageRuntime`（不带场所，仅存储、目录与配置）。时序回测/实盘/下载入口 `runExplicitBackTest*`、`runExplicitTrade*`、`runExplicitDownData`；优化与报告工具入口 `RunOptimization`（optimize、bt-opt、collect-opt、test-pickers）、`RunSimulation`（sim-bt）、`RunReport`（bt-result）、`RunBtFactors`（bt-factor），前两者共用 `trialRunner`（`opt.NewSharedTrialRunner`）。 |
| | `runtime_markets.go` | 市场辅助：`marketForIdentity`/`identityConfig`/`identityRuntime`/`identityExchange`（把“场所 id + 市场类型”身份映射到 Runtime 的某个市场，否则派生单市场配置的子数据 Runtime）；`runtimeToolQueries`（见下方「按市场作用的命令行工具」）；`instrumentsByDataVenue`（按品种所属市场的行情场所分组）；`ensureVenues`/`accountVenue`/`accountMarkets`（建立场所会话与账户的下单场所市场）。 |
| | `account_venue.go`、`ledger_host.go` | 执行账户的下单场所与品种：`accountVenue`、`bindAccount`（`config.BindAccount` 的类型化错误）、`resolveAccountVenue`、`accountMarketsView`、`accountUnits`/`bindingUnits`（按品种接受或以类型错误拒绝）、`settlementDomain`、`resolveAccount`、`bindingVenue`；`ledgerHost`（`venue.SettleHost` 的别名）、`ledgerSink`（在账户串行段内经 `SharedAccountBorrow.ApplySettle` 应用账本事件）、`ledgerSource`、`ruleBoundUnits`。详见 `05_biz_orders_live.md` §5a。 |
| 引擎 | `engine.go` | 策略引擎抽象（见「策略引擎」）：`Engine{Name, Plan, Backtest, Live}`、`LiveEngine{PrepareLive, BindLive}`、`EnginePlan`、`BacktestEnv`/`LiveEnv`、注册表（`RegisterEngine`/`LookupEngine`，`internal/registry`）、`engineForSpec`、`Composite`（混合）、`ReplayHost`/`ReplayGuest`。 |
| | `engine_live.go` | 引擎无关的实盘驱动 `runTrade`/`runLive`（内嵌账户与 Hub 机器人共用：PrepareLive → 开会话 → 开场所 → StartProfiles → 每账户 BindLive → 每账户 goroutine 执行 `Engine.Live`），`runExplicitTradeSpecContext`，`runLiveEngine`（嵌入方/测试自带策略）。 |
| | `live_supervise.go`、`unmanaged.go` | `runSupervised` 包住 `runLive`：下单租约被取代即结束运行、持仓账户启动遇瞬时失败时在 210 秒内重试、运行失败且账本有未平仓 lot 时返回 `UnmanagedPositionsError`（见 [05](05_biz_orders_live.md)）。 |
| | `strategy_run.go` | `Backtest`、`Trade`、`Research`：`backtest`、`trade`、`research` 三个统一子命令的 Spec 分派（`research` 带 `--out` 时走 `unifiedFactorBacktestOutputContext`，写与因子回测相同的运行目录，不带 `--out` 只写 stdout）（命令定义在 `cli/research`、`cli/live`）。 |
| 时序引擎 | `engine_ts.go` | `timeSeriesEngine`：计划（独立运行要求历史可读/execution 声明）、回测（`runTimeSeriesBacktest`）、实盘（`PrepareLive`/`BindLive`/`Live`，内嵌与 Hub 两种拓扑）、作为混合回放的 `ReplayGuest`（`joinReplay`）。 |
| | `engine_ts_embedded.go`、`execution_derive.go`、`live_inspect_exec.go` | prod 时序策略的内嵌账户级执行（`runTimeSeriesExecutionAccount`）；`buildTimeSeriesLiveConfigs`/`resolveTimeSeriesAccounts` 是实盘启动与静态预检共用的入口，逐账户调用 `resolveTSExecution`（`execution_derive.go`，纯函数、无 I/O）推导有效 `execution` 声明：品种（`pairs`，无场所目录 SID 前用负的占位 SID，只存在于 `runner.Config`，不进入运行时目录与 Hub）、结算币种、资本、`margin_rate`/风险上限、`funding_policy`、`store`、`sender_lease_dir`，显式键覆盖，问题为 `execution_*` 类型化码。`live_inspect_exec.go` 把同一结果输出为 `validate-config --for live --json` 的 `execution[]`（`LiveExecution`，不含凭据，路径相对数据目录，每项带来源 `config`/`derived`）。 |
| | `engine_ts_facade.go` | 内嵌时序机器人（恒用 Hub 订单管理器）的装配：`tsHubLocalBridge` 构造 `LocalAccount` 的 `HubOrderBridgeConfig`，journal 为 `<数据目录>/execution/robots/ts-local-<hash>.json`，hash 取（会话身份/账户/结算域/排序后策略 ID）。`take_over_strat` 受支持（`TSOrderMgr` 渲染接管 lot，`biz/orders/ts_order_takeover.go`）。 |
| | `engine_ts_hub.go` | 时序机器人经 Hub 的账户级运行（`timeSeriesUsesHub`、`runTimeSeriesHubAccount`）。 |
| 因子引擎 | `engine_factor.go` | `factorEngine`：计划（回测解析 `[]runner.Config`，实盘取因子账户）、回测、实盘（`PrepareLive` 校验并决定拓扑、`BindLive` 内嵌绑定或 Hub 注册、`Live`）；混合回放的 `ReplayHost`。 |
| | `factor_config.go` | Spec → `[]runner.Config`（`buildFactorConfigs`），含 archive 身份推导、价格推导、账户权重。 |
| | `engine_factor_backtest.go` | 因子回测统一入口（`unifiedFactorBacktestOutputContext`，可带 `ReplayGuest`），输出 `config.yml`、`resolved.json`、`events.jsonl`、`strategy-N.json`、`run.json` 与最后写入的 `run-manifest.json`（`research.RunManifest`，`writeRunManifest`；`BacktestEnv.Command` 为 `backtest` 或 `research`）；`ValidateBacktestRunSpec`（`Engine.Plan` + 策略名检查）。 |
| | `factor_session.go`、`factor_values.go`、`factor_screen.go` | 只读的因子会话查询：`factorSession`（选策略 `selectFactorConfig`、可调 `Config`、`replayFactorLines` 按 Weights 模式回放并按行交给回调，起点比请求早一个预热段 `leadMS`，`ErrStopReplay` 提前结束）；`QueryFactorValues`（`factor-values`：硬上限 sid 100、天数默认 400/上限 3660、行数默认 2 万/上限 20 万，超出为 `BoundsError{bound,limit,got}`，值取自回放 panel，与完整运行逐位相同）；`QueryScreen`（`screen`：回放止于不晚于 as-of 的最后一次决策，强制 `Screen.Detail`，没有漏斗为 `ErrNoScreen`；默认起点 = as-of 减预热段 `leadMS` 再减 30 天，并向下对齐到该策略决策网格（`factorSession.timing` 的 `Grid.Floor`：日频为 UTC 零点、小时频为整点、多日线为引擎原点）的周期边界，因为存储输入的窗口与预热读取都从起点算起，起点不在周期边界时日频回放一次决策也没有；没有决策为 `*NoDecisionError`（`errors.Is(ErrNoDecision)`），带 `Reason`（`from_after_asof`（显式起点晚于 as-of：在回放之前判定，否则 `[from, as-of]` 是无效时间范围而得到泛错误；as-of 的探测范围取 `[as-of, as-of]`，晚于当前时间的 as-of 也不是无效范围）、`from_not_aligned`、`incomplete_inputs`、`window_no_decision`（回放跑完仍无决策；对齐的起点在 as-of 之前时只有决策网格有缺口才会出现）；`incomplete_inputs` = 回放整段无任何决策且全部步骤输入不完整，消息提示决策周期读存储表、需 `kline agg` 刷新）、决策间隔与最早可用起点 `EarliestFromMS`（对齐到周期边界、不晚于所给起点与 as-of 减预热段））。没有因子策略的配置由 `buildFactorConfigs` 在任何回放阶段之前返回 `ErrNoFactorPolicy`，`factor-values`、`screen`（以及 `research`）因此都得到 `no_factor_policy` 而不是 `query_failed`。 |
| | `engine_factor_live.go` | 因子实盘：`FactorLiveBinding`、绑定工厂注册表、`planFactorLiveRun`、账户配置合并。 |
| | `engine_factor_embedded.go` | 内嵌因子账户机器人 `runFactorsLiveWithStartup`（组装共享账户、`AccountSink`、`runner.Live`）。 |
| | `engine_factor_banexg.go`、`embedded_banexg_binding.go` | 基于 banexg 的默认因子实盘绑定与 funding 能力探测；因子 funding 数据源每分钟按账户整体轮询一次（一次 `FetchFundingCash` 覆盖全部订阅品种），瞬时场所读错误（`account.TransientVenueReadError`）保留游标、下次轮询重试而不终止数据源。导出 `NewBanexgLiveBinding`（stock banexg 账户绑定）。 |
| | `factor_storage.go`、`factor_history.go`、`factor_resolved.go` | 存储输入装配：K 线/内置多周期时序源/归档输入、`ScopedInputs`/`RefSymbols` 参考标的预加载、as-of 输入（`AsOfLatest`）与同网格输入的起始边界对齐，启用滚动品种池重排时自动为候选超集订阅决策 K 线的 `close`/`volume`/`quote` 及重排回看预热根数；历史路径校验；解析后配置输出（含 `rolling_universe`）。 |
| | `engine_factor_hub.go`、`factor.go`、`source_plan.go`、`execution_config.go`、`execution_takeover.go` | Hub 因子机器人的账户分组执行、`FactorSinkFactory`、数据源计划选项、账户执行字段、执行接管所有者。 |
| 混合策略 | `engine_mixed_replay.go`、`engine_mixed_support.go` | 混合回放 `sharedReplay`（`replayMixedEngines`，事件模式）：宿主引擎（因子）提供历史时钟与账户 sink，客体引擎（时序）经 `ReplayGuest.joinReplay` 挂入每账户消费者；`runMixedFactorConfigs`、成交保存与单位合并。运行时须恰有一个市场（`Markets.Sole`，多市场返回列出标签的 `CodeNotSupport` 错误，不做隐式选择）。 |
| | `engine_mixed_live.go` | 混合实盘：时序策略通过 `prepareMixedLiveBinding` 挂到因子账户的共享账户桥（`biz.SharedOrderBridgeConfig`）上交易。 |
| Hub 守护进程 | `hub.go`、`hub_inprocess.go` | `RunHub`/`serveHub`：公共行情 + 私有账户执行 socket（`hub` 命令及别名 `spider` 在 `cli/live`）；`serveHub` 是唯一实现，`bot hub` 与 `bot trade` 进程内承载共用。`hub_inprocess.go`：纯时序 `trade` 未设 `hub_socket` 时（`LiveEnv.hostsHubInProcess`）`startInProcessHub` 在私有 0700 临时目录的 unix socket 和回环临时端口行情上起 `serveHub`，机器人经 `LiveEnv.hostedSocket` 与派生的 Spec（`SpiderAddr`）连接，不改已加载配置；Hub 的上下文脱离机器人取消，关闭顺序为机器人会话、失败汇总、承载方、取消；SIGINT/SIGTERM 取消运行后会停掉 root 的全部进程（Hub 的也在内，可能早于承载方关闭），运行已取消且 Hub 正常结束（或仅以该取消结束）不算故障，`trade` 以成功退出；Hub 只记日志的拒绝（租约被占、基线不一致）经 `OnFailure` 并入运行错误。因子/混合仍须外部 Hub。 |
| | `hub_account.go`、`hub_account_check.go`、`hub_feed.go`、`hub_host_manifest.go`、`hub_registration.go`、`hub_registration_diff.go`、`live_registration.go`、`hub_robot_config.go` | 账户注册与解码、生产账户注册前的账户体检（`verifyHubProductionAccount`）、待处理 feed 的准入与观测、宿主声明镜像与声明修订（详见 [06](06_execution.md)「Hub 账户注册与声明修订」；`PositionMode`、`PaperFunding` 空值按 `oneway`/`venue-rate` 归一）、`validate-config` 的登记对比、机器人侧 Hub 配置与公共快照。 |
| | `hub_paper_funding.go`、`execution_rules.go`、`execution_robot.go` | dry_run 永续的资金费：`paperFundingFeed` 每分钟轮询场所公布的资金费率，结算为与回测同形的 `ledger.BookEvent`（`funding_policy: venue-rate`）；`banexgRules`（场所市场元数据 → 执行品种规则）；execution 路径机器人共用的启动辅助 `startExecutionRobotCrons`、`hourOnlySymbolsFromSubs`、`ignoredExecutionConfigKeys`/`warnIgnoredExecutionConfig`、`rejectLiveOut`。 |
| 进程与启动 | `root.go`、`process_setup.go`、`lifecycle.go`、`script_host.go` | `Root`：进程所有者，持有熔断开关、`runtime.Process` 登记（`NewProcess`/`StopAndWaitProcesses`）、脚本存储集 `script.SharedSet` 与脚本主机接线；`cli.App` 创建唯一一个，经命令上下文与 `Process.Root` 下传，没有包级默认，独立 Root 互不共享。`SetupProcess`（UTC、时间周期、系统语言的显式进程初始化）；机器人生命周期 journal（`openRobotLifecycle`，`internal/lifecycle`）；实盘脚本宿主（`scriptShared`，经 `scriptmcp.BindLiveEnv` 安装脚本 MCP 环境）。所有权树：`cli.App` → `entry.Root` → `runtime.Process` → `Runtime`。 |
| | `run_plan.go`、`launcher.go` | `RunPlan`：由 `Spec` + `Command` 得到的纯数据（`Profile`、`Engine`（引擎名，混合为 `a+b`）、`Topology`、账户、场所、`Services`）；`NewRunPlan` 调用 `config.ValidateLiveEnv`/`ValidateLiveTopology`，不创建资源。`Launcher`：固定阶段 compose → attach → verify → sync → prepare → bind → start，之后 run/shutdown 由引擎循环与 `LiveHandle.Shutdown` 承担；测试替身经 `LaunchHooks{Verify, Sync, StartWeb, Trace}` 注入会话，没有包级变量。`openRuntime(Profile, snapshot)`/`withRuntime(Profile, snapshot, fn)` 按 Profile 取运行模式、是否带场所与起始时间，`withRuntime` 在 `fn` 返回后 `Runtime.Shutdown`；回测、报告、因子回测、下载、优化试验共用。详见「启动架构」。 |
| | `runtime_notify.go` | `attachRuntimeNotifications`：execution 机器人的通知会话装配（后台启动 rpc 渠道、异常告警 core 并入 runtime logger、返回关停时发送 `bot stop` 的函数）。 |
| 预检 | `ui_preflight.go`、`ui_deploy.go` | Web 回测预检 `InspectBacktestRunSpec`；`InspectBacktestRunSpecWith(spec, InspectOptions{SkipStrategyNames})` 跳过需要已编译策略的检查，错误携带类型化 `config.Issue`（`strategy_not_found`、`definition_not_found`、`run_policy_required`）；`ExecSchemaVersion`（执行库 schema 版本，供 `version --json`）；开发端受管模拟盘的预检 `inspectManagedPaper`。`ai_advice.mode: replay` 时提交与静态预检都要求 `replay.file` 指向存在的文件（`validateAdviceRecording`，错误带解析后的路径）。 |
| | `live_inspect.go`、`live_inspect_venue.go`、`account_check_report.go`、`position_mode.go` | `InspectLiveRunSpec`（`validate-config --for live` 的静态预检，见 CLI JSON 表；`inspectVenueBinding` 是账户绑定检查）、`CheckAccounts`（`tool check-account`）、`SwitchPositionMode`（`tool position-mode`）；`position_mode.go`：账户生效持仓模式 `accountVenue.bindPositionMode` 与合约规则层 `positionModeLayer`。 |
| 子包 | `preflight/`、`datadir/` | `entry/preflight`：实盘启动前账户体检（`VerifyLiveAccounts`，`Launcher` verify 阶段的默认实现）与 `CheckAccounts` 报告；`entry/datadir`：为新数据目录写入默认配置与消息目录（`init`）。两者说明见 [05](05_biz_orders_live.md)。 |

时序表达式的实际 K 线腿进入订阅或混合回放计划。普通时序回测在 `HistProvider` 的 drain 边界推进派生序列，混合回放在每个历史批次分发完毕后推进。

#### 按市场作用的命令行工具

未限定品种的命令行工具的一个查询会话只从一个场所会话读取上市与对齐元数据，因此只作用于一个市场：

- 选择：`--market <label>`（`cmdkit.MarketFlag`）经 `Markets.Pick` 选一个市场；不给标签时运行时须只有一个市场，否则返回列出标签与 `--market` 的 `CodeNotSupport` 错误（`TestRuntimeToolQueriesNeedsAMarketLabelWithSeveralMarkets`）。
- 绑定该标志的命令：`kline load/agg/export/purge/correct/repair-ranges/verify/adj-calc/adj-export` 与 `tool corr`（`TestMarketFlagIsBoundOnMarketTools`）。`data export/import`（protobuf）与 `kline down` 不带该标志。
- 作用范围：所选市场的品种（`Catalog.ResolveIn`/`InMarket`）及其行情表族；另一个市场的同名品种是不同的 sid。`kline correct` 经 `series.KlineSyncDeps.Scoped` 把周期同步与区间修复限制在所选品种；`kline adj-calc` 在所选市场的数据场所上计算复权因子。
- `live down-order` 的默认市场类型取其身份子运行时的唯一市场（`Markets.Sole`）。

### 2.2 opt

| 文件 | 作用 |
| --- | --- |
| `backtest.go` | `BackTest` 与 `BackTestLite`：`Init`、`FeedDataSeries`、`RunContext`（主循环、清仓、结果收集）、第三方序列补齐、订单回调、爆仓与破产判定（见「回测结果与破产契约」）。不属于任何运行时市场的品种行情只用于参考回调，市场内品种的行情推进交易计时和钱包刷新。上市日期逐市场从其数据场所初始化；构造时逐市场校验数据场所身份（`venueIdentityErr`）；`draw_balance_over` 提取余额按 `cfg.QuoteCurrencies()` 计。轮动接力的临时运行时（`newRelayRuntime`）由父运行时 fork（`biz.Forker`）：共享场所、目录与存储，自有 core、时钟、策略、订单与钱包状态。多市场参考行情按收盘顺序交付，收盘恰好等于历史边界的 K 线归上一段；历史边界触发上一段的待执行批次，批次决策沿用实际收盘时刻。 |
| `backtest_prepare.go` | `BackTest.PrepareData`：数据计划预取。按 `Init` 的方式构造策略任务与预热窗口（允许下载），再沿品种刷新 cron 走完动态品种刷新，不回放任何 K 线。 |
| `backtest_lifecycle.go`、`backtest_signals.go` | 订单生命周期与信号记录（`order-lifecycle.jsonl`、`signals.jsonl`，见 §4.2、§4.6）。 |
| `runtime_factory.go` | `BacktestFactory` 类型：`(snapshot, BacktestOptions) -> (*BackTest, cleanup, err)`；`BacktestOptions{Mode, OutDir, Logger}`，`ModeFull`（正式回测：进度条、状态转储、运行调度、订单与信号输出）与 `ModeTrial`（优化试验：全部关闭，不下载数据）。 |
| `trial_runner.go` | `TrialRunner`。共享模式 `NewSharedTrialRunner(open, options)`：`Prepare(snapshot)` 一次性构造 `SharedBacktestContext`（可 Fork 的基础运行时 + 只读 `data.BarWindowCache`）并按运行时数据计划下载历史，`Backtest(snapshot, opts)` 每个试验 Fork 一个独立运行时。`NewTrialRunner(factory, parallel)` 是不共享的普通模式（测试与自带运行时的调用方）。`DefaultParallel()` = `min(核数, 8)`。 |
| `options.go` | `Options`：优化与报告工具（optimize、bt-opt、test-pickers、collect-opt、sim-bt、bt-result）的输入，由命令行 flag 构造。 |
| `optimize.go` | 超参优化：`RunOptimize`、`runOptimize`、`optRun`（一次优化的试验槽位）及 `optAndPrint`/`optForGroup`/`optForPol`（批量 ask → 并行评估 → 按序写入 → tell）、`runBTOnce`。流程见 §4.5。 |
| `rolling.go` | 滚动优化 `RunBTOverOpt` 与选择器测试 `RunRollBTPicker`。 |
| `collect.go` | 优化日志收集 `CollectOptLog`（只读 `trials.jsonl`）。 |
| `web_trials.go` | 工作台试验空间校验、有限网格枚举、试验与滚动窗口的结构化输出。 |
| `common.go` | `OptInfo`、`OptGroup`、`ValItem`、`rollBtOpt`，策略参数 `ToPol`，`DescGroups`、`AvgGoodDesc`，优化结果选择器注册（`OptPickerNames`/`HasOptPicker`）。 |
| `pairpicker.go`、`pairpicker_script.go` | `PairPicker` 注册表（`RegisterPairPicker`/`GetPairPicker`）；脚本选择器的注册与重载（`RegisterScriptPairPicker`）。 |
| `result.go` | `BTResult`、依赖访问器、`Collect`、`Score`、`ParseBtResult`、`normalizeDetailShape`。 |
| `result_state.go` | 回测逐步状态：`logState`/`logPlot` 曲线与回撤采样、`applyLiquidation`、权益口径 `equityNow`、Ulcer 记录入口。 |
| `result_groups.go`、`result_dims.go` | 按品种/日期/收益区间/入场/出场分组与文本报告；按市场标签/资产类别/结算币/策略的贡献分组与 `DetailSchemaVersion`。 |
| `result_extras.go` | `DetailExtras`：观测日收益 `dailyReturns` 与分项费用 `feeBreakdown`，见「报表的交易日与基础货币」。 |
| `strategy_equity.go` | 分策略/分市场日净值：`strategyEquityTracker`（逐步 `due()` 判定，日末快照）与 `collectStrategyEquity`，见「报告 `strategyEquity`」。纯构造与求和规则在 `opt/metrics/strategy_equity.go`。 |
| `result_files.go` | `printBtResult`、`dumpBtFiles`、`dumpDetail`、`DumpCharts`、订单 CSV 入口 `DumpOrdersCSV`。 |
| `curves.go`、`report_deps.go` | 累计利润曲线、订单权益曲线、`calcBtResultWithDeps`（由订单重算报告）、`CalcPairStats`；`ReportDeps`（报告对运行时的依赖视图）。 |
| `runcard.go` | 运行卡取数：`BackTest.RunContext` 在 `printBtResult` 之后调用 `writeRunCard`（`buildRunCard` 只读结果、订单与 `OutDir` 内的策略副本；失败只记警告），见「回测运行卡」。 |
| `advice_replay.go` | `ai_advice.mode: replay` 的回测侧：读取录制、绑定建议闸门、写 `advice.json`，见「AI 决策回放」。 |
| `reports_day.go` | 报表的交易日与基础货币辅助：`ReportDeps.instrumentOf/orderCalendars`（按订单 sid 取品种与日历）、`ReportDeps.baseConv`（→ `biz.RuntimeDeps.BaseConv`）、`orderBaseRate`、`reportDayCloses/fillDayCloses`（按交易日网格取各品种日收盘并前向填充）。规则见「报表的交易日与基础货币」。 |
| `equity_replay.go` | 离线权益重放 `ReplayEquity`，见「离线权益重放」。 |
| `tool_compare_orders.go` | 订单对比 `CompareExgBTOrders`：在回测品种所属市场的交易场所上对比，市场无经纪场所时返回错误。 |
| `tool_btfactors.go` | `BtFactors(BtFactorsOptions, deps)`（命令定义在 `cli/opt`，`opt` 不依赖 cobra）、`FacArgs`/`FactorFunc` 因子注册；要求 `base_currency`，按品种所属市场的数据场所分组下载 K 线。 |
| `tool_cut_orders.go`、`tool_build_result.go` | `cutOrdersInRange`；`BuildBtResult`（`tool bt-result`：由 `orders.gob` 与配置重建报告；重放前以各品种首根 K 线开盘价定价，资金为非基础货币时可折算，仍无汇率则报缺少的币对与配置办法）。 |
| `sim_bt.go` | `RunSimBT`（`tool sim-bt`）：从报告回放一段时间的回测。日志中的品种按“计价币(n): 代码…”记录，符号按唯一市场的类型重建，配置含多个市场时报 `errs.CodeNotSupport`。 |
| `search/` | 采样器接口与注册表（`Sampler`：`Ask(n)`/`Tell`，内置 bayes/random/tpe/cmaes/ipop-cmaes/bipop-cmaes/grid）和泛型选择器注册表 `Pickers[T]`。 |
| `metrics/` | 纯指标（`internal/archtest` 的 L2 包，不依赖 biz/runtime）：`AnnualFactor(endMS, cals...)`（唯一的年化因子入口，包装 `calendar.DaysPerYear`）、`FactorPeriods`、`HasCalendarDays`、`CalcMeasures`/`CalcMeasuresByReal`/`MeasuresByCurve`（Sharpe/Sortino，复用 `stats`）、`MeasuresByReturns`（返回 `ReturnMeasures{Sharpe, Sortino, AnnualReturn}`）、`AnnualReturnOf`（`annual_return.go`：年化收益的唯一定义）、`SampleOdNums`、`TopDrawdowns`，以及 `DailyUlcer`（UTC 日收盘记录、交易日历观察日重建、爆仓钳零、`Summary` 产出 Ulcer/UPI 与 `dailyEquity` 行、`ObservationReturns`；`BTResult` 内嵌它，`ReplayEquity` 直接使用）。 |
| `report/` | 输出写入器（L2 包；字节级稳定，`TestReportOutputsAreByteStable` 对照 `opt/testdata/golden`）：`Chart`/`ChartDs`/`DumpChart`（内嵌 `lines.html`）、`Card`（`card.json`，`schema_version` = `CardSchemaVersion`，旧文件缺该字段视为 0）、`RowItem`/`RowPart` 与文本表 `RenderTable`/`PrintGroups`、`Summary.Table`（指标表）、`DrawdownTable`、`Compose`、`WriteOrdersCSV`（`orders.csv`）、`WriteDetail`（`detail.json`）、`RunCard`/`NewRunCardRobustness`/`WriteRunCard`（`runcard.go`，`run_card.json`）。 |
| `tools/` | 与回测内部无关的工具（L2 包）：`MergeAssetsHtml`（`tool merge-assets`，合并 `assets.html` 曲线）；`ZipBacktestResult`（超过 `maxFileSize` 的文件一律略过）与 `ZipBacktestResultStrict`（供回传站点：`detail.json` 必须在场，不受 `maxFileSize` 约束而受 `maxDetailSize` 约束，缺失/超限/读写失败返回错误且不清理目录；`TestZipBacktestResultStrictKeepsLargeDetail`）。 |
| `repro/` | 按需读取已完成的回测产物，生成带版本的确定性投影并定位首个差异，见「确定性结果比对」。 |

`opt/metrics`、`opt/report`、`opt/tools` 的层级由 `internal/archtest` 的 `TestLayerRules` 检查。

#### 报告页与其它 HTML 的转义

策略/用户可控字符串（标签、策略名、品种、标题、横幅、系列名）进入 `<script>` 前经 `json.HTMLEscape`（`<`、`>`、`&`、U+2028/2029 写成 `\u` 转义）；页面脚本只经 canvas 与 `textContent` 显示它们。内置 `lines.html` 生成的页带 CSP `<meta>`（`default-src 'none'`，脚本只允许 chart.js 与按 sha256 放行的内联脚本）；数据目录里的自定义 `lines.html` 不加。托管页面的站点若自己用响应头下发 CSP、注入脚本或改写 chart.js 地址，须先用 `report.WithoutPolicy` 去掉文档内的策略（文档策略无法被响应头放宽）。没有该 `<meta>` 的旧页面可能含未转义字符串：嵌入方须用不带 `allow-same-origin` 的 sandbox iframe 或响应头 CSP，或重新生成。Web 端弹窗文本按纯文本渲染；Telegram HTML 回复对账户名、品种、标签与错误做 `html.EscapeString`。回归：`opt/report/escape_test.go`。

#### 回测结果与破产契约

**结果文件**

- `dumpDetail` 经 `report.WriteDetail` 先写 `detail.json.tmp` 再改名，失败返回 `*errs.Error`（`errs.CodeMarshalFail`/`errs.CodeIOWriteFail`）；`dumpBtFiles`/`printBtResult` 向上传递，最终回测写不出 `detail.json` 时命令以非 0 退出。`dumpBtFiles` 尝试写出全部文件：`orders.csv`、`orders.gob`、`config.yml`（`dumpConfig` 返回错误，运行时配置为空也算失败）写失败时在 `detail.json` 写完后汇总为 `errs.CodeIOWriteFail`（`result files not written: …`）使回测以非 0 退出（`detail.json` 的错误优先）；资金曲线、卡片、入场、策略日志与策略备份写失败仍只记日志（`TestDumpBtFilesFailsWhenAResultFileCannotBeWritten`）。NaN/Inf 指标由 sonic 序列化为 null，不报错（`TestDumpDetailReportsWriteFailure`、`TestDumpDetailNaNInfAreSafeAndAtomic`）。
- `detail.json` 顶层 `schema_version` = `DetailSchemaVersion`（当前 1）；无该字段的旧文件为版本 0。版本 1 只在旧字段之上追加，旧字段名不变（`TestDetailJSONDimsShape` 与 `opt/testdata/golden/detail.json` 固定形状）。
- 维度分组 `marketGrps`/`assetGrps`/`settleGrps`/`policyGrps`（`opt/result_dims.go`）在 `Collect` 内计算一次，不在逐 bar/逐成交路径；不算 Sharpe/Sortino/Ulcer，行带 `profitShare`，按利润降序，未知维度记 `unknown`；同时给 `pairGrps` 行补 `market`/`asset`/`settle`。
- 强平统计：`DelistExits`/`GapExits`（退市/数据空洞强平单数）、`DelistExitPnlShare`/`GapExitPnlShare`（对应强平单 Σ|利润| 占全部订单 Σ|利润| 的比例）。
- `dailyEquity`：`[UTC 日末 ms, 权益]`，逐日、不抽样，随 Ulcer 日权益采集；`Collect` 的临时尾行在下一次 `recordUlcer` 前撤掉，日键严格递增。
- `fundShortage` 仅在发生缺资时出现（见 [05](05_biz_orders_live.md) 钱包记账；指标表与日志同步提示）。
- `orders.csv` 末列 `funding` 为订单支付的资金费（正数为支付；真实 `funding_rate` 双向结算或 `bt_funding_apr` 近似值，取自订单 info 的 `funding`）；`exitFee` 是出场腿的手续费 `Exit.FeeQuote`，与资金费无关。
- `orders.csv` 是供程序读取的产物，品种、标签、策略名等按原值写出，不做电子表格公式转义（`TestOrdersCSVWritesTextVerbatim`）；用电子表格打开需留意，或改用界面的导出（`web/ui/src/lib/results/research.ts:csvCell` 会转义）。
- **回测运行卡** `run_card.json`（`schema_version` 1，只由 `ModeFull` 的时序回测写出，因子/混合回测没有）：引擎版本与 `BtFeatureLevel`、策略源码哈希（`strat_*` 副本内的 `.go`，快照缺失或不完整时给 `reason`）、`config_hash`（`SnapshotYAML` 即 `config.yml` 的字节）、运行区间与品种集合哈希（`Scope:Symbol`，不含 K 线数值）、费用/滑点/延迟/资金费假设、确定性等级（`ordered`/`strict`，`data_pinned` 恒 false）、失真警告代码、主要指标，以及稳健性块。不含时间戳、路径和耗时，两次运行可逐字节比较（已存 K 线变化或策略不确定时会不同）。稳健性：`dailyReturns` 年化夏普的循环区块自助法 90% 区间（`pkg/stats/bootstrap.go`，1000 次、种子 42、块长 `round(n^(1/3))`、少于 60 天省略）；零成本对照（已实现利润加回手续费与资金费净支出）；剔除盈利最大的 1/3 个品种与 5 笔订单后的利润。后两项是标记 `estimate` 的加减估算，不重跑；爆仓、缺汇率或无订单时这两项只给 `reason`，样本不足时对应项给 `reason`。定义见 `bandoc/zh-CN/guide/reports.md#run_card`。
- 运行卡读取：`web/workspace/report/runcard.go:LoadRunCard`（仅常规文件、≤1 MiB、已知 `schema_version`），`Service.Detail` 以 `run_card` 字段带给 `bt_detail` 与 MCP `get_backtest_summary`；时序回测详情总览用 `web/ui/src/lib/results/RunCard.svelte` 展示，它为自助法区间与情景表提供说明，区间含 0 或整体为负时给出结论行。
- **无数据结果**（处理 K 线数为 0）：任务状态与退出码不变（仍为完成），另记事实 `no_data`。`opt` 写 `distortionWarnings` 的 `NO_DATA`（high）与运行卡 `no_data`（`opt/report/nodata.go:NoData`：`bars_processed`、区间、配置的品种与周期、`message`/`messageZh`/`next`；有数据时省略）。读取端按任务 `info.barNum`（快照工具按 `detail.json` 的 `barNum`）计算（`web/workspace/report/nodata.go:NoDataOf`）：任务视图带 `no_data`、`no_data_reason`，`get_task`、`get_backtest_summary`、`bt_detail`、`get_backtest_report_snapshot`、任务中心行同样带 `no_data`；已完成回测另带 `run_facts`（`bars_processed`、`order_num`、`period_days`；不设低覆盖阈值）。把结果当可用回测的地方要求 `no_data` 为假：首页“回测就绪”与模拟盘预览入口（`setup.Service.inspectOnboardingBacktest` 取最新的有数据任务）、`preview_deploy` 的 `source=backtest`、`compare_backtests`/`compare_metrics`（该行指标置空，另给 `warnings` 的 `NO_DATA`）、`sort=steady|sharpe|profit`（排在最后）、任务中心与回测列表的标记。
- **AI 决策回放**（`opt/advice_replay.go`）：`newBackTestLite` 末尾的 `bindAdvice` 在 `ai_advice.mode: replay` 时用 `advice.LoadReplay` 读录制并 `BindAdvice`（见 [04](04_strategy_runtime.md)「建议闸门」），读取失败经 `setRunError` 使回测不启动；其他模式不绑定任何东西。回放按决策时刻 `job.NowMS()` 查 `Replay.PostureAt`，录制的影子、模拟与推送姿态都按生效处理。`--separate` 时各策略单独运行，`NarrowAdvice` 使 `policies` 未覆盖的策略不带建议。
  - 逐单复核（`opt/advice_review.go`，回放实现 `engine.ReviewPort`）：仅 `review.apply` 时应用录制的回答，否则只计入 `advice.json` 的 `reviews_ignored`。开仓按 `{policy, instrument, timeframe, bar, tag, side, seq}` 查找；持仓按同方向、同入场标签、入场 bar 相差不超过一个周期的未平订单查找（录制没有 `entry_bar_ms` 时要求唯一；同 bar 多单按 `entry_seq`，一个订单认领后不再给别的回答）。到期与过旧规则与模拟盘相同。`advice.json` 另有 `reviews{hit,drifted,miss,applied,unused,not_asked,held}`，`miss`/`drifted`/`unused` 非零时警告 `ADVICE_REVIEW_DIVERGED`（medium）。
  - AI 提议开仓（`opt/advice_propose.go`，回放实现 `engine.ProposalPort`）：`propose.enabled` 时按与录制相同的输入（`biz/aientry.Request`）查 `Replay.Proposal`，回答随下一根 bar 交付；入场时以当时的收盘价重新裁决。未命中不开仓：`on_miss: error` 使回测失败，`block` 继续。`advice.json` 另有 `proposals{hit,drifted,miss,none,entered,unused}`（`entered` 是下出的开仓单数，从未成交的单不在订单历史中，故可大于历史里的订单数；答案从未生效的记录计入 `hit`/`drifted` 与 `none`；`unused` 是回放区间内录制过、本次回测从未提问到的提议键数，非零时警告 `ADVICE_PROPOSAL_UNUSED`（medium）：模拟盘与回测成交不同会改变之后在哪些 bar 上提问），警告 `ADVICE_PROPOSAL_MISS`（high）；录制含提议而未启用时不应用并警告 `ADVICE_PROPOSALS_IGNORED`（high）。`posture.source: off` 且启用提议或 `review.apply` 时录制无需姿态，闸门放行；
  - 覆盖按 policy × 品种计算，是一组区间（`postureSpans`）：每条姿态从可见到到期；失败的提问只占提问那一刻，且只有距其余记录不超过最长姿态有效期时才延长首尾。首尾之间没有有效姿态是空档，拒绝开仓（`advice_stale`）并单独计为 `gap`；首尾之外是缺失：`on_miss: error`（默认）经 `setRunError` 使回测失败，错误给出覆盖范围与首个缺失时刻；`block` 以 `advice_miss` 拒绝并计数。`StratJob.Facts().Advice()` 在范围外的读取同样算缺失，在空档中的读取计为 `view_gaps`（总读取次数为 `views`）。
  - `finishAdvice` 在 `Collect` 之后写 `advice.json`（仅 `ModeFull`；键为 snake_case：录制文件名与哈希、模型、命中/空档/缺失/放行/缩小/缩小后被拒/拒绝计数、有姿态的时段、按原因计数、`first_miss_ms`、`before_model_cutoff`、录制时延分布）。时延只报告，不加到成交上。`before_model_cutoff` 仅在录制用到的模型条目配置了 `knowledge_cutoff` 时出现，为真表示回放区间早于该日期。
  - 失真警告：有缺失时 `ADVICE_REPLAY_PARTIAL`（high）；开仓或姿态读取落在空档时 `ADVICE_REPLAY_GAPS`（high，分别给出占比）；`before_model_cutoff` 为真时 `ADVICE_BEFORE_MODEL_CUTOFF`（high）；`shadow`/`paper` 配置的回测报 `ADVICE_NOT_APPLIED`（low），结果与 `off` 相同。`REJECT_HEAVY` 不计 `advice_` 开头的拒绝，也不计缩小后不足最小下单量的拒绝。
  - 回归：`opt/advice_offline_test.go` 用内存数据库替身和固定行情跑完整回测，`TestBacktestUnchangedWithoutAdvice` 把三个示例策略与一个覆盖各种入场方式的策略（`advice_offline_strats_test.go`）的 `orders.csv` 与权益同 `opt/testdata/advice_off` 比对（arm64 逐字节，其他架构按 `opt/repro` 容差；有意改变成交时 `UPDATE_ADVICE_BASELINE=1` 重录）；`advice_replay_test.go` 用真实引擎生成录制再回放；`advice_escape_test.go` 覆盖想绕过缩小的策略、录制空档、被改过的录制与 panic 的端口。
- 报告曲线的 K 线查询上界为 `TimeRange.EndMS`（`ReportDeps.replayQueryEndMS`）：曲线仍覆盖到订单末尾，沿用窗口内最后收盘价。
- 并发：5 分钟状态转储（`cronDumpBtStatus` 定时 goroutine）与喂入 goroutine 的 `logState`/`applyLiquidation`/`Collect` 由 `BTResult.stateMu` 串行。

**权益口径**

`BTResult.equityNow`（曲线、Ulcer）默认取 `account.VenueBalances.EquityWithOrders`：余额 + 未平仓订单当下浮盈，仅对合约市场叠加订单浮盈，现货 base 币已在钱包估值里。`bt_fresh_equity: false` 时曲线回到钱包缓存浮盈口径；`bt_legacy_open_equity` 取 v0.9.x 口径（配置键见 [01](01_foundation.md)）。曲线点由 `slotSampler` 在该 bar 时间的所有 bar 都处理完之后记录（`BackTest.FeedDataSeries` 在下一个 bar 时间的第一根 bar 喂入前，或 `RunContext` 在 `CleanUp` 前，`flushSlotSample`），每个品种都按该 bar 时间的收盘价估值；`bt_legacy_equity_sampling`（`bt_compat: v0.9` 同样）恢复在第一根 bar 之后采样的旧口径。破产判定始终用 `EquityWithOrders`，不随这两个键变化。

**爆仓与破产**

`charge_on_bomb` 关闭时，回测在下列任一情形记录 `liquidation` 并结束数据循环，不取消运行时 context（`TestOnLiquidationRecordsAndKeepsContextAlive`）；`charge_on_bomb` 开启时保持“重置钱包后继续”，不做破产判定。

| 原因（`liquidated_cause`） | 触发 |
| --- | --- |
| `margin_liquidation` | 钱包保证金检查返回 `core.ErrLiquidation`，`BackTestLite.onLiquidation` 记录时刻/品种/原 BOMB 文本。 |
| `equity_depleted` | `BackTestLite.checkEquityDepleted`：订单变动或新 bar 时间之后、在 `FeedDataSeries` 末尾，`EquityWithOrders` ≤ 0；或 `checkFinalBalance`：收尾平仓后余额仍 ≤ 0。 |

记录之后 `FeedDataSeries` 直接返回 false（不再开仓）。`BackTest.RunContext` 照常清仓，把 `bot_stop` 平仓单改标 `liquidation`（`relabelLiquidationExits`），再由 `BTResult.applyLiquidation` 把爆仓时刻到窗口末的权益记为 0：

- 曲线按爆仓前的采样密度补零样本，`dailyEquity` 逐日补 0，`minReal` 0，`maxDrawDownPct` 100；
- `Collect` 令 `totProfit=-totalInvest`、`totProfitPct=-100`、`finBalance=0`；
- Ulcer 累加器 `AllowZero` 使 0 权益按 −100% 回撤计、CAGR −1（UPI = −100/UI，有限）；累加器因爆仓前日收盘 ≤ 0 失效时按 `DailyEquity` 重建（≤0 记 0）（`TestApplyLiquidationZeroEquityMetrics`、`TestApplyLiquidationClampsNonPositiveDailyCloses`）；
- `detail.json` 仅此时出现 `liquidated:true`、`liquidated_at_ms`、`liquidated_symbol`、`liquidated_reason`、`liquidated_cause`、`liquidationResidual`（= 订单明细推算的爆仓后账户价值 `TotalInvest + Σ订单盈亏` 减去契约记录的 0 权益；`totProfit` 被钳为 `-TotalInvest`，故订单盈亏之和 = `totProfit + liquidationResidual`；正值表示钳位偏悲观，负值表示账户已为负、钳位偏乐观；`opt/result.go:clampLiquidatedProfit`）；`out.log` 指标表多一行 `Liquidated`。

优化试验与普通回测走同一条路径，同参同区间指标一致。爆仓契约对应 `BtFeatureLevel` 10，破产原因对应 12。组合引擎（factor/statarb）的 NAV ≤ 0 见 [07_factor_engine.md](07_factor_engine.md)。

#### 离线权益重放

`ReplayEquity(ReplayParams)`（`opt/equity_replay.go`）是纯函数：不改回测行为、不升 `BtFeatureLevel`，由已平仓订单与 K 线重建 `bt_fresh_equity` 口径的权益曲线并算出曲线指标。

- 输入：已平仓订单 `ReplayOrder`（品种/周期/方向/入场均价/成交量/入场费/利润/`e_create`/`e_update`/`x_update`）、初始资金、起止时间、时间步 `StepMS`（订单周期的基础周期 `ReplayBaseTF`：4h/8h→1h、3d→1d）、图表采样时刻 `PlotTimes`、取价回调 `ReplayPriceFunc`（基础周期 K 线收盘）、`AnnualDays`。
- 模型：权益 = 初始资金 + 已平仓利润 + Σ 持仓订单 Profit。持仓 Profit 只在订单自身周期 bar 收盘刷新（入场后首次收盘前为 0），开仓费在余额与 Profit 各计一次。每步在首个事件后取样：`FirstSymbols`（单品种回测为该品种，多品种为空）之外的品种本步事件尚未处理（入场/出场不计、价格取上一根）。期末 = 初始资金 + 全部利润。
- 指标复用引擎函数：日权益与 Ulcer 经 `metrics.DailyUlcer`，回撤 `stats.CalcDrawDown`（逐步 → `MaxDrawDownPct`，图表样本 → `ShowDrawDownPct`；`maxDrawDownPct` / `maxDrawDownIntrabarPct` 是真实最大回撤，用于风险评估；`showDrawDownPct` 是图表降采样点上的回撤，有意用于评估长期整体稳定性；两者用途不同、各自保留、互不替代。），Sharpe/Sortino 经 `CalcMeasuresByReal`。年化因子取 `ReplayParams.AnnualDays`（即 `detail.json` 的 `annualDays`）；0 表示 24x7 的 365，会话日历的运行必须传入自己的值（`TestReplayEquityAnnualisation`）。
- 重放权益 ≤ 0 返回 `NeedsRerun`：该回测的订单本身会变，不给指标（`TestReplayEquityNeedsRerun`）。
- 精度：多品种池里哪个品种先处理不在订单账本中，`FirstSymbols` 为空时单步残差可达资金的约 0.3%。

#### 确定性结果比对

```sh
banbot tool compare-backtests /path/to/left-run /path/to/right-run
```

命令定义在 `cli/tool/backtest_compare.go`，比对实现在 `opt/repro`（`Compare`/`Load`）。命令输出单行 JSON。退出码 `0` 对应 `{"version":1,"equal":true}`，`1` 对应 `equal:false` 及 `difference`，`2` 对应 `{"version":1,"error":"…"}`（例如目录不存在、产物无效或运行未完成）。`difference.path` 是规范化投影中的 JSON Pointer。`left` 和 `right` 是 `{"json":"…"}` 或表示路径缺失的 `null`。产物中的 JSON 空值编码为 `{"json":"null"}`。超过 512 字节的值预览带 `truncated:true`。

- v1 投影含 `version` 和 `reports`。普通回测使用 `main`，`--separate` 回测包含全部连续编号的 `policy_N` 子报告。统一回测可传入产物目录，或包含 `run/` 的任务目录。
- 时序回测使用 `detail.json`（含资产曲线）和 `orders.csv`。排除报告的 `createMS`、`outDir` 和订单表的本地 `sid`，保留模拟时间、标的及财务字段。CSV 订单时间以原报告记载的无时区文本比较，跨机器复验使用相同的显式 `display_timezone`（例如 `UTC`）。
- 统一回测使用完整的 v1 `run.json`、`events.jsonl` 中按原顺序记录的 NAV 和已接受执行账本事件。排除 manifest、策略和组合指纹、容量高水位以及面板和评价事件。统一报告内引用的 SID 保持产物口径，跨机器复验使用同一归档和 SID 映射。
- 对象键按字典序遍历。订单按入场时刻、标的、策略、周期、方向、入场标签和出场时刻排序，再用完整规范化记录消除并列。无序汇总分组和统一策略结果也固定排序。数字按产物中已有的十进制精度精确比较，去掉等价写法和负零，不使用浮点容差。对比保留缺失与空值的区别。
- 每份输入文件上限为 64 MiB，单条事件上限为 4 MiB。缺少必需产物会返回错误。比较投影用于核对已保存的结果，配置和行情来源仍由现有输入对比提供。

### 2.3 web

| 目录/文件 | 作用 |
| --- | --- |
| `main.go` | 对外入口：`RunDev`、`NewCommand`、`NewDevCommandWithFactory`、`StartApi(lifecycle, deps)`（实盘 API 只能由 `biz.RuntimeDeps` 启动；返回 `ApiServer`，即 `live.ApiServer`）。 |
| `base/api_com.go`、`base/api_ws.go`、`base/websocket.go`、`base/ws_hub.go`、`base/biz_com.go` | 错误处理（`base.ErrHandler`）、K 线 WebSocket。除 WebSocket 升级、CSV 上传（multipart）、Agent 对话（SSE）与策略回调 `strat_call`（自由 JSON 体）外，所有 REST 路由都是 `op.Operation`。`WsHub` 是 `wshub.Hub[int32]`（按品种 sid 订阅）的薄封装，`Publish` 只序列化一次并以 `series` 主题帧入队；`NewWsHub(deps)` 绑定一个 `data.RuntimeDeps`，路由经 `RegApiWebsocketWithHub`、`RegApiKline` 注册，品种目录与数据源取自 `deps`。 |
| `base/httpguard.go` | HTTP 守卫：`NewGuardedApp`（有密码时 `BasicAuth` + `SameOriginWrites`，无密码时 `LoopbackOnly`）、`SameOrigin`/`SameOriginGuard`/`JSONOnly`、`IsLoopbackHost`、`ListenWithContext`、`OpenURL`。 |
| `base/symbol_view.go` | 品种载荷 `SymbolView` 与请求侧的 `InstrumentRef`/`ResolveInstrument`，见 2.3.1「数据与品种」。 |
| `base/service_series.go`、`base/service_series_diagnostics.go`、`base/order_excursion.go` | 序列读取（`QuerySeries`、`SeriesSchema` 转调 `workspace/data`）、序列诊断读取（`ResolveDiagnosticSeries`、`ReadDiagnosticSeriesSchema`/`Values`/`Coverage`）、订单最大浮盈浮亏（`get_order_excursion`，仅 REST）。 |
| `wshub/` | 三类 WebSocket（K 线、实盘仪表盘事件、开发端状态）共用的泛型 `Hub[K]`，见下文「WebSocket Hub」。 |
| `base/ops_kline.go`、`base/ops_palette.go`、`base/api_kline.go`、`base/api_csv.go`、`base/indicators.go` | K 线与序列读取是 `op.Operation`：`kline_hist`、`list_kline_symbols`、`list_data_sources`、`get_series`（`KlineSeriesOps`/`KlineOps`）、`get_indicator_catalog`、`calc_indicator`（`IndicatorOps`），MCP 工具 `get_kline` 是同一读取加 1500 根上限（`KlineToolOp`，仅 MCP）；命令面板 `PaletteOp` 由开发端与实盘共用。`RegApiKline` 用 `op.Fiber` 挂载这些操作。另含 CSV 上传/列表/取数、指标计算（`DrawInd`、`AdvInd`）。 |
| `op/` | Web 操作层，见下「Web Operation 层」。 |
| `connect/` | 开发端与实盘共用的配对/API Key 服务 `Service`（懒开令牌库、`Code`/`Tokens`/`Revoke`/`Redeem`，错误统一为 `mcp.ToolError`）。 |
| `approval/` | 实盘审批领域包，见下「实盘审批包」。 |
| `opgen/` | `go generate ./web/opgen` 生成 `web/ui/src/lib/api.gen.ts` 与 `ws.gen.ts`；`TestGeneratedTypesAreCurrent`、`TestGeneratedWsTypesAreCurrent` 在文件过期时失败。 |
| `credential/` | 凭据生成工具：`GenerateAccessKey`、`HashPassword`、`GenerateJWTSecret`（强度规则见 4.7 实盘 API）。 |
| `dev/runtime.go`、`dev/common/runtime.go` | `DevServer` 组装与 `DevDeps`（`runtime.go`）；按市场标签解析 `data.RuntimeDeps` 的 `Core.DataFor`（经 `Markets.Pick`：不带标签时运行时须只有一个市场，否则返回列出标签与“the market parameter”的 `CodeNotSupport` 类型错误；未知标签 `CodeParamInvalid`）与按 sid 解析的 `Core.DataForSID`。 |
| `dev/main.go` | `web` 命令：host/port/password 参数、启动装配、静态资源；守卫选择见 `base/httpguard.go`。 |
| `dev/api_dev.go`、`dev/ops.go` | 开发 API 路由登记（`RegAPI`，见 2.3.1）与操作清单（`readOps`、`btOps`、`apiMounts`，OpenAPI 与生成的 TypeScript 类型由 `apiMounts` 构建；`OpMounts` 供 opgen，`NewEmptyServer` 在空运行时上声明全部路由与工具）。回测运行配置装载是 `dev/backtest/service_preflight.go` 的 `loadBacktestRunSpec`，请求配置快照与时序回测必填项校验在 `workspace/runcfg`。`GET /api/dev/logs` 读取当前 Web 实例通过 `--logfile` 配置的日志文件，按字节向前翻页（`cursor`、`limit`，响应 `{data,status,next_cursor}`）。 |
| `dev/editor/script_task.go` | 任务中心 mode `script_run`：运行 research/ui 脚本（数据读取经 `script/hosts`，副作用只捕获不派发），任务行保存源码（config）、复现参数（args：哈希、asof、seed、params、input）与摘要（info）；结果落盘 `<data_dir>/script_run/<id>/result.json`，`ScriptRunResult` 按 `rows` 偏移游标分页（单页 ≤48KB，首页带 columns/series/markers 等其余字段）；执行体是 `workspace/scriptrun.Runner`（显式 `Deps`：数据库、数据目录、准入、行插入与默认 Provider；每个 editor 处理器一个实例，无包级状态），`script_task.go` 只做接线与错误映射（`sched.Fault` 经 `devapi.FaultError`，幂等键失败经 `devapi.McpSubmissionError`）；最多 4 个并行，5 分钟超时，取消经 ctx 中断解释器；重启后未完成任务标记为 interrupted；任务档提交通过 editor 处理器自己的 `scriptmcp.Env.TaskSubmitter`（`submitScriptTask`）提供（无包级注册点）。 |
| `dev/common/task_center.go`、`dev/common/task_build.go`、`dev/common/download_task.go`、`dev/editor/task_build.go`、`dev/data/download_task.go`、`dev/tasks/ops_tasks.go` | 任务中心 HTTP/MCP 适配：任务详情聚合、构建产物路径解析与 `task_artifact` 流式下载（`dev/editor/task_build.go`）、维护任务运行器的遥测写入；状态与存取规则在 `web/workspace/task`。 |
| `dev/backtest/common.go`、`dev/common/common.go`、`dev/common/task_recovery.go`、`dev/common/service_cancel.go` | 回测调度适配：`backtest.Handlers.NewScheduler` 把 `web/workspace/task/sched` 接到本服务的数据库、目录与进度推送；`common.CollectBtTaskResult` 按统一/普通/`--separate` 顺序读报告；`Core.TaskBaseDir`/`TaskReportDirs` 与路径辅助函数转调 `workspace/task`；`Core.CancelResearchTask`、`Core.RecoverTaskExecutions` 为薄封装。错误映射集中在 `workspace/devapi/errors.go`：`FaultError` 把 `sched.Fault` 映射为 HTTP 状态，`ReportErr` 把报告读取器错误映射为 HTTP/MCP 错误，`McpSubmissionError` 映射幂等提交失败。 |
| `dev/common/preflight.go`、`dev/common/reports.go`、`dev/common/data_tools.go`、`dev/data/ops_data.go` | 回测预检（策略模板与 Agent 脚手架在 `workspace/editor`，由 `dev/common/service_editor.go` 适配）、统一回测报告读取（`reports.go` 的 `Core.Reports` 把任务库与目录布局注入 `workspace/report.Service`）、数据工具任务（`run_data_tool`，业务在 `workspace/data.StartTool`）；开发端 WebSocket 在 `workspace/devws`。 |
| `live/main.go` | `apiServer` 生命周期、`(*apiServer).start`（CORS、路由分组、静态资源、监听）。 |
| `live/access/auth.go` | 公开接口（`/login`、`/auth_options`、`/captcha_challenge`、`/ping`、`/strat_call`）、JWT 签发与中间件、策略回调鉴权。`login_guard.go` 限流锁定与客户端 IP，`turnstile.go` Turnstile 校验与 `auth_options`，`pow_captcha.go` 内置 PoW 验证码。 |
| `live/gwlink/regapi.go`、`live/common/runtime.go` | `/api/bot` 路由登记（`Link.RegApiBiz`；余额、订单、统计、收益、平仓、延迟开仓、配置、日志、下载交易记录各在领域包）。`common.WrapAccount` 做账户角色校验，默认拒绝：请求未携带账户授权（`accounts` 本地值缺失，即未经鉴权中间件）返回 403；仅经 `RegisterBotAPI` 挂载的路由视为鉴权委托给调用方而放行。 |
| `live/ops_read.go`、`live/gwlink/mounts.go`、`live/dashboard/ops_read.go` | `OpMounts`（供 opgen）；`gwlink.Link.ApiMounts` 汇总 `/api/bot` 全部操作并构建 OpenAPI 文档；`get_bot_version`、`get_risk_summary` 等在 `dashboard/ops_read.go`，`get_agent_order` 在 `orders/agent_api.go`；`common.Core.RequestPrincipal`/`AccountPrincipal` 把请求解析为 `op.Principal`。 |
| `live/advice/` | AI 决策的账户读接口、打分、导出与唯一写接口（姿态推送），见 4.7「AI 决策接口」；经 `dashboard.Dashboard.Advice` 挂载。 |
| `ui/run.go` | `ServeStaticAt(app, dataDir, lang, Options)`：检查 `uidist/version.txt` 与 `core.UIVersion` 是否一致；仅 `Options.Download`（`bot web` 且未 `--net-off`）时下载 `dist.zip`（GitHub，简体中文环境用 Gitee）并解压；`InstallAt` 是 `tool install-ui` 的显式安装。 |

`web/*` 子包在本章的归属：`base`、`wshub`、`op`、`connect`、`credential`、`opgen`、`ui`、`main.go` 见上表；`dev/*` 与 `live/*` 的包布局见「开发 Web 包布局」「实盘 API 包布局」；`approval` 见「实盘审批包」；`mcp`、`mcp/pairing`、`mcp/gateway`、`scriptmcp` 见开发端 MCP 与「独立只读 MCP 网关」；`agent` 见「浏览器助手」（模型访问包 `llm` 见 2.5）；`inspect` 见 4.7「只读定时巡检」；`workspace/*` 见 4.7 的工作区包说明。

**守卫测试与体积上限**。`internal/archtest/web_size_test.go` 的 `TestWebAdapterPackagesStaySmall` 限定 `web/dev` 全树非测试代码不超过 5000 行、其中每个包不超过 1000 行，`web/live` 每个包（含根包）不超过 3000 行。开发端守卫由 `web/dev/route_audit_test.go` 的 `TestDevRoutesRequireAuthenticationAndSameOriginWrites`、`TestDevRoutesRefuseNonLoopbackAuthorityWithoutPassword` 与 `web/dev/csrf_test.go` 的 `TestDevHTTPRejectsCrossOriginWrites`、`TestDevHTTPPasswordModeSendsNoWildcardCORS` 覆盖。

#### 2.3.1 开发 API 路由（`web/dev/api_dev.go` `RegAPI`）

`RegAPI` 不逐条写路由，而是按顺序挂载各领域处理器提供的 `op.Operation` 清单（`op.Fiber`，主体一律是 `base.OwnerPrincipal`；少数流式响应、WebSocket 与助手路由不是 JSON 操作）：

1. `GET /openapi.json`（`apiMounts` 构建的 OpenAPI 文档）；
2. 设置与连接：`deploy.RegSetupAPI`（`SameOriginGuard`）、`deploy.RegConnectAPI`（`AgentLocalGuard`）。设置模式（`SetupOnly`）的服务到此为止（其余 `/api/dev/*` 均返回 404；`newDevRuntimeServer` 因配置无效、存储无法打开或运行时无法启动而降级时，经 `warnSetupOnly` 向 stderr 输出一行 WARN 说明原因；运行时启动失败（交易所不可达，如 HTTP 451）时先以 `session.netDisable=true` 离线重试一次，成功则用存储的品种主表运行并输出 OFFLINE 警告，仅重试也失败才降级；v0.9 旧配置与旧库的升级向导见 02「配置项与外部依赖」）；
3. 读操作（`readOps`：品种、数据、编辑器）、`GET /ws`（开发端状态 WebSocket）、因子工作台（`RegFactorResearchAPI`）；
4. 回测报告文件操作（`ReportFileOps`：`bt_html`、`download`、`compare_assets`，返回 `op.Stream`，不进 OpenAPI）与 `btOps`（任务中心、回测报告、回测扩展、优化）；
5. `RegOptimizeAPI`（不挂路由，仅启动优化调度）、助手 `regAgentAPI`、脚本操作 `ScriptOps`、`RegTaskCenterAPI`（仅 `task_artifact`）、托管模拟盘 `RegDeployAPI`、部署包 `RegPackageAPI`；
6. 高级数据诊断 `DiagnosticOps`（`httpguard.Guard` + `LimitBody`）与审计报告 `AuditOps`（`httpguard.MountStrict`）。

**停止**。SIGINT/SIGTERM 取消 `web` 命令的 context，服务随之关闭；仅配置向导的 setup 模式没有运行时，同样由该 context 停止。

**访问控制**。无密码开发 Web 仅允许回环监听及回环请求主机名，不提供跨域访问；有密码时全部请求走 Basic Auth，使用非回环主机名监听须配置密码（`devapi.ValidateWebAuth`）。写请求（非 GET/HEAD/OPTIONS）和 WebSocket 升级由全局中间件强制同源检查（`Origin`/`Referer`/`Sec-Fetch-Site` 须与 `Host` 一致），不依赖各路由自行调用。额外守卫由 `devapi.MountOps` 按操作名分组：`cancel_task`、`cancel_backtest`、`cancel_optimize` 只接受 `application/json`（`SameOriginGuard` + `JSONOnly`）；`rerun_backtest_ui`、`bt_data_draft`、`get_opt_trial_draft` 加 `SameOriginGuard`（浏览器调用 `rerun_backtest` 时执行同源校验）。设置、引导状态、高级数据诊断、回测交接草稿和任务取消对请求中提供的 `Origin` 与 `Referer` 核对连接协议、主机和有效端口，并拒绝跨来源的 `Sec-Fetch-Site`；来源判断使用实际连接与 HTTP Host，不使用转发标头；CLI 可省略浏览器标头。

**列表上限**。分页上限由操作元数据 `op.Paging{Max, Default}` 声明，`Operation.Call` 统一校验：`limit` 为负或超过 `Max` 返回 400，为 0 取默认值。主要上限：`symbol_data`（≤ 5000）、`symbol_gaps`（≤ 1000）、`bt_tasks`（≤ 500）、`symbols`（≤ 5000）、`logs`（字节，≤ 1 MiB）、`tasks`（≤ 100，默认 30）、`opt_trials`（≤ 500，默认 100）、实盘 `orders`（≤ 200，默认 50）、`incomes` 与 `exchange_orders`（≤ 1000）、实盘 `log`（字节，≤ 1 MiB）。其余分页接口（`series`、`bt_orders` 等）沿用各自文档中的夹取或 400 规则。守卫测试：`web/dev/limits_test.go` 的 `TestDevListEndpointsRejectExcessiveLimit`、`web/live/wrap_account_test.go` 的 `TestLiveListEndpointsRejectExcessiveLimit`。

**设置与连接**。

- `/api/dev/setup/{mode,config,yaml,test}` 与 `/api/dev/onboarding/status` 是 `op.Operation`（`web/dev/deploy/ops_setup.go`，业务在 `web/workspace/setup.Service`），以 `base.SameOriginGuard` 作为 `op.FiberOptions.Before` 挂载，沿用开发 Web 鉴权并拒绝跨来源请求；仅设置模式的服务只挂载这些操作与 `ConnectOps`。失败用统一错误体 `{"error":{code,field,message,details}}`，表单字段错误在 `details`（键为表单字段，值为 `invalid|required|conflict|connection_failed` 等）。表单与 YAML 保存前用同一加载器检查合并后的配置：当前配置可加载、编辑后不可加载时返回 400（原因在 `details.reason`，界面随失败提示显示）且不写文件；本就不完整的配置（首次配置）可分步保存：此时先用最低优先级的占位值补齐加载器要求而尚未填写的 `markets`（及各市场的 `venue`/`type`）、`base_currency`、`time_start` 再检查，因此只拒绝加载器不接受的值（如未知场所、缺 `profile` 的非内置市场标签、错误类型），不拒绝尚未填写的部分；补齐后原内容仍不可加载时不拦截，便于逐步改正。
- 读操作（`get_onboarding_status`、`get_setup_config`、`get_setup_yaml`）同时是 MCP 工具；`get_setup_mode` 仅 REST。写操作 REST 版（`save_setup_config`、`save_setup_yaml`、`check_setup_connection`，仅 REST）与 MCP 版（`preview_setup_config`、`apply_setup_config`、`test_setup`，仅 MCP，`apply_setup_config` 须经「研究端破坏性操作确认」）输入不同，分开定义。
- 表单原子更新 `config.local.yml` 中指定节点，原样保留未编辑节点的数据。摘要覆盖读取的配置层，启动参数指定的上层文件仍有优先权。高级 YAML 只接受 `base` 和 `local` 两个文件标识，按原位置恢复掩码对应的凭据。预览省略注释，含锚点、别名或合并键的文档由主机侧编辑。连接测试使用有限时的 PGWire 探测或 banexg 公共行情读取，数据库自动创建、账户认证与交易均不属于探测。
- 研究 API 密钥：`POST /api/dev/connect/code`、`GET /api/dev/connect/tokens`、`POST /api/dev/connect/revoke`（`create_connect_code`、`list_connect_tokens`、`revoke_connect_token`，业务在 `web/workspace/access.Keys`：一次性配对码、密钥列表与吊销，持有 `connect.Service`），只供 Web UI 使用，无对应 MCP 工具；实盘侧同类路由是 `/api/bot/connect/{code,tokens,revoke}`；`api_server.mcp.enable` 关闭时只挂 `tokens`，返回 `enabled: false` 与空列表（`access.RegConnectOff`），前端据此隐藏连接提示。

**策略文件与构建**。`strat_tree`、`file_op`、`new_strat`、`text`、`texts`、`save_text`、`strategy_catalog`、`available_strats`（`file_op` 的新建、重命名、复制与移动不覆盖已有条目，目标已存在返回 409；仅改大小写的重命名除外。`new_strat` 同名文件返回 409，名称或目录非法返回 400）；构建 `build_envs`、`build`；`GET task_artifact?id=` 下载构建二进制（原始响应，`dev/editor/task_build.go`）。`build` 在编辑器的工程目录（`BanStratDir`，未设置时为工作目录）执行 `go build`；不给 `path` 时输出覆盖当前可执行文件。

**凭据不出服务端。** 开发端与其 MCP 工具返回的配置、任务记录和诊断不含明文凭据。判定规则统一在 `config.SecretScalar`/`MaskSecrets`（`config/secret_mask.go`）与 `RedactConfigText`，键名规则见 `config.SecretKey`：凭据键名、`database.url`/`sid_registry_url`、DSN 与 webhook、通知渠道的 token/收件人/代理、账户 `prod|test`（`uid` 除外）、场所与市场 `options`、网关凭据、带 `user:password@` 的任意值，以及注释掉的凭据行；纯 `${VAR}` 引用保留。

- 编辑器读取（`text`、`texts`）把 YAML 文件（含 `*.yml.bak`、`*.yml.pre-upgrade-<时间>.bak` 备份，下载时同样脱敏）里的凭据换成 `<secret:…>` 占位符，其余字节不变。`save_text` 与按内联 `configs` 运行/预检的请求从同名磁盘文件还原（`MaskConfigFile`/`RestoreConfigFile`）；占位符未知、被移到会显示该值的键上或服务已重启时返回错误，需重新读取。无法原地遮蔽（YAML 语法错误等）的文件整体脱敏显示，且不能用该视图覆盖原凭据。
- `backtest_snapshot?config=true` 返回草稿占位符（`DraftSecrets`，同源提交时在 `run_backtest`、`run_backtest_grid`、`backtest_preflight` 还原）；任务行不带 `config` 字段；`bt_config`、预检的 `effective_config`、部署预览与 `download` 下载的 YAML 是只读脱敏副本。
- 回归测试 `web/dev/secret_audit_test.go` 对含各类凭据的配置遍历全部 `GET` 路由。新增返回配置的出口须复用上述函数。

**数据与品种**。

- 路由：`symbol_info`、`symbol_gaps`、`symbol_data`、`series_ranges`、`symbols`、`data_tools`、`download`（附件下载，`download_file`）、`download_task`（数据下载任务状态）。
- 品种载荷：`symbols`、`symbol_info`、`series_ranges`、`bt_detail.exsMap` 与实盘 `/api/bot/exs_map` 的品种统一由 `web/base/symbol_view.go` 的 `SymbolView` 输出品种身份（`sid`、`symbol`、`scope`、`asset`、`kind`、`market`、`venue`、`combined`、`list_ms`、`delist_ms`、`agg_rules`）。`market` 是品种所属运行时市场的标签（`Catalog.MarketOf`，不属于任何市场时为空），`venue` 是该市场的数据场所（`Catalog.VenueOf`），`scope` 为上市范围。请求用 `base.InstrumentRef`（`sid`，或 `symbol` + 可选 `market` 标签）指定品种，`base.ResolveInstrument` 解析：有 `sid` 直接取目录；有 `market` 时经 `Symbols.Markets().Get(label)` 在该市场内查找；否则按标签顺序在运行时全部市场中查找（`Catalog.Resolve`），`symbol` 可为规范符号或显示短名。守卫测试：`web/base/symbol_view_test.go` 的 `TestSymbolViewCarriesInstrumentIdentityAndMarketLabel`。
- 按市场选择：`GET symbols` 的 `market` 查询参数为运行时市场标签，缺省列出全部市场，响应为 `{items, next_cursor, total, market, markets}`（`markets` 为各市场的 `core.MarketRef` 清单，`next_cursor` 为空表示末页）。需要单个市场的请求（`data_tools` 请求体 `market`、`download`/`purge`/`correct`、MCP 同名参数）用标签指定，运行时只有一个市场时可省略；有多个市场而未指定时返回 HTTP 400 的类型错误（`CodeNotSupport`，“works on one market, this runtime has N (a, b): select one with the market parameter”），未知标签返回 400 `unknown market …, markets of this runtime: …`。`symbol_info`、`symbol_gaps`、`symbol_data` 与 `series_ranges` 没有 `exchange`/`market` 查询参数，由 `id`（sid）确定品种及其所属市场。`bt_data_draft` 的 `source.data_source` 为 `{market, venue, series, namespace}`，`bt_benchmark` 的 `data` 为 `{symbol, market, venue, points}`，回测对比与优化草稿的数据源汇总为 `{markets: "a,b", venues: "x,y", namespace}`。
- `/api/kline`（`web/base`）：`GET /symbols` 列出运行时各市场的品种（可用 `market=<标签>` 限定一个市场，按市场标签、符号排序），每项为 `sid`、`symbol`、`short_name`、`scope`、`asset`、`kind`、`market`、`venue`；`GET /hist`、`GET /order_excursion` 与 `/api/ws/ohlcv` 的 `subscribe`/`unsubscribe` 用 `sid` 或 `symbol`（+ 可选 `market` 标签）指定品种。读取与补下载走品种所属市场的数据场所（`data.RuntimeDeps.For(ins)`）；不属于任何市场的品种 `/hist` 返回参数错误、`/order_excursion` 返回 404。

**高级数据与诊断**（使用开发 Web 的 Basic Auth 或匿名回环地址策略，并检查浏览器请求来源；开发端按实例数据目录授权）。

- `GET data_source_capabilities` 列出当前开发端目录、时间周期、历史可见性与下载能力。以 `source`、`timeframe` 调用 `GET data_series_diagnostics` 查看 schema（K 线带 `sid` 时描述该品种所在表族的 `bar_<family>_<tf>` 表，不带时为默认族），增加 `sid`、`start`、`end` 可查最多 366 天的覆盖与原值（默认 100 行，最多 1000 行）。
- `POST data_series_download`（操作 `start_data_series_download`，仅界面使用）接收 `source`、`timeframe`、`sid`、`start_ms`、`end_ms` 和 `idempotency_key`，复用开发端任务库和数据工具单任务并发限制，经与诊断读取相同的同源守卫，请求体不超过 4096 字节；校验与解析（`workspace/data.PlanDownload`）与任务提交（`web/dev/data/data_series_download.go`）分离。下载仅面向当前交易所与市场中的正 SID，限制 366 天且最多 10 万根。任务 ID 可在 `/data/download?id=<ID>` 查询。
- `GET data_derived_diagnostics` 编译表达式或 JSON 声明，解析来源腿、对齐和预热。`GET data_audit_reports` 按归档和半开时间范围查询实例报告，`GET data_audit_report?id=<ID>` 打开详情。

**回测**。

- 任务列表排序：`bt_tasks` 的 `sort` 取 `steady`、`sharpe` 或 `profit` 时按该指标从优到劣（`ormu.FindTasksParams.Sort`，Steady 读 `info` JSON 的 `steadyScore`；未完成、失败、没有处理任何 K 线或没有该指标的行排在最后并按 id 倒序），此时游标是已读行数（`Offset`）而不是上一页末行 id；缺省仍按 id 倒序。未知取值返回 400。回归 `TestFindTasksSortsByMetric`。
- 路由：`bt_tasks`、`bt_options`、`factor_params_draft`、`backtest_preflight`、`run_backtest`、`bt_detail`、`bt_orders`、`bt_order_summary`、`bt_order_lifecycle`、`bt_signals`、`bt_config`、`bt_logs`、`bt_html`、`bt_strat_tree`、`bt_strat_text`、`del_bt_reports`、`update_note`、`compare_assets`。删除报告时拒绝运行中的任务（计入 `fail`），须先取消。
- 回测任务操作（`web/dev/backtest/ops_bt.go`；提交、取消与网格排队在 `web/dev/backtest`，网格展开、重跑参数与对比在 `workspace/report`）：`GET backtest_snapshot`、`GET backtest_batch`、`GET compare_metrics`、`POST cancel_backtest`、`POST rerun_backtest`、`POST run_backtest_grid`。
- 因子回测：`GET /api/dev/bt_factor_timeline?task_id=&result=&line=&cursor=&limit=` 按运行结果索引读取因子目标持仓时间线。按决策分页，`limit` ≤ 50（默认 50），回复的 `next_cursor` 为不透明游标（内部为决策偏移）。可用 `line` 查看指定事件行的目标、接受事件和因子快照。
- 预检与日志：回测预检和 Web/MCP 提交前校验当前二进制是否注册配置中的时序策略。`js:` 策略由执行时的工作区脚本库解析。失败回测的任务详情和 `bt_logs` 原始视图优先展示脱敏后的子进程输出 `command-error.log`，缺失时读取 `out.log`。子进程以非零状态退出时（回测与优化），任务错误在退出状态后附上它最后打印的错误消息（`task.FailureReason`：`Error:` 行，否则 `panic:`/`fatal error:`，否则最后一条 ERROR 日志；不含堆栈，脱敏后至多 600 字符）。按回放时间筛选的 `bt_logs` 读取报告日志 `out.log`。
- 研究界面：`bt_detail?research=true` 附带运行信息，`GET bt_research_curve?task_id=` 读取时序报告的资产点，`GET bt_benchmark?task_id=&symbol=` 读取本地持有基准，`POST bt_data_draft` 与 `GET opt_trial_draft?id=&trial=` 返回可编辑的回测 YAML。
- 确定性结果比对：`GET /api/dev/compare_backtest_results?left_task_id=&right_task_id=` 从开发端回测根目录读取两个已完成任务的产物，在 `data` 返回与 CLI 同版的比较结果。产物缺失、无法读取或校验失败时返回错误。
- 任务卡片曲线：报告写入方（`opt.BTResult.DumpCharts`）在 `assets.html` 旁写 `card.json`（`opt/report.Card`：`schema_version`、`reals`、`used`，各最多 160 点，临时文件加改名；稳定产物，契约见 `bandoc/zh-CN/guide/reports.md`，读取方忽略未知字段、缺失版本按 0）。`bt_tasks` 只读 `card.json`；旧报告无该文件时仅首次解析 `assets.html`，并把结果缓存为 `card.json`（`workspace/report.LoadCard`，测试 `TestLoadTaskCardPrefersCardAndCachesLegacyAssets`）。`research` 清理 `assets.html` 后卡片仍可读。

**优化与因子工作台**。

- 优化（`web/dev/research/ops_optimize.go`）：`GET opt_options`、`GET opt_tasks`、`GET opt_trials?task_id=&cursor=&limit=`（操作 `get_optimize_trials`，与 MCP 工具同一定义）、`GET opt_trial_detail?task_id=&trial=`（操作 `get_opt_trial_detail`）、`GET bt_optimize_draft`、`POST run_optimize`、`POST cancel_optimize`。表单留空时采用当前运行配置，填写 YAML 时使用完整运行配置。无效配置返回简短的字段诊断。
- 因子工作台（草稿与研究任务在 `web/workspace/research`，路由与鉴权在 `web/dev/research/ops_factor.go`）使用开发端 Basic Auth。`POST factor_draft` 对提交的单文档 YAML 读取并回写所选因子策略的 definition、expressions、组合构造器、模式和名义额字段。返回草稿，保留未编辑的 YAML 节点。`POST factor_validate` 以 CLI 同款表达式编译器返回诊断或计划哈希、版本、输入、输出及状态预算。
- 因子研究任务：`GET factor_research` 查询启用状态，`POST factor_research` 启动固定参数的历史 `research` 子进程，`GET factor_research/id` 查询任务，`GET factor_research/artifact` 按类别分页读取原有 CLI 产物，`GET factor_research/analysis` 返回与 `tool factor-analysis` 相同的 `research.Analysis`（每次由 `research.AnalyzeEvaluationEvents` 从任务输出重建，不缓存；仅供页面，不是 MCP 工具），结果页的「分析」标签据此展示 IC 显著性、分层净值、延迟衰减、分组、冗余与因子收益。`--factor-research` 默认为关，开启时要求开发端 Basic Auth 密码；提交路由还要求已启用与同源。任务使用隔离的默认研究账户。执行快照接收归档目录内的相对路径及有限的研究配置，不接收账户凭据或账户存储设置。
- 请求配置的环境变量：`web --env-expand`（`CmdArgs.EnvExpand` → `Process.RequestEnv` → `DevDeps.RequestEnv` → `Core.RequestEnv`）默认为关：请求提交的配置（`LoadRunSpec`/`InspectBacktest` 预检、数据草稿 `DataDraftDeps.Env`、优化 `optimize.Source.Env`）按 `EnvDisabled` 解析，开启后才可读服务进程环境；服务自己的 `--config`/数据目录文件与默认优化来源始终 `EnvExpandAll`（`config.EnvPolicy` 见 01 章）。

**任务中心与恢复**。

- 统一任务中心（操作 `list_tasks`、`get_center_task`、`get_task_center_status`，`web/dev/tasks/ops_tasks.go`；`get_task_center_status` 仅 MCP）：`GET tasks`（`mode`、`status`、`cursor`、`limit`，返回 `{items,next_cursor}`）、`GET task?id=`、`POST cancel_task`（`task_id`，也是 MCP `cancel_task`）。同一任务由工作区 SQLite 的 ID 定位。
- 开发 Web 和 MCP stdio 在接受请求前检查下载、导入、回测和优化的运行中记录（`sched.Scheduler.Recover`）。执行者在发布运行中状态前持有数据目录 `.dev-task-executions/` 下的任务锁。回测和优化子进程继承锁，启动时仍有执行者的记录继续保持原状态，并每五秒复查直至终止。无执行者的记录转为 `interrupted`（状态码 6），保留进度、配置和已有产物。排队中的回测同样持有任务锁（`Enqueue` 到派发期间）；启动时锁空闲的排队记录（原进程已退出）重新入队执行，锁仍被占用的记录归原进程，每五秒复查直至其离开排队态。派发时仍以条件更新把排队改为运行，因此每条记录只执行一次；接管它的进程（如短生命周期的 stdio MCP）退出时，其运行中的回测随之终止。任务中心可从保存的配置重跑回测，下载、导入和优化链接到原提交入口。工作区升级前应停止使用旧版本的开发 Web 与 MCP 实例。

**脚本、部署与助手**。

- 破坏性工具调用的批准：`GET /api/dev/confirms`、`POST /api/dev/confirms/decide`，见「研究端破坏性操作确认」。
- 脚本操作 `script/{list,history,runs,get,run,confirm_preview,activate,rollback,disable}`（`ScriptOps`，与实盘 `/api/bot/script/*` 的只读四个共用 `scriptmcp` 定义）。
- 部署（逻辑在 `web/workspace/deploy.Paper`，路由为 `web/dev/deploy/ops_deploy.go` 的 `op.Operation`，经 `Paper.Guard` 要求本机密码模式与回环同源；`get_deploy_options`、`preview_deploy` 同时是研究 MCP 工具，其余仅 REST）：`GET /api/dev/deploy/options`、`POST /api/dev/deploy/preview` 和 `POST /api/dev/deploy/start` 预检并启动模拟盘。用 `GET /api/dev/deploy/runs` 或 `GET /api/dev/deploy/run?id=…` 观察，`POST /api/dev/deploy/stop` 请求优雅停机，`POST /api/dev/deploy/live-preview` 生成实盘配置差异和检查单。
- 实盘部署包（构建逻辑在 `web/workspace/pkg.Service`，路由适配在 `web/dev/deploy/ops_package.go`）：`POST /api/dev/deploy_package`（`create_deploy_package`）创建导出任务并立即返回 `task_id` 与一次性访问信息 `access`；`GET /api/dev/deploy_package_status?id=`（`get_deploy_package_status`，同时是 MCP 工具，MCP 结果不含下载地址）查询 `building|ready|failed`、进度与下载地址；`POST /api/dev/deploy_package_cancel`（请求体 `{id}`）取消构建。`POST /api/dev/deploy_package_resume`（`resume_deploy_package`）返回最新的未关闭且处于构建中/已就绪的任务与尚未释放的 `access`；`POST /api/dev/deploy_package_release`（`{id,dismiss}`）清除服务端内存中的明文访问信息，`dismiss=true` 时不再续接。二者仅 Web UI 可用（不注册为 MCP 工具）。这些都是 `op.Operation`，响应为裸对象，均挂在 `base.SameOriginGuard` 之后。`GET /api/dev/deploy_package_file?id=` 下载 zip，是返回 `op.Stream` 的操作，同样挂 `base.SameOriginGuard`。构建任务写入任务中心由 `pkg.Journal` 接口注入（`dev/common/ops_package.go` 的 `PackageJournal`）。
- 助手：`GET /api/dev/agent/status` 返回配置状态，`POST /api/dev/agent/chat` 以 SSE 返回对话和工具事件（含 `ui_cmd`），`POST /api/dev/agent/ui_result` 回传页面执行结果，均沿用开发 Web 的鉴权（`AgentLocalGuard`）。
- 命令面板：`GET /api/dev/palette?q=` 沿用开发 Web 的回环与 Basic Auth 策略。搜索工作区 Go 策略源码路径、SQLite 中的回测、下载和优化任务类型与 ID，以及已缓存的品种。查询按字面匹配，每类最多 8 条。工作区扫描有深度及条目上限，数据源不可用或扫描预算不足时通过 `partial` 提示，保留可用结果。
- 其他：`ws`（开发端状态 WebSocket）、`logs`（见上表 `dev/api_dev.go` 行）。

#### 2.3.2 因子实盘视图

`GET /api/bot/factor_state`（操作 `get_factor_state`，路由在 `web/live/dashboard/ops_status.go`，账户鉴权；状态读取在 `web/live/portfolio/factor_api.go`）。`/dash/factor` 由接口的 `enabled` 控制菜单项。

- 数据来源：内嵌 execution、带订单桥的 Hub 和仅绑定账户读取器的 Hub 使用最新已接受计划里的 `Targets` 与执行账本 `Lots`，按策略、品种和 SID 对齐。目标、实际和差值用有符号步数表示，JSON 用字符串保留整数精度。账本不可读或缺少对应计划数据时，相关字段为空。
- `pair_states` 按策略报告固定配对、滚动配对和篮子的成员与模型方向；菜单查询可用 `include_pairs=0` 跳过配对读取。
- 分页：`limit` ≤ 200（默认 50），先翻持仓再翻配对，`next_cursor` 为偏移。
- 账户边界：状态是整机状态，只在能证明账户绑定时返回（默认账户必须等于请求账户，或整机只配置一个账户），否则 403 `factor state is unavailable for this account`。
- `hub` 标记表示该机器人使用 Hub，页面说明私有交易所数据需从 Hub 账户所有者获取。

### 2.4 notify/channel

| 文件 | 作用 |
| --- | --- |
| `channel.go` | `Channel` 接口（`GetName`、`IsDisable`、`Send(msgType, account, payload)`、`Start(ctx)`、`Close(ctx)`）、`Deps`（`Session`、`Mailer`）、渠道注册表（`RegisterChannel(type, factory)`，`internal/registry`）、`buildChannels`（合并账户级覆盖；各渠道构造函数 `NewWebHook`/`NewWeWork`/`NewEmail`/`newTelegram` 对非法 `rpc_channels` 项返回带 `rpc_channels.<名>` 前缀的错误，启动因此以明确信息失败；`buildChannel` 仍把第三方工厂的 panic 兜底成同类错误）。没有包级通知状态与包级 `SendMsg`。 |
| `channel_check.go` | `CheckChannels`：`validate-config --for live` 的静态预检，见第 3 节。 |
| `session.go` | `Session`：唯一的 `notify.Notifier` 实现与一次运行的生命周期 owner；`Start(ctx)` 惰性构建渠道，`Notify(ctx, msg)`（模板渲染 `render` 只此一处：`webhook[type]` 或 `DefaultWebhook`，写入 `name`；扁平 map 用 `notify.FromMap`）、`Stop`（只发停止信号）/`Join`（`Close` 等同 `Join`）、`SetScripts`。 |
| `notification_check.go`、`notification_test_delivery.go` | 账户渠道投影（`NotificationChannels`）和独立的同步测试投递（`TestNotifications`）。由启动配置选择目标，使用固定消息、最多四个并发投递和 8 秒共享期限，返回渠道编号、状态和固定原因码。 |
| `webhook.go` | `WebHook`：按 `msg_types`/`accounts`/`keywords` 过滤，队列发送，`min_intv_secs` 限速，`retry_delay` 重试，代理客户端缓存。 |
| `wework.go`、`email.go` | 企业微信（access token 缓存、重试）与 SMTP 邮件（批量合并）。 |
| `telegram.go`、`telegram_transport.go`、`telegram_commands.go`、`telegram_auth.go`、`telegram_script.go`、`telegram_runtime.go` | Telegram 拆为：渠道本体与发送（`telegram.go`）；传输（`telegram_transport.go`：`initDashBot` 经 banconn 仪表盘中转、`initCustomTgBot` 自建 bot、更新路由）；`/wallet` 的数据源由运行时注入：有执行账本的账户读账本（与仪表盘同源，`runtime/notification_wallets.go`：权益、可用、按持仓价格估的浮盈亏，无法估值的项显示 `-`），否则读场所钱包；命令表（`telegram_commands.go`：`commandTable()` 列出斜杠命令、键盘按钮、回调与脚本命令，`/orders`、`/close`、`/status`、`/disable`、`/enable`、`/help`、`/menu`、`/account`、`/switch`、`/wallet`、`/scripts`、`/script_off` 等）；授权（`telegram_auth.go`：`isAuthorized`、chat id）；`telegram_runtime.go` 从所属 `Session` 取订单、钱包、配置、时钟，无会话时为空状态。 |
| `signal_push.go` | 信号推送：`SignalOrderMsg`（`notify.SignalOrderMsg` 的别名，定义在 `notify/signal.go`，与接收端的同名结构同构，action `signalOrder`；字段只追加，当前 `signal_version` 为 `notify.SignalVersion`=4（`multiplier` 是数量单位的价值，线性加密合约恒为 1），字段语义见 [05](05_biz_orders_live.md)）、`SignalPusher`（容量 1024 的有界队列，满则丢最旧；同 `local_id` 合并为最新；单 worker 发送，失败按 1~30 秒退避重试；重连后重放最近 32 条已写出消息，靠接收端按 `local_id` 幂等）、`StartSignalPush`/`StartSignalPushWith`（后者显式传入 `SignalTokenFetcher`，测试用本地接收端时替换；独立 `ClientIO`，worker 内惰性建连，`init` 名为 `<name>_signal`，收到 `getSecret` 后才发送）。密钥只在消息体内，日志不输出。取 BanConn 密钥的站点为 `signal_push.api_url`（默认官方站点），设置它时必须同时设置 `addr`。 |
| `exc_notify.go` | zap core 异常通知：每个 core 持有实例聚合器（`scopedExceptionState`，按调用位置聚合、60 秒节流、计时器回收），无包级缓存；`NewExcNotifyWithSession` 把聚合结果交给所属 `Session`。 |
| `exc_notify_sender.go` | `NewExcNotifyWithSender`：把聚合后的告警交给回调而非 `Session`（execution 机器人传入非阻塞队列，渠道故障不影响日志与交易）。 |
| `lang.go` | `readLangFileFrom`：从数据目录旁的语言资源目录读取消息目录文件，缺失时回退 `en-US`。 |

端口接口与消息类型在 `notify/`（`notify.go`、`ports.go`、`signal.go`）；SMTP 发件人在 `notify/mail`（01 章）。

### 2.5 llm

模型访问包（L1，只依赖 `config` 与 `internal/goroutine`）：聊天模型与一次性结构化调用。

| 文件 | 作用 |
| --- | --- |
| `model.go`、`tool_model.go` | `ModelConfigProvider`/`ModelNamesProvider` 接口与 `NewToolCallingChatModel`（`web/agent`、`cli/tool/inspect.go` 使用）：`api_type` 为 `glm-plan` 时用 GLM 实现，`anthropic` 返回不支持错误，其它值用 OpenAI 兼容实现。无进程级缓存，调用方自行持有模型实例。 |
| `glm.go` | 智谱 GLM 的 `model.ToolCallingChatModel` 实现，流式与非流式接口都传递工具调用及工具消息。 |
| `structured.go` | `StructuredRequest`/`StructuredReply`/`StructuredCaller`、`NewStructuredCaller` 与共用的 JSON HTTP 客户端。调用失败返回 `CallError`：稳定的 `Code`、HTTP `Status`、`Unprocessed`（没有建立连接，或 3xx/4xx（408 除外）且响应未报告用量，即模型不可能运行过）；文本不含密钥、地址与 URL。 |
| `anthropic.go`、`openai.go` | 结构化调用的 Claude Messages API 适配与 chat/completions 适配（OpenAI 兼容、GLM）。 |
| `cost.go` | `CostUSD`：按条目单价估算一次回复的费用。 |

**结构化调用**：一次非流式请求，不重试、不带工具、不发采样参数（条目的 `temperature` 只作用于聊天模型）。`Schema` 须为对象根且 `additionalProperties: false`；OpenAI strict 模式还要求全部属性列入 `required`。`Text` 是模型原文，解码与校验由调用方完成。条目的 `payload` 并入请求体；`glm-plan` 与 OpenAI 兼容端点下除模型、消息、输出格式、工具与输出上限外的键原样透传。

| `api_type` | 端点与输出约束 | 输出上限字段 |
| --- | --- | --- |
| `anthropic` | `POST {base_url 或 https://api.anthropic.com}/v1/messages`，`anthropic-version: 2026-10-21`，`output_config.format` 为 `json_schema`。发送前从 schema 删去接口拒绝的数值界限与数组长度约束。`payload` 不能覆盖核心字段、工具与采样参数，`payload.output_config` 的其它键（如 `effort`）与 `format` 合并。 | `max_tokens`（未给时 4096） |
| `glm-plan` | GLM chat/completions，`response_format: json_object`，schema 写入系统提示。 | `max_tokens` |
| 其它 | `{base_url 或 https://api.openai.com/v1}/chat/completions`，`response_format: json_schema`、`strict: true`。 | `max_completion_tokens`（`payload` 含 `max_tokens` 时改用该键） |

`StopReason` 归一为 `stop`、`length`（含上下文窗口耗尽）、`refusal`（含内容过滤），其它提供方取值原样返回；拒答与 `schema_enforcement_failed` 时 `Text` 为空。`InTokens` 是全部输入 token（含缓存部分 `CacheReadTokens`）；提供方未给用量时 `UsageKnown=false`。`CostUSD` 在缺少 `price_in`/`price_out` 或用量未知时返回 `known=false`，缓存输入按 `price_cache_read`（缺省同 `price_in`）计。超时取条目 `timeout`（缺省 90 秒），响应体上限 1 MiB，不跟随重定向；错误文本含状态码与截断、脱敏后的提供方信息，不含密钥、请求 URL 与请求体。

### 2.6 pkg/cite

数字出处匹配（只依赖标准库，无包级可变状态，不调用模型）：`cite.Check(answer, sources, exempt)` 按出现顺序返回回答里的量化数字（UTF-8 字节偏移），`Found` 表示能在某个 `Source.Data`（已解码 JSON，含其中字符串里的数字）中找到，`SourceID` 为首个命中的来源；回答把算式写出来（`a - b = c`，四则与括号，操作数都有出处）时结果记为 `Derived`。只标记不改写，是否提示由调用方决定。

| 文件 | 作用 |
| --- | --- |
| `cite.go` | `Source`、`Mark`、`Check`。 |
| `scan.go`、`claim.go` | 数字字面量解析（全角、千分位、科学计数、`%`/`‰`、k/M/B/万/亿）与是否算作量化结论。 |
| `index.go` | 来源数值索引与匹配。 |
| `derive.go` | 回答中写出的算式。 |

- 匹配按答案写出的精度舍入；`%` 与小数互换（非百分号的小数只对字符串里的百分数与键名以 `pct`/`percent` 结尾的字段换算）。带符号的数要求同号，负号另可匹配回撤/亏损键下的正值；不带符号的数匹配绝对值。
- 不报告：代码块与行内代码、链接与 HTML、日期与时间、编号/版本/序数/章节、列表与标题序号、小于 100 的裸整数、用户原话中出现过的数。年份、周期与根数等整数只在命中时报告。
- 不推导：未写出算式的合计、差值、均值、计数、单位换算显示为未找到。来源数值很多时，低精度的错误数字可能恰好命中某个值。
- 上限：回答 256 KiB、2000 个数字、用户原话 256 KiB；来源超过节点数、字符串字节数或深度上限时不再报告未找到。
- `testdata/*.json` 是带标注的回答与工具结果语料，`TestCorpus` 检查未找到判定的精确率与召回率。

## 3. 核心类型与接口

| 名称 | 位置 | 要点 |
| --- | --- | --- |
| `explicitEntrySession` | `entry/runtime_entry.go` | 一次 CLI 执行的会话（`process` 是 `Root.NewProcess` 创建的 `runtime.Process`；会话关闭时先 `Process.Close`，再关存储与场所会话）：`process`、`runSpec`、`markets`（按配置指纹缓存的场所会话集）、`live`（实盘/dry_run 装配经 `ensureVenues` 建立的全部市场会话；各账户经 `accountVenue` 取自己 broker 的会话，见 `account_venue.go`）、`storage`、日志、profile。所有配置型命令的装配入口。；同一会话的多个账户并发启动，`Root`（kill switch、脚本宿主）经 `sessionRoot` 只建一次（`rootOnce`） |
| `FactorLiveBinding` | `entry/engine_factor_live.go` | 账户绑定：`Account`、`Transport`、`Symbols`、`AccountInstruments`、`TS`（时序桥 `FactorTSLiveBinding`：`Bridge`/`Jobs`/`Subscriptions`）、`Absence`、`Record`、`VerifyFunding`、`Sources`、`BootstrapCapital`、`Close`。`FactorLiveBindingFactory`按名称注册于 `factorLiveBindings`（`RegisterFactorLiveBinding` 注册）。 |
| `FactorSinkFactory` | `entry/factor.go` | 自定义因子输出 sink 的工厂，`runFactorReplayCommand` 使用。 |
| `HubAccountConfig` | `entry/hub_account.go` | Hub 内账户的声明配置，由 `hub.HubAccountRegistration` 解码。 |
| `hubFeedHost` | `entry/hub_feed.go` | 管理待处理 feed 的准入、时钟观测、关闭与排空。 |
| `BackTest` | `opt/backtest.go` | 回测主体（内嵌 `*BackTestLite`）：`Init`、`FeedDataSeries`、`RunContext`、报告输出与订单生命周期。运行模式 `BacktestMode`（`ModeFull` 完整报告运行 / `ModeTrial` 超参试验评估，无报告输出、无数据下载、无运行调度）由 `BacktestOptions.Mode` 指定。 |
| `BackTestLite` | `opt/backtest.go` | 回测核心：内嵌 `trd.Trader` 与 `*BTResult`，持有回放数据源、品种目录与运行模式 `mode`；试验运行与完整运行共用，自身带 `FeedDataSeries`。 |
| `TrialRunner` / `BacktestFactory` | `opt/trial_runner.go`、`opt/runtime_factory.go` | 试验运行器（Fork 基础运行时 + 共享行情缓存）；工厂是不共享时的构造回调，返回 Runtime 清理函数。 |
| `OptInfo` / `OptGroup` | `opt/common.go` | 一次优化试验的参数、得分、`BTResult`；一组（策略、方向、标的）的结果集。 |
| `BTResult` | `opt/result.go` | 回测结果汇总（收益、回撤、订单、图表数据）。 |
| `ReportDeps` | `opt/report_deps.go` | 报告所需依赖（配置、钱包、数据库、时钟、`Markets`），由 `NewReportDeps(biz.RuntimeDeps)` 构造。品种按运行时市场解析（`symbol` → `Catalog.Resolve`），行情查询会话 `queries(ins)` 绑定品种所属市场的数据场所。 |
| `PairPicker` | `opt/pairpicker.go` | 交易对选择器函数类型；`internal/registry` 注册表，`RegisterPairPicker`（重复名/空名/nil 返回错误）、`GetPairPicker`、`UnregisterPairPicker`（脚本选择器重载）、`SnapshotPairPickers`。 |
| `FactorFunc` / `FacArgs` | `opt/tool_btfactors.go` | `bt-factor` 工具的因子注册表，API 与 `PairPicker` 一致（`RegisterFactor`/`GetFactor`/`UnregisterFactor`/`SnapshotFactors`）。 |
| `WorkbenchSpace` | `opt/web_trials.go` | 函数 `WorkbenchSpace(method, schema, overrides)`：超参空间即 `defs.Schema`（`defs.SchemaFromHyper(pol.HyperParams())`），按 schema 校验网格值/区间覆盖并 `Narrow`；`opt/search` 的采样器从同一 schema 的搜索轴（`Axes`）取值。 |
| `DevServer` | `web/dev/runtime.go` | 开发 Web 组装根：内嵌共享 `common.Core`（状态、`WsHub`、数据工具闸门 `Tools`）并持有六个领域 `Handlers`（`data`/`editor`/`backtest`/`research`/`tasks`/`deploy`）。 |
| `DevDeps` | `web/dev/runtime.go` | 构造 `DevServer` 的依赖集合。 |
| `WsHub` | `web/base/ws_hub.go`、`web/base/websocket.go` | 订阅管理（按 sid），`Publish(*spider.SeriesMsg)` 按首行 `Sid` 广播，帧为一次性拼接的 `{topic:"series",data:{series,secs,upd}}` JSON；`SeriesMsg.Market` 在运行时观察者消息中是品种所属市场标签。 |
| `wshub.Hub[K]` / `Client[K]` / `Topic[M]` | `web/wshub` | 泛型 WebSocket 扇出，见「WebSocket Hub」。 |
| `AccountSnapshotPayload` | `web/live/portfolio/account_snapshot.go` | `GET /account_snapshot` 与 MCP `get_account_snapshot` 的响应：按账本来源（模拟账本/内嵌 execution/Hub 快照/场所余额）给出每币种现金与每品种持仓，`instruments`（持仓品种在 catalog 中的 `base.SymbolView` 事实：asset、kind、market 标签、venue，按持仓的 `instrument` 键；`web/live/portfolio/account_facts.go`，品种不在 catalog 时缺省），`balanceItems` 把现金行渲染为 `/balance` 的 `items`。 |
| `apiHandlers` | `web/live/handlers.go` | 实盘 API 处理器：内嵌 `common.Core` 与各领域处理器（`access`、`dashboard`、`gwlink`、`portfolio`、`safeguard`），绑定 `biz.RuntimeDeps`（钱包、订单、策略任务、配置）。 |
| `apiServer` / `Attachment` / `Server` | `web/live/main.go` | 进程级共享的实盘 API 服务器（别名 `ApiServer`、`web.Server`）：`NewServer(root)` 建一次，每个账户的 runtime 用 `Attach(deps, cfg, lifecycle)` 挂接，返回 `*Attachment`（`Stop`/`Join`）。一个 fiber 应用、一个端口：共享路由（图表/序列 WebSocket、公开接口、连接交换、网关只读与链路、静态 UI）只挂一次；账户路由挂在每个成员私有的内部 fiber 应用上，`dispatch` 按 `X-Account`（`/api/inspect_result` 取查询参数 `account`）转发。账户缺失或未知时落到首个成员，由其自己的鉴权给出 400/401/403，不泄露账户是否存在。最后一个成员卸载时服务器停止。`ServerLifecycle`（`OnClose`、`OnCloseWait`）是宿主传入的生命周期接口。 |
| `common.Fleet` | `web/live/common/fleet.go` | 进程内各账户 runtime 的共享视图（挂接的 `RuntimeDeps`、可选的根配置、`MarketRefs` 并集、`First(key)` 一次性守卫）：登录授权读根配置的 `api_server.users`，审批目录与真实账户审批读可交易账户数，熄火开关只绑定一次，`WsHub` 的品种解析在各账户间回退。 |
| `AuthClaims` | `web/live/access/auth.go` | JWT 载荷（`user` + 注册声明），HS256 签名。 |
| `Notifier` / `Message` | `notify/notify.go` | 通知端口与类型化消息 `{Type, Account, Fields}`。 |
| `Session` | `notify/channel/session.go` | 唯一的 `Notifier` 实现，持有渠道列表与渲染。 |
| `Channel` / `WebHook` | `notify/channel/channel.go`、`notify/channel/webhook.go` | 渠道接口（`GetName`、`IsDisable`、`Send`、`Start`、`Close`）与通用 Webhook 实现（队列、限速、重试）。 |
| `Telegram` | `notify/channel/telegram.go` | Telegram 渠道（通知、命令、仪表盘模式）。`notify.OrderManagerInterface` 与 `notify.WalletInfoProvider` 由 `runtime` 装配时绑定到 `Session`。 |
| `ExcNotify` | `notify/channel/exc_notify.go` | zap core，把异常日志转为通知。 |
| `CheckChannels` | `notify/channel/channel_check.go` | 函数：实盘静态预检（`validate-config --for live`），不调用渠道工厂，只检查 `rpc_channels` 类型已注册、账户渠道覆盖有 `name` 且引用存在的渠道，返回 `config.Issue`。 |
| `LLMModelConfig` | `config/llm_models.go` | 模型配置：`Name`、`Extend`、`APIType`（如 `glm-plan`）、`APIKey`、`BaseURL`、`Timeout`、`Temperature`、`Concurrency`、`Payload`、`AgentShareTradingData`、`AgentShareStrategySource`。 |

**实盘 API 包布局**。`web/live` 只保留组合根与服务生命周期：`main.go`（`ApiServer`、`StartApi`、`RegisterBotAPI`）、`handlers.go`（`apiHandlers` 内嵌共享核心与各领域处理器；`newAPIHandlers` 组合）、`api.go`（对外导出的转发：`CreateAuthToken`、`RegisterGatewayLink`、`RegisterGatewayReadAPI` 等）、`ops_read.go`（`OpMounts`）、`mcp_auth.go`（MCP 入口装配）以及驱动整套路由的端到端测试。领域逻辑拆在子包，每包非测试代码不超过 3000 行，每个包的处理器结构内嵌同一个 `*common.Core`（共享状态与跨领域辅助；行数上限由 `TestWebAdapterPackagesStaySmall` 守卫）。包间依赖（`go list` 实测）：`common` 无同级依赖；`access`、`portfolio` 依赖 `common`；`safeguard` 依赖 `access`、`common`；`orders` 依赖 `common`、`portfolio`；`dashboard` 依赖 `access`、`common`、`orders`、`portfolio`、`safeguard`；`gwlink` 依赖其余全部领域包。各包内容：

| 包 | 内容 |
|----|------|
| `web/live/common` | `Core`（`core.go`：`biz.RuntimeDeps`、网关读标志、远程命令服务、策略状态、生命周期、审批服务、事件 Hub、MCP 幂等日志、惰性脚本/连接服务）；`runtime.go` 的钱包/订单/价格/品种访问器，`ledger.go` 的 `biz.DashboardLedger` 辅助与 `DashboardMarket`，`gateway_metrics.go`，`principal.go`/`ops.go` 的主体与 `AccountOp`/`WithMarket` 操作辅助，MCP 桥接与错误辅助，`idempotency.go`，策略状态与交易日 |
| `web/live/access` | 登录与 JWT（`auth.go`）、登录加固（`login_guard.go`、`turnstile.go`、`pow_captcha.go`）、图表 WebSocket 凭据（`market_auth.go`）、MCP 令牌鉴权（`mcp_auth.go`）、连接码与令牌（`connect_api.go`） |
| `web/live/calllog` | 实盘 MCP 入口的工具调用记录：有界异步写入、按保留期与条数清理、分页读取（见「AI 客户端调用记录」） |
| `web/live/safeguard` | 审批 REST/MCP 适配（`approval_ops.go`、`approval.go`）、熔断（`killswitch_api.go`、`mcp_killswitch.go`）、脚本预授权与提案、脚本 MCP 工具与只读页（`mcp_script*.go`、`script_*.go`；实盘脚本注册表在 `web/live/scriptreg`）、重启期配置编辑（`config_edit.go`，来源诊断在 `web/live/common/settings_diagnostics.go`） |
| `web/live/portfolio` | 账户读取：余额、账户快照、权益曲线、收益统计与分组（`stats.go`）、策略任务、持仓、日志、因子持仓状态、通知状态 |
| `web/live/orders` | 订单读取（列表、详情、交易所订单/持仓/收益）、写操作（平仓、延迟入场、行情下载、钱包刷新）、平仓预览、远程控制（`ops_remote.go`、`ops_control.go`）、下单熔断读取、Agent 下单 |
| `web/live/dashboard` | 仪表盘状态与诊断（`status_api.go`）、事件 WebSocket（`events_ws.go`）、`ops_status.go`/`ops_read.go`/`ops_mcp.go` 的操作列表、巡检结果、命令面板、Hub 诊断；恢复状态经 `account.RecoveryReporter`，不导入 `execution/hub` |
| `web/live/gwlink` | 网关链路（`gateway_link.go`）、网关只读端点（`mcp_gateway_read.go`）、网关契约检查、`LiveMCPRegistry`（`mcp_tools.go`）与提示文本（`prompts/*.md`，`go:embed`）、Agent 对话、`mounts.go` 的路由与 OpenAPI 装配、`NewLink` 组合 |

**Dashboard / 统计载荷契约**（bansite 与外部程序读取；字段表见 bandoc `dashboard_api.md`）。

- 范围：`POST /api/login` 与 `GET /api/bot/{bot_info,balance,account_snapshot,stg_jobs,today_num,statistics,task_pairs,group_sta,performance}`（`balance` 与 `refresh_wallet` 同载荷）的响应都是类型化结构体，顶层带整数 `schema_version`、不套信封。站点实际调用的是 `/api/login` 与 `/api/bot/today_num`；`web/dev` 的接口属研究端 UI，不在契约内。
- 版本规则：版本常量集中在 `web/live/common/schema.go`（`SchemaLogin`…`SchemaPerformance`，当前均为 1），同一版本内只增补字段，重命名/删除/改义才加一。字段名保持原写法（`web/ui` 依赖），`web/ui/src/lib/api.gen.ts` 由 `go generate ./web/opgen` 生成，`/balance` 与 `/refresh_wallet` 的输出是具体类型。
- 类型：`loginOut`（`access/auth.go`）、`botInfo`/`stratJobs`/`performance`（`portfolio/service_reads.go`）、`BalancePayload`/`BalanceItem`（`portfolio/account_snapshot.go`；账本账户的 `frozen/unsettled/receivable/rate` 为指针字段，真实账户只有六个基础字段，无汇率时 `rate` 省略）、`AccountSnapshotPayload`、`todayStats`/`accountStatistics`/`taskPairsOut`/`GroupStaPage`（`portfolio/stats.go`；`GroupStaPage` 为 `op.Page` 同形加 `schema_version`，`next_cursor` 恒省略；`todayStats.fxUnavailable`、`accountStatistics.fxUnavailable` 始终输出，无缺汇率为 `[]`）。
- 守卫（golden）：`portfolio/payload_golden_test.go` 对 `portfolio/testdata/golden/*.json`、`access/login_golden_test.go` 对 `access/testdata/golden/login.json`（`UPDATE_GOLDEN=1` 重写），`web/live/account_snapshot_test.go` 断言路由级 `schema_version`。

执行模式（嵌入式共享账户、Hub、仅因子的 Hub 读取器）只在 `biz.DashboardLedger`（`biz/ledger_binding.go`）判断，`web/live*` 不读取 `SharedExecution`/`HubOrderBridge`/`SharedOrderBridge`：处理器经 `Embedded`/`Hub` 模式、`OrderHalt`、`ResetOrderHalt`、`Targets`、`OwnerStatus` 及 `RuntimeDeps.ExecutionBacked/RemoteLedger/LedgerBridge` 取得能力。`web` 包不得导入 `execution/store|hub|venue`，由 `internal/archtest/layers_test.go` 的 `TestExecutionInternalsOnlyImportedByRootsAndDomain` 守卫（`web/live/dashboard` 的恢复状态经 `account.RecoveryReporter` 读取）；“不读取 `SharedExecution`/`HubOrderBridge`/`SharedOrderBridge`”无专门守卫。

## 4. 关键流程（调用链）

### 4.1 CLI 启动与分派
1. **进程入口**：`cli/cli.go` 的 `RunCmd`（`App.RunCmd`）调用 `entry.SetupProcess`、安装信号处理（SIGINT/SIGTERM 取消根 ctx 并等待 `Root.StopAndWaitProcesses`），然后执行 `ExecuteContext`。退出码与 stderr 输出按错误类型决定：

   | 情形 | 文本模式（默认） | JSON 错误模式 |
   | --- | --- | --- |
   | 命令返回普通错误（含策略构造参数约束违反透传的 `core.ErrBadConfig`） | `writeCommandError` 输出 `Error: <err>`（参数约束错误即 `Error: [BadConfig] <msg>`），`ClassifyError` 不是 `internal_error` 时省略调用栈，退出码 1 | 一行 `FatalError`，退出码按 `cmdkit.FatalCodes` |
   | 未捕获的 `*config.BadParamError` panic | 同上（`BanError()`），退出码 1 | 同上 |
   | `cmdkit.QueryExit{Code}`（`--json` 查询已写出信封） | 不再输出，退出码为 `Code` | 同左 |
   | `cmdkit.ExitError{Code, Message}` | `Message` 非空时输出 `Error: <Message>`，退出码为 `Code` | `Message` 非空时输出码为 `command_failed` 的 `FatalError` 行，退出码为 `Code` |
   | 其余 panic（含 `runtime.Error`） | 输出 `banbot panic raw stack:` 与调用栈并记日志，退出码 1 | 同左 |

   JSON 错误模式由 `cmdkit.ErrorFormatJSON` 判定：命令行带 `--error-format json`（根级持久 flag）或 `--progress-format json`，或环境变量 `BANBOT_ERROR_FORMAT=json`。它扫描原始参数（`--` 之后不看），所以 flag 解析失败时同样生效。细节见下「机器可读的进度与错误」。
2. **`ExecuteContext`**（供嵌入方与测试直接调用，不退出进程）：把 App 的 `entry.Root` 放进 ctx（`entry.WithRoot`），构建命令树并执行。它只把未捕获的 `*config.BadParamError` 转为 `*errs.Error` 返回，其余 panic 原样抛出。
3. **隐式 Web**：`stripRootFlags` 先去掉开头的根级持久 flag（`--error-format X` / `--error-format=X`）；剩余首参数若是 `--help`/`--version` 以外的 `--xxx`，`isImplicitWebInvocation` 把剩余参数交给 `web` 命令（`web.NewDevCommandWithFactory(entry.NewDevWebServer(root, cliresearch.ParseBacktestTask))`），即默认启动开发 Web。无参数时根命令的 `RunE`（`runDefaultWeb`）同样启动开发 Web。
4. **命令树**：`NewRootCommand` 先注册命令组（`cli/registry.go` 的 `commandGroups` 与扩展组），再由 `registerBuiltInCommands`（`cli/cli.go`，命令表）和 `registerExtraCommands` 挂载命令。`App.AddGroup`/`AddCommand`/`AddCommandFactory`（`cli/registry.go`）供外部嵌入注册。根命令的 flag 错误经 `SetFlagErrorFunc` 包成 `cmdkit.UsageError`。`cmdkit.Command`/`CommandOut`/`CommandArgs` 的 `runWith` 从 cobra 上下文取出 `entry.Root`（`entry.RootFrom`），`Common.Process()` 把它写入 `entry.Process.Root`；选项的 `Validate` 错误同样包成 `UsageError`。
5. **flag 形式**：长参数只接受双横线（`--datadir`），单横线长参数不被改写。Web 工作区持久化的回测任务参数（`task.Args`）也是双横线形式；库里遗留的单横线行在服务启动恢复时由 `task.MigrateLegacyArgs`（`web/workspace/task/store.go`）一次性改写。
6. **命令面守卫**：`cli/cli_surface_test.go` 的 `TestCLISurfaceGolden` 把整棵命令树（含隐藏命令与隐藏 flag 的名称、类型、默认值、用法文本）与 `cli/testdata/cli_surface.golden` 比对，增删命令或 flag 必须同时更新黄金文件。flag 用法文本不得含反引号（pflag/`flag` 把反引号包住的词当作值名并改写帮助行）：`cli/flags_test.go` 的 `TestFlagUsagesHaveNoBackquotes` 遍历整棵命令树。`doc/*.sh` 在 git 中须为可执行模式：`scripts/doc_scripts_test.go` 的 `TestDocShellScriptsAreExecutable`。

#### CLI 查询的 JSON 契约

**信封**（`cli/cmdkit/jsonquery.go`，`AddJSONQuery`）。带 `--json` 时命令在 stdout 输出一个以换行结尾的 JSON 对象，诊断输出到 stderr：

- 成功：`{"version":1,"data":...}`。
- 查询错误：`{"version":1,"error":{"code":"…","message":"…"[,"details":…]}}`，同时在 stderr 输出 `Error: <message>`。调用方按 `error.code` 分支：`QueryError` 的码原样给出；其余错误经 `cmdkit.queryErrorOf`（`cli/cmdkit/queryclass.go`）取 `ClassifyError` 的分类码（与 `--error-format json` 同码：`bad_config`、`db_conn_failed`、`storage_backend_missing`、`io_read_failed` 等），`message` 是按码固定的安全文案（不引用底层错误文本），分类带 `Detail`/`Field` 时放进 `error.details{reason, field}`；没有分类（`internal_error`/`command_failed`）的才是 `query_failed`，信封无法编码为 `output_failed`。flag 或位置参数错误为 `invalid_arguments`（`--json` 出现在出错的 flag 之后也生效：`SetJSONQueryInvocation` 在解析前扫描原始参数）。
- 退出码：`0` 成功；`2` 查询错误（无 `data`，不论 `error.code` 属于哪一类，包括分类码）；命令以 `cmdkit.QueryExit{Code}` 结束时 `data` 照常输出、退出码为 `Code`：“检查对象不合格”用 2（`validate-config`、`check-account`、`config-upgrade`），“结果有差异或部分失败”用 1（`compare-backtests`、`sid verify`、`instrument-names import`、`migrate-strategy`）。
- 版本：信封的整数 `version`（`cmdkit.SchemaVersion`）为 1；各命令的 `data.schema_version` 独立计数，当前全部为 1（`research` 运行目录的 `run.json` 另有自己的版本）。兼容字段可在同一版本内增补，破坏性变更才提高版本号。
- 省略 `--json`：有原文本输出的命令保持原样（`version` 输出 `banbot <版本>`，`series list` 输出原始数组，`compare-backtests` 输出顶层 `version/equal/difference` 或 `version/error`，`validate`/`explain` 输出原编译结果，`config-upgrade` 把升级后的 YAML 写到 stdout、报告写到 stderr，`migrate-strategy`、`sdk-imports` 输出文本报告）；其余命令输出带缩进的 `data`（无信封），错误走普通错误路径。`--help` 与根命令的 `--version` 仍是 Cobra 文本。
- stdout 只含 JSON 文档的保证见下「机器可读的进度与错误」。

完整字段表与规则码见 bandoc `guide/cli_json.md`（「CLI JSON 契约」）。下面各表的“`data`”列只列出要点与实现位置（未注明包的文件都在 `cli/tool/`）。

**版本、环境与任务**

| 命令（加 `--json`） | `data` 与行为 |
| --- | --- |
| `version` | `schema_version`、`version`、`ui_version`、`bt_feature_level`（`core.BtFeatureLevel`）、`wire_version`（`banio.WireVersion`）、`exec_schema`（`entry.ExecSchemaVersion`）、`migrations.{postgres,questdb}.{latest,versions}`（内嵌迁移脚本的 `-- version N` 段）、`go_version`/`os`/`arch`、`build{module,vcs_revision,vcs_time,vcs_modified}`（`debug.ReadBuildInfo`）。全部为编译期常量，不连数据库（`version.go`）。 |
| `tool doctor [--datadir DIR]` | `go_version`、`os`、`arch`、`data_dir`、`strategy_dir`。目录只给状态（`present`/`missing`/`not_directory`/`unavailable`/`unset`），不输出路径和环境变量值。 |
| `tool list-strats [--prefix PREFIX]` | 当前可执行文件已注册的时序策略名称数组。 |
| `tool task-status ID [--datadir DIR]` | 只读打开数据目录的 `banpub.db`：`id`、`mode`、`status`（1–4：待运行、运行中、完成、失败）、`progress`、`created_ms`、`start_ms`、`stop_ms`。错误码 `task_not_found`、`task_store_unavailable`。 |
| `series list` | 已注册数据源的名称、周期、表和字段定义。 |

**配置、账户与数据库结构**

| 命令（加 `--json`） | `data` 与行为 |
| --- | --- |
| `tool validate-config --config FILE [--config-data YAML] [--for backtest\|live\|config] [--no-env-expand] [--user-level] [--skip-strategy-names]` | `{schema_version, ok, engines, strategy_count, problems:[{code, field, message, severity}]}`。有错误级问题时 `ok:false`、退出码 2，结果仍在 `data`。各 `--for` 的检查范围见下「`validate-config` 的检查层次」。 |
| `tool position-mode --account NAME --set oneway\|hedge [--env prod\|test]` | `{schema_version, switched:[{account, venue, market_type, policy, before, after, changed, issue}]}`（`schema_version` 1）。显式切换交易所账户的持仓模式（取账户发送租约：机器人运行中时失败，类型化错误 `account_in_use`；租约键、目录与生产机器人的围栏发送器相同，见 `entry.senderLeaseDir`、`exgmarket.Venue.SessionIdentity`、`preflight.holdAccount`；场所在有持仓或挂单时拒绝，类型化错误 `open_positions_or_orders`、`no_permission`、`unsupported`）；切换后按账户策略重新判定，仍不符合时 `issue` 非空且退出码 2。运行中的机器人从 Dashboard 切换。 |
| `tool check-account [--account NAME] [--env prod\|test] [--type TYPE,…\|all] [--ledger-exists true\|false] [--no-env-expand]` | `{schema_version, env, selection, ok, checked, failed, skipped, accounts:[{account, venue, status, reason, market_types:[…]}]}`（`schema_version` 3：市场类型项新增 `position_policy`、`position_issue`、`capital_issue`）。任一账户的任一市场类型失败时退出码 2，结果仍在 `data`。见下「`check-account` 的只读账户检查」。 |
| `tool config-upgrade FILE\|- [--out F] [--bt-compat auto\|never\|always]` | 把旧形态（v0.9.x 及更早）的配置 YAML 升级为当前形态：`{schema_version, changed, valid, applied[{rule,from,to}], removed[{key,reason}], review[{key,reason}], notes[{key,message}], yaml}`（`config.UpgradeReport` + `yaml`，`config_upgrade.go`）。`yaml` 原样携带输入中的值（含凭据），报告部分只有键路径与原因。`-` 读 stdin；`--out` 把 YAML 写入文件（0600，不得等于输入文件）。`valid:false` 时退出码 2 且仍返回 `data`。错误码 `config_unreadable`、`config_not_yaml`、`output_failed`。升级器 `config.UpgradeConfig`（`config/upgrade.go`）见 [01](01_foundation.md)，形状由 `testdata/config_upgrade.golden.json` 固定。 |
| `tool validate-config --for live\|backtest` 的 `storage` | `storage.InspectBackend` 的结果 `{backend, source(db_type\|port\|assumed_probe\|local_default), local, questdb_installed, questdb_listening, needs_install}`，**总是**输出：没有 `database.url` 时 `InspectBackend` 报告运行本命令这台机器的本机默认后端（`source` 为 `local_default`：QuestDB 在 127.0.0.1:8812，`db_type` 为 timescale 的别名时 TimescaleDB 在 5432；不输出 URL）；警告 `db_type_ambiguous`、`storage_backend_missing`（有 url）、`storage_local_default_missing`（无 url，QuestDB 未运行也未安装；只是警告，因为启动机器可能不是校验机器，其本机层会补全连接串）（`validate_config.go` 的 `attachStorage`，不放进 `InspectLiveRunSpec`）。 |
| `tool db-migrate [--plan\|--apply]` | `{schema_version, mode("plan"\|"apply"), applied, resulting_version, plan, instruments_completed}`（`db_migrate.go`）。`plan` 为命令开始时的待执行计划：`current_version`/`target_version`/`pending_versions`/`requires_migrate` 与每步的 `version`/`seq`/`kind`/`tables`/`destructive`/`description`/`affected_rows`。默认（`--plan`）以只读存储打开，不执行、不写入。`--apply` 以 `auto_create=true, migrate=true` 执行（含破坏性步骤），随后调用 `catalog.CompleteCarriedCurrencies`：从旧 `exsymbol` 带入的“无事实”品种（`Instrument.Factless()`）按代码补上 base/quote/settle（`symbolCurrencies`，通用符号解析、无场所特例），经 `SaveInstruments` 写新版本（QuestDB 等写入可见，超时即错误且不回退，可重复执行），`instruments_completed` 为写入数；tick/lot/日历等规则字段需场所品种表，留待第一次行情同步，读模型以 `facts_pending` 标明。错误码 `database_unavailable`、`plan_failed`、`read_only`、`migration_failed`、`instrument_completion_failed`（结构已迁移、补全失败，重跑 `--apply`）。迁移机制见 [02「配置项与外部依赖」](02_data_storage.md#配置项与外部依赖)，形状由 `testdata/db_migrate.golden.json` 固定。 |

*`validate-config` 的检查层次*（`validate_config.go` `ValidateConfigFor`；前一层有错误则不运行后一层）：

1. 加载（`config.LoadSpec`）。类型化问题原样输出；无类型的加载错误只给固定文本，码 `invalid_config`（解析器文本可能引用 DSN）。
2. 配置规则：配置含 `markets` 或时序策略时，对副本执行 `NormalizeRuntime`；问题为已脱敏的 `config.Issue`。
3. 按 `--for` 分支：
   - `backtest`（默认，与回测提交相同）：要求时间范围，运行回测预检 `entry.InspectBacktestRunSpecWith`；无类型的预检错误以 `preflight_failed` 回退，文本用 `Spec.SecretValues()` 与连接串遮蔽清理；预检警告以 `severity: warning` 输出。
   - `config`：只运行配置规则，`engines`/`strategy_count` 取自 `Spec`。`LoadOptions.TimeRangeOptional` 使 `time_start`/`timerange` 可省略，写了的时间范围仍校验。
   - `live`：经 `entry.LiveLoadOptions`（与 `trade`/`hub` 启动同一函数，`TimeRangeOptional`），改运行 `entry.InspectLiveRunSpec`（`entry/live_inspect.go`，不联网、不开库、不取租约）：
     - `NewRunPlan(spec, CommandTrade)`：`config.ValidateLiveEnv`/`ValidateLiveTopology`、时序引擎的有效 `execution` 声明（从普通配置推导，`resolveTSExecution`；问题以 `execution_*` 码输出）、策略账户、拓扑。`*config.RunPlanError` 以规则名（`live_env`、`embedded_forbidden`、`hub_funding_policy`、`strategy_registered`）为码，其余为 `live_plan_invalid`；没有 `run_policy` 为 `run_policy_required`。
     - 纯时序独立运行时 `inspectTimeSeriesExecution`（`entry/live_inspect_exec.go`）对每个交易账户调用与启动相同的 `resolveTimeSeriesAccounts`，问题码：`execution_invalid`、`execution_instruments_empty`、`execution_instrument_invalid`、`execution_settlement_ambiguous`、`execution_capital_missing`、`execution_margin_rate_invalid`、`execution_leverage_invalid`、`execution_leverage_unsupported`、`execution_limit_invalid`、`execution_funding_policy_invalid`、`execution_key_unsupported`、`execution_store_invalid`、`execution_store_duplicate`（字段为配置路径，如 `wallet_amounts.USDT`、`execution.margin_rate`、`pairs`）；通过的账户在 `data.execution[]` 给出有效声明（`schema_version` 仍为 1，仅增补字段），含 `fully_paid`（仅为真时）与 `sources.leverage`（`config`/`derived`/`not_applicable`）；全额支付账户（`tsExecutionDecl.fullyPaidAccount`：场所会话为 `spot`；`margin` 会话、合约、期权与未写市场类型的会话（股票可带保证金）保持杠杆）的杠杆恒为 1，根级 `leverage` 不适用，`margin_rate` 为 1、总额上限等于资本，它自己写的（`accounts.<名>.*`，`ownKey`；根级 `execution` 各账户共用，不报错，由 `clampFullyPaid` 收紧为 `margin_rate` 1、`max_account_margin`/`max_virtual_gross`/`strategy_gross_limit` 不超过资本，`sources` 为 `clamped`）`leverage` > 1、`margin_rate` < 1、总额上限 > 资本为 `execution_leverage_unsupported`（`engine_ts_embedded` 的“内嵌不支持杠杆”检查同样放过 `spot` 会话）；含 `hub`（`in_process`/`external`，仅 hub 拓扑）；hub 拓扑不输出 `store`（Hub 自行按账户键哈希放账本）。
     - 策略名（`validateBacktestStrategyNames`）；含因子引擎时 `buildFactorConfigs(runner.Trade)` 与 `planFactorLiveRun`。
     - `env: prod` 下每个交易账户的券商凭据字段（`config.BindAccount` + `config.CheckCredentials`）：缺失为 `account_credentials_missing`。
     - 账户绑定（`entry/live_inspect_venue.go:inspectVenueBinding` → `config.BindAccounts`，与启动的 `resolveAccountVenue` 同一解析）：账户无法确定场所为 `account_venue_invalid`、同一场所有多个市场类型而账户未写 `market_type` 为 `account_market_type_invalid`、同类型因 `options`/`kind` 成多个会话为 `account_session_ambiguous`，运行中没有账户交易的下单市场为 `market_without_account`：有 `run_policy` 运行在该市场上（`policy.markets`，缺省为全部市场）时是错误，否则为警告。
     - `Config.LiveAccessIssues`：`APIServerConfig.Validate` 的 `api_server_invalid`；账户/用户角色不在 `config.LiveRoles`（`read`/`operate`/`trade`/`admin`）为警告 `role_unknown`。
     - `channel.CheckChannels`（不调用渠道工厂）：未注册类型 `rpc_channel_type_unknown`，账户渠道覆盖缺 `name` 或引用不存在的渠道。
     - 问题消息再经 `Spec.SecretValues()` 清理。需要联网的检查（凭据有效性、权限、持仓/保证金模式、余额）不在其内，由 `tool check-account` 负责。
4. 仅有警告不使 `ok` 为 false。

其他开关：`--no-env-expand` 使 `${VAR}` 报 `env_expand_disabled`（默认按命令行策略展开，见 [01 §1.1](01_foundation.md)）；`--user-level` 把 `--config`/`--config-data` 视为用户级，其中的字面凭据报警告 `secret_in_user_config`（`Spec.LayerIssues()`，`${VAR}`、`*_env`/`*_file` 不报）；`--skip-strategy-names` 跳过已注册策略名与因子 definition builder 检查，后者以警告 `factor_definition_not_checked` 代替。配置来源遵循 `LoadSpec` 的合并顺序，输出不含有效配置内容。校验不检查数据库、归档内容和数据覆盖。契约测试 `testdata/validate_config.golden.json`、`validate_config_live.golden.json`；`TestValidateConfigNeverEchoesSecrets` 断言凭据不出现在输出中。

*`check-account` 的只读账户检查*（`check_account.go` → `entry.CheckAccounts` → `preflight.CheckAccounts`，`entry/preflight/account_report.go`）：

- 配置来源同 `validate-config`（`TimeRangeOptional`），载入并规范化配置副本。
- 环境：默认取配置 `env`，`--env prod|test` 覆盖（`test` 用 `test` 凭据连测试网）。`dry_run` 无凭据：全部账户 `skipped`/`dry_run_env`，不建会话。
- 市场类型（`AccountsOptions.MarketTypes`，CLI `--type`）：缺省为配置中交易场所等于账户 `venue` 的各市场所声明的 `type`（`selection: declared`）；指定名称（`explicit`，须为 banexg 市场类型，否则 `ErrUnknownMarketType`）；`all` 取场所适配器单独读取账户状态的类型（`exgmarket.AccountMarketTypes` → banexg `bex.Describe(venue).AccountMarkets`；banbot 不维护场所表）。指定的类型未在配置声明且不在该列表内时，该类型 `skipped`/`market_type_not_offered`。
- 会话：`planAccountChecks` 把配置副本的 `markets` 换成探测市场，每个（场所，类型）一个：有同类型的配置市场则取第一个（会话与实盘启动一致），否则复制该场所第一个市场并改 `type`、清空品种过滤。`exgmarket.NewMarkets(…, RealAccounts, TradeOnly)` 只创建交易场所会话（不开行情场所）。不开数据库和执行库，不取账户租约/写者租约，不下单撤单，可与运行中的同账户机器人并行。
- 每个可交易账户（`NoTrade` 除外）：无带券商的绑定市场为 `skipped`/`no_trading_venue`，该环境无凭据为 `skipped`/`no_credentials`；其余交给 `checkAccountTypes`，即实盘启动（`VerifyLiveAccounts`）运行的同一函数，不分叉：对每个市场类型的会话先 `LoadMarkets`（公开读取，每个会话一次；加载失败该类型 `failed`），再按 `CheckAccount` 的规则读取余额、权限与持仓/账户/保证金模式。`wallet_amounts` 下限只作用于配置声明的类型：恰好一个声明类型时该类型钱包须达到金额的 1/3；多个声明类型时取其钱包中最大的一个比较，不达标则各声明类型均 `failed`（`Balance below 1/3 of wallet_amounts on every market type: …`）。`marginAware` 为合约或 `margin` 类型。实盘启动与本命令的差别只在对象与结论：实盘启动检查运行时市场绑定的账户，无凭据不跳过而是失败，任何未通过的类型都阻止启动。会话报告的市场类型（`Info().MarketType`）相同的探测合并为一项（未写 `type` 的市场与写明场所默认类型的市场是同一个账户）。
- 每个账户的结果：`account`、`venue`、`status`（有类型失败为 `failed`，否则有通过为 `passed`，否则 `skipped`）、`reason`（整个账户被跳过）、`market_types[]`（恒输出）。每个市场类型一项：`market_type`、`markets[]`（声明该类型的配置市场标签）、`status`、`reason`、`position_mode`、`position_policy`（该账户的 `position_mode` 策略）、`position_issue`（持仓模式不符合策略时的类型化问题 `{code, message, policy, reported, switch_to, switchable}`，同时以 `[code] message` 并入 `errors`；合约会话才有）、`capital_issue`（该账户在结算币种里的声明资本大于各声明类型中最大的余额时的类型化问题 `{code: capital_exceeds_balance, message, currency, capital, balance, floor, below_floor, ledger_exists, ledger_source}`，见 `entry/preflight/capital_issue.go`；`check-account` 像启动一样判断：`entry.CheckAccounts` 把 `AccountsOptions.LedgerExists` 接到 `ledgerStoreExists`（`entry/account_check_report.go`，只 `os.Stat` 账户推导出的账本文件：内嵌账户是 `resolveTSExecution` 的 `store`，Hub 账户是 `<数据目录>/execution/<hubAccountDirectory(账户键)>/ledger.db`，账户键是场所会话标识、账户名与静态推导的结算币种；`TestPlainTradeKeepsEachAccountOnItsOwnVenueCurrencyAndCapital` 核对该路径就是 Hub 实际建账本的位置）。余额在 1/3 下限与资本之间：无账本时 `[capital_exceeds_balance] message` 并入 `errors` 并使该类型失败，有账本（`ledger_exists` 为真）时只并入 `warnings`、类型通过、退出码不变；低于下限时 `below_floor` 为真、只留下限那一条错误，与账本无关。只有用机器人的数据目录运行，或用 `--ledger-exists true|false` 明说才准确（别处不带该参数检查看不到账本，按无账本处理）；`entry.withLedgerLookup` 决定来源：调用方给了 `AccountsOptions.LedgerExists`（CLI 的 `--ledger-exists`）为 `ledger_source: flag`，否则接 `ledgerStoreExists` 为 `datadir`（实盘启动自己的检查不带该字段）；实盘启动里同一判断只是警告，由账本创建时的 `account.ErrCapitalExceedsBalance`（命令行 `low_funds`，`detail: capital_exceeds_balance`，`cli/cmdkit/fatal.go` `typedCode`）决定；`schema_version` 仍为 3）、`account_mode`、`margin_mode`、`trade_allowed`、`withdraw_allowed`、`ip_any`（场所未报告时省略）、`summary`、`errors[]`、`warnings[]`。文本去掉调用栈（`\n  at` 之后），并用 `Spec.SecretValues()`、各账户 `SecretValues()` 与连接串遮蔽清理。整体形状由 `entry/preflight/testdata/check_accounts.golden.json` 固定；持仓模式字段（单向/双向账户与三种 `position_issue`）的样例见 `testdata/check_account_position_mode/*.golden.json`（生成方式见 [05](05_biz_orders_live.md) 持仓模式一节）。
- 退出：全部通过 0；有账户失败为 `QueryExit{2}`。`--account` 不是可交易账户、`--env` 或 `--type` 取值非法为 `invalid_arguments`；配置问题以其类型化规则码、其余以 `check_failed` 返回错误信封（退出码 2）。
- 契约测试：`entry/preflight/testdata/check_accounts.golden.json`（假场所，断言只发读调用）、`cli/tool/check_account_test.go`。

**品种主表与只读读模型**

下表命令经 `cmdkit.QueryCatalog`（`cli/cmdkit/marketquery.go`；`kline ranges` 用其包装 `QueryMarket`）直连数据库。两个例外：`tool venues` 不读库；`tool instrument-names import` 要写库，经 `cmdkit.LoadDatabaseConfig` + `storage.OpenStorage` 打开存储（`--dry-run` 时只读）。

- 数据库地址取自数据目录的配置文件和显式 `--config`，`--no-default` 跳过默认文件；非标准数据库端口需声明 `database.db_type`。
- 只读：TimescaleDB 会话为 `default_transaction_read_only`；不启动 QuestDB、不初始化 schema、不跑迁移、不初始化交易所。
- 错误只返回固定文案（不含 URL）：`invalid_config`、`database_unavailable`、`database_read_failed`，以及 `not_found`、`invalid_arguments`（含非法 `--cursor`、未配置的 `--market`）。
- `data` 带 `schema_version`（读模型契约版本 `readmodel.SchemaVersion`，见 [02「15. 只读读模型」](02_data_storage.md)）与 `backend`（`questdb`/`timescale`）。列表永不为 `null`；分页命令用不透明游标 `next`（`""` 表示末页）与 `--cursor`/`--limit`。
- 形状由 `cli/tool/testdata/` 下的 `catalog_payloads.golden.json`、`bars_payloads.golden.json`、`fx_payloads.golden.json`、`capabilities_payloads.golden.json`、`reference_rows_payloads.golden.json` 固定，变更须评估 `schema_version`。

| 命令（加 `--json`） | `data` 与行为 |
| --- | --- |
| `tool symbols [--sid N] [--scope S]... [--venue V]... [--market LABEL] [--asset A]... [--kind K]... [--q TEXT] [--cursor C] [--limit N]` | 品种搜索：按 SID 排序的 `items`、命中总数 `total`、`next`。`--sid N` 返回单品种详情 `instrument`（含 `aliases`），不存在为 `not_found`。过滤语义见下「`tool symbols` 的过滤」。`--limit` 1–500。 |
| `tool markets [--tables]` | `markets`：配置的市场（标签、profile、数据/交易场所、过滤条件、命中品种数）；`scopes`：库中各 scope 的品种数（按资产类别）；`--tables` 附带读模型的稳定表/列契约 `tables`。 |
| `tool calendar [--id ID \| --sid N] [--from YYYYMMDD] [--to YYYYMMDD] [--limit N]` | 无 `--id`/`--sid`：已存日历的覆盖记录 `calendars`。有：该日历的 `calendar` 与交易日 `days`（每日 `sessions` 为 UTC 毫秒 `[start_ms,end_ms)`），`--limit`（1–5000，默认 400）截断时 `truncated: true`。 |
| `tool ranges [--sid N] [--table T] [--source S] [--timeframe TF] [--has-data true\|false] [--segments] [--cursor C] [--limit N]` | `sranges` 覆盖汇总：每个 `(sid, table, timeframe, has_data)` 一行（`start_ms`、`stop_ms`、`segments`），按此顺序排序，`items`/`total`/`next`。`--segments --sid N` 返回该品种逐段原始记录 `segments`。 |
| `tool bars --sid N --timeframe TF [--start-ms N] [--end-ms N] [--fields F,...] [--limit N] [--cursor C] [--order asc\|desc] [--adjust none\|pre\|post] [--anchor-ms N]` | 一页已收盘 K 线：`sid symbol timeframe adjust anchor_ms columns items[] next`（`bars_commands.go`，`--limit` 1–5000，默认 1000；`--fields "*"` 返回存储表的全部列）。三个互斥的模式开关替换输出：`--unfinished` 为缓存中仍在形成的 K 线 `unfinished`（无则 `null`）；`--coverage` 为窗口内已覆盖、已确认为空、从未抓取的区间（`covered`/`empty`/`gaps`）；`--factors` 为存储的复权因子点 `points`（不需要 `--timeframe`）。读取语义见 [02「15. 只读读模型」](02_data_storage.md)。 |
| `tool fx-rates --base B --quote Q [--start-ms N] [--end-ms N] [--limit N] [--cursor C] [--engine [--at-ms N...] [--step-ms N] [--via CUR]]` | 存储的日汇率：`pair stored inverse_stored items[]{time_ms known_ms rate usable} next`。`--engine` 为引擎在给定时刻使用的汇率：`items[]{at_ms ok rate source legs[]}`（`rate` 不可用时 `null`），配置的 `fx_rates`/`base_currency` 参与；`--at-ms`/`--step-ms`/`--via` 只能与 `--engine` 同用。汇率约定见 [02「14. 参考序列与汇率」](02_data_storage.md)。 |
| `tool suggest-values --sid N (--profile P \| --market L) [--timeframe TF] [--asof-ms T] [--lots N]` | 已存品种的建议值（`readmodel.SuggestValues`）：`note`、`sid symbol profile kind quote settle lots`、`inputs{multiplier inverse lot_qty min_qty min_notional margin_rate price price_bar_ms price_timeframe as_of_ms facts_pending}`、`items[]{name value currency formula reason}`（`lot_notional`/`min_order_notional`/`stake_amount`/`lot_margin`/`wallet`）。算术用规则集 `Notional`/`QuoteValue`/`InitMargin`，价格取最新已存收盘（`ReadBars` 倒序 1 行，未复权）；无法推出时 `value` 为 `null` 并给 `reason`（`no_price`/`missing_multiplier`/`missing_lot`/`missing_margin`/`missing_input`），不猜数。品种不存在 `not_found`。黄金文件 `cli/tool/testdata/suggest_values.golden.json` |
| `tool market-block [--item FILE \| --label L --profile P --data V --broker V --type T --asset A --kind K --quote Q --settle S]` | 离线：`config.MarketBlock`/`MarketBlockYAML` 把目录条目（`tool markets` 的条目，`config.MarketCatalogItem`）生成最小合法的 `markets.<标签>` 块，经 `normalizeMarket` 同一套校验；返回 `{schema_version,item,block,yaml}`，被拒绝为 `invalid_market`（`details.issues[]`）。黄金文件 `cli/tool/testdata/market_block.golden.json` |
| `tool capabilities [--coverage [--statement S \| --fx-pairs] [--cursor C] [--limit N]]` | `profiles`：每个规则 profile 的静态能力声明（时区、描述、时段、验证成熟度及证据、复权因子、连续合约、期权链、基本面；`readmodel.ListProfiles`，不读数据库，`backend` 为 `""`、`coverage` 为 `null`）。`--coverage` 另读库中基本面、指数成分与汇率的存量（`coverage`，由数据库聚合）；`--statement`（`income`/`balance`/`cashflow`/`valuation`）与 `--fx-pairs` 二选一，给出逐品种/逐货币对的范围，`--limit` 1–500。声明规则见 [10](10_rule.md)，覆盖查询见 [02「15. 只读读模型」](02_data_storage.md)。 |
| `tool fin-rows --statement S --sid N`、`tool constituents --group G`、`tool yield-curve --sid N` | 参考数据行级读取（`orm/readmodel/refrows.go`，`reference_rows.go`），`--limit` 1–500，`--cursor` 取上一页 `next`。`fin-rows`：`statement table sid symbol as_of_ms items[]{period_end_ms period currency published_ms values{}} next`，过滤 `--as-of-ms`（只含 `published_ms <= T` 的行）、`--pub-from-ms`/`--pub-to-ms`、`--end-from-ms`/`--end-to-ms`、`--period`、`--fields`。`constituents`：`group at_ms total items[]{sid symbol start_ms end_ms weight} next`，`--group` 必须是规范 id（如 `index:000300.SH`），`--at-ms` 为 0 时返回全部区间，未知组 `not_found`。`yield-curve`：`sid symbol standard_tenors[] items[]{time_ms available_ms tenors{}} next`（`--start-ms`/`--end-ms`），未知 sid `not_found`，非曲线品种 `invalid_arguments`。 |
| `kline ranges --sid ID [--limit N] [--offset N]` | 该 SID 的时序覆盖元数据（含缺口）：`items` 和 `total`，`--limit` 1–500（默认 100）与 `--offset` 翻页（`cli/kline/ranges.go`，无 `schema_version`/`backend`）。 |
| `tool sid export [--scope S] [--from instrument\|registry] [--out FILE]` | `(scope, symbol) → sid` 映射：`source`、`count`、`items`（按 scope、symbol 排序）。`--from registry` 读 `database.sid_registry_url` 的 SID 注册库（只读连接，输出不含 URL，未配置为 `invalid_config`）。`--out` 写文件（失败 `output_failed`），stdout 仅返回计数。 |
| `tool sid verify --mapping FILE\|-` | 将导出的映射（信封或其 `data`）与本库比对：`ok`、`checked`、`matched`、`conflicts`（同身份不同 sid）、`missing`、`taken`（缺失身份的 sid 已被库内另一身份占用）、`extra`。`ok:false` 时仍返回 `data`，退出码 1。 |
| `tool instrument-names import --file FILE\|- [--format auto\|csv\|json] [--dry-run]` | 把 CSV/JSON 的用户显示名写成 `instrument_name` 的 `source=user`（`instrument_names.go`）：`{schema_version, backend, source, dry_run, applied, records, written, unchanged, problems[]}`。按 `(scope, symbol)` 或 `sid` 解析到存活品种，全有或全无：`problems[]`（`unknown_instrument`、`ambiguous_symbol`、`invalid_record`、`conflicting_records`）非空时退出码 1、不写入、不回显名称。已同名的行不重写（幂等）；`--dry-run` 用只读存储；非 `--dry-run` 先 `ensureNamesSchema`（`storage.EnsureSchema(…, schemas.RefSteps())`，遵守 `database.auto_create` 与迁移开关；`migration_required`/`read_only`/`migration_failed`）；写入走 `catalog.Store.SaveInstrumentNames`（版本化写，QuestDB 等待可见）。TimescaleDB 的写入是一个事务（失败不留行）；QuestDB 无跨语句事务，每 1000 行一条语句，中途失败（`namesWriteFailure`：`write_failed`，已写入时 `details.written`；读不回为同码、消息不同）留下已写部分，不回滚也不删除，重跑只补缺失行（幂等）。形状由 `testdata/instrument_names.golden.json` 固定。 |
| `tool market-snapshot --venue V --type spot\|linear\|inverse\|option [--out @path] [--datadir D]` | 从存储的品种主表写出 `venues.<V>.market_snapshot` 可加载的快照文件（默认 `@market_snapshot/<V>_<type>.json`，必须在 BanDataDir 内）：`venue`、`market_type`、`path`、`sha256`、`markets`、`pending`（缺事实的品种）。没有可导出的品种时 `invalid_arguments` 并列出缺的事实；写文件失败 `io_failed`（`market_snapshot.go`）。 |
| `tool venues [--venue NAME]...` | `venues[]`（按名称排序）：`name display_name asset_classes default_markets role modes{dry_run testnet prod} credentials host_variants capabilities verification verification_scope`（`venues.go`，`VenuesSchemaVersion`）。不读配置、数据库和网络，事实全部来自 banexg 注册表（`bex.Describe`、`bex.Find`），字段语义见下。未注册的 `--venue` 为 `invalid_arguments`。形状由 `testdata/venues_payload.golden.json` 固定，bandoc「多市场」的场所目录表与它逐行相等。 |

*`tool symbols` 的过滤*：

- `--scope`（同义词 `--exchange`）精确匹配品种的 scope：上市股票/期货是上市交易所 MIC（`XSHG`、`XNAS`、`XSGE` ...），加密/场外是场所 id，**不是**提供数据的场所。
- `--venue` 按场所查：scope 等于该场所，或该场所有它的别名（结果的 `venues[]`）。例如 A 股股票用 `--exchange XSHG` 与 `--venue tushare` 都能找到，`--exchange tushare` 找不到。
- `--scope` 与 `--venue` 同时给出取交集；`--asset`、`--kind`、`--scope`、`--venue` 可重复。
- `--market` 取配置 `markets.<label>`，按运行时同一过滤规则（场所 + 别名 + asset/kind/quote/settle）选品种。
- `--q` 不区分大小写地匹配 symbol、base、product、来源别名 id 与显示名。

*`tool venues` 的字段语义*：

- `role`：`tradable`（有 `OrderTrader`）或 `data_only`。
- `modes`：`dry_run` 为有 `OHLCVFetcher`；`prod` 为 `tradable`；`testnet` 为 `tradable` 且构造器接受 `env: test`。
- `credentials`：账户密钥块的 YAML 键（`a|b` 表示二选一）。
- `default_markets`：适配器默认加载的市场类型，不是支持保证。
- `host_variants`：`site`/`env` 可选的命名主机集。
- `verification`：`testnet_verified`、`partly_verified`、`not_verified`、`not_applicable`；`verification_scope` 说明覆盖范围。

**表达式与策略 SDK**

| 命令（加 `--json`） | `data` 与行为 |
| --- | --- |
| `validate --spec FILE`、`explain --spec FILE` | 独立因子表达式编译结果（`cli/research/expression.go`，`ExpressionSchemaVersion`，`diagnostics` 为警告数组）。编译失败为 `invalid_expression`，`error.details`（`cmdkit.FailWith`）为 `{schema_version, diagnostics:[{severity,code,path,line,column,message}]}`，来自 `expr.Diagnose`；形状由 `cli/research/testdata/validate_diagnostics.golden.json` 固定。 |
| `tool expr-catalog` | 离线表达式元数据（`expr_catalog.go`，`ExprCatalogSchemaVersion`）：`functions[]`（`name aliases family signature doc inputs params[]{name,kind} returns`，来自 `expr.Catalog()` 与 `ExprHelp` 的结构化 `Inputs`/`ParamNames`/`ParamKinds`；前端形式的 `Inputs` 为 -1 时载荷为 `null`）、`bar_families[]`（`orm.BarFamilies()` 的列、类型、重采样聚合）、`fundamentals[]`（`fin.FinFieldCatalog()`）。形状由 `testdata/expr_catalog.golden.json` 固定；`TestExprCatalogDocumentsEveryFundamentalsField` 要求 bandoc 因子指南列出每个标准基本面字段。 |
| `tool sdk-imports` | 策略项目的稳定 import 集合（`sdk_imports.go`，输出 `sdkset.Build()`）：`schema_version`、`module`、`packages[]{import_path, mode, names, symbols}`，与架构守卫用同一份定义，宿主据此同步白名单。集合与守卫见 [01「策略 SDK 边界」](01_foundation.md)；形状由 `testdata/sdk_imports.golden.json` 固定。 |
| `tool migrate-strategy PATH... [--out DIR] [--dry-run] [--diff] [--bt-compat auto\|never\|always]`（别名 `migrate`） | 批量转换旧策略源码与旧配置（`migrate_strategy.go`、`migrate_batch.go` → `RunMigration`）：`schema_version`（4）、`dry_run`、`out`、`files[]{path, kind, status, applied, sites[]{line\|key, new_line, severity, rule, reason, suggest}, notes[], error}`、`summary`、`needs_manual`。`.go` 走 `strat/migrate.MigrateSource`，配置走 `config.UpgradeConfigWith`；`status` 为 converted/converted_manual/unchanged/failed。有文件失败或留有 `manual` 站点时退出码 1 且仍返回 `data`；路径不存在、`--diff` 与 `--json` 同用、`--bt-compat` 取值非法为 `invalid_arguments`。规则见 [04「12. 策略源码迁移器」](04_strategy_runtime.md)；形状由 `testdata/migrate_strategy.golden.json` 固定。 |
| `tool compare-orders OLD NEW [--explained F]` | 逐单比较两个回测输出目录或 `orders.csv`（`compare_orders.go` → `opt/repro.CompareOrderDirs`）：键为 `品种\|入场时间\|方向\|入场标签#序号`，出场时间/标签、周期、策略精确相等，价格与数量相对 1e-9，金额绝对 2e-6，`detail.json` 的总利润、最大回撤（1e-3）与订单数；`--explained` 的已知差异单列、未用到的条目报告。相同退出码 0，有差异 1（仍返回 `data`）。 |

**回测产物**（只读文件，不连库）

| 命令（加 `--json`） | `data` 与行为 |
| --- | --- |
| `tool backtest-summary DIR` | 从现有 `detail.json`（含 `policy_N`）或 `run.json`（含 `run/run.json`）读取摘要（`query_report.go`）。时序指标缺失时为 `null`；统一回测返回阶段、策略计数和错误条数。每份报告最多 64 MiB；不可读或不支持为 `invalid_artifact`。 |
| `tool factor-analysis RUN_DIR` | 单因子分析（`factor_analysis.go`）：经 `research.OpenRunEvents` 定位事件流（`RUN_DIR/run-manifest.json` 的 `events` 产物；无清单的旧目录读 `RUN_DIR`、`RUN_DIR/run` 的 `events.jsonl`；清单版本/kind/路径不合法为 `invalid_artifact`），流式读取其中的 `evaluation` 事件（只解析以 `{"Kind":"evaluation"` 开头的行），按 `StrategyID` 分组调用 `research.BuildStrategyAnalysis`，输出 `research.Analysis`（`schema_version` 1，`quantiles` 取自运行的 `research.quantiles`，默认 5）：逐策略/因子列/标签的 IC、Rank IC、IR、分位收益、多空序列（`mean_long_short`、`long_short_ir`）、逐决策序列与最高分位换手，每个标签的 `ic_stats`/`rank_ic_stats`（HAC 显著性与 `adjusted_p`）、`layers`（分层净值回测）、`groups`（分组），每列的 `decay`（延迟衰减），逐策略的 `portfolio`、`correlations`、`redundancy` 与 `factor_returns`（扩展字段的定义见 07 与 bandoc 的 cli_json）。多个标签期限（`horizon_ms`）各自成熟，未成熟的决策只对该期限排除并计数（`matured_sections`/`unmatured_sections`）。不连库、不重算；没有评估事件（`research.labels: []`）时 `strategies` 为空数组；另读取 `{"Kind":"run-completed"` 行 `result.Issues`，输出为 `issues`（始终为数组，干净运行为空；`severity`/`code`/`path`/`strategy_id`/`message`/`grid`，如决策网格与存储 bar 错位的 `factor_grid_misaligned`），`strategies` 为空时先看它；缺 `events.jsonl` 或事件损坏为 `invalid_artifact`。形状由 `testdata/factor_analysis.golden.json` 与 `factor_analysis_multi_horizon.golden.json`（浮点取 9 位小数）固定。 |
| `tool factor-snapshot RUN_DIR --at TIME` | 一次决策的逐标的明细（`factor_snapshot.go`）：两遍流式读取事件流，内存只保留选中的决策与其前一次的目标；分位与评估共用 `research.QuantileBucket`/`OrderedValid`；无 panel 行返回 `no_panel` |
| `tool compare-backtests LEFT_DIR RIGHT_DIR` | `equal` 与可选的 `difference`；有差异时退出码 1 且仍返回 `data`，目录不是受支持的已完成产物为 `invalid_artifact`（`backtest_compare.go`，比对规则见 §2.2「确定性结果比对」）。 |

#### 机器可读的进度与错误

**进度行**（`backtest --progress-format json [--progress-fd N]`）

- 形状（`cliui.ProgressEvent`，`pkg/cliui/progress_sink.go`）：每行 `{schema_version, ts, phase, done, total, pct, message}`。`phase` 为阶段名，`done`/`total` 以 `core.StepTotal` 为单位，`pct` 为 0–1 的总进度，`ts` 为墙钟毫秒（时钟以 `time.Now` 函数值注入）。
- 接线：`cmdkit.ProgressFlag`（`--prg`、`--progress-format text|json`、`--progress-fd`）→ `RunOptions.ProgressJSON`/`ProgressFD` → `RunOptions.progressSink` 用 `cliui.NewProgressSink` 挂到回测的 `PBar`（`StagedPrg`）上，不另建进度器。`--prg PREFIX` 的文本行（`<prefix>: <rate>`）格式不变，Web 工作区按 `uiPrg: <rate>` 解析。
- 范围：仅时序回测上报进度。`--separate` 逐策略回测时 `policyProgress` 把第 i/n 个策略的进度映射到 `(i+rate)/n`（`runForkedBackTest` 挂同一个 sink）。
- 节流：`StagedPrg.SetProgress` 按 `minIntvMS` 节流，但最后一阶段（`runBT`）完成时总进度置为精确的 1 且必定通知，所以短回测也至少有 `init` 与 `pct=1` 两行；sink 自己再按 200ms 节流（`rate<1` 时）。
- 描述符：`--progress-fd` 默认 1（stdout），2 为 stderr，N>2 为父进程传下的管道，须 ≥1；`ProgressFlag.Validate` 探测 N>2 是否打开。N>2 一律经 `cliui.DupProgressFD` 复制出进程私有描述符再写（`Validate` 的探测也只复制），不用 `os.NewFile(N)` 直接包装继承的号码：那个 `*os.File` 被回收时的 finalizer 会关闭该号码，而此时号码可能已被无关文件（如执行租约的锁文件）复用，关闭会丢掉 flock、放进第二个写者。守卫 `TestProgressWriterCollectionKeepsLeaseFence`（`entry/progress_fd_test.go`）。无 POSIX 描述符的平台或描述符已关闭时回退到 stdout。
- 契约测试：`pkg/cliui/testdata/progress_json.golden`；`entry/progress_json_e2e_test.go`（真实库）断言 ≥2 行、`pct` 单调不减、最后一行为 1。

**`--json` 的 stdout 只含 JSON 文档**

- `App.RunCmd` 给上下文打 `cmdkit.WithProcessStreams` 标记；`ExecuteContext` 在 `SetJSONQueryInvocation` 判定为 `--json` 调用时调用 `cmdkit.ReserveJSONStdout`：命令树的输出指向原始 stdout，`os.Stdout` 与全局日志（banexg `log`，默认写 stdout）改指 stderr。
- 内嵌调用（`Execute`/`ExecuteContext`，无该标记）不替换进程流。
- 守卫：`cli/json_stdout_test.go` 的 `TestJSONCommandsKeepStdoutForTheDocument` 遍历命令树中所有带 `json` 标志的命令，断言 stdout 恰为一个 JSON 文档；`TestDBMigrateApplyJSONStdoutIsOneDocument` 在真实库上断言 `db-migrate --apply --json`。

**致命错误行**（JSON 错误模式，`cli/cmdkit/fatal.go`）

- 形状：stderr 上一行 `FatalError{schema_version, code, message[, detail, field]}`（`FatalSchemaVersion` 1）。消息单行、无调用栈、连接串遮蔽（`config.RedactText`）。
- `cmdkit.ClassifyError` 按下列优先级取码：
  1. `QueryError` 自带的码；码不在 `FatalCodes` 时（查询命令自有的码，如 `invalid_config`、`invalid_expression`）退出码为 `cmdkit.ExitStatusOf` 的 2，与 `--json` 一致，任何错误都不会以 0 退出。
  2. `UsageError` → `invalid_arguments`（根命令的 flag 错误、`cmdkit.Command` 的 `Validate` 错误）。
  3. `orm.DBError.Kind` → `db_backend`、`db_not_found`、`db_conflict`、`db_not_visible`、`db_schema`、`db_canceled`、`db_read_only`、`db_migration_required`（待执行步骤含破坏性迁移而未显式允许，或 `auto_create` 关闭时库里没有 banbot 结构；处理方式是 `tool db-migrate --apply`，见 [02](02_data_storage.md)）。
  4. 类型化 `config.Issue` → `bad_config`，`detail` 为第一条问题的规则码，`field` 为其字段路径。
  5. `*errs.Error` 的数值码：`core.Err*`（`coreCodes` 表，含 `ErrFactsMissing` → `facts_missing`、`ErrStorageBackendMissing` → `storage_backend_missing`）与 banexg 的 `errs.Code*`（`exgCodes` 表），`cmdkit.CodeOf(code)` 合并查询。映射到 `internal_error` 的码（`ErrRunTime`/`CodeRunTime`）不在此返回，继续向下判定，故以运行期码包裹的取消报 `canceled`。
  6. 不带数值码的类型化错误（`typedCode`）：`config.RunPlanError` → `bad_config`（`detail` 为规则名）、`qdbx.TimeoutError` → `db_not_visible`、`qdbx.SwapError` → `db_backend`、`orm.SeriesByteLimitError` → `out_of_resource`、`readmodel.ConnectError` → `bad_config`/`db_conn_failed`、`ledger.ErrUnsupported`（含 `UnsupportedError`）→ `not_supported`、`fsroot.ErrEscape` → `invalid_path`、`readmodel.ErrArgument` → `invalid_param`。
  7. `context` 取消/超时 → `canceled`/`timeout`。
  8. cobra 参数错误的文本前缀（`usagePrefixes`）→ `invalid_arguments`。
  9. 其余 → `internal_error`。
- 完备性守卫（`cli/cmdkit/fatal_audit_test.go`，用 `go/packages` 对整个模块做类型检查，`-short` 下跳过）：`TestEveryErrorCodeConstantHasAFatalCode` 枚举 `core.Err*`、banexg `errs.Code*` 的全部整型常量与 `orm.ErrKind` 的全部取值，任何一个没有稳定码即失败；`TestEveryErrorTypeIsClassified` 枚举模块非测试代码里每个实现 `error` 的类型与每个包级 error 变量，与 `cli/cmdkit/testdata/error_classes.txt` 逐项对照（类别为 `FatalCodes` 的码，或 `internal`、`=error_code`、`=db_kind`、`=query_code`、`=exit_status`、`=config_rule` 之一），新增的错误类型或哨兵值未归类即失败（`UPDATE_GOLDEN=1` 重写清单，新项记为 `UNCLASSIFIED`）。归为具体码的类型在 `TestFatalClassificationTable` 里逐个构造验证。
- 退出码（`cmdkit.FatalCodes` 与 `Exit*` 常量）：

  | 退出码 | 含义 | 码 |
  | --- | --- | --- |
  | 1 | 内部/未分类 | `internal_error`、`command_failed`、`out_of_resource`、`cache_error`、`codec_error` |
  | 2 | 用法或 `--json` 查询失败 | `invalid_arguments`、`query_failed` |
  | 3 | 配置或输入值 | `bad_config`、`invalid_path`、`invalid_timeframe`、`invalid_symbol`、`invalid_bars`、`invalid_addr`、`invalid_cost`、`invalid_param`、`invalid_data`、`not_supported`、`data_not_found`、`registration_change_refused`、`lease_superseded` |
  | 4 | 数据库（含库内数据缺失） | `db_backend`、`db_not_found`、`db_conflict`、`db_not_visible`、`db_schema`、`db_read_only`、`db_migration_required`、`db_conn_failed`、`db_read_failed`、`db_exec_failed`、`db_unique_violation`、`facts_missing` |
  | 5 | 网络/远端 | `net_error`、`net_timeout`、`remote_error`、`rate_limited` |
  | 6 | 文件 IO | `io_read_failed`、`io_write_failed`、`eof` |
  | 7 | 取消或超时 | `canceled`、`timeout`、`db_canceled` |
  | 8 | 鉴权 | `auth_failed` |
  | 9 | 交易/风控 | `liquidation`、`low_funds`、`low_amount`、`exchange_not_ready`、`order_rejected` |
  | 10 | 本机存储后端未安装 | `storage_backend_missing` |

- 文本模式下失败仍是 `Error: …` 与退出码 1（JSON 查询命令保留自己的退出码）；`--json` 查询失败即使带其他行的分类码也退出 2。
- 守卫：`cli/cmdkit/fatal_test.go`（`TestFatalClassificationTable`、`TestEveryDocumentedCodeHasAnExitStatus`、`TestEveryErrorCodeExitsNonZero`、`TestExitCodeTableMatchesDocs`（本表与 `FatalCodes` 逐码一致）、`TestFatalLineGolden` 对 `testdata/fatal_json.golden`、`TestFatalLineIsOneRedactedLine`、`TestErrorFormatJSONDetection`）；`cli/fatal_process_test.go`（`TestFatalErrorsAreOneJSONLineWithAClassifiedExit`、`TestTextErrorsKeepExitOne`、`TestStripRootFlags`）。黄金文件用 `UPDATE_GOLDEN=1 go test` 重新生成；`cli/tool/testdata/version_shape.golden` 固定 `version --json` 的形状。

#### `instrument import-rules`

`banbot instrument import-rules (--in FILE | --from-venue VENUE) [--format yaml|csv] [--venue V] [--since T] [--dry-run]` 为品种写入历史规则版本（`entry/instrument_rules.go` 的 `RunImportRules`；解析与写入见 [02「10. SID 与证券主表」](02_data_storage.md) 的“历史规则版本”）。`--in` 与 `--from-venue` 必须恰好给一个：`--in` 读文件、不联网；`--from-venue` 经 `banexg.MarketHistoryProvider` 能力拉取历史市场表（场所未实现时报错），`--since` 只对它生效。`--format` 缺省按文件扩展名；`--venue` 是未写场所的行的默认场所。输出一行汇总（`rows`、`instruments`、`written`、`replaced`、`unchanged`、`unknown`、`rejected`、`dry_run`），随后逐条列出未知品种与被拒行；有被拒行（生效时间不早于当前版本）时返回 `core.ErrBadConfig`，以非零退出。该命令没有 `--json`。

文件格式（YAML 与 CSV 等价，时间可写日期、RFC3339 或 epoch 秒/毫秒，每行从该时刻起生效，直到下一行或当前版本）：

```yaml
venue: binance
rules:
  - {symbol: "BTC/USDT:USDT", from: 2022-01-01, min_notional: 5, min_qty: 0.001, qty_step: 0.001, tick: 0.1}
  - {symbol: "BTC/USDT:USDT", from: 2023-06-01, min_notional: 100}
```

```csv
venue,symbol,from,min_notional,qty_step,taker
binance,BTC/USDT:USDT,2022-01-01,5,0.001,0.0004
```

可用事实列：`tick`、`lot`、`qty_step`、`min_qty`、`max_qty`、`min_notional`、`min_buy_qty`、`buy_qty_step`、`multiplier`、`margin_rate`、`max_leverage`、`maker`、`taker`；未给出的事实继承前一版本。YAML 键严格校验，未知键报错。

### 4.2 时序/因子统一回测 `backtest`
1. `cli/research` 的 `backtest` 命令调用 `entry.Backtest`（`entry/strategy_run.go`）：`RunOptions.loadSpec` 加载 `Spec`，`--mode`（`weights`/`events`）覆盖因子 `execution.mode`，然后 `runBacktestEngines`（`entry/engine.go`）：`engineForSpec`（单引擎取注册引擎，多引擎组合为 `Composite`）→ `Engine.Plan(spec, CommandBacktest)`（资源无关校验）→ `Engine.Backtest`。Web/MCP 排队前的预检 `ValidateBacktestRunSpec` 走同一个 `Plan`，再由 `validateBacktestStrategyNames` 检查时序策略已注册。
2. 因子引擎（`factorEngine.Backtest`）：
   - `--separate` 一律报错（`errSeparateTimeSeriesOnly`，纯因子与混合相同）。
   - 传入自定义 sink（`FactorSinkFactory`）的纯因子运行走 `runFactorReplayCommand`，不产生下述结果目录；混合运行传入自定义 sink 报错。
   - 其余走 `unifiedFactorBacktestOutputContext`（`entry/engine_factor_backtest.go`）：`prepareFactorStorageInputsReport`（`entry/factor_storage.go`）装配存储输入 → 分配结果目录（`--out`，缺省为 `<datadir>/backtest/factor` 下新分配的目录）→ 写 `config.yml`、`resolved.json`、`events.jsonl`（`O_EXCL`）→ 每个策略的产物路径为 `strategy-N.json` → 有 `ReplayGuest`（混合）走 `runMixedFactorConfigs`，纯因子走 `runFactorConfigs` → `finishUnifiedFactorBacktestSkipped` 写 `run.json`，状态为 `complete` 或 `incomplete`。
   - 事件输出：`events.jsonl` 一侧经 `bufferedEventFile` 的 1 MiB 缓冲写入，stdout 一侧逐事件即时写出（bansite 依赖 stdout 的 decision 事件取进度与起算时间）。收尾函数的 `Sync` 先 flush 缓冲再关文件，正常返回、错误和 panic 展开三条路径都经过它，文件的字节与顺序和不缓冲时一致。守卫：`TestBufferedEventFileKeepsStdoutImmediate`、`TestFinishUnifiedFactorBacktestFlushesEventsOnError`（`entry/events_buffer_test.go`）。
3. 时序引擎（`timeSeriesEngine.Backtest`，`--mode weights` 报错）：`runTimeSeriesBacktest`（`entry/runtime_entry.go`）开会话并确定结果目录（`--out`，缺省为 `$backtest/<配置哈希>` 下新分配的目录，失败时删除自己分配的目录）。
   - 普通运行：`runExplicitBackTestOnce` → `session.withRuntime(ProfileBacktest)` → `opt.NewBackTest`（`opt/backtest.go`）→ `BackTest.RunContext`。
   - `--separate` 且时序 policy 多于一个：各 policy 依次在同一个基础运行时的 Fork 上运行（`session.trialRunner(1)` + `runForkedBackTest`，市场与场所只同步一次），结果写入 `<out>/policy_N`，最后在 `<out>` 写脱敏的 `config.yml`。

纯时序回测可通过 `backtest --order-lifecycle` 在报告目录生成 `order-lifecycle.jsonl`（`opt/backtest_lifecycle.go`），开关落在 `BackTest.OrderLifecycle` 字段。

- 每行是 `order_id`（字符串形式的订单 ID）、`kind`（事件类型）与可空的 `time_ms`（Unix 毫秒）。事件来自订单创建回调和模拟成交、终止回调；分拆订单按各自 ID 记录，只有实际观察到的事件才会出现。文件不含信号时间、数量与父子关联。
- 写入使用 64 KiB 缓冲，报告成功后才改名发布。采集关闭时不访问诊断文件；启用后诊断文件出错只记告警，回测和主报告继续。
- 回测结束时还原订单管理器回调并停用策略订阅，运行时关闭时回收订阅注册。
- 守卫：`opt/backtest_lifecycle_test.go` 的 `TestBacktestLifecycleWritesObservedEvents`、`TestBacktestLifecycleDiscardsUnfinishedReport`、`TestBacktestLifecycleLeavesFilesAloneWhenDisabled`、`TestBacktestLifecyclePublishFailureKeepsCoreReport`。

开发 Web 的 `GET /api/dev/bt_order_lifecycle?task_id=&order_id=&result=`（读取逻辑在 `web/workspace/report/lifecycle.go`）按订单 ID 读取已完成任务的报告。`result` 是从 0 开始的报告索引，默认 0。订单列表查询传入 `include_result_index=true` 可取得同序的 `result_indices`。响应包含 `events` 和 `truncated`，最多返回 128 条事件。任务未完成、索引越界、缺少文件、文件早于主报告（`detail.json`）或无匹配订单时返回 404。

### 4.2.1 启动架构（RunPlan / Launcher）

**计划（`entry/run_plan.go`）。** `NewRunPlan(spec, Command)` 把 `Spec` 与命令变成不持有任何资源的纯数据 `RunPlan`，不访问存储和场所：

| 命令 | `Profile` | 运行模式 | 带场所 | 时钟起点 | `Services` |
|------|-----------|----------|--------|----------|------------|
| `backtest` | `backtest` | 回测 | 是 | 时间范围起点 | `Profiles` |
| `optimize` | `trial` | 回测 | 是 | 时间范围起点 | `Profiles` |
| `data` | `data` | 数据 | 是 | 当前时间 | `Profiles` |
| `storage` | `storage` | 数据 | 否 | 当前时间 | 无 |
| `trade` | `live` | 实盘 | 是 | 当前时间 | `Profiles`、`Notifier`、`Crons`、`Dashboard`，内嵌拓扑另加 `VerifyAccounts` |

- 只有 `trade` 计划带 `Engine`（`Engine.Plan(spec, CommandTrade)` 的引擎名，`Composite` 为 `a+b`）、`Topology`（`hub`/`embedded`）、`Accounts` 与 `Venues`。拓扑由各账户的 `execution.live_provider` 决定（空、`banexg`、`hub` 为 Hub，其余为内嵌），混用报错（`liveProviderTopology`）。
- 合法性规则在 `config/run_plan.go`：`ValidateLiveEnv`（只接受未设置、`prod`、`test`、`dry_run`）、`ValidateLiveTopology`（`dry_run` 禁用内嵌适配器）、`ValidateLiveRunPlan`（再加因子 `dry_run` Hub 的资金费规则和时序策略已注册），拒绝为类型化错误 `RunPlanError{Rule}`。`NewRunPlan` 自身的拒绝（无 `Spec`、未知命令）为 `PlanError`。
- 同一套规则的使用方：命令入口（`runExplicitTradeSpecContext`、`planFactorLiveRun`）和实盘静态预检 `InspectLiveRunSpec`（`entry/live_inspect.go`，直接调用 `NewRunPlan`）。
- 守卫（`entry/launcher_test.go`）：`TestRunPlanPerCommandAndProfile`、`TestRunPlanTrade`、`TestRunPlanEmbeddedTopology`、`TestRunPlanRefusals`、`TestLiveServicesByTopology`、`TestValidateLiveRunPlanRules`。

**回放类。** `session.withRuntime(profile, snapshot, fn)`（`entry/launcher.go`）按 profile 组装运行时、执行 `fn`、最后 `Runtime.Shutdown()`（= `Close` + `Join`）；调用方自己持有运行时的场合用 `openRuntime`。非 `trade` 命令经 `commandLauncher(command).StartProfiles()` 启动 CPU/内存 profile。

**实盘。** 每个账户的机器人按“计划 → 装配 → `Launcher.Open` → 引擎循环 → `LiveHandle.Shutdown`”运行：

- 计划：`planFactorLive`/`planTimeSeriesExecution`，纯校验，不建资源。
- 装配：`assembleFactorLive`/`assembleTimeSeriesExecution`（内嵌）、`timeSeriesHubRobot`/`factorHubRobot`（Hub），只接线，结果是一个 `LiveRobot`（运行时选项、品种、lifecycle journal 及 `AfterCompose`/`Prepare`/`BindJobs` 钩子）。
- `Launcher.Open` 按固定顺序执行阶段（`Stage` 常量），任一步出错时已创建的部分按逆序关闭：

| 阶段 | 内容 |
|------|------|
| `compose` | `process.NewRuntime` 建运行时，执行 `AfterCompose` |
| `attach` | `Services.Notifier` 时 `attachRuntimeNotifications`；设置 `LogFile`；`warnIgnoredExecutionConfig` |
| `verify` | `Services.VerifyAccounts` 时做账户体检（默认 `preflight.VerifyLiveAccounts`：每个绑定账户的每个市场类型，无法检查即失败，规则见 [05](05_biz_orders_live.md) 启动流程），失败即终止；通过后在 `verifyGate` 等待同一次运行的其余账户，全部通过才继续，任一失败即全部终止；随后把机器人品种写入品种缓存（`Symbols.CacheChecked`） |
| `sync` | 运行时的市场同步（`session.syncRuntime`） |
| `prepare` | `LiveRobot.Prepare`：内嵌账户的启动，依次为报价源、策略绑定校验、资本、启动订单恢复、现金恢复、对账、成交回报 worker |
| `bind` | `LiveRobot.BindJobs`：绑定时序 job |
| `start` | 建 `LiveShell`；`Services.Dashboard` 时装脚本宿主并启动仪表盘 API；执行启动回调；`NotifyStarted` |

- `run` 与 `shutdown` 两个阶段常量归引擎路径与 `LiveHandle.Shutdown`（逆序执行登记的清理）所有。`Launcher.StartProfiles` 在绑定账户之前由实盘驱动调用，`Launcher.StartCrons` 在 `Open` 之后由引擎路径调用。
- Hub 机器人（`TopologyHub`）不持有凭据，`liveServices` 不给它 `VerifyAccounts`，verify 阶段只做品种缓存。
- 阶段的测试替身是 `LaunchHooks`（`Verify`、`Sync`、`StartWeb`、`Trace`），不覆盖包级变量。阶段顺序由 `launchOpenStages` 固定，`TestTimeSeriesExecutionAccountInjectsQuoteAndCreatesLedgerParents`（内嵌，且体检恰好一次）与 `TestTimeSeriesHubAccountStartsWithoutLocalExecutionOrPrivateIO`（Hub）用 `Trace` 断言（`entry/engine_ts_embedded_test.go`）。

**仪表盘。** `runtime` 包不依赖 `web`（`internal/archtest/layers_test.go` 的 `TestLayerRules`）；`Launcher` 把 `runtime.WebAPIStarter`（`entry/launcher.go:webStarter`：默认一个运行会话共享一个 `web.Server`（`dashboardServer`），各账户经 `Attach` 挂载）交给 `LiveShell.StartWebAPI` 启动服务器。守卫：`TestExecutionEntriesPassDashboardConfigAndStartAPI`（`entry/dashboard_wiring_test.go`）。

### 4.3 实盘 `trade`
1. `cli/live` 的 `trade` 命令调用 `entry.Trade`（`entry/strategy_run.go`）：
   - `--dry-run` 与 `--live-provider` 要求配置里有因子 policy，否则报错。`--dry-run` 把执行模式改写为 events 后走 `runBacktestEngines`（即回放，不是实盘）。
   - 其余都进入引擎无关的实盘驱动 `runTrade`（`entry/engine_live.go`）：含因子 policy 时直接进入；纯时序经 `runExplicitTradeSpecContext`，先用 `NewRunPlan` 校验。`runTrade` = `engineForSpec` → `Engine.Plan(spec, CommandTrade)` → `runLive`。
2. `runLive` 的顺序：
   1. `LiveEngine.PrepareLive`，不建资源：校验、`planFactorLiveRun`/`buildTimeSeriesLiveConfigs`、解析提供方工厂、`decideHub` 决定拓扑（第一个作出决定的引擎为准，`Composite` 中宿主在前）、`claimAccounts` 以校验后的配置确定账户。
   2. 开会话，`openVenues`（内嵌：`ensureVenues`；Hub：公共快照与公共场所），`StartProfiles`。
   3. 对 `EnginePlan.Accounts` 逐个 `BindLive`（内嵌：提供方绑定 + `prepareMixedLiveBinding`；Hub：公共绑定 + `registerRobotHubAccount`）。全部账户绑定完成后才启动任何机器人。
   4. 每账户一个 goroutine 执行 `Engine.Live`，首个结束者取消其余，错误汇总返回。运行内不属于任何运行时的 goroutine 发生 panic 时取消整个运行并把 panic 并入返回值（`bindRunFault`）。`Engine.Live` 自身 panic（如策略回调）由 `LiveEnv.start` 恢复为该账户的结果，run 照常结束并以非零码退出。
   5. `closeSession`：Hub 客户端 → Process → 绑定 `Close` → 会话。
3. 账户归属：`EnginePlan.Accounts` 是引擎交易的账户。`Composite` 中每个账户属于第一个交易它的部分（宿主因子引擎在前），其余引擎的策略挂入该账户（`prepareMixedLiveBinding`，时序策略经 `TSOrderMgr` 并入因子账户的 SharedAccount）；没有因子策略的时序账户由时序引擎独立运行（内嵌 `runTimeSeriesExecutionAccount`，Hub `runTimeSeriesHubAccount`）。
4. 因子账户：内嵌为 `runFactorsLiveWithStartup`（`entry/engine_factor_embedded.go`）：`checkFactorLiveBinding` → `planFactorLive` → `assembleFactorLive`（`SharedExecutionOptions`、适配器、Hub 本地桥）→ `Launcher.Open` → `runEmbeddedFactorEngines`（`AccountSink`、`runner.NewLive`）。Hub 为 `runFactorHubAccount`（`entry/engine_factor_hub.go`）。资源无关的规则在 `validateFactorLivePlan`：`config.ValidateLiveRunPlan`（因子 `dry_run` Hub 要求 `funding_policy: explicit-zero`、`dry_run` 禁用内嵌适配器、时序策略必须已注册）加逐账户的 runner 检查。
5. 纯时序账户：
   - `prod`/`test`/`dry_run` 都运行（`timeSeriesLiveRoute` 只检查环境；已删除“缺少显式 `execution` 声明即拒绝”的规则）：每个交易账户的有效声明由 `entry/execution_derive.go` 的 `resolveTSExecution` 从普通配置推导，显式键覆盖。内嵌 `dry_run` 报 `dry_run requires Hub paper execution`。默认 `live_provider` 且未设 `hub_socket` 时由 `trade` 进程内承载 Hub（`hub_inprocess.go`），设了则连接外部 `bot hub`。账户只取其场所会话（`config.BindAccount`）的市场里的品种：`config.Config.AccountPairs` 按策略（自己的 `pairs`，否则无 `universe` 时的根级 `pairs`）、`label@名称`、策略 `markets` 与 `MarketConfig.MayHold`（市场的 `type`/`kind`/`quote`/`settle`/`asset`/profile 对名字形态的静态判断，不确定时不排除）决定；运行时 `mixedPairList`/`loadMixedLiveJobs` 取同一份。短名（`BTC`）不带计价/结算部分，市场 `type` 不据此排除；账户绑定场所后 `bindingUnits` 先以场所品种表经 `Catalog.MarketSymbol`（与 `pairs` 同一解析：市场 `quote` 再 `base_currency`）展开为完整品种（`expandShortNames`，名称与单位 ID 一并改写），`validate-config --for live` 的登记对比按基础币匹配已登记品种（`registeredNamed`）。受管多市场纸面部署（`web/workspace/deploy/paper.go` `managedConfig`/`ownedPairs`）用同一规则：在生成的配置上（市场、各纸面账户的场所）调 `AccountPairs`，每个账户的策略副本只带归给它的品种，结算币种与资本由启动时的同一推导得到（`TestManagedConfigGivesEachPaperAccountItsOwnSession` 固定“两个场所、两种计价币种”的结果，并核对运行记录里每个市场登记的账户确为绑定该市场的账户）。因子运行（`entry/factor_config.go` `newFactorBaseConfig`）是唯一不用账户规则的地方：它没有账户与场所会话，名义本金只取 `base_currency` 的 `wallet_amounts`（`TestFactorNotionalIsTheBaseCurrencyAmount`）。结算币种取品种名里的结算/计价部分，名字不带币种时取能持有它的市场唯一的 `settle`/`quote`（`MarketConfig.DeclaredSettlement`），否则 `base_currency`（`config.SettlementOf`）。资本取 `accounts.<名>.wallet_amounts`，否则根级 `wallet_amounts`（`Config.AccountCapital`）；prod/test 下两个账户用根级同一币种金额报 `execution_capital_shared`（`sharedCapitalIssues`，`dry_run` 的纸面账户各有账本不报）。`wallet_amounts` 是分配给账户的资本（策略本金、默认风险上限的基数），不是余额：真实余额在账本首次建立时由 `BootstrapDeclaredCapital`（`execution/account/account_bootstrap.go`）一次性导入为账户现金，要求现金不小于声明资本（经 `HubAccountConfig.AccountCapital` 传给 Hub，不属于注册基线），多出的部分未分配；之后账本现金只随成交、费用、资金费变化并与场所对账。
   - 持有永续的账户必须有确定的资金费策略（`completeTimeSeriesAccount`）：`dry_run` 取 `venue-rate`（未写时的默认值；Hub 的 `paperFundingFeed` 按场所公布的资金费率结算，场所无费率源时记警告并按零）或 `explicit-zero`；`prod` 必须是 `required-stream`。不持有永续且未写时按 `explicit-zero`。
6. 环境与市场类型：`runExplicitTradeSpecContext` 与 `planFactorLiveRun` 接受 `prod`、`test`、`dry_run`（`config.ValidateLiveEnv`），`env: test` 额外要求每个交易场所有测试环境（`TestnetIssues`，否则 `venue_no_testnet`）与 `accounts.<name>.test` 凭据（`liveCredentialIssues`，字段 `accounts.<name>.test`，消息带 `TESTNET`）。市场类型不在启动时拒绝，品种在账户注册时逐个接受或拒绝（`entry/account_venue.go` 的 `accountUnits`）。

### 4.3.1 策略引擎（Engine / Composite）

代码在 `entry/engine.go`，内置引擎为 `entry/engine_factor.go` 的 `factorEngine` 与 `entry/engine_ts.go` 的 `timeSeriesEngine`。

- **接口**：`Engine{Name, Plan, Backtest, Live}`。`Plan(spec, cmd)` 是资源无关的校验（不开会话、运行时或连接；`NewRunPlan`、Web 预检和命令入口共用），结果为 `EnginePlan`（引擎名、实盘账户、日志名、`Composite` 的各部分计划）；`Backtest(ctx, *BacktestEnv)` 回放；`Live(ctx, *LiveEnv, account)` 运行一个账户的机器人。实盘引擎另实现 `LiveEngine{PrepareLive, BindLive}`，未实现者进入 `runLive` 时报 `does not support live trading`。引擎是无状态单例，每次运行的状态放在 `LiveEnv.SetState`/`liveState`。
- **注册与选择**：注册表是 `internal/registry` 的 `engineRegistry`，`init` 注册 `factor`（`config.EngineFactor`）与 `time_series`（`config.EngineTimeSeries`）。`RegisterEngine(name, engine)` 拒绝空名、`nil`、`engine.Name()` 与注册名不一致以及重复注册；`LookupEngine` 查询。`engineForSpec` 取 `spec.Engines()`（各 policy 的 `engine`，未写的 policy 为 `time_series`；没有 policy 时也按 `time_series`）：一个名字返回注册引擎，多个返回 `Composite`，未注册的名字报 `unknown strategy engine`。`RegisterEngine` 同时调用 `config.RegisterEngineName`，配置因此认得该名字：`config.KnownEngine`（内置 `time_series`、`factor` 加已注册名，`internal/registry`）决定 `run_policy[].engine` 的合法取值：`engine` 是 `run_policy` 的保留键，出现时必须是已知引擎名（内置加已注册），否则载入报 `CodePolicyEngine`（字段 `run_policy[i].engine`，列出已知名并按编辑距离提示最接近的名字；`checkPolicyEngine`）；策略自己的参数不能叫 `engine`，应放进 `params`。引擎注册表是由本模块构建的二进制的扩展点，`entry` 不在稳定策略导入集（`internal/sdkset`）内，策略作者不能依赖它（测试 `TestRegisteredEngineIsSelectableFromConfig`）。
- **新增引擎的范围**：`NewRunPlan`、回测/实盘驱动与 Web 预检只经注册表取引擎，新增引擎不需要改动它们。但配置层只接受 `time_series` 与 `factor`：`config/raw.go`（`config_version: 2` 的字段校验）、`config/shallow.go` 与 `config/policy.go`（`hasPolicyEngine`、`validatePolicies`）各有一处写死的取值判断，新增引擎必须同时放开这三处，否则带新 `engine` 值的配置在加载时被拒绝。
- **Composite**：`NewComposite` 把实现 `ReplayHost` 的引擎排在前面，名字为各部分名用 `+` 连接。
  - 回放：拥有历史时钟的 `ReplayHost`（因子）承载，其余引擎必须实现 `ReplayGuest`，经 `joinReplay` 把每账户消费者挂到同一 `sharedReplay`（一个进程账户、一个事件时钟，同一 SharedAccount 看到全部订单）。没有宿主、有部分不能作客、带 `--separate` 或自定义 sink 时报错。
  - 实盘：`Plan` 取各部分账户的并集，每个账户归第一个交易它的部分；`PrepareLive` 逐个部分执行，`BindLive`/`Live` 交给账户的所有者（见 4.3）。
- **时序引擎的独立性**：`Plan` 只在 `len(spec.Engines()) <= 1` 时要求时序独立运行的前置条件（回测：历史可读，`validateNoColdHistory`；实盘：`timeSeriesLiveRoute`）；混合运行里时序历史经因子存储读取、账户是因子账户。
- **守卫**（`entry/engine_test.go`）：`TestBuiltInEnginesAreRegistered`（两个内置引擎已注册，因子是 `ReplayHost` 与 `LiveEngine`，时序是 `ReplayGuest`）、`TestRegisterEngineValidation`、`TestEngineForSelectsRegisteredOrComposite`（只注册的引擎可被选中，宿主排在组合之首，未知名字被拒）、`TestCompositeAccountsBelongToFirstPart`、`TestCompositeBacktestAttachesGuestsToHost`。

#### execution 路径机器人（时序 Hub/内嵌、因子、混合）的启动与运行辅助

**启动前的拒绝与告警**

- `rejectLiveOut` 拒绝 `--out`（实盘路径不写结果目录，接受它只会静默无产物）；调用点是时序引擎独立运行时的 `PrepareLive` 与 `planFactorLiveRun`。守卫：`TestRejectLiveOut`、`TestExecutionLiveEntriesRejectOut`。
- `warnIgnoredExecutionConfig` 对 `ignoredExecutionConfigKeys` 列出的键各记一条告警，不使启动失败。这些键在 execution 路径上不起作用（完整清单见 `05_biz_orders_live.md`「支持矩阵」），只有用户改动过的值才报告，零值与加载器填入的默认值不报：

| 键 | 报告条件 |
|----|----------|
| `pairlists` | 配置了过滤器，且没有静态 `pairs`（根级或任一时序 `run_policy`）或 `pairmgr.force_filters` 为真 |
| `pairmgr.cron` | 非空 |
| `min_open_rate` | 非 0 且 ≠ 0.5 |
| `charge_on_bomb` | 为真 |

  守卫：`TestIgnoredExecutionConfigKeys`、`TestIgnoredExecutionConfigKeysLoaderDefaults`。

**账户体检**

内嵌 provider 的机器人在 `Launcher` 的 verify 阶段体检失败时终止启动（`Services.VerifyAccounts`）。Hub 机器人没有凭据，该阶段按计划跳过，体检在 Hub 侧账户注册时进行（见 `05_biz_orders_live.md`）；Hub 路径不体检是设计决定。守卫：`TestProductionVerifierFailsClosedAndIsLiveVerifier`、`TestLiveServicesVerifyEmbeddedAccountsOnly`。

**通知**

- 接线：`attachRuntimeNotifications`（`entry/runtime_notify.go`）把异常告警 core 并入运行时 logger，并返回停机函数。该函数发送 `bot stop` 状态消息并以 3 秒上限等待它进入会话；`Launcher` 把它登记在运行时 `Shutdown` 之后，因此先于运行时关闭执行。`NotifyStarted` 发启动状态消息。
- 前端：`runtime.Notifier`（`runtime/order_notify.go`）在首次使用时创建，是容量 256 的队列，满则丢弃并告警；单个 worker 独占对 rpc `Session` 的全部调用，包括可能慢或 panic 的渠道启动。渠道因此在后台启动，Telegram 命令从启动起可用；渠道启动失败只告警并禁用通知。
- 成交通知：订单管理器回调 `Runtime.OrderNotifyCallback` 用 `orders.NewOrderMessage` 构建消息并入队，不阻塞，可在管理器锁下调用。`show_lang_code` 为 `zh*` 时发送端把订单方向 `action`（`Open Long` 等）译为中文（`notify/channel/session.go:render`）。

**信号推送**

信号推送挂在同一个订单回调上：`Runtime.pushSignalOrder`（`runtime/signal_push.go`）。

- 条件：运行时是真实资金实盘（`Core.IsReal()`）、`signal_push.enable` 为真且有 secret、账户与策略命中过滤；只推送已 `Closed` 且 `Filled>0` 的腿。
- 消息：`orders.NewSignalOrderMsg` 构造，`buildSignalMsg` 再用 `Symbols.BySID` 与 `MarketFor` 经 `ApplySignalInstrument` 补齐品种身份字段，入队 `channel.SignalPusher`。格式见 05 文档与 bandoc「通知」。
- `local_id` 按腿：入场为 `base+"#enter"`，出场为 `base+"#exit#"+ExitAt`，出场带 `entry_local_id`。`base` 是 `orders.signalOrderBase`：`symbol|sid|策略|方向|入场标签|入场创建时间`。含 sid，同一符号在两个市场不会撞 id；用入场创建时间而非 `Key()`，部分平仓后剩余订单的 `Key()` 变化不影响它，各出场腿靠 `ExitAt` 区分。
- `max_delay_secs` 优先级（`orders.ResolveSignalMaxDelay`）：`strat.Info("max_delay_secs", …)`（请求字段 `EnterReq.Infos`）> `TradeStrat.SignalMaxDelaySecs` > `signal_push.max_delay_secs` > 0。
- `margin_mode`（空串、`cross`、`isolated`）来自 `EnterReq.Infos["margin_mode"]`，由 `orders.SignalMarginMode` 归一化。订单本身不记录保证金模式，未声明或非法时为空串，不猜测。
- `NotifyStarted` 重发未平仓订单的入场腿（接收方按 `local_id` upsert）。

**多账户**

**被拒入场**：`GET /api/bot/refused_entries`（`list_refused_entries`，读级别，MCP 同名只读工具，不经网关；`orders/ops_refused.go`）按账户返回确定被拒绝、没有下单的策略入场（结果未知的订单不列），新在前：`items[]`（`time_ms`、`account`、`pair`、`strategy`、`timeframe`、`side`、`tag`（策略文本，不可信）、`code`、`detail`（简短说明，不可信文本，页面按纯文本显示）、`advice_record_id`（仅来自建议闸门）），过滤 `from_ms`/`to_ms`（左闭右开）、`code`、`pair`、`strategy`，游标分页（`limit` 默认 50、上限 200）。数据只在内存（`since_ms` 为开始记录时间、`capacity` 每账户 500、`dropped` 未记录条数），账户接入看板时启用（`apiServer.newMember`）；跨重启保存需要在下单日志中落库。订单页机器人订单下方的「被拒绝的开仓」面板显示它（`web/ui/src/lib/dash/RefusedEntries.svelte`），原因码文案在 `reject-label.ts`，`web/ui/reject_codes_test.go` 要求每个后端原因码有中英文案。

**dry_run 多账户的历史**：每个模拟账户有自己的历史任务（见 [05](05_biz_orders_live.md)「订单历史任务」），订单、统计与权益曲线互不混合。唯一例外是旧版本各账户共用过的任务，它归其中一个账户所有，其他账户经 `earlier_task` 读回自己写在其中的订单：`common.Core.HistoryShared`（非实盘且多于一个账户，或任一账户的任务 `shared_since>0`）时归档行按 `archive_key` 中的账户过滤（`GetOrdersArgs.Account`）：`orders`/`order_detail`/Agent 订单读取、`order_lifecycle`、`trade_summary`、`today_num`、`statistics`、`task_pairs`、`group_sta`、`performance`、`strategy_equity`；没有 `archive_key` 的行无法归属，保留并置 `history_shared_across_accounts`（订单列表逐项）。权益快照只按任务存储，共享过的任务上 `equity_curve` 与 `strategy_equity` 整体置该标志（`TaskShared`）。页面据此显示“历史共用”提示（`web/ui/src/lib/dash/SharedHistory.svelte`）。

每个账户有自己的 runtime 配置。`mixedLiveAccountConfig` 经 `config.CopyNotifications` 带入通知段：`type: telegram` 渠道（一个 bot token 在一个进程内只能有一个命令监听）只保留给第一个可交易账户（排除 `NoTrade` 后按账户名排序最小者；只有一个账户时即该账户），其他账户去掉并告警（它们的消息不经 Telegram）；监听服务进程内全部账户：`runtime.Process` 持有 `channel.Directory`（账户名到该运行时的订单/钱包/脚本/`Core` 的登记，运行时关闭即撤销），每个运行时的通知会话把自己的账户登记进去，Telegram 的 `orders()`/`wallets()`/脚本/暂停状态均按所选账户路由到对应运行时，`/account` 列出目录中的账户、`/switch` 选择；有多个账户且未选择时 `closeOrders`/`closeAllOrders`/`disableTrading`/`enableTrading`/`/script_off` 被 `chosenAccountNeeded` 拒绝（`TestTelegramCommandsRouteToTheNamedAccount`）；wework、mail 等仅出站渠道对每个账户都启用。守卫：`TestMixedLiveAccountConfigCarriesNotificationsSingleAccount`、`TestMixedLiveAccountConfigTelegramOnlyOnFirstOfSeveralAccounts`。

**维护任务**

`Launcher.StartCrons` 在 `Services.Crons` 时调用 `startExecutionRobotCrons`（任务内容见 `05_biz_orders_live.md`「execution 路径的维护任务」），失败只记告警。它同时把 `rt.SetSeriesObserver` 接到 `(*LiveShell).PublishSeries`（仪表盘实时图表；无 API server 时空操作）和延迟监控的收数状态。守卫：`TestStartExecutionRobotCronsWiresReceivedState`、`TestExecutionRobotEntriesWireCronsLogFileAndConfigWarning`。

#### 开发端受管模拟盘

业务逻辑在 `web/workspace/deploy`（`Paper` 服务与 `Manager` 进程管理器），路由在 `web/dev/deploy/ops_deploy.go`，预检的数据与账户检查由 `entry/ui_deploy.go` 的 `inspectManagedPaper` 提供。

**可用条件。** `/trade` 向导只在回环地址且设置了 Web Basic Auth 密码的开发服务上可用。所有部署路由经 `Paper.Guard`：主机名与对端都必须是回环，带 `Origin` 时必须同源，POST 必须是不超过 4096 字节的 `application/json`（`LocalRequest.Allow`，守卫 `TestLocalRequestAllow`）。管理范围是当前工作区内同时最多一个受管子进程。向导只提供模拟盘启动。

**配置源与账户。**

- 配置源三选一：当前二进制注册的时序策略、完成回测的配置快照、成功优化试验的参数与策略。后两者由当前二进制执行，预检以 `deploy_current_binary` 警告项显示该限制。
- 模拟账户：账户名合法、非 `no_trade`、有 bcrypt 的 `api_server.pwd_hash`（cost 不超过 16）、没有明文 `api_server.pwd`、没有交易所凭据（`paperAccount`）。
- 工作区须有数据库配置和至少一个 `markets` 条目（至多 16 个，每个都写明市场类型与交易场所，见 `deploy.DeployMarkets`），研究配置与部署配置的 `markets` 必须一致；不要求任何 `execution` 键（`execution()` 只复制运维基础配置写出的键，其余由机器人启动时的 `resolveTSExecution` 推导；各模拟账户按市场类型分到品种），未写 `hub_socket` 时受管机器人进程内承载 Hub。市场可以属于不同场所、日历和币种：一个账户只绑定一个场所会话，所以同一交易场所的市场共用一个模拟账户、一个账户只交易一个场所（`PlanMarkets`，违反返回 400 `deploy_market_accounts`）。请求的 `account` 是各市场的默认模拟账户，`accounts`（市场标签→账户）按市场覆盖。Hub 能否服务各市场由部署预检判定。

**生成的配置（`managedConfig`）。** 取工作区的数据库、行情服务地址 `spider_addr`、下单与风控的根级键、全部市场（去掉 `options`）及其场所手续费，以及各所选账户的 Hub 执行声明；设置 `env: dry_run`、`live_provider: hub`、回环地址上的 dash（账户角色为只读，JWT 密钥随机）。每个模拟账户写入 `venue`（其市场的交易场所）；各账户相同的执行键写入根 `execution`，不同的键（如 `instruments`、`store`）写在该账户下（`splitExecution`）。每个策略为每个模拟账户各生成一份策略条目绑定该账户；单账户时 `pairs` 保持研究配置的写法，多账户时根 `pairs` 不写出，每份策略条目只带归属该账户已声明 `instruments` 的品种（Hub 要求账户的每个品种都是它的 instrument），某账户没有任何策略品种时生成失败。凭据、通知渠道和研究期覆盖项不进入配置。配置上限 512 KiB，预览返回的是脱敏文本。预览结果带 `markets`（标签、场所、类型、所用账户）。

**预检与预览。**

- 预检项：配置可加载、dash 端口可监听（端口须在 1024–65535）、时序实盘配置校验（复用 `buildTimeSeriesLiveConfigs`，且必须是 Hub 拓扑）、数据库可达、已加载的公开市场元数据能解析全部品种；生成配置写了 `hub_socket` 时再查所选模拟账户在该 Hub 上就绪、一条行情样本有效（未写时受管机器人进程内承载 Hub 并自行注册账户，没有可探测的 Hub，不出这两项）。多账户时数据库与时序实盘配置校验只出一项，市场品种、Hub 就绪和行情样本按账户各出一项，并带 `account` 字段（`entry/ui_deploy.go` `inspectManagedAccount`）；检查项的 `market`/`account` 字段在整体检查中为空。
- 预览 ID 有效 15 分钟，同时是启动的幂等键；内存中最多保留 32 个预览，预检同一时刻只跑一个（其余返回 429）。
- 二进制摘要：开发服务启动时记录当前二进制的摘要；部署选项、预检和启动都校验它，创建子进程前再校验一次。重新构建二进制后须重启开发服务并重新预览。
- 启动前重跑数据与账户检查和端口检查，任何变化都拒绝启动（`deploy_preflight_changed`）。

**进程（`Manager`）。**

- 以同一二进制的 `trade --no-default --config <run>/config.yml --datadir <deploy>/robot` 启动。配置与记录在数据目录的私有 `deploy/runs/<id>` 下（目录 0700、文件 0600），机器人使用稳定的 `deploy/robot` 数据目录以保留投影检查点。
- 子进程环境只有服务端设置的 `BanStratDir`，以及父进程已设置的 `LANG`、`LC_ALL`、`LC_CTYPE`、`LC_MESSAGES`、`TZ`；数据目录经命令行传入。
- 就绪：从子进程输出认出 dash 监听地址后，轮询本机 `/api/ping` 得到 `pong` 才把状态置为 `running` 并给出登录链接。等待上限 30 秒；超时后请求子进程优雅停止，子进程退出后记录并保留启动失败原因。守卫：`TestDeployProcessStopsWhenDashboardStartupTimesOut`、`TestDeployProcessDoesNotUseForeignDashboard`。
- 输出：子进程输出不保存原文，只按行匹配固定标记，映射为有界的脱敏诊断项（端口占用、监听失败、资产加载失败、Hub 连接或注册失败、数据库连接失败、配置或策略被拒、panic）。
- 停止：发送 SIGTERM，机器人阶段通过运行时的 lifecycle journal 展示，Hub 保留账户的执行所有权。请求停止后子进程以退出码 0 结束，或以退出码 1 结束且 journal 记录了完整的正常停机，状态为 `stopped`；其余非零退出为 `failed`。运行时与订阅错误使子进程非零退出并照此上报。守卫：`TestDeployProcessGracefulStopAndReload`。
- 恢复：运行终态、诊断和 lifecycle 可在开发服务重启后按 ID 查询。开发服务意外退出后，恢复出的记录标明子进程状态未知；文件租约由子进程继承，避免重复启动；恢复端不向未知 PID 发信号。

**转实盘预览（`Paper.ReviewLive`）。** 要求另选目标账户和环境（`account` 为各市场默认的目标账户，`accounts` 按市场标签覆盖），返回账户绑定、Hub 执行和资金费配置的脱敏差异与检查单。目标账户必须是实盘账户、不得是该部署的模拟账户，一个目标账户只对应一个场所（否则 400 `deploy_market_accounts`/403 `deploy_live_account_required`）。结果按市场分节（`markets[]`：标签、场所、类型、目标账户、`ready` 与该市场的检查项）：每个市场各自检查 `deploy_live_execution`（写了 `funding_policy` 时须为 `required-stream`；`store`、`sender_lease_dir`、`instruments` 由机器人启动时推导，不要求写出）与 `deploy_target_credentials`（目标账户须有该场所在所选环境的凭据），检查项带 `market` 与 `account`。目标环境 `test` 的 `deploy_live_environment` 检查项为失败（受管转实盘只认 `prod`）。多市场时再加整体项 `deploy_live_markets_ready`：任一市场的前置条件不满足即为失败，整个部署不可转实盘，前端同时点出未就绪的市场。行情、生产权限和审计三项固定为警告，由操作者单独确认。

**导出实盘部署包。** 与模拟盘向导独立，不要求回环地址与 Web 密码，沿用开发 Web 自身的鉴权，POST 与下载都经 `base.SameOriginGuard`。构建逻辑在 `web/workspace/pkg`，路由见 §2.3.1「开发 API 路由」。

- 请求体严格解码，未知字段拒绝。字段与默认值（`Request.Normalize`）：

| 字段 | 取值 | 默认 |
|------|------|------|
| `os` | `linux`、`windows` | 必填 |
| `arch` | `amd64`、`arm64` | 必填 |
| `server_host` | 裸域名或 IP，无协议、端口、路径 | 可省 |
| `port` | 1–65535 | 8000 |
| `username` | `[A-Za-z0-9][A-Za-z0-9_.-]{0,31}` | `bot` |
| `role` | `read`、`trade`、`admin` | `trade` |
| `include_secrets` | 布尔 | `false` |
| `captcha` | `pow`、`turnstile`、`none` | `pow`；未传但给了 `turnstile` 参数时为 `turnstile` |
| `turnstile` | `{site_key, secret_key}` | 无 |

  `captcha: pow` 与 `turnstile` 参数同时给出、`captcha: turnstile` 缺 `site_key`、或取值非法时返回 400；`none` 不写验证码配置。
- 创建响应是裸对象 `{"task_id","access":{"username","key","address_hint","connection_code"}}`。`key` 是 `bbk_` 加 256 位随机数的 base64url，明文只出现在这一次响应中；服务端、任务状态、日志和包内只保存 cost 12 的 bcrypt 哈希。`connection_code` 为 `banbot-connect:v1:` 加无填充 base64url(JSON `{"u","k","h"}`)，未提供 `server_host` 时省略 `h`。
- 构建：与开发端「编译代码」共用 `BeginBuild` 准入，同时最多一个构建，其余返回 409；超时 10 分钟，可经取消接口中止；任务同时登记为任务中心的 `build` 任务。二进制由 `go build -trimpath -ldflags "-s -w"` 在进程工作目录（当前策略工程的 main 包）以 `CGO_ENABLED=0`、目标 `GOOS`/`GOARCH` 交叉编译。依赖均为纯 Go（SQLite 使用 modernc），因此包含当前注册的全部策略，且不依赖目标平台的 C 工具链。
- 配置来源是工作区合并后的 YAML 原文，改写规则：
  - 强制 `env: prod`，`time_start` 取导出时刻。
  - 移除 `bt_*`、`time_end`、`timerange`、`historical_coverage`、`llm_models`、账户级 `api_server`、场所与市场的 `proxy`、账户的 `test` 凭据。工作区没有可交易账户或没有带场所的市场时拒绝导出。
  - `execution` 的状态路径改写为数据目录下 `$execution/…`。
  - 键名含 secret、passw、pwd、token、api_key 等的字符串，以及 `database` 与通知渠道中的 URL，在 `config.yml` 中替换为 `${BANBOT_<路径>}` 环境变量占位（原有 `${VAR}` 引用保留）；可交易账户缺少凭据时补占位。`include_secrets=true` 时真实值只写入 `config.local.yml`（0600），README 顶部带警告。
  - `api_server` 写入 `0.0.0.0`、给定端口、随机 JWT 密钥、单个用户（其 `acc_roles` 覆盖全部可交易账户）与由 `server_host` 生成的 `CORS_origins`。`pow` 时写入 `api_server.pow_captcha: {enable: true}`，包内 README 说明内置验证码默认启用、无需注册任何服务，Turnstile 为可选。`turnstile` 提供密钥时密钥写入 `config.local.yml`，否则写 `secret_env: BANBOT_TURNSTILE_SECRET`。
  - 输出 YAML 前把字面 `$` 转义为 `$`，避免加载器的环境变量展开破坏 bcrypt 哈希。
- zip 顶层为 `banbot-live/`：二进制、`config.yml`、可选 `config.local.yml`、`data/`、中英文 README、`MANIFEST.json`（版本、时间、平台与文件哈希）和 `SHA256SUMS`；Linux 另有 `start.sh`、`banbot.service`、`install-service.sh`、`banbot.env.example`，Windows 另有 `start.bat`、`install-service.ps1`、`env.bat.example`。条目名为固定常量并经规范化校验，脚本 0755、配置 0600。
- 包与构建临时目录位于数据目录 `deploy-packages/`（0700），启动与每次新建时清理超过 24 小时的内容。下载只接受内存任务表中 `ready` 状态且 ID 为 26 位小写字母数字的任务，文件路径取自任务而非请求，并复核位于该目录且为普通文件。
- 守卫：`web/workspace/pkg/package_test.go`（`TestPackageRequestValidation`、`TestPackageCaptchaModes`、`TestPackageConfigWithoutSecrets`、`TestPackageConnectionCodeAndKey`、`TestPackageZipContentsAndPermissions`、`TestPackageZipNameGuard`）与 `web/workspace/pkg/service_test.go`（`TestServiceBuildCancelAndJournal`、`TestServiceFileRefusesEscapedPaths`、`TestServiceCleanRemovesOldFiles`）。

**私有目录与文件读取。**

- 文件树隐藏数据目录中的 `deploy` 与 `deploy-packages`。文件编辑拒绝访问这两个目录及其别名。`file_op` 和 `new_strat` 把操作路径限制在策略根目录内并拒绝符号链接；移动、复制、重命名和删除也拒绝包含私有部署目录的路径。
- 回测和优化试验的配置快照读取供详情、草稿和部署预检共用，大小上限 512 KiB（`report.SnapshotLimit`）。回测优先读取任务内保存的配置，缺失时从任务报告目录回读。磁盘快照从数据目录打开，只接受普通文件，拒绝报告路径中的符号链接。
- 开发端通用下载和回测配置、HTML、策略文本从数据目录或策略根目录逐级打开普通文件，拒绝路径中的符号链接。下载与 HTML 响应直接使用已打开的文件句柄，下载文件名采用 MIME 附件编码。

### 4.4 Hub 守护进程 `hub`（别名 `spider`）
1. `runHubWith`（`entry/hub.go`）→ `openExplicitEntrySession` → `publicHubSnapshot`：仅允许 `prod`/`test`/`dry_run`，要求配置了 `markets`，清空 `accounts`、`venues`、各市场的 `options` 与 `run_policy`。守卫：`TestHubPublicSnapshotDoesNotInheritPrivateAccounts`（`entry/hub_test.go`）。
2. 以 Data 模式创建公共 Runtime，`identityRuntime` 把“场所 id + 市场类型”映射到该 Runtime 的市场视图或派生的子数据 Runtime。
3. `hub.NewHubWithRecovery` 恢复账户状态（`<datadir>/execution/accounts.json`；同一数据目录的多个进程共用该文件，更新在 `accounts.json.lock` 的独占文件锁下读取、合并、原子改名写回，不丢别的进程的记录；进程内承载的 Hub 经 `ScopeRecovery` 只记录（info 级）并返回本次运行账户的记录，不暴露同目录其他运行的账户名；独立 `bot hub` 告警并返回全部记录），`ListenHubUnix` 监听私有 socket（`--execution-socket`，默认 `<datadir>/execution/hub.sock`），`feeds.start` 接入 spider 的闭合 K 线事件。
4. `spider.RunLiveSpider` 对外提供行情（`spider_addr`，默认 `127.0.0.1:6789`）。`RunForever` 阻塞在 Accept；运行时 context 取消（`cli/cli.go` 的 `installSignalHandler` 捕获 SIGINT/SIGTERM）时由 `context.AfterFunc` 调用 `spider.Stop`，进程才会退出；退出时 `HubServer.Close` 删除私有 socket。`trade` 经同一信号处理器取消 context。

### 4.5 超参优化 `optimize` / `bt-opt`
1. 入口：`entry.RunOptimization` 开会话，以 `session.trialRunner(--parallel)` 建共享的 `opt.TrialRunner`，再调用 `opt.RunOptimize`（`opt/optimize.go`）。`newOptSettings` 把命令参数解析为 `optSettings{workbench, seed}`（工作台设置来自隐藏参数 `--workbench-spec`，值为 JSON 或 `@文件`）。
2. 准备：`runOptimize` 调用 `TrialRunner.Prepare`（`opt/trial_runner.go`），开一个基础运行时（市场只同步一次），建立 `BarWindowCache`，并以数据计划预取历史（`BackTest.PrepareData`，不回放）。
3. 试验：所有试验在同一进程内执行。每个试验 `Runtime.Fork` 出独立运行时：共享场所会话、市场、存储、已同步的品种目录、杠杆档位；独立的是 `core.State`、时钟、策略、订单、钱包。历史窗口经 `BarWindowCache` 读取，缓存行只读，每个读者拿到逐行浅拷贝，`Values` 映射不修改。
4. 并发：`--parallel`（0 即默认，为 `min(核数, 8)`）是同时评估的试验数，所有策略组共享这些槽位（`optRun.slots`）；`--concur` 是同时优化的策略组数，多组时每组写自己的 `<out>.N` 日志。
5. 搜索：`optAndPrint` → `optForGroup` → `optForPol`。采样器由 `opt/search` 注册表按 `--sampler` 名构造，未知名称返回参数错误。每轮 `Ask(parallel)` 取一批试验，在槽位上并行评估，再**按 ask 顺序**写日志与 `trials.jsonl`，最后按同一顺序 `Tell`。
6. 可复现性：给定种子与 `--parallel` 的运行可复现；同参数的单个试验结果与并行度无关，也与同参数的普通回测一致。`--sampler-seed`（默认 0）种子化所有采样器，bayes 的随机阶段与模型探索也使用由它派生的随机源；策略超参按名字排序后交给采样器。bayes 的模型阶段只在上一批全部 `Tell` 后才 `Ask`，一次一个。
7. 收尾：每个 `optForPol` 用 `calcBestBy` 按 `--picker` 选出最优并写回 `pol.Params`；全部结束后 `collectOptLogWithHints` 汇总各日志。
8. 失败：试验的错误或 panic 记入 `trials.jsonl` 后终止整个运行；工作台网格搜索中配置类错误的组合只记为失败并继续。

守卫：`opt/optimize_parallel_test.go` 的 `TestParallelTrialsMatchSequentialTrials`、`TestTrialSlotsBoundConcurrentTrialsAcrossGroups`、`TestParallelTrialFailureIsRecordedAndStopsTheRun`、`TestTrialPanicBecomesError`、`TestOptRunRejectsUnknownSampler`；`opt/search/search_test.go` 的 `TestSamplersAreDeterministicPerSeed`、`TestBayesModelPhaseIsSequential`、`TestUnknownSamplerListsRegisteredNames`。

**试验记录**：每个优化日志 `<log>` 旁有结构化的 `<log>.trials.jsonl`（`createOptLog` 在新一轮开始时删除旧文件）。它是 collect-opt 与滚动优化缓存（`pickFromExists`）读取的唯一数据源，文本日志只是人读渲染。

- 每个 trial 一行 `trial.Record`（`internal/trial`，`opt.WorkbenchTrial` 是其别名）。因子研究的 `TrialLedger.Records()` 输出同一形状；字段 `metrics.extra`/`out_of_sample` 仅研究账本使用，缺省不落盘，读取时按宽松方式解析。
- 结果字段：`id`、`status`（ok/insufficient/failed）、`params`（整型参数已取整）、`score`、`metrics`（含 steady/ulcer/upi；旧文件无 `steady`）、`detail`（相对日志目录的 `detail/<id>.json`）。
- 定位字段：`batch`（每个源 run_policy 一次 `optAndPrint`）、`seq`（日志内的段序号：每次 `optForPol` 或 union 评估）、`section`（`name[:l|:s]/tfs/pairs`）、`phase`（`union` 表示多空同时运行的评估，参数为空）与 `source`（`policySourceKey`）。
- collect-opt 按 batch/seq 重建多空/both/union/main 分段，复用同一选择逻辑；缺 `.trials.jsonl` 的日志视为无缓存（滚动优化重跑）或报错（collect-opt）。开发 Web 读取同一批文件的试验行，union 行也会出现在其中（`group` 为 `N · union`）。

**工作台任务**

- 提交：`/optimize` 以开发端配置或请求中的 YAML 快照提交时序策略任务，返回 `ormu.Task` ID。任务类型为 `optimize`，相同 `Idempotency-Key` 返回同一任务。
- 调度：工作台以独立队列启动 `optimize` 或 `bt-opt`，两类队列共用回测进程名额；优化调度在名额只剩一个时不再派发，把它留给回测调度（`web/workspace/task/sched/optimize.go` 的 `dispatchOptimize`）。策略并发指同时优化的策略组数量，试验并行度由 `--parallel` 控制。
- 取消：与回测共用任务状态校验、所有权检查及持久化状态转换；优化保留进程树终止，以覆盖策略评估子进程。
- 设置传递：工作台设置（任务输出路径和参数约束，`WorkbenchOptions`）由 `sched.OptimizeArgv` 写入任务目录的 `workbench.json`，经隐藏参数 `--workbench-spec @<path>` 交给 worker 进程。采样区间须落在策略声明的范围内。网格（`grid`，仅工作台可用）对显式值做笛卡尔积，每组最多 256 个组合（`opt.WorkbenchGridLimit`）。
- 产物：任务目录为 `<datadir>/optimize/<run>/`，其中 `results/*.trials.jsonl` 每次评估一行，记录参数、得分、指标和状态。试验失败记录原因，零成交标为样本不足。worker 进程内的试验并行执行，日志与试验详情的格式与命令行运行相同。运行中进度按完整试验行数估算，终态由子进程退出或取消决定。

结果页可按策略组、窗口、状态过滤试验并按指标排序。双参数热力图固定其它参数，单元格打开对应试验。滚动结果从 `results/windows.jsonl` 读取训练和测试区间、实际入选参数、当窗新增成交数，以及截至该窗的累计测试指标。

### 4.6 Web 开发回测任务

开发 Web 的任务、构建、数据工具和 WebSocket 日志统一写入该实例的 logger，WebUI 的日志面板读取同一实例的日志文件。接口使用开发端的回环监听或 Basic Auth，数据目录决定工作区边界（鉴权分级见「路由鉴权审计表」）。

#### 入口与引导

- `/tasks?id=` 可以直接打开下载、导入、构建、回测或优化。列表按任务 ID 倒序分页，详情根据任务与本实例对子进程的所有权计算可取消状态。
- 日志预览读取工作区内固定报告文件的尾部或已保存的构建输出，每份最多 32 KiB（`task.LogLimit`），屏蔽凭据字段与 URL 用户信息。维护任务显示固定阶段事件。未生成报告的回测子进程失败可提供命令输出。构建详情只暴露目标平台和输出文件名，文件被删除或替换后下载失效。
- 开发首页读取 `GET /api/dev/onboarding/status`，仅设置模式时该接口、`setup/mode` 与 `setup/config`（含同名 MCP 工具）带 `setup_reason`（`entry/setup_reason.go:setupReason`：数据库不存在/连接被拒/口令错误/主机无法解析，其他为无堆栈、无密钥、无服务器目录的首行），首页与设置页原样显示；该模式不监听 MCP；`bot mcp` 的退出错误带同一原因。建表开关只建 schema 与表，不建数据库。显示数据目录、数据库、行情、策略和首次回测的状态，并引导至安装说明、配置、行情缺口、示例策略、构建和回测。运行配置或存储未就绪时，开发服务进入仅设置模式，研究路由、任务调度和 MCP 等待重启后重新初始化；开发布局先读取 `GET /api/dev/setup/mode`，仅在服务开放研究路由时连接开发 WebSocket。setup 模式下只渲染总览、设置与 AI 连接页（`web/ui/src/lib/dev/setup-pages.ts`），其余开发页与 `/kline` 显示「请先完成配置」和设置页入口。开发服务的 `GET /api/ping` 返回 `status: dev`，机器人返回 `pong`；总览页据此在打开的是机器人地址时跳转 `/dash`，部署就绪检查只接受 `pong`。
- 浏览器只保存最近一次经开发端确认的回测或下载任务类型、任务 ID 和工作区标识。首页按当前工作区匹配记录，通过现有详情接口重新确认后生成站内续接链接；无可续接记录时，首页也可验证并打开服务端返回的最近回测。
- 开发 Web 和实盘面板共用浏览器时区偏好，缺省取浏览器所在设备的时区。K 线和时序页面把本地输入转换成 Unix 毫秒后提交，图表用同一时区格式化时间轴和提示。Web 回测表单生成绝对时间边界，服务端按 UTC 时刻查询。运行命令的日志时间含数值偏移，日志面板可按浏览器偏好换算；CLI 配置加载时也为进程级 Banexg 和 Banta 日志安装相同的展示时区。
- 部署运行的 `log`/`error` 由服务端按固定英文句子拼接（MCP 与 API 原样返回）；`/trade` 页经 `web/ui/src/lib/deploy/run-text.ts` 按当前语言显示，未列出的文本保持原样，其测试保证清单里的句子与 `web/workspace/deploy` 一致。
- 回测报告的时区口径：`detail.json` 的 `plots.labels`（即 `assets.html`）是 UTC；`orders.csv`、按日期的分组标题与 `entLabels`（`enters.html`）使用本次运行的 `display_timezone`（未配置时为主机时区）。文件本身不随查看者改变；`bt_html`、`compare_assets` 的可选参数 `timezone` 只在响应里把图表时间换算到该时区，回测详情与对比页传入浏览器时区偏好；日期分组不能换算，运行时区与偏好不同时页面注明运行时区。

#### 任务提交与执行

1. **提交与执行**：提交时保存有效配置快照、命令参数与独立输出目录。`sched.Scheduler`（`backtest.Handlers.NewScheduler` 创建）领取排队任务后默认以子进程运行；环境变量 `BANBOT_BACKTEST_EXECUTOR=inprocess`（或 `in-process`）时 entry 注入 `entry.InProcessBacktests`（`DevDeps.BacktestExecutor`，实现 `sched.Executor`），任务在开发服务进程内运行。优化任务与因子研究任务始终是子进程。两条路径共用租约、状态转移与结果收集；进程退出或执行返回后收集结果，统一因子报告使用 `report.CollectUnifiedTask`。调用线程内的策略 panic 由 `safeRun` 转为任务失败；策略自起 goroutine 的 panic 无法被 recover，进程内执行时整个开发服务退出（重启后该任务记为 `interrupted`），子进程执行时只失败该任务。子进程每个任务多一份启动开销（市场同步与数据库连接），本机实测约 0.2 秒。交易所品种表由 banexg 落盘缓存 1 小时，子进程之间共享，过期后的首个任务重新拉取（进程内执行在服务进程内缓存 6 小时）。
   - 任务配置不落凭据（`web/workspace/task/sched/secrets.go`）：结果目录 `config.yml`（回测与优化）与任务行 `config` 存 `config.SnapshotText` 的结果（按 `RedactConfigText` 规则删除凭据键）。运行时的凭据取自本进程提交时的内存副本，否则由数据目录的本地配置补回（`config.RestoreSecrets`，只补快照已有节下缺失的键）；需要补时写入 `<数据目录>/.run-config/<任务号>-*.yml`（0600，任务结束即删）并让本次运行的 `--config` 指向它。只在编辑器里内联、本地配置没有的凭据仅在提交进程内有效：服务重启后的排队任务与事后重跑需要本地配置提供。启动时 `Scheduler.ScrubStoredSecrets` 改写旧版本遗留的含凭据任务行（随后 `VACUUM`）与 `config.yml`（运行中任务除外），并删除无人执行的 `.run-config` 文件，可重复执行。重跑、试验草稿与部署读取快照时经 `Scheduler.WithSecrets` 补回。
   - 子进程执行（默认）：`os.Executable() backtest --offline-fallback <task.Args>`（`sched.workerArgs`），继承服务进程环境及 `BanDataDir`、`BanStratDir`，从 stdout 的 `uiPrg:` 行解析进度；取消时发中断，超时强杀。隐藏 flag `--offline-fallback`（`entry.RunOptions.OfflineFallback`）使时序回测在某个数据场所的品种表加载失败时整个会话转为离线（`explicitEntrySession.offlineIfUnreachable`：用库中品种主数据与本地 K 线，不下载，`out.log` 记警告），与开发服务启动时连不上交易所的行为一致。
   - 进程内执行：按任务 `task.Args` 解析 `backtest` 子命令参数，在同一进程共享基础运行时的 fork 上运行。场所会话、品种目录、存储与历史行情窗口缓存按「市场/场所/数据目录/数据库」分组共享，研究的多个试验因此复用同一份行情；分组空闲 5 分钟后关闭。每个任务拥有自己的 logger，只写任务目录的 `out.log`（带缓冲，格式同子进程，不写 stdout）；进度经回测进度条（`PBar`）回调节流写库；取消以 ctx 中断；panic 转为任务失败。
   - 子进程回退：因子引擎、`--mode`、无 `--out` 的任务返回 `sched.ErrNotInProcess`，任务行回到排队态，改按上述子进程方式启动。
   - 守护测试：`entry/inprocess_backtest_test.go` 的 `TestInProcessBacktestRefusesWhatItCannotRun`、`TestBacktestExecutorSelection`、`TestInProcessBacktestMatchesStandaloneRun`；`entry/offline_fallback_test.go` 的 `TestOfflineIfUnreachable`；`web/workspace/task/sched/executor_test.go` 的 `TestWorkerArgsRunTheTaskOfflineCapable`、`TestInProcessExecutor*`（含 `TestInProcessExecutorRefusalIsRequeued`、取消与 panic）。
2. **取消**：`cancel_backtest` 接收 `task_id`。排队任务直接进入已取消状态（`status: 5`）；对本实例的运行中任务，持久化取消状态后发送中断，`sched.CancelGrace`（3 秒）后强杀仍在运行的进程。重复取消返回相同状态。已取消的任务不采集或提供报告，配置快照仍可用于新建。
3. **快照与重跑**：`backtest_snapshot?task_id=…&config=true` 返回已保存的配置及独立运行标记。`rerun_backtest` 接收 `task_id`，原样复用已登记的配置和参数，使用新目录中的配置及输出路径；导入的旧报告从归档配置重建参数。新建页允许编辑预填配置并查看改动。
4. **参数网格**：`run_backtest_grid` 使用与 `run_backtest` 相同的编辑配置，附上 `grid` 参数映射。单策略可直接使用参数名；多策略用 `run_policy.<从零开始的索引>.params.<名称>` 指定时序策略。服务器验证全部组合（维度与组合数均不超过 `report.GridLimit` = 64），将参数写入独立 YAML 后在同一事务登记任务，返回 `batchId` 和任务 ID 列表（`ids`）。列表按批次折叠，`backtest_batch?batch_id=…` 提供完整任务 ID 列表。
5. **对比**：`compare_metrics?ids=…` 按所选顺序对比 2 至 8 个任务，返回输入摘要、差异字段和绩效指标。策略版本取可用的研究版本声明或归档源码摘要；费用取已保存的配置，实际费用可用时列为指标；缺失指标为 `null`，独立策略运行的汇总仅显示订单数。对比页以第一项为差值基准，并在至少两项有可比较的资产曲线时复用 `compare_assets`。

#### 策略目录与参数草稿

- `strategy_catalog` 和开发 MCP 的 `list_strategies` 以 `factor_strategies` 返回因子定义声明，保留 `definitions` 的名称数组。MCP `get_strategy_params` 接受因子目录 ID，或传入注册名和 `engine: factor`；裸名称重名时沿用时序策略的查询结果。
- 新建回测页用声明生成数值、布尔、文本和枚举控件。`POST /api/dev/factor_params_draft` 从最后指定 `run_policy` 的 YAML 配置层读取策略和显式参数；添加策略或应用参数后只返回该层的编辑器草稿。草稿只写入用户编辑的值，保留现有的 `params.k` 别名及 YAML 中其他策略，可选文本清空时删除相应键。表达式策略以及引用、锚点或合并而无法安全修改的节点可从 YAML 编辑器修改。普通提交仍将有效配置交给与 CLI 共用的因子校验。
- 预检按显式时序策略的品种、周期和请求时间窗读取当前数据运行时登记的本地 K 线区段，并按周期解析到物理存储周期，返回半开区间缺口和无法核实的条目。`data_checked` 表示覆盖查询完整执行，可同时存在缺口。动态品种、因子归档、扩展时序、预热和跨数据库的覆盖不能据此确认。界面可从缺口进入数据详情并经现有下载预览启动下载；数据页可以按 K 线区段或用户选定时间窗预填时序回测，沿用原提交与配置校验。预检响应（界面与 MCP `backtest_preflight`）带 `data_check`（`web/workspace/research/datacheck.go`：`code` 为 `data_coverage_complete`/`gaps`/`partial`/`not_checked` 之一，前缀 `data_coverage_`，`enforced` 恒 false、`message`/`messageZh`、有缺口时 `next`）：预检通过只表示配置校验通过，覆盖只报告不强制。缺口时未设 `bt_no_kline_download` 则回测自行下载缺失的公开 K 线（仅限行情场所提供公开 K 线者），否则需先下载。扫过覆盖行但不完整时，`data_not_checked` 警告文字改为指向 `data_check`。

#### 回测详情与报告页

- **结果可读性**：`barNum=0` 的报告显示「无结果」提示（链到本地数据与运行日志），隐藏指标卡、资产图与模拟部署入口；`orderNum=0` 显示指标无意义的提示，列表中已完成且无订单的任务带「无订单」标记，对比页列出无订单的任务。主指标卡带口径说明与 `strategyEquity.currency` 币种，观测日少于 365 的年化收益标注为外推。列表与详情页头的回测区间按 UTC 日期显示（与配置和区间筛选一致），其余时刻用显示时区。订单表为引擎退出标签 `bot_stop`、`liquidation` 附说明。
- **构建失败**：`clickCompile` 失败时读取最新失败的构建任务，用常驻提示显示编译输出前 8 行和任务号；任务中心失败行提供「查看错误」。
- **运行信息**：展示登记时间窗、可用的版本和配置成本、实收手续费及开发 Web 记录的子进程墙钟耗时。配置指纹是规范化 YAML 的 SHA-256；输入快照指纹包含配置摘要、可用源码版本证据、运行版本和任务范围，行情数据内容不参与摘要。缺少配置或源码证据时指纹为空，界面将其标为未知。
- **资产图与基准**：资产图与采样回撤共享一个绝对时间窗，可传给订单重叠区间查询和订单分析 K 线，原资产图保留完整指标。详情与对比页支持以本地数据库的单品种完整日线收盘价计算持有收益，相对窗口内第一根有效收盘价归一化；基准省略交易费用、滑点、资金费和杠杆，可导出 UTC 时间戳和收益率 CSV。对比基准窗口取第一项回测。
- **回测日志**：`GET /api/dev/bt_logs`（`cursor`、`limit`）读取任务目录内的 `out.log`；可选 `start_ms`、`end_ms` 将资产选区应用为半开区间。筛选识别日志正文中明确的回放时刻（如选品刷新、钱包事件或迟到数据），行首保留进程时间。旧版无偏移的日志按 UTC 解读，正文没有时区偏移时使用任务配置保存的命名时区。清除选区后查看原始日志。响应的 `next_cursor` 是向前翻阅的字节游标（到文件头时为空），每页读取最多 32 KiB（`report.LogPageBytes`），筛选时额外回查不超过 64 KiB（`LogLineLookback`）以对齐完整行；`status` 区分 `missing`、`empty`、`unparseable`、`no_match` 和 `ok`，中间页无匹配时仍可继续翻阅。
- **收益统计**：详情资产页和对比页读后端的数字，不重新定义口径（`web/ui/src/lib/results/return-stats.ts`）。年化收益、`annualDays` 及其来源直接取 `detail.json`/`bt_research_curve` 的 `annualReturnPct`、`annualReturnDays`、`annualReturnMethod`、`annualReturnReason`、`annualDays`、`annualDaysSource`，无数值时显示 `annualReturnReason` 对应的原因，页面不自行计算年化收益（旧报告无这些字段时显示“旧报告”）。月度收益热图、30 日滚动 Sharpe 和日收益分布由报告的 `dailyReturns`（`[UTC 日末 ms, 收益]`，仅观测日）计算：月度收益是日收益的复利，边界月可能为部分月份；滚动 Sharpe 取连续 30 个观测日收益，公式与 `metrics.MeasuresByReturns` 一致：均值除以总体标准差（除以 n），`periods = max(1, round(annualDays))`，`periods > 1` 时乘 √periods，零无风险利率，波动为 0 记 0；日收益分布的波动率显示样本标准差（仅展示，不参与年化）。`annualDays` 缺失或非正时年化指标显示不可用，不回退到 365。`dailyReturns` 缺失（旧报告）、含 ≤ -1 的收益或为空时显示原因。
- **对比页收益差**：按精确 UTC 收盘时间对齐逐日权益和持有基准，以各自第一个共同收盘点为基准，在首末共同收盘点间计算收益之差（百分点）。超额日收益取相邻对齐收盘的收益之差；跟踪误差为其总体标准差乘 √periods，信息比率是超额日收益按同一公式算出的 Sharpe，`periods` 取该任务 `annualDays` 的 `max(1, round)`，缺少 `annualDays` 时两者不可用。面板显示每项任务的共同区间与计算口径；对比页还可导出这些收益统计（含 `annual_return_pct`、`annual_return_days`）及基准指标。
- **导出**：时序报告详情可以导出绩效指标、当前分组指标、订单与累计成交的 CSV 或 JSON。订单和累计成交沿用订单查询的筛选及排序，每次最多 10,000 笔匹配订单；累计成交一行对应订单的进场或出场，取快照中大于零的累计成交量、均价、手续费和最后更新时间，旧报告未保存信号时仍可从订单快照查看。模拟成交事件可在分析页单独导出，沿用资产选区及订单品种、策略筛选，每次最多扫描 50 个信号页。导出仅使用明确列出的字段，CSV 文本字段会转义公式前缀；对比页的指标导出包含各任务数据和相对于第一项的差值。
- **扩展列叠加**：分析页可以从当前开发端本地数据源叠加 `DataSeries.Values`。K 线支持输入附加列名，自定义时序使用已注册源及其周期。界面使用当前 K 线的 SID 和时间窗经 `/api/kline/series` 分页查询，每个区间最多 20,000 条源记录（`web/ui/src/lib/results/series-overlay.ts`）；每根 K 线的半开区间取最后一条观测，有限数值画在独立纵轴，NULL、缺字段和非数值留空。原始取值表列出所有返回记录的时间及字段值，区分缺字段、NULL、数字、文本、布尔和 JSON；大整数以原精度显示，绘图坐标使用浏览器数值精度。
- **信号与模拟成交**：见下文「回测信号记录」；分析页用 `GET /api/dev/bt_signals` 读取，事件表按品种和周期筛选，用原样游标翻页，并可筛选没有关联订单 ID 的信号。拒绝原因直接显示；接受信号按账户、品种、周期、进出场动作和订单 ID 关联后续模拟成交，出场还须匹配标签，仍有分页时，带订单 ID 但尚未关联成交的信号保留未确认状态。历史报告缺少记录时显示「无信号记录」。K 线图分别开关策略信号与模拟成交，成交开关也控制原有订单标记；信号按 `bar_ms` 定位，模拟成交按 `time_ms` 定位，图层请求使用半开毫秒区间。

#### 优化与部署联动

- 优化结果表和热力图可进入已保存的试验报告。新试验记录当次策略与根品种的配置快照，供编辑器叠加到优化任务配置并设置训练时间窗；旧试验用已登记的组、参数和优化配置重建草稿。试验报告展示已有绩效与可用资产点，逐笔订单由新提交的独立回测产生。
- 试验视图显示 `*.trials.jsonl` 记录的训练区间、参数和试验指标来源。仅有一条训练起止完全匹配的 `windows.jsonl` 记录时，显示该滚动窗口的测试区间与跳过状态；测试区间归属于窗口，测试参数及累计指标在窗口表中展示。试验详情注明其独立结果文件来源。普通回测详情标记实际读取的 `run.json` 或 `detail.json`，独立回放的时间范围在运行输入中展示，缺失的训练或测试区间显示为未记录。
- 回测详情可打开 `/optimize?from_backtest=<任务 ID>`。`GET /api/dev/bt_optimize_draft?task_id=` 从已完成回测的配置快照预填脱敏 YAML 和绝对时间窗，并返回来源任务 ID、可用的策略修订、数据源和输入摘要。显式提交 `POST /api/dev/run_optimize` 时使用 `source_task_id` 和编辑后的单份内联配置；服务端仅在原 YAML 位置还原保留的凭据占位符，再按普通优化流程验证并排队。
- `opt_trial_draft` 与 `bt_data_draft` 返回脱敏回测 YAML，以及试验 ID 或区段标识与时间窗；数据区段页面仅传工作区的 `@config.yml` 和可选的 `@config.local.yml` 配置标识。提交 `run_backtest` 或 `run_backtest_grid` 时，服务端在单份内联 `@config.yml` 的原位置还原保留的凭据引用。引用保存在当前开发服务进程内（`web/workspace/research/redact.go`），最多保留 64 份草稿（`draftLimit`），每份有效期一小时（`draftTTL`）；重启、过期或淘汰后需要重新打开草稿。
- 任务来源可经 `/tasks?id=` 返回任务中心。完成的回测可从任务中心或报告详情打开 `/trade?source=backtest&task_id=<任务 ID>`，预选部署向导的来源；预检和启动各由用户触发。

#### 回测信号记录

- **写入**：普通时序回测配置 `bt_record_signals: true`（默认关闭）后，`opt.BackTest.startSignalLog` 通过 32 KiB 缓冲将记录写入报告目录内的 `.signals-*.tmp`，报告完成后原子改名发布为 `signals.jsonl`（`biz/orders/backtest_signals.go`）。优化试验、无输出目录和没有 `SimBroker` 的运行（只备数据、因子回测）不会开启记录；取消或失败的运行丢弃临时文件、不发布；写入失败仅记录告警。新建回测的完整配置参考提供 `bt_record_signals: true` 的 YAML 示例。
- **格式**：第一行为 `{"version":1}`。后续行的 `kind` 为 `signal` 或 `fill`，均带有品种、周期、策略、账户、方向、进出场动作、标签 `reason` 和毫秒时间 `time_ms`。`signal` 记录带准入状态 `status`、拒绝原因 `rejection` 和策略 bar 的起始毫秒 `bar_ms`（可得时）；排队信号的时刻取分派该批请求之前的模拟时钟，策略 API 直接处理的请求取当时的模拟时钟。`fill` 记录提供实际模拟成交量 `amount` 和价格 `price`，并保留保护单和平仓的成交标签。订单 ID `order_ids` 以字符串数组表示。接受只表示请求通过准入，独立成交记录说明其后是否有模拟成交。
- **读取**：REST `GET /api/dev/bt_signals` 与只读 MCP 工具 `get_backtest_signals` 是同一个操作（`btops.Host.signalPage`，读取逻辑 `report.Layout.Signals`），按任务报告目录顺序读取首个 `signals.jsonl`。接收 `task_id`，可按 `symbol`、`timeframe` 和事件时间 `time_ms` 筛选，时间窗为 `[start_ms, end_ms)`（0 表示不限）。返回 `available`、可用时的 `version` 和按文件顺序排列的 `items`；旧报告缺少该文件时返回 `available: false` 和空数组。当前支持版本 1，无法解析的文件头、未知版本和扫描到的畸形记录会报错。
- **分页**：`limit` 默认 100（`SignalPageDefault`），最多 500（`SignalPageMax`）。每页最多扫描 1 MiB 的记录，单行缓冲区为 64 KiB。若有未扫描的内容，即使当前页没有匹配项也会返回 `next_cursor`。继续查询时使用相同筛选条件，将该十进制字符串原样传入 `cursor`，直到响应省略 `next_cursor`。游标是同一份报告的字节偏移，须落在行首，否则报 `invalid_argument`。守护测试：`web/dev/backtest/backtest_signals_test.go`、`biz/trader/backtest_signals_test.go`、`opt/backtest_signals_test.go`。

### 4.7 实盘 API
1. `/api/bot` 和实盘图表接口默认复用 JWT、当前用户和允许 IP 校验。请求头为 `X-Authorization: Bearer <JWT>`。`/api/kline` 含 CSV 的上传、列表及数据接口。浏览器在 `/api/ws/ohlcv` 子协议中提供 `banbot.ohlcv.v1` 与 `bearer.<JWT>`，服务器仅协商固定协议，连接在 JWT 到期时关闭。`api_server.allow_unauthenticated_chart_api: true` 只放开 `/api/kline/*` 与 `/api/ws/ohlcv` 的登录，CSV 上传仍须登录并持有任一账户的 `operate`、`trade` 或 `admin` 角色；请求只要带了 `X-Authorization`（含 WebSocket 子协议里的 `bearer.`）就照常校验，无效即 401，不按匿名放行（`web/live/access/market_auth.go`，`TestWP12ChartAPIAuthentication`）。
2. 登录与凭据：
   - `/api/login` 检查密码及 `allow_ips`，签发 HS256 JWT（`exp_hours` 缺省 168 小时）。登录响应为 `{schema_version, name, token, env, markets, accounts}`：`markets` 是运行时各市场的 `core.MarketRef` 清单（`label`、`profile`、`data_venue`、`trade_venue`、`type`），`accounts` 只含有已完成订单的账户或配置中的账户；`/api/bot/statistics` 同样带 `markets`，没有 `exchange`/`market` 字段。
   - 用户配置及账户自动生成用户均可用 `pwd_hash` 存储 bcrypt 哈希，客户端仍提交原密码，最多 72 字节。可运行 `htpasswd -nB -C 12 banbot` 交互生成哈希，复制冒号后的值并删除 `pwd`。`pwd_hash` 优先；旧 `pwd` 以固定长度摘要做常量时间比较，使用旧值时服务启动日志提示迁移。脱敏配置隐藏两种凭据。
   - 公开的 `/api/ping` 无需凭据，`/api/strat_call` 保持以请求中的密码 token 认证（兼容同一 bcrypt 配置，只向回调传递 `trade` 或 `admin` 账户，见第 4 条）。
   - 守护测试：`web/live/auth_hardening_test.go` 的 `TestWP12LoginPasswordAndHash`、`TestStartAPIServerRejectsEmptyJWTSecret`；`web/credential/credential_test.go`。

   登录加固（`web/live/access/login_guard.go`、`web/live/access/turnstile.go`、`web/live/access/pow_captcha.go`、`web/live/access/auth.go`，配置校验 `config/api_security.go` 的 `APIServerConfig.Validate`）：
   - 限流锁定：进程内按客户端 IP 与用户名两个维度统计失败，窗口内（`login_guard.window_seconds`，默认 900）失败达 `max_failures`（默认 5）后锁定 `lock_seconds`（默认 30）秒，之后每次锁定翻倍，封顶 `max_lock_seconds`（默认 3600）；锁定窗口满后计数衰减，成功登录清零该 IP 与用户名的计数。锁定期间返回 429、`Retry-After` 头和 `too many attempts, retry after N seconds`，且即使密码正确也不放行，锁定期间的请求不再计入失败。全站每分钟尝试数超过 `global_per_minute`（默认 120）同样返回 429（验证码失败也计入）。两个维度各最多跟踪 10000 个键（`GuardMaxEntries`），满后先清过期项，再淘汰最久未见的未锁定项，已锁定项不被淘汰。不存在的用户名与错误密码的计数、状态码（401 `invalid username or password`）和 bcrypt 耗时一致（对不存在的用户做一次同 cost 的假比较）。`/api/strat_call` 用独立的、仅按 IP 的同类限流（token 失败 5 次锁定），不占登录配额。仪表盘里要求重新输入密码的操作（审批批准/拒绝/核验、熔断复位、脚本预授权与提案决定，`Safeguard.checkPassword`）另有一套同规则的限流（`Access.RecheckLimiter`，按客户端 IP 与用户名，不占登录配额）：锁定期间返回 429，密码正确也不放行，成功清零。登录成功或复核通过的来源（IP+用户名，30 天、进程内）记为可信（`Trust`/`AllowRecheck`/`FailRecheck`）：它只被自己的失败锁定，不受同一用户名在别处的失败锁定和全站限速影响，所以持有该用户 token 的人无法靠故意输错锁住管理员的熔断复位与解除冻结；其他来源仍按 IP 与用户名两个维度锁定，换 IP 猜密码不增加额度。进程重启后可信记录清空，重新登录一次即恢复；与攻击者同一出口 IP（或反向代理未传客户端 IP）时两者无法区分。熔断**触发**不要求密码，永不被限频锁住（`TestKillSwitchTripIsNotLocked`、`TestRecheckLockoutSparesTrustedSources`）。守护测试：`web/live/approval_api_test.go`（`TestLiveApprovalPasswordRecheckIsRateLimited`）、`web/live/login_guard_test.go`（`TestLoginLockoutBackoffAndSuccessReset`、`TestLoginBackoffDoublesAndCaps`、`TestLoginUnknownUserSameResponseAndLocks`、`TestLoginGlobalLimit`、`TestLoginGuardBounded`、`TestStratCallGuard`）。
   - 客户端 IP（`common.Core.ClientIP`）：默认 `c.IP()` 即直连地址。`api_server.trusted_proxy_header` 配置后（如 `CF-Connecting-IP`、`X-Forwarded-For`）才读取该头，多值取最右一项（可信代理追加的值），不是合法 IP 时回退直连地址。该头只能在服务确由可信代理转发、且代理会覆盖或追加该头时开启，直接暴露公网时开启会让客户端伪造 IP 绕过限流和 `allow_ips`。限流、`allow_ips`、日志、JWT 中间件使用同一个客户端 IP（`TestLoginTrustedProxyHeader`）。
   - Cloudflare Turnstile：`api_server.turnstile.{enable,site_key,secret_key,secret_env}`，密钥优先取环境变量 `secret_env`，其次 `secret_key`；启用时缺 `site_key` 或密钥，启动和配置加载均报错，不静默放行。`GET /api/auth_options`（公开，`Cache-Control: no-store`）返回 `{"captcha":"none|pow|turnstile","turnstile":{"enabled":bool,"site_key":string},"pow":{"enabled":bool,"max_number":int}}`，未启用时 `site_key` 为空串、`pow.max_number` 为 0；`login` 与 `auth_options` 的启用方案判定相同（`captchaMode`）。启用后 `POST /api/login` 体可带 `turnstile_token`（至多 2048 字符），先于密码比对向 `https://challenges.cloudflare.com/turnstile/v0/siteverify` 以表单（`secret`、`response`、`remoteip`）校验，单次 5 秒超时，网络错误或 5xx 最多尝试 2 次，仍无结论则拒绝登录。验证码失败不计入密码失败次数。守护测试：`TestTurnstileLogin`、`TestTurnstileCountsTowardGlobalLimit`、`TestAuthOptions`。
   - 内置 PoW 验证码（配置 `api_server.pow_captcha.{enable,max_number,ttl_seconds,challenge_per_minute}`，默认 300000/120/30，范围 [1000,5000000]/[30,600]；与 `turnstile` 同时启用时 `Validate` 报错）：ALTCHA v1 风格的固定协议，不引入第三方库。PoW 只抬高每次猜密码的算力成本，不证明是人，须与锁定、强密钥和 HTTPS 一起使用；`postStratCall` 不涉及验证码。守护测试：`web/live/pow_captcha_test.go`（`TestPowVectors`、`TestPowTamperedAndInvalidTokens`、`TestPowReplaySetIsBounded`、`TestPowIPWindowsAreBounded`、`TestPowAdaptiveDifficulty`、`TestPowFailuresDoNotCountAsPasswordFailures`）。
     - 颁发：`GET /api/captcha_challenge`（公开，`no-store`，未启用 404）无状态颁发 `{"algorithm":"SHA-256","challenge":hex(sha256(salt+number)),"maxnumber":N,"salt":"<32hex>?expires=<unix>&","signature":hex(hmac-sha256(SecretKey,challenge))}`，`number` 随机取自 `[0,N]` 且不返回；`SecretKey = HMAC-SHA256(jwt_secret_key, "banbot-pow-captcha")`。按 IP 每分钟限 `challenge_per_minute`（固定窗口，最多 10000 个 IP 窗口，满时先清过期再随机淘汰），超限 429+`Retry-After`，成功颁发计入登录全局限速；IP 取法同 `ClientIP`。
     - 校验：登录体 `pow_token` = 标准 base64(JSON `{algorithm,challenge,number,salt,signature}`)，≤2048 字节；在密码比对前校验算法 `SHA-256`、HMAC 常量时间比较、`expires` 存在且未过期、`sha256(salt+number)` 常量时间等于 `challenge`、`number∈[0,5000000]`，最后用进程内防重放集合保证同一 `signature` 只能用一次（上限 20000，TTL 为 `expires`+5 秒；满时先清过期项，再淘汰最旧项，内存有界）。未带 `pow_token` 403 `captcha_required: pow_token is required`；校验失败 403 `captcha_failed: captcha verification failed`；失败不计入密码失败次数，但计入全局限速。
     - 自适应加难：`loginGuard.ipPenalty` 取该 IP 在 `window_seconds` 内的 `n = min(3, 锁定级别 + 失败数 // ceil(max_failures/2))`，颁发时 `maxnumber × 2^n`（最多 8 倍、不超过 5000000）。
   - 错误响应沿用 `op.ErrHandler`，正文为统一 JSON 错误信封 `{"error":{"code","field","message"}}`（见「Web Operation 层与 OpenAPI」）：Turnstile 下无 token 403，`message` 为 `captcha_required: captcha token is required`；校验失败 403 `captcha_failed: captcha verification failed`；Cloudflare 不可达、响应异常或服务端密钥无效 503 `captcha_unavailable: ...`；锁定或全局限速 429 `too many attempts, retry after N seconds`；用户名或密码错误 401 `invalid username or password`。前端读取信封的 `message`，按其是否包含 `captcha_required` / `captcha_failed` / `captcha_unavailable` 识别。登录与 `auth_options` 响应带 `Cache-Control: no-store`。日志记录 IP 与用户名（不含密码和验证码 token）：失败、锁定、验证码失败为 warn，成功为 info，含 `ip=` 字段便于 fail2ban。
   - 凭据强度：`jwt_secret_key` 为空时 `api_server.enable: true` 仍拒绝启动；短于 32 字符时仅警告并建议用 `openssl rand -base64 48` 生成，不拒绝以免破坏已有部署。明文 `pwd` 启动时按用户警告；仪表盘绑定非回环地址且有用户口令为 `123` 或空时另发 `SECURITY:` 警告但照常启动（`web/live/main.go:warnExposedPasswords`）。弱口令判定是 `web/credential.WeakPassword`：空、`123`、等于用户名、明文短于 12 字符（哈希只能试前三类）。JWT 中间件仅接受 HS256/HS384/HS512，拒绝 `none`，校验 `exp`（`TestAuthMiddlewareRejectsNoneAndWrongMethod`）。可复用的凭据生成见包 `web/credential`：`GenerateAccessKey()`（`bbk_` + 256 位 base64url）、`HashPassword(plain)`（bcrypt cost 12，拒绝空串和超过 72 字节）、`GenerateJWTSecret()`（384 位 base64url）。
3. execution 机器人（时序、因子、混合）的每个账户都启动 API（`entry.accountDashboardConfig` 给每个账户一份 `api_server` 副本）；一次运行的各账户 robot 经 `Launcher.webStarter` 挂接到会话持有的同一个 `*web.Server`（`explicitEntrySession.dashboardServer`，配置由 `dashboardProcessView` 取根 `api_server` 与本次运行的账户），所以是一个端口、一套登录、一个 WsHub 与一条网关链路，没有逐账户端口。账户接口要求 `X-Account`，`WrapAccount` 从当前用户配置的 `acc_roles` 检查账户归属；同一用户在不同账户上可有不同角色。没有 `account` 的策略在所有环境（含 `dry_run`）都运行在全部可交易账户上（`config.PolicyAccounts` 唯一规则），多场所模拟盘每个场所一个账户即可（`TestMultiAccountServerEntryReadExit`、`TestLiveRunServesTwoAccountsFromOneDashboard`）。
4. 写路由的角色在解码输入之前检查（`web/live/common/ops.go` 的 `AccountWriteOp`/`AccountWriteOpAny`），角色值忽略大小写，写路由只接受 JSON 请求体，其它角色仍可读取其账户数据。完整分级见「路由鉴权审计表」（`web/live/route_audit_test.go` 的 `liveRouteTable`），角色要求如下（守护：`TestWP12WriteRouteRoles`、`TestOpenGateWriteRoles`）：
   - `exit_order`、`close_exchange_position`（`/close_exg_pos`）、`delay_entry` 和会更新跟踪止损的 `calc_profits` 要求 `trade` 或 `admin`；`refresh_wallet` 和 `start_trade_download` 要求 `operate` 或 `admin`；`open_gate`（POST）要求 `operate`、`trade` 或 `admin`。
   - 远程控制 `force_enter`、`set_job_params`、`set_job_enabled`、`set_entry_pause`（`web/live/orders/ops_remote.go`，仅 REST）要求该账户的 `admin`，缺角色返回 403 `administrator role required`（`web/live/ops_api_test.go`）；请求体或 `Idempotency-Key` 头带幂等键。
   - `/api/strat_call` 只向回调及后续订单处理传递具有 `trade` 或 `admin` 权限的账户，只读仪表盘凭据调用该接口时返回 403（`TestStrategyCallWriteRoles`）。
5. `/statistics` 的最大回撤按日盈亏计，起始余额（当前权益减累计利润）即首个峰值，首个交易日亏损也计入（`web/live/portfolio/stats.go:accountDrawdown`）。`/api/bot/performance` 的响应除 `items`/`enters`/`exits`/`total` 外带 `durations: {wins, draws, losses}`：请求范围内盈利、持平、亏损已平仓订单的平均持仓秒数（`portfolio.holdDurations`，`TestHoldDurations`，没有订单的一类为 0，golden 在 `testdata/golden/performance.json`）。它接收 `group_by`（`symbol`、`month`、`week`、`day`）、`pairs`（最多 100 个；绩效页全选时不带该参数，部分勾选上限同为 100，超过时页面提示且不发请求）、Unix 毫秒的 `start_ms`/`end_ms` 和 `timezone`；日、周、月分组使用查询的 `timezone`，缺省跟随服务端展示时区，周从当地日期的周一开始。订单分组统计（`get_group_stats`，`/group_sta`）和下载交易记录（`start_trade_download`）接口的 `start_time`/`end_time` 接受 10 位 Unix 秒、13 位 Unix 毫秒、日期或 RFC3339，无偏移的时间按请求的 `timezone` 或服务端展示时区解析为 Unix 毫秒，不存在或有歧义的本地时间返回 400（`btime.ParseTimeMSInLocation`，`TestDashboardTimeInputsRejectAmbiguousLocalTime`）。
6. `GET /api/bot/equity_curve`（账户鉴权，只读，与 `/performance` 同权限）读取实盘权益曲线，数据由 `equity_snapshot` 表提供（记录机制见 [05](05_biz_orders_live.md)「实盘权益曲线」）；该接口即 MCP `get_equity_curve`（`web/live/dashboard/ops_status.go`，读取 `portfolio.ReadEquityCurve`，用 `OrderReadConn` 读订单库）。参数 `kind=bot|exchange`（缺省 `bot`，其他值返回 400）、`start_ms`/`end_ms`（毫秒，0 不限）、`max_points`（缺省 600，上限 2000）。响应 `{kind, currency, interval_ms:300000, available:{bot, exchange}, base?, points}`：`bot` 的点为 `{t, v, pnl, open}`，`v = base + pnl`，并返回 `base`；`exchange` 的点只有 `{t, v}`（账户权益），无 `base`。`available.bot` 为任务存在，`available.exchange` 为真实环境；不可用时仍返回 200 且 `points` 为空。查询时在末尾追加一个不入库的「现在」点（落在 `start_ms`/`end_ms` 内且晚于最后一条记录），因此刚启动、尚无记录时 bot 序列也有一个点；没有历史且账户权益不可读时 base 退化为 0。点数超过 `max_points` 时按等间隔下采样，保留首尾点和全局极值及其相邻点。Hub 网关的只读工具集（MCP `get_*`/`list_*`）不含该接口。守护测试：`web/live/equity_curve_test.go`。

#### 仪表盘状态与刷新

本节的 `/api/bot/*` 读写都由 `web/live/dashboard`（状态、事件）、`web/live/orders`（订单与控制）和 `web/live/safeguard`（保护类）的 `op.Operation` 声明，鉴权分级见「路由鉴权审计表」。

**执行状态**

- `GET /api/bot/exec_status`（`get_exec_status`，`web/live/dashboard/ops_status.go`、`web/live/dashboard/status_api.go`）返回：
  - `health`：进程、行情、执行连通、对账、策略五项信号，各为 `{state, updated_ms}`，`state` 取 `normal`、`stalled`、`error`、`unknown`，时间为 Unix 毫秒。行情由最近一次非预热收数判定，阈值为 15 秒和最短观测周期的两倍，两者取较大者。
  - 执行账本明细 `lots`、非终态订单 `orders`（附带可用时的 `observed_at_ms`，即原订单意图的行情观测时间）、恢复阶段 `recovery`、可用的 `sender_pid`、`risk_frozen`、`account_ready`（执行账户未完成对账时为 false，例行对账周期内保持原值；无执行账户时省略）、账户配置的 `no_trade`、最近成功对账 `last_reconciliation`、最近一次亏损熔断 `last_loss_stop`。
  - `entry_gate`（开仓闸门：`allow_open`、`reasons`）、`order_halt`（下单速率保护：`halted`、`since_ms`、`sent`、`limit`、`window_ms`、`reason`、`restored`）、`roll_failures`（旧腿平仓失败的移仓，`rolls.RollFailures`：`order_id`、`from`、`to`、`strategy`、`reason`、`tries`、`qty`、`at_ms`）。
  - `settlement`（结算投递状态）：`degraded`、Hub 记录 `hub` 与本机宿主 `robot`（二者按 Go 字段名输出），以及 `warnings`，结算宿主无法调度的应收在其中以类型化警告 `receivable_no_pay_time` 出现。
  - `feed`（账户行情新鲜度，服务端只给时间与时长，不设阈值）：`now_ms`、`start_ms`、`heartbeat_ms`/`heartbeat_age_ms`（最近一次收数），以及按自身最细周期计落后日历最多的品种（`common.DashboardMarket.Lagging`，只看账户任务交易的品种及其当前合约）：`pair`、`last_bar_ms`/`last_bar_age_ms`、`expected_bar_ms`（日历预计的下一根开盘，全天市场即 `last_bar_ms`，休市时在未来）、`min_timeframe_ms`（该品种最细周期；尚无 K 线时为任务最小周期）；未知项省略（`dashboard/status_api.go:feedStatus`）。
  - 查询参数 `factor_targets=1` 追加因子目标 `factor_targets`。旧 Hub 保留可读取的账本与恢复信息。
- `strategy_jobs` 按品种、周期与策略列出最近处理的 K 线收盘时间 `last_bar_ms`、预计下一根收盘时间 `expected_bar_ms` 和 `state`（`common.Core.ReadStrategyStatus`）。连续交易市场根据已观测到的收盘加一周期计算预计值。下一根收盘逾期达到 `max(15 秒, 一周期)` 才标记停滞，追上最近已结束的 K 线后恢复。无观测、非连续交易日历和非 K 线任务保留未知。总览在任一任务停滞时显示停滞，有任务且全部正常时显示正常，其余情况显示未知。总览页的「策略进度」面板只在首个 `exec_status` 请求返回前显示骨架屏；请求失败显示错误状态和重试按钮（`web/ui/src/lib/dash/progress-view.ts`）。
- `/dash/exec` 显示当前机器人节点及账户，请求 `GET /api/bot/hub_diagnostics?factor_targets=1`（`get_hub_diagnostics`，`web/live/dashboard/hub_diagnostics.go`）：同一份执行状态加 `diagnostics`。服务端先校验 JWT 账户权限及执行绑定（绑定账户与请求账户不同时 403），再从现有账户快照读取在途订单、未确认订单及未归属的非零头寸计数（`backlog`：`in_flight`、`uncertain`、`unassigned_positions`），从生命周期记录读取机器人及 Hub 所有者的当前与上次运行证据（`robot`、`owner`）。响应禁止缓存，只返回已知生命周期标签，不返回凭据、文件路径、RPC 错误或其他账户。未归属头寸及未确认订单是账本证据，精确的场所对账失败原因与机器人发件箱积压不在现有快照中。账本与停机证据区分缺失（`missing`）、未启用（`disabled`）和离线（`offline`），页面单独显示鉴权失败。
- 执行页另用 JWT 调用所选机器人的 `GET /api/bot/version`（只校验登录，不绑定账户）。旧节点或读取失败时版本显示未知，切换节点、账户或令牌后丢弃迟到响应。命令面板用「版本」或 `Version` 查找执行页。
- `GET /api/bot/risk_summary`（`get_risk_summary`）返回标记价可用时的仓位名义金额与总敞口、账本可推导的保证金占用、距运行时峰值的回撤，以及账户入场状态。内嵌模式可从熔断采样记录读取 UTC 当日峰值和暂停截止时间。缺少依据的字段返回 `null`，页面以空值或未知状态呈现。

**生命周期**

- 总览的停机与收尾进度通过 `GET /api/bot/lifecycle`（`get_shutdown_progress`）读取当前和上一次运行。响应包含机器人记录 `robot` 和可读时的 Hub 账户宿主记录 `owner`。启动、断连、恢复、异常、停止及收尾证据使用 Unix 毫秒并按仪表盘时区展示。上一次缺少停止时间时显示「中断」。
- 显式订阅 `/api/bot/ws?topics=lifecycle` 时，首包、机器人记录变化及 Hub 宿主周期提示（每 6 秒）触发重取。它用同一账户授权规则，断开后由现有 WebSocket 客户端重连和轮询。

**保护状态与闸门**

- `GET /api/bot/order_halt`（`get_order_halt`）读取下单速率熔断状态（`order_halt`、`can_reset`），`POST /api/bot/order_halt`（`reset_order_halt`，`web/live/orders/ops_control.go`）由管理员以 `{"action":"reset"}` 复位并记入远程审计（`order_halt`/`reset`）。内嵌账户直接调用 `SharedAccount.ResetOrderHalt`，Hub 账户经 `HubClient.OrderHaltStatus`/`ResetOrderHalt`；无绑定执行账户时 404。
- `GET /api/bot/risk_freeze`（`get_risk_freeze`）返回 `{frozen, since_ms, source, reason, can_unfreeze, in_progress?}`，无绑定执行账户时 404；本进程发起的解除冻结/对齐（含预览）执行期间不读账户，直接返回 `frozen=true` 与 `in_progress`（`unfreeze`/`align`），界面显示「进行中」，读取暂时 503 时风控页保留上一次状态；`POST /api/bot/risk_freeze`（`unfreeze_risk`，`web/live/safeguard/risk_freeze_ops.go`）要求管理员并以 `{password}` 复核密码（失败限频同熔断复位），经远程命令 `unfreeze_risk`（`biz/control/remote_risk_unfreeze.go`，带幂等键、限频与远程审计）执行 `SharedAccountBorrow.Unfreeze`，拒绝时返回 409 与原因。Telegram `/unfreeze` 走同一远程命令。风控页 `/dash/risk` 在冻结时显示原因并提供解除表单（`lib/dash/RiskFreeze.svelte`）。
- `GET /api/bot/risk_freeze/align`（`get_exchange_alignment`，管理员）预览“以交易所为准对齐”（见 06），`POST` 同路径（`align_exchange`，管理员，`{password, digest}`）经远程命令 `align_exchange`（带幂等键、限频与远程审计）执行；账户未冻结返回 409，`digest` 过期时返回 `applied=false` 与新事实。界面为 `lib/dash/AlignExchange.svelte`。
- `GET /api/bot/open_gate`（`get_open_gate`）读取账户开仓闸门 `{allow_open, reasons:[{code, since_ms, until_ms, by, note}]}`，原因码为 `operator`、`loss_stop`、`maintenance_margin`、`order_rate_halt`。`POST /api/bot/open_gate`（`set_open_gate`，同文件）请求体 `{"allow_open":bool,"note"?}`（`allow_open` 必填，`note` ≤200 字符），要求账户角色 `operate`、`trade` 或 `admin`（`common.AccountWriteOpAny`，解码前检查），写入记入远程审计（`open_gate`/`closed|open`），无绑定执行账户时 404；响应同 GET。
- 熔断与闸门的语义（关闭后新入场以 `entries_closed` 拒绝而平仓、止损止盈、只减仓照常，状态存入账户存储并跨重启保持，启动配置键 `entry_gate.allow_open`）见 [06_execution.md](06_execution.md)「订单提交失败策略与下单速率保护」。

**远程控制与审计**

- `GET /api/bot/ops`（`get_job_controls`）提供账户写权限、入场暂停截止时间和任务参数定义。四个 POST 路由 `force_enter`、`set_job_params`、`set_job_enabled`、`set_entry_pause`（`remoteControlOps()`，`web/live/orders/ops_remote.go`，仅 REST 的 `op.Operation`）要求账户角色为 `admin`（`adminOnly`，解码前检查），经 `RemoteCommandService` 校验、限频和审计。HTTP 调用可传 `Idempotency-Key` 或 JSON `idempotency_key`，两者同时出现且不一致时 400。手动开仓确认展示账户、任务、方向及金额。
- `POST /api/bot/exit_order` 的请求体为 `{"order_id":"<ID|all>","idempotency_key"?}`，部分失败回包保留 `closeNum`、`failNum` 和 `errMsg`。同一命令使用相同 `Idempotency-Key`（头或 `idempotency_key` 字段）重试时回传原始计数并标记 `idempotent`，单笔省略键时由订单 ID 派生。计数反映订单管理器的返回结果，成交以订单查询为准。
- `GET /api/bot/remote_audit`（`query_audit`）和 `/dash/audit` 查询当前账户的最近操作，支持 `source`、`actor`、`action`、`from_ms`/`to_ms`（记录时间 `[from_ms, to_ms)`）筛选和 `cursor`/`limit` 翻页；`limit` 缺省 50、上限 200。不带时间范围时游标只能落在最新 200 条匹配记录内；带时间范围时可翻完整个范围（游标上限 10000 条）。页面请求 100 条（关联跳转或限定时间时 200 条）。`actor` 筛选与返回的 `actor` 字段仅对交互式登录（JWT）开放。响应的 `dropped` 字段和页面展示本次运行中该节点所有账户因队列满而丢弃的审计记录总数。页面的“最近 1 小时 / 24 小时”筛选经 `from_ms`/`to_ms` 由服务端过滤，超过一页时“加载更早记录”继续翻页；展开行显示错误码、平仓成败数、脚本名与 AI 姿态。只记录写操作，不含只读工具调用和拒绝理由文字（实盘端没有 MCP 调用日志），页面注明这一点。
- AI 客户端调用记录（`web/live/calllog`）：`web/live/mcp_auth.go:recordMCPCalls` 只给实盘 `/api/mcp` 挂载的 registry 设置 `mcp.Registry.SetCallObserver`（仪表盘助手、网关链路与只读网关各自构建 registry，不记录；研究端不记录）。每次经 `Registry.Call` 的调用（含越级与未知工具的拒绝）记录 `at_ms`（开始时间）、账户、工具名、所需级别与 read/write、API 密钥 id（JWT 登录为空）、客户端标签（密钥标签，否则 `MCP-Client-Name`/`User-Agent`）、结果（`ok` 或错误码）、耗时与简短错误文本。参数与结果从不记录；错误文本仅拒绝类（`forbidden`、`unauthorized`、`rate_limited`、`conflict`、`in_progress`）保留服务端原因，并掩去调用的字符串参数、引号内容、路径、长凭据样串与数字，其余错误码只记出错字段名；文本去除控制与双向/不可见字符并限长（`calllog/observe.go`）。到达工具前被拒的请求（认证、账户、IP、`Origin`）没有记录。
- 写入：观察者只向容量 1024 的队列非阻塞投递，队满丢弃并计数；首次记录时启动的单个写协程（`goroutine.Detached`，写与清理各自恢复 panic）批量写入数据目录的 `live-mcp-calls.sqlite`（0600），写失败同样计数；运行时 `OnExit` 时落盘，最多等 2 秒。过期行（`call_log.retention_days`，缺省 30）与每账户超过 `call_log.max_rows`（缺省 20000）的最旧行由写协程分批删除（首次写入、每 min(500, 上限) 条及每 10 分钟），两次清理间条数可短暂超出；过期行读取时即被过滤。
- 读取：`GET /api/bot/mcp_calls`（`dashboard.MCPCallsOp`，`NoMCP`，不是任何 MCP 工具）要求 `X-Account` 账户的 `admin` 角色（比 `remote_audit` 严格），只返回该账户；支持 `from_ms`/`to_ms`、`tool`、`outcome`（错误码、`ok` 或 `error` 表示任意失败）、`key` 与 `cursor`/`limit`（缺省 50、上限 200）。MCP 未启用或 `call_log.disable` 时返回 `enabled:false` 且无记录；停用前已写入的文件保留，删除该文件即清除。页面在 `/dash/audit` 的「AI 客户端调用」标签（`?tab=calls`，`lib/dash/McpCalls.svelte`：最近 1 小时/24 小时/7 天，窄屏堆叠行）。

**事件推送与刷新**

- `GET /api/bot/ws?topics=orders,balance,jobs,logs,execution`（`web/live/dashboard/events_ws.go`；省略 `topics` 即这五项，未知主题 400）使用同一 JWT 和账户鉴权。浏览器在子协议列表提供 `banbot.events.v1`、`bearer.<JWT>` 和 `account.<无填充 base64url UTF-8 账户>`。响应仅协商固定协议，每帧为 `{topic:"events",data:{topics,snapshot?,seq?,change?}}`，下文字段位于 `data`。连接在 JWT 到期、运行时或服务关停时由服务端关闭。
- 每次连接首包带 `snapshot: true`，客户端重取订阅主题的 HTTP 快照。后续订单和余额变动消息携带连接内递增的 `seq`，订单通知的 `change` 含字符串 `order_id` 和 `order_kind`（`strat.OdChg*`）；手动开单在提交后才被拒绝时另带 `rejected{symbol,strategy,code}`，订阅订单主题的页面弹出提示（`lib/dash/events.ts`，页面未打开时只走通知渠道）。客户端跳过重复及旧序号，遇到跳号刷新快照。断线时自动重连并每 5 秒轮询。
- 订单与执行主题每 2 秒发送无序号的兜底刷新提示，余额和任务每 6 秒发送，日志文件元数据变化时发送日志提示；服务端每 20 秒发 Ping 并附一条空主题帧。
- 订单页在当前筛选和分页游标上更新机器人订单，任务通知更新手动入场任务列表。总览以即时订单通知更新统计，以余额通知更新余额与统计，周期统计保留 6 秒刷新频率。交易所订单和仓位按页面操作查询。策略任务页刷新任务及操作权限时保留编辑草稿。日志页拉取最新尾部并在重叠时合并历史。

**页面联动**

- 总览的进程、行情、执行连通与对账信号链接到 `/dash/log?topic=process|market|connection|reconciliation`，策略信号跳到同页的任务进度表。日志主题对已加载的文本按关键词筛选，保留实时刷新与向前翻页。连接与对账主题页有执行面板入口。
- 流水和交易历史工具先查询 `GET /api/bot/private_exchange_data`（`hub_credentials_required`）。Hub 账户的交易所数据由账户 owner 读取（见下），只有 owner 读不了（模拟账户、Hub 不应答）时才显示由 Hub 所有者查询的说明。旧节点缺少该路由时使用执行状态探测，模拟运行显示独立说明。
- 实盘外壳（`routes/dash/+layout.svelte`）每 10 秒请求当前节点的 `GET /api/ping`，连续两次失败时在页面顶部显示最后一次响应时间的告警横幅，恢复后自动消失。另每 30 秒读 `exec_status.feed`：当前时间距预计下一根开盘（尚无 K 线时距启动时间）超过 3 倍最小任务周期即显示“行情可能已停滞”横幅（规则唯一实现：`web/ui/src/lib/dash/feed.ts:feedStale`；休市时间不计）。`bot_info.lastProcess` 取爬虫进度与账户行情跟踪器最近收数时间的较大值；浏览器标签标题为“页面 · 账户 · 模拟盘（仅 dry_run）· Banbot”。总览读取执行状态失败时入场徽标显示未知。订单列表与详情用 `lib/order/exit-tag.ts` 解释框架内置出场标签，详情列出止损/跟踪/止盈触发价（未结订单无则标“未设置”）；同一节点有多个模拟账户时总览与订单页提示订单与权益历史可能共用。
- 订单页的开仓、平仓和盈亏更新，策略任务页的参数与启停操作，以及总览的延迟入场和余额刷新在对应控件附近显示双语回执。平仓显示处理与失败计数，交易所仓位平仓还显示已知成交数。重放标记来自接口的 `idempotent` 字段；开仓回执表示请求已提交。回执只保留在当前页面与登录会话中，切换节点、账户或 JWT 会清空回执并丢弃迟到结果。界面用本地化状态表示失败与权限不足；被拒绝的请求（400/404/409/429）另附错误信封的 `message`（`netio.ts` 的 `serverMessage`，截断到 200 字），5xx 与传输失败只显示状态。平仓回复的 `errMsg` 由服务端按 `web/mcp` 分类过滤（内部错误只回 `operation failed`，见 `userReason`），一并展示。
- 登录配套仪表盘后，图表向选中的机器人发送 JWT。`api_server.allow_unauthenticated_chart_api: true` 让 `/api/kline/*` 与 `/api/ws/ohlcv` 免登录（CSV 上传仍需登录和写角色，见「路由鉴权审计表」），适用于已有外层鉴权的部署或本机兼容迁移。在默认设置下，无登录的独立图表页面不能读取实盘数据。
- K 线页（开发端 `/kline`、`/dash/kline`）自动加载（`web/ui/src/lib/kline/Chart.svelte`、`autoload.ts`）：打开页面即加载保存的品种与周期，切换品种、周期或日期范围后重新加载，连续切换合并为一次请求，新请求取代进行中的请求；「加载」按钮与回车用于刷新。开始日期留空时取结束时刻之前 500 根，结束日期留空、填当天或更晚表示到当前时刻（并订阅实时推送），两者都留空时向左滚动继续加载更早的数据。输入中的日期补齐四位年份的完整日期后才生效，不完整或开始不早于结束时不发请求并在输入框旁提示。超过 5000 根的范围保留开始时间并截断结束时间。`/kline` 接受地址参数 `pair`、`tf`、`start_ms`、`end_ms`；`/dash/kline` 的深链在解析出标的后加载指定区间。回测详情的分析图表沿用同一组件，但首次加载由所选订单决定。
- 策略任务、订单、K 线、时序、日志、审计和执行页的关联链接携带节点地址、账户、标的及绝对毫秒时间窗，并在可用时携带周期、策略、SID 和订单 ID。仪表盘仅从已登录的节点和账户解析链接身份。订单详情使用已有生命周期接口。关联审计从当前账户最多 200 条最近记录中匹配订单 ID 或任务身份。关联日志从已载入的进程日志按时间、标的或显式订单 ID 匹配，可向前分页。时序页从节点的标的目录解析 SID，优先打开对应 K 线序列，可切换到已有自定义数据源。

#### AI 决策接口

`web/live/advice` 只依赖自己的窄接口 `Service`（`Status()`、`Identity()`、`Store()`、`PushPosture()`）；运行时的实现（`runtime.AdviceOf`，经 `entry/dashboard_advice.go` 转换）由 `entry/launcher.go:webStarter` 用 `live.Attachment.BindAdvice` 绑定到账户的处理器。未绑定（未启用）时 `status`、`decisions`、`score` 返回 200 与 `enabled=false`，`export` 返回 404；`Status.Account` 不是请求账户时同样视为未启用。`shadow` 未能启动时 `status` 带 `failed`，其余读取返回 503。没有该功能的引擎没有这些路由（404）。

| 路由（`/api/bot`） | MCP 工具 | 内容 |
| --- | --- | --- |
| `GET /advice/status` | `get_advice_status` | 模式、姿态来源、各策略姿态（`state` 为 `none`/`active`/`expired`/`not_yet_visible`，影子姿态 `hypothetical`）、当日用量与上限、熔断原因、跳拍与连续失败数、末次错误 `last_error`（`<代码>: <说明>`，代码稳定；复核的 `review.last_error` 可能只有代码）。`usage` 只计本机器人与账户，`shared_usage` 计数据目录内全部，`limits` 对后者而言；`clock_lead_ms` 为已存记录超前时钟的量。开启逐单复核时另有 `review`（`hypothetical`，`review.apply` 改动模拟单时为 false；`apply` 为该配置值，缺省即未开；`applied` 为本次运行已生效动作 `veto`/`close`/`shrink`/`reduce`/`stop` 计数，`dropped` 按原因计要求改动但未改的回答；自己的用量、上限、熔断、计数与跳过原因；`acts_today` 为当日已记录复核按假设结果 `passed`/`reduced`/`blocked`/`exited`/`stop_moved` 的数目）。`posture`（`source`、`every_ms`、`ttl_ms`、覆盖的时间序列策略名 `policies`）；`entries` 为本次运行闸门对新开仓的回答 `passed`/`scaled`/`blocked`/`by_reason`（影子模式 `hypothetical`）；`refused_today` 为当前 UTC 日已生效姿态拒绝的开仓：`since_ms`、`by_reason`、最新 20 条 `items`（`reason`、`record_id`、`instrument`、`side`、`count`、首末时间）、`more`、`earlier`（同一决策的拒绝合并为一行，跨日时计数含此前部分）；存储不可读时省略 `refused_today` 与 `acts_today`。开启提议开仓时另有 `propose`（`aientry.Status`，见 [05](05_biz_orders_live.md)「AI 建议服务」）。`refused_today` 不含提议记录。内置来源的整策略姿态带 `bars`/`bars_wanted`（上次提问各标的中最少的已收盘 K 线数与应有数）；`usage` 类的 `estimated_usd` 是 `usd` 中按预留额估算的部分 |
| `GET /advice/decisions` | `list_advice` | 新到旧分页（默认 20，上限 100，游标为记录 ID），按 `kind`/`instrument`/`status`/`from_ms`/`to_ms` 过滤；仅带 `id` 时返回 `detail`（冻结输入，超 64 KiB 截断；模型原文）。`ok` 的姿态记录带 `entry_counts`（它决定的开仓中 `passed`/`scaled`/`blocked` 的数目，影子记录即假设值；每页一次查询；可能已按 `outcome_days` 清理的记录省略）。费用未知而有预留额的记录带 `estimated_cost_usd` |
| `GET /advice/score` | `score_advice` | 见下；每种 `kind` 各读最新 5000 条 `ok` 记录与 20000 行 `outcomes`（超出置 `truncated`） |
| `GET /advice/export` | — | 调用者账户的 JSONL 导出（带 trailer，可直接回放）；同时只允许一个导出，内容在内存中生成后发送，不占用存储连接 |
| `POST /advice/posture` | 从不注册 | `{policy, instrument, answer, ttl_ms, model?, usage?: {in_tokens, out_tokens, cost_usd?}, source_ref?}`，返回 `{id, status, mode, verdict, expires_at_ms}` |

- **隔离**：`Store` 保存同一数据目录内全部机器人与账户的记录；读取一律由服务端以认证账户与运行身份设置 `Query.Account`、`Query.Identity` 并复核返回记录，单条读取与游标不属于本账户时按不存在处理。
- **不可信文本**：`reason`、模型原文是模型写的纯文本；熔断原因与错误码可能引用供应商文本，返回前限长并去除 URL 与疑似密钥。冻结输入按记录时的 `ai_advice.share_account_data` 原样返回。
- **打分**：姿态按它决定的每笔开仓（`outcomes`）打分，其他决策按自身 `order_id`，只关联本账户任务中已完全平仓的订单。归档订单在库中另有 ID，故有 `history_key` 时按引擎写入的 `archive_key` 关联（每笔开仓唯一，策略不能改写），否则按订单 ID；同名机器人的模拟账户共用一个历史任务，因此还要求 `archive_key` 属于本账户。`entries` 为姿态决定的开仓数，其中已生效的拒绝计 `blocked`，放行但没有已知订单的计 `unlinked`（随后被拒、出错后重发或关联丢失），订单既未打开也不在历史的计 `refused_after_gate`，仍打开的计 `not_closed`；没有决定任何开仓也没有订单的决策计 `no_order`，早于 `outcome_days` 的姿态已无从得知，计 `pruned`；非有限盈亏计 `unscored`。按模型、提示词与版本分组。这些计数都不进入任何比率。`followed`（非影子）与 `if_enforced`（影子，假设性）口径相同：主要数字是限制带来的盈亏变化，收益率差为 `(系数-1)×盈亏率` 的均值，金额差影子为 `(系数-1)×盈亏`、已生效为 `(1-1/系数)×盈亏`；只有被限制的开仓（系数 < 1，`judged`）计命中率与 Brier，订单亏损为命中，未亏损为未命中，原样放行的只计 `unchanged`。样本少于 30 不给均值与差额，`judged` 少于 30 不给命中率、Brier 与分桶；金额字段（`profit_sum`、`profit_diff`）仅在 `share_account_data` 时返回。
- **复核打分**（`entry_review`、`exit_review`）：`review.apply` 实际改动过订单的回答只计 `review.applied`（反事实无法计算），这些订单的其他复核计 `review.altered` 并略过；其余只经 `outcomes` 的 `history_key` 关联订单，全部进 `if_enforced`，分组另带 `review`（`hypothetical`、`before_fill`/`after_fill`、`would_tighten`、`would_reduce`、`would_exit`、`repeated`、`triggers`）。开仓：只有成交前到达的回答才评判，否决与缩小用订单已实现结果推算；成交后或平仓后到达的计 `unscored`（`after_fill`）。持仓：按订单与触发原因各计一次（最早的非 `hold`，否则最早的 `hold`，其余计 `repeated`）；收益率差为 `比例×方向×(回答时价格−实际平均平仓价)/平均开仓价`，不含手续费、不给金额，差为正即命中（回答时离场更好），与订单盈亏无关；回答前已部分平仓、无报价或订单已先行平掉的计 `unscored`。`adverse` 只抽到浮亏持仓，与 `cadence` 从不合并：`exit_review` 分组本身只有计数，收益率差、命中率、Brier 与分桶只在 `review.triggers` 中。收紧止损两类都只计数、不进样本，不模拟价格路径。
- **提议打分**（`entry_proposal`）：单独成组。只有关联到已平仓订单的进场计入 `followed`（盈利为命中，`judged` 即样本数），不给与“不问模型”的差额、不进 `if_enforced`；被拒的计 `blocked`，`shadow` 的只计 `entries`。
- **覆盖率**：`coverage` 按复核种类给出区间内记录的 `asked`、`answered`、`timeout`、`failed`，以及本次运行启动以来按原因的 `skipped`。
- **推送门禁**（依次）：交互登录（JWT）且为该账户 `admin`（MCP API Key 在 REST 上即 401，委托嵌入调用无角色被拒）→ 运行环境为实盘流程的 `dry_run`（`prod`/`testnet` 拒绝，处理函数与服务各查一次）→ 已启用且 `posture.source: push` → `ttl_ms` 不超过 `posture.ttl`（超出即拒绝，不截断）。每账户 10 秒只受理 1 次，通过角色与格式检查的尝试即占用，被拒绝的也算。请求体上限 16 KiB（`Meta.MaxBody`，在角色检查之后）、`answer` 4 KiB、`source_ref` 256、`model` 200 字节的单行纯文本（不含不可见与方向控制字符），未知字段拒绝；答案由引擎 `advice.Validate` 校验，服务返回任何错误都视为拒绝。同一来源内最新的推送取代上一条，也可以更宽；与其他来源的姿态、`*` 与具体品种之间取更严者；任何姿态都不会放大策略的仓位或增加开仓。通过角色与格式检查的尝试写远程审计 `advice_posture`：`recorded`、`refused`，限频的每个间隔只记一条 `rate_limited`；`advice` 字段为 `{decision_id, policy, instrument, verdict: {allow_long, allow_short, ratio}, replaced_id, looser}`，`looser` 表示比被取代的那条更宽，`verdict` 仅 `recorded` 有。
- **请求体**：实盘服务在全部路由之前拒绝带 `Content-Encoding` 的请求体（415，`op.PlainBody`），`op.Fiber` 的路由自身也按原始字节读取并拒绝压缩：解压没有上限，压缩后的大小说明不了内存占用。
- **看板页面** `/dash/advice`（`web/ui/src/routes/dash/advice/`、`web/ui/src/lib/advice/`）：状态条（30 秒刷新，含最长有效期与内置来源的提问间隔）、`paper` 模式下的“今日被拒开仓”（原因中文说明、可跳到对应决策）、决策流（游标分页、过滤、展开取单条详情，姿态行显示 `entry_counts`）、提议开仓计数区（`ProposalPanel.svelte`，仅在状态带 `propose` 时）、打分（只显示接口给出的比率，实际生效与“若生效”分开；提议组只显示已平仓数、盈利数与均值收益率）、逐单复核区（仅记录：开关或 `review.unavailable`、用量与适用上限、熔断、计数、跳过原因、当日结果；按类型的 `coverage`；复核打分——开仓组显示成交前后回答数，持仓组只显示计数并按 `triggers` 分列，从不合并）、JSONL 导出；推送表单的策略候选取 `posture.policies`，有效期按 `posture.ttl_ms` 预校验（服务端仍是裁决方）。姿态推送表单仅在账户 `admin` 且 `mode` 为 `shadow`/`paper`、`posture.source: push` 时出现，提交前确认（确认框内容转义）。`enabled=false` 显示启用片段，`status` 404 显示版本不支持，两者都链到使用文档；页尾折叠区列出闸门原因代码及含义。模型与调用方写的文本只经 `Untrusted.svelte` 以纯文本显示（`bdi` 隔离、控制与方向字符显示为码点、超长折叠）。账户金额只显示接口返回值。导航、命令面板与助手显示路由（`advice`）均指向此页；推送不向助手开放。费用凡为估算一律标注；`last_error` 显示为代码对应的文字、原文（`bdi` 隔离）与常见代码的处理提示；收集的 K 线少于应有数时姿态注明。
- **回测 AI 参与块**：`web/workspace/report/advice.go:LoadAdviceReport`（仅常规文件、≤1 MiB、有 `mode`）使 `Service.Detail` 带 `advice` 字段；回测详情总览用 `web/ui/src/lib/results/AdviceBlock.svelte` 展示录制、覆盖、计数与 `ADVICE_*` 失真警告（`shadow`/`paper` 配置只有警告）。

#### 只读定时巡检

`web/inspect` 是独立巡检进程的实现，命令入口在 `cli/tool/inspect.go`；巡检不启动交易运行时。

- **目标与传输**：`banbot inspect --config <文件>` 按配置轮询固定节点及账户（1 至 16 个目标，未知配置键启动即失败）。它使用现有 JWT 和 `X-Account` 调用 `exec_status`、`remote_audit`、`log` 及可选的 `kline/series` GET。节点清单即白名单，HTTP 限字面回环 IP，远程使用 HTTPS，HTTP 客户端禁用代理和重定向。每目标使用独立环境变量（`token_env`）提供 JWT，批次串行执行并为每目标设置请求总超时。
- **规则**（发现码 `market_stale`、`strategy_stalled`、`reconciliation`、`circuit_breaker`、`order_pending`、`audit_dropped`、`log_unhealthy`、`data_gap`、`disk_low`、`node_unreachable`）：
  - 行情、策略、对账、熔断由执行快照判定。策略规则使用 `last_bar_ms`、`expected_bar_ms` 与节点的停滞状态。非终态订单以 `observed_at_ms` 近似订单年龄，超过 `order_age` 计为挂单。
  - 审计的 `dropped` 是节点进程累计计数。日志探针读取最多 4 KiB，只判断读取是否成功。
  - 时序探针针对显式配置的连续交易 K 线 SID、周期和回看根数，在可见性宽限（`lag`）之后检查已收盘的 UTC 时间槽，仅查询存量数据。
  - 磁盘探针仅支持同机字面回环节点显式配置的文件系统（`disk_path`），在 Linux、macOS 与 BSD 读取普通用户可用空间比例，其他平台不可用。
  - 缺少字段、读取失败和无法判定的信号列入 `unavailable`（证据不足），与 `findings` 分开；`exec_status` 不可达时记 `node_unreachable`，其余规则全部列为证据不足。
- **结果发布**：进程将每个账户的最新结果原子写到该节点的 `results_dir` 下，文件名为账户字符串的 SHA-256 十六进制值加 `.json`（`inspect.ResultFilename`）。启用 `BANBOT_INSPECT_RESULTS_DIR` 的实盘服务用 `GET /api/inspect_result?account=...`（`get_inspect_report`，`web/live/dashboard/inspect_api.go`，仅 REST）返回同账户报告，复用 JWT、账号角色与机器人账户校验；只接受不超过 1 MiB 的普通文件，账户不符或内容无效时按不可用处理。仪表盘 `/dash/inspect` 在当前节点显示最新报告；告警链接按来源 origin 和账户匹配浏览器已登记的节点。远程部署可用该节点可见的专用挂载目录共享快照。服务端结果接口只读。
- **告警与去重**：常驻模式可通过 `--services-config` 配置 RPC 企业微信或邮件会话。告警含节点、账户、UTC 快照时间、规则和回跳链接。每个节点和账户在 `results_dir` 下按组合摘要保存一个去重文件（`web/inspect/alert_state.go`），最多读取 4 KiB，仅记录已知规则的最近登记时间。每轮移除已恢复或达到 `repeat_after` 的记录，证据不足时保留尚未过期的记录。`silence_until` 前暂停该目标的投递。
- **持久化顺序**：去重记录经同目录临时文件同步后原子替换，再交给异步通知队列。重启时保留结果目录，单个目标由一个常驻进程写入。状态不可读、损坏或写入失败时，记录错误并暂停目标当轮告警，其余目标及快照继续处理。`--once` 只执行一批巡检并发布快照，不发通知。
- **模型摘要**：可选 `--summary-model` 需要所选模型的 `agent_share_trading_data: true`。模型只接收规则代码和计数，输出不参与规则或通知。摘要默认关闭，写入结果文件的 `summary` 字段；`GET /api/inspect_result` 返回前清空该字段。

#### 仪表盘重启配置

实现在 `web/live/safeguard/config_edit.go`（`ConfigEditOps`），三个接口的响应都禁止缓存。

- `GET /api/bot/config_edit` 读取 `display_timezone` 和 `show_lang_code` 的运行值。具有当前账户 `admin` 角色且账户可交易时，接口另返回已保存的覆盖值和文件名。逐字段的 `provenance` 区分默认通知语言、可识别的运行时区覆盖和缺少来源信息的启动值，并标明保存值缺失、匹配、有差异或不可读取。运行快照不保留配置文件的逐字段来源。设置页只展示白名单字段。
- 管理员提交 `POST /api/bot/config_edit_preview`，请求体为 `{"changes":{"display_timezone":"Asia/Shanghai"}}`。服务端只接受 IANA 时区（含 `UTC`、`Local`）和 `zh-CN`、`en-US` 两种通知语言，返回字段差异及绑定用户、账户和文件版本的 10 分钟预览 ID；没有实际差异时 400，同时有效的预览最多 128 个。
- `POST /api/bot/config_edit_apply` 接受 `preview_id` 与 `idempotency_key`，后者也可通过 `Idempotency-Key` 头发送。服务端使用共享原子配置写入边界，将白名单值和审计记录一并写入数据目录下按机器人与账户区分的 `ui-config-*.yml`。文件中的 `# config_edit` 注释记录操作者、账户、时间、字段及幂等键哈希。重复确认返回已提交结果，过期或基线变化返回冲突。
- 配置在操作员以页面展示的 `--config @ui-config-….yml` 作为最后一层配置重启机器人后生效。CLI `--tz` 优先于 YAML 展示时区。运行中的快照、启动源文件和浏览器时区偏好各自保留。

#### 订单详情与平仓预览

- 实盘机器人订单和时序回测订单详情共用生命周期表。实盘通过 `GET /api/bot/order_lifecycle?order_id=`（`get_order_lifecycle`，`cursor`/`limit` 翻页，缺省 50、上限 200）读取持久化事件，需由机器人只读打开对应账户的 execution SQLite 账本，不可用时 404。回测可从可选文件读取委托创建和成交事件，从分析页查看已采集的策略信号时间。其余信息来自订单快照，包括累计成交、止损止盈价格及退出标签。命令受理时刻单独展示，未记录的时间留空。已知时间可点击查看对应 K 线。
- 两处详情使用 `GET /api/kline/order_excursion`（`web/base/order_excursion.go`）读取本地已收盘行情，计算相对入场成交均价的无杠杆价格偏移。MAE 与 MFE 均为非负比例，使用仓位方向、完整持仓 K 线的最高最低价和两端成交均价；K 线网格按品种交易日历取（连续交易市场为对齐纪元的网格）。时间范围使用订单腿已记录的成交更新时间，部分成交历史可能只保留累计更新时间。行情缺口、无完整 K 线、无有效成交或超出 1,000 根上限时指标为空。
- 两处订单页按需计算已平仓交易诊断。回测使用 `/api/dev/bt_order_summary` 的当前筛选，实盘使用 `/api/bot/trade_summary`（`get_trade_diagnostics`，参数 `start_ms`/`end_ms`/`symbols`/`strategy`/`timeframe`/`side`/`enter_tag`/`exit_tag`，响应为裸对象）；匹配的已平仓订单超过 10,000 条时返回 `invalid_argument` 要求缩小范围。持仓时长取两条订单腿记录的成交时间差。回撤以累计已实现盈亏计量，同毫秒平仓先求和，按深度列出前十段及其恢复时刻。回测侧纳入盈亏计算的订单结算币种不同或未知时金额回撤为空；实盘侧按平仓时刻折算为基础货币（未记录结算币种的订单视为基础货币，与盈亏统计一致），缺汇率时金额回撤为空并在 `fx_unavailable` 列出币种。两种情况下持仓时长都可读取。实盘时序订单视图把品种的结算币种写入订单账本的 `Currency`。
- 实盘 `statistics` 的 `firstOdTs`/`lastOdTs` 是已入场订单中最早与最晚的入场时刻（秒），与订单查询顺序无关。
- 页面可见的错误信息不含 Go 调用栈：`op.Failure`（REST 错误体）与 `tasks.SafeText`（任务记录的失败信息）经 `fail.StripStack` 去掉 `errs.Error()` 附带的栈帧行，完整错误仍写日志。
- 实盘 `statistics` 的 `profitFactor` 是已平仓订单总盈利/总亏损；没有亏损时为 `null`（看板显示 ∞，无盈利单时显示 -），不以极小值代替分母。回测报告没有该指标。
- 交易所订单和持仓页签通过 `GET /api/bot/private_exchange_data` 检查 Hub 账户凭据范围。Hub 账户仅在 owner 读不了时显示凭据说明。
- 前端账户金额的小数位由结算币决定（`web/ui/src/lib/format.ts:moneyDigits`：法币与稳定币 2 位，其它币种如币本位的 BTC 8 位），用于 Dashboard 权益/盈亏/权益曲线与订单列表利润。
- `GET /api/bot/close_preview`（`get_close_preview`，`web/live/orders/order_api.go`）在 JWT 与账户鉴权下返回账户和影响项（`items`：`order_id`、`symbol`、`side`、`quantity`、`notional`、`pnl`、`currency`、`price_currency`、`quantity_unit`）。机器人订单使用 `source=bot&order_id=<ID|all>`，持仓使用 `source=position&symbol=<标的>&side=<long|short>&amount=<数量>` 或 `source=position&symbol=all`。机器人订单按已成交减已退出的数量和可用行情估算名义金额及未实现盈亏。交易所持仓将现有名义金额与未实现盈亏按平仓比例折算；数量超过现有持仓时 409，持仓归 execution 账户所有时拒绝并提示改平策略订单。缺少价格或必要字段时返回 `null`。反向（币本位）合约的名义与盈亏以结算币计（名义 = 张数×面值/价格，多头盈亏 = 张数×面值×(1/开仓均价 − 1/价格)，空头取负；面值取订单账本乘数，缺账本时取市场 `ContractSize`），`currency` 是名义与盈亏的币种（反向合约为结算币，正向与现货为计价币），`price_currency` 是价格的计价币，`quantity_unit` 是数量单位（基础币，合约张数/手数为 `contract`）；品种未知时三者省略。交易所持仓直接使用场所给出的结算币名义与盈亏。确认后仍由 `exit_order` 或 `close_exg_pos` 按执行时状态提交。

#### WebSocket Hub

`web/wshub` 是三个 WebSocket 的唯一实现：K 线（`/api/ws/ohlcv`，`base.WsHub`）、实盘仪表盘事件（`/api/bot/ws`，`common.Core.Events`）和开发端状态（`/api/dev/ws`，`devws.Feed.WsHub`）。

- **`Hub[K comparable]`**（`web/wshub/hub.go`）：持有客户端与按 `K` 键的订阅表（K 线用 `int32` sid，其余用 `string`）。`Admit`/`Serve` 接纳连接并启动该客户端独立的写协程；`Subscribe`/`Unsubscribe` 管理订阅，`Subscribed(key)` 供发布方在无人订阅时跳过组帧；`Publish(key, frame)` 对订阅者、`Broadcast(frame)` 对全部客户端、`Client.Send(frame)` 对单个客户端入队。帧在发布方只序列化一次，所有接收者共享同一份字节。
- **有界且不阻塞**：`Options` 的缺省值为每客户端队列 64 帧、单次写超时 5 秒、溢出容忍 10 秒。入队从不阻塞发布方：队满丢弃该客户端最旧的帧，其余客户端不受影响；队列持续溢出超过 10 秒或单次写失败（含超时）的客户端被断开并移出 Hub。`Close` 先拒绝新连接再关闭套接字，`Join` 等待写协程与 `Serve` 的处理函数。Hub 只面向 `Conn` 接口（`WriteText`、`Close`），`web/wshub/fiber.go` 的 `FiberConn` 适配 `gofiber/contrib/websocket`。由 `TestOfferDropsOldestAndReportsSlowAfterTimeout`、`TestSlowClientDoesNotAffectOthers`、`TestSlowClientIsDisconnectedAndPublishRaces`、`TestWriteErrorClosesOnlyThatClient` 覆盖。
- **生命周期约定**：fiber 在处理函数返回后回收 `*websocket.Conn`，之后任何读写都是数据竞争。因此 `Serve` 在处理函数返回后先 `Client.Close`（置关闭标志、移出订阅、`Conn.Close` 以截止时间打断阻塞的读写），再等待该客户端写协程退出才返回（`TestServeWaitsForWriterBeforeReturning`）；写协程取到帧后若客户端已关闭则不再写。`FiberConn`（`NewFiberConn`）在 `Close` 后拒绝新的写入，避免写入重设已被 `Close` 置为过期的写截止时间。所有 WebSocket 处理函数（K 线、仪表盘事件、开发端）都必须经 `Hub.Serve` 持有连接，处理函数内的控制帧（Ping/Close）只能由处理函数自身协程发送；这一条没有静态守卫，靠三处调用点遵守。
- **主题声明**（`web/wshub/topic.go`）：`wshub.Topic[M]{Name, Doc, Types}` 一次声明主题名与负载类型（`Types` 可替换嵌套类型的反射 schema），线上每帧为 `{"topic":<名>,"id"?:<请求 id>,"data":<M>}`。K 线 `series`（`base.SeriesTopic`，数据为 `{series,secs,upd}`）与 `error`（`base.ErrorTopic`）；仪表盘 `events`（`dashboard.TopicEvents`，负载 `DashboardEvent`）；开发端 `status`、`heavyPrg`、`btPrg`（`web/workspace/devws`）。`go generate ./web/opgen` 由 `base.WsTopics()`、`dev.WsTopics()`、`live.WsTopics()` 生成 `web/ui/src/lib/ws.gen.ts`（主题联合、负载类型、`DevFrame`/`LiveFrame` 判别联合），`TestGeneratedWsTypesAreCurrent` 对比已提交文件。
- **各端用法**：K 线客户端发 `{"action":"subscribe"|"unsubscribe","sid"|"symbol","market"}` 订阅 `series`，未知动作得到 `error` 帧；开发端所有客户端接收全部主题（`Broadcast`），发 `{"action":"status","id":…}` 得到带同一 `id` 的 `status` 帧；仪表盘事件按连接生成（订单/余额变动、周期快照），不使用订阅表，经该连接的 `Client.Send` 入队，Ping 仍直接写控制帧。

#### Web Operation 层与 OpenAPI

`web/op` 是 Web 接口的单一事实源。一个 `op.Operation[D, In, Out]{Meta, Handle(ctx, deps, In) (Out, error)}` 经 `Bind(deps)` 得到 `op.Op`（定义有误时 `Bind` 在启动与测试期 panic），再投影到各入口：

- **元数据 `op.Meta`**：`Name`（MCP 工具名与 OpenAPI `operationId`）、`Summary`、`Method`/`Path`（REST 绑定，缺省 GET，`Path` 为空即仅 MCP）、`Level`（`Read`/`Operate`/`Trade`，研究端为 `Read`/`Run`/`Edit`，顺序相同）、`Idempotent`、`Exposure`（`ExposeLocal`/`ExposeRemote` 与网关标记，缺省本地+远程 MCP）、`Paging{Max, Default}`、`MaxBytes`（MCP 结果上限，缺省 512KB）、`NoMCP`（仅 REST，不注册为 MCP 工具）、`NoStore`（响应带 `Cache-Control: no-store`，失败响应同样）。
- **输入结构体 tag**：`json`（MCP 参数与请求体字段名）、`query`（GET 查询名，可与 `json` 不同，如 `from` 对 `from_ms`）、`validate`（go-playground，另有自定义 `tf` 时间周期与 `symbol` 品种；`required`/`min`/`max`/`gte`/`lte`/`gt`/`lt`/`oneof` 同时写入 JSON Schema）、`jsonschema`（说明文字）。交叉字段规则实现 `Validate() error`，在 tag 校验之后运行。`Paging` 要求输入有 `limit` 整型字段（可内嵌 `op.PageIn{Cursor, Limit}`），为负或超过 `Max` 返回 `invalid_argument`（字段 `limit`），为 0 时取 `Default`；列表输出用 `op.Page[T]{items, next_cursor}`。
- **Fiber 适配器**：`op.Fiber(router, FiberOptions{Principal, Before}, ops...)` 为每个带 `Path` 的操作注册路由。每个请求依次解析主体、检查 `Principal.Level >= Meta.Level`、解码（GET/DELETE 读查询；其余只读 JSON 请求体，严格解码，未知字段 400，带查询串 400，声明了非 JSON 的 `Content-Type` 时 415）、校验、调用处理函数并编码。错误由适配器自己写成统一信封，嵌入到别的 Fiber 应用也一致。输出实现 `op.Reply`（`op.Stream`、`op.Document`）时由它自己写响应。
- **MCP 适配器**：`op.MCP(registry, ops...)` 以同一输入 schema 注册工具，参数走同一解码与校验路径，同一输入两个入口得到相同的 `code`/`field`/`message`（`TestValidationErrorsMatchAcrossHTTPAndMCP`、`TestMalformedBodyMatches`）；MCP 结果超过 `MaxBytes` 返回 `invalid_argument`。输出的 `next_cursor`（`op.Cursorer`）与任务号（`op.TaskRef`）写入结果的 `source`。`op.Tool` 声明仅 MCP、自行组织结果的工具（结果上限 8 MiB）。`op.WithAccount(ops...)` 要求主体带账户。
- **OpenAPI**：`op.OpenAPI(DocInfo, mounts...)` 由同一批 schema 生成 OpenAPI 3.1（JSON Schema 2020-12，`$defs` 提升为 `components.schemas`，每个操作带 `x-level`、`x-idempotent`、`x-exposure`，错误引用共享 `Error` schema；`Mount.Headers` 声明如 `X-Account` 的请求头）。没有 `Path` 的操作不进入文档。文档的获取地址与鉴权见下文 `/api/dev/openapi.json` 与 `/api/bot/openapi.json` 表，`TestDevOpenAPI`、`TestBotOpenAPI` 校验内容。
- **主体 `op.Principal`**：字段 `User`、`Actor`、`Account`、`Level`、`Roles`、`Verified`、`TokenExpiry`、`IP`、`Origin`、`SameOrigin`、`IdempotencyKey`（适配器从 `Idempotency-Key` 头填入）。REST 由 `FiberOptions.Principal` 解析：实盘在 `web/live/common` 有三种，`RequestPrincipal` 不校验账户，`AccountPrincipal` 复用 `WithStatusAccount` 校验 `X-Account`，`DashboardPrincipal` 在后者之上把等级置为最高并交由账户角色约束写操作；开发端用 `base.OwnerPrincipal`。MCP 由传输层写入请求上下文（键 `op.PrincipalKey`），实盘的 `access.McpIdentity(ctx)` 读取同一类型。`Principal.Can(account, level)` 判断等级与账户范围。
- **统一错误模型**：`mcp.ToolError`（别名 `op.APIError`）是各入口共用的错误：`Code`（`invalid_argument`、`unauthorized`、`forbidden`、`not_found`、`conflict`、`in_progress`、`rate_limited`、`unavailable`、`internal`）、`Field`、`Reason`（HTTP 中为 `message`）、可选 `Status` 与 `Details`。三张表各自唯一：
  - `mcp.StatusOfCode`：Code 到 HTTP 状态（400、401、403、404、`conflict`/`in_progress` 为 409、429、503，其余 500）。
  - `mcp.CodeOfErrs`：`errs.Code` 到 Code。`CodeParamInvalid`/`CodeParamRequired`/`CodeNotSupport`/`ErrBadConfig`/`Invalid*` 为 `invalid_argument`，`CodeDataNotFound`/`CodeOrderNotFound` 为 `not_found`，`CodeUnauthorized` 为 `unauthorized`，`CodeForbidden` 为 `forbidden`，`CodeRateLimit` 为 `rate_limited`，`CodeDuplicateRequest` 为 `conflict`，`CodeTimeout`/`CodeCancel`/`CodeSystemBusy`/`CodeShutdown` 为 `unavailable`，其余默认 `internal`。
  - `mcp.CodeOfStatus`：处理 `*fiber.Error` 的状态码。
  `op.ErrHandler`（开发端与实盘共用）输出 `{"error":{"code","field","message","details"?}}`，`RetryAfterMS` 非零时设置 `Retry-After`；MCP 回复仍用 `{error:{code,stage,field,reason,retryable,retry_after_ms}}`，内部错误的细节只在 HTTP 保留。
- **网关暴露**：转发白名单没有手写名单。网关自己的工具注册声明 `ExposeGateway`（账户读）、`ExposeGatewayWrite`（审批请求）、`ExposeGatewayApprovalRead`（读取自己的审批，任一写授权即可）与 `ExposeGatewayOperate`（operate 级令牌可转发的写），`gateway.NewContract()` 从中得到 `AccountReads()`、`WriteActions()`、`OperateActions()`、`IsWriteAction` 等查询，配对令牌、令牌文件校验和节点 hello 都用它。机器人侧的操作在自己的 `Meta.Exposure` 声明相同标记，`LiveMCPRegistry` 启动时用 `checkGatewayContract` 比对：网关要求的读缺失或双方不一致会 panic；写工具依赖配置，可缺失但不得标记不一致。`TestGatewayContractToolsAreRegisteredAtTheRightLevel` 与 gateway 包的 `TestContractComesFromRegistrations` 检查工具已注册、读为 `Read` 级、写至少 `Operate` 级。网关 `list_orders` 的翻页与机器人一致：`source.next_cursor` 作为 `cursor` 传回。
- **TypeScript**：`web/opgen` 是生成命令，`go generate ./web/opgen`（即 `go run . -out ../ui/src/lib/api.gen.ts -ws-out ../ui/src/lib/ws.gen.ts`）由 `dev.OpMounts()` 与 `live.OpMounts()` 生成 `web/ui/src/lib/api.gen.ts`（每个 REST 操作的 `<Dev|Live><Name>Input/Output` 类型、`devOperations`/`liveOperations` 表，含方法、路径与等级），同时生成上节的 `ws.gen.ts`。REST 输入字段使用 query 名（GET/DELETE）或 JSON 名（其他）。修改操作后必须重新生成：`TestGeneratedTypesAreCurrent` 对比已提交文件，`TestRenderIsDeterministic` 保证输出稳定。
- **配对服务 `web/connect`**：开发端与实盘共用的配对码与 API Key 服务 `connect.Service`（懒开 `<数据目录>/mcp/tokens.json` 令牌库；`Code`/`Tokens`/`Revoke`/`Redeem`、`TokenVerifier`、`WithExchange`），失败统一转成 `mcp.ToolError`。由谁可以调用由各服务器决定：实盘路由见下表的 `connect/*` 行，协议见「一键连接（配对码与令牌）」。

**统一游标分页**：所有列表操作声明 `Meta.Paging{Max, Default}`，输入内嵌 `op.PageIn{cursor, limit}`，输出为 `op.Page[T]{items, next_cursor}`（可再带 `total` 等字段）。游标是不透明字符串；位置游标由 `op.IntCursor`（十进制偏移或 ID 的 base64url）生成，`op.ParseIntCursor` 解码，`op.NewPage` 按 `limit+1` 探测下一页。MCP 适配器把 `next_cursor` 复制到结果的 `source.next_cursor`。已按此分页的开发端操作：`symbols`（≤ 5000）、`symbol_gaps`（≤ 1000）、`series_ranges`/`get_data_coverage`（≤ 500）、`data_audit_reports`（≤ 512）、`factor_research/artifact`（≤ 25）。

**开发 Web 包布局（`web/dev/`）**：`web/dev` 只做路由、鉴权与错误映射，业务在 `web/workspace/*`。

- **`common.Core`**：全部领域共用的服务：数据运行时 `Data`、路径、SQLite 注册表、调度器 `Sched`、状态与 WebSocket 广播、报告服务、`McpWrites` 幂等、构建/维护准入 `Admit`/`ClaimMaintenance`、任务中心查询与 MCP 任务视图辅助。
- **领域包**：各有 `Handlers{*common.Core, 同级依赖}`。包间导入（`go list`）：`data`、`backtest` 只依赖 `common`；`editor` 依赖 `data`；`research` 依赖 `backtest`；`tasks` 依赖 `data`、`editor`；`deploy` 依赖 `backtest`、`editor`、`research`；`common` 不依赖任何同级包。

  | 包 | 内容 |
  | --- | --- |
  | `web/dev/data` | 品种/序列/诊断/下载与维护工具/命令面板与 MCP K 线数据工具 |
  | `web/dev/editor` | 策略编辑、构建、脚本运行与 MCP 脚本工具 |
  | `web/dev/backtest` | 回测提交、调度器、报告与 artifact、对比与复现、MCP 回测工具与任务状态 |
  | `web/dev/research` | 优化、草稿、研究工作流与因子研究 |
  | `web/dev/tasks` | 统一任务中心 |
  | `web/dev/deploy` | 托管模拟盘、部署包、配置向导、连接令牌 |

- **任务视图**：回测任务视图由 `backtest.New` 安装到 `Core.LoadTaskView`，`data` 的下载工具经它渲染任务状态（避免 `data → backtest` 依赖）。
- **根包 `dev`**：`DevServer` 的 `RegAPI`、`MCPRegistry`，`OpMounts` 汇总与对外别名（`BacktestInspection` 等）。
- **适配共享件**（不导入 `web/dev`）：回测报告/文件/artifact 操作表在 `workspace/btops`；错误映射、操作辅助（`Bind`/`WsBind`/`ReadMeta`/`WriteMeta`）、MCP 参数/幂等/资源/提示词、命令行与 MCP 监听在 `workspace/devapi`；开发端 WebSocket 在 `workspace/devws`；诊断守卫在 `workspace/httpguard`。`dev/common.Core` 与各领域 `Handlers` 只做依赖装配与单行委托。开发端 MCP 提示词是 `web/workspace/devapi/prompts/*.md` 的嵌入文件，经 `mcp.RegisterPromptFile` 注册。
- **尺寸约束**：`web/dev` 全树非测试代码 ≤5000 行（当前约 4000），每包 ≤1000 行；`web/live` 每包 ≤3000 行（`internal/archtest/web_size_test.go` 的 `TestWebAdapterPackagesStaySmall`）。`web/workspace` 没有行数上限。
- **主体**：所有 dev 路由经 `op.Fiber` 且以 `base.OwnerPrincipal` 解析主体（`op.Fiber` 对未给 `Principal` 的 >Read 操作在挂载时 panic）。

**工作区包（`web/workspace/`）**：开发端业务与适配共享件，依赖显式传入，都不导入 `web/dev`。其中 `editor`、`fail`、`pkg`、`runcfg`、`setup`、`task` 的依赖闭包里没有 Fiber、`web/op` 和 `web/mcp`，`access` 只带 `web/mcp`；其余包经 `web/base` 或 `web/op` 间接带入 Fiber（`btops`、`data`、`deploy`、`devapi`、`httpguard`、`research`、`scriptrun` 直接导入）。

| 包 | 职责 |
| --- | --- |
| `web/workspace/access` | 研究 API 密钥服务（一次性配对码、密钥列表与吊销），仅界面使用 |
| `web/workspace/artifact` | 回测 artifact：批量/参数网格提交、重跑与受限读取器 |
| `web/workspace/btops` | 回测报告、文件/流式回复与 MCP artifact 工具的操作表 |
| `web/workspace/confirm` | 研究端破坏性工具调用的待批准项 |
| `web/workspace/data` | 存储数据服务：审计报告、序列诊断与读取、下载规则、命令面板、数据工具校验 |
| `web/workspace/deploy` | 托管模拟盘部署：运行器、预览与转实盘检查 |
| `web/workspace/devapi` | 统一错误映射、操作辅助、MCP 参数与幂等日志、MCP 资源与提示词、命令行参数与 MCP 监听 |
| `web/workspace/devws` | 开发端 WebSocket 主题、构建状态与读循环 |
| `web/workspace/editor` | 策略工程的文件侧：文本读写、文件操作与路径守卫、文件树、模板与脚手架、交叉编译 |
| `web/workspace/fail` | 各包共用的无传输层错误 |
| `web/workspace/httpguard` | 高级数据诊断的严格查询、请求体上限与同源守卫 |
| `web/workspace/optimize` | 优化请求校验与结果读取 |
| `web/workspace/pkg` | 实盘部署包构建 |
| `web/workspace/report` | 回测报告读取器：目录布局、列表/详情/订单、统一报告、日志、对比、网格 |
| `web/workspace/research` | 因子与研究服务：草稿、因子研究任务、研究 run、覆盖与基准 |
| `web/workspace/runcfg` | 回测请求的配置快照与必填项校验 |
| `web/workspace/scriptrun` | 脚本运行任务与结果分页 |
| `web/workspace/setup` | 工作区配置：YAML 节点编辑、配置草稿与表单字段、连接探测、首检状态 |
| `web/workspace/strategy` | 已注册策略的参数声明读取 |
| `web/workspace/symbols` | 已存储品种的覆盖、缺口与 OHLCV 视图 |
| `web/workspace/task` | 任务状态生命周期、参数规则、日志、报告路径与任务中心列表 |
| `web/workspace/task/sched` | 回测调度器、优化派发、执行租约、启动恢复、回测提交与数据维护运行 |

各包要点：

- **`workspace/deploy`**：`Manager` 运行器（子进程、私有配置/资产/日志/租约、运行记录与恢复）；`Paper` 服务（预览配置生成与检查、预览存储、启动/停止、转实盘配置差异）；`LocalRequest` 判断部署路由请求（仅回环、同源、写请求仅小 JSON；`Allow()` 返回拒绝状态码，只读取适配层传入的请求事实）；`Summary` 是 Agent 可见的运行视图。
- **`workspace/setup`**：YAML 节点编辑、多层配置草稿与表单字段、连接探测、首检状态；表单字段类型来自配置键的 struct tag（`config.LookupField`）。
- **`workspace/pkg`**：配置脱敏生成、zip 组装、后台构建任务。
- **`workspace/editor`**：`Project`（工程根）、`ParsePath`（把 `$`/`@` 与相对路径限定在工程或数据目录并排除私有目录）、`ReadText`/`WriteText`（带修订摘要的文本读写）、`FileOp`（文件操作与符号链接/私有目录守卫）、`Tree`（文件树）、`SourcePath`（把 MCP 工具路径限定在工程内并解析符号链接）、`GoBuild`（交叉编译）、`NewStrategy` 与 `WriteAgentScaffold`（策略模板和 Agent 脚手架）。失败为带 HTTP 状态的 `*editor.Error`，`mcp.Classify` 按其 `HTTPStatus()` 归类；路径包含判断复用 `workspace/task.PathWithin`。 `WriteText` 对 YAML 配置走 `config.WriteConfigAtomic`（留下跨进程锁文件 `<path>.migration.lock`），对策略源码等其他文件走 `config.WriteSourceAtomic`（同样的过期字节校验与原子替换，不建锁文件）。
- **`workspace/runcfg`**：`Prepare` 把一次 Web 回测请求的配置输入快照到私有临时目录（高级路径按原文件基准改写为绝对路径），`ValidateTimeSeries` 校验时序回测必填项。
- **`workspace/strategy`**：`Describe` 读取已注册策略的参数声明。
- **`workspace/symbols`**：`ReadDetail`（覆盖区间与复权因子）、`ReadGaps`（缺口）、`ReadBars`（OHLCV 行）、`Connect`（绑定品种目录的存储会话）。
- **`web/connect`**（不在 `web/workspace` 下）：`Service.TokenVerifier`/`WithExchange` 给 MCP HTTP 监听接入研究 API 密钥与配对兑换。
- **`workspace/report`**：回测日志分页与回放时刻识别（`ReadLogPage`、`ReplayTime`）和日志子串搜索 `SearchLog`，同时是回测报告读取器：`Layout`（任务路径与报告目录解析、`os.Root` 受限文件读取）、`Service`（经 `Deps` 注入任务查询、数据源与品种视图：列表、详情、订单分页与汇总、配置与策略快照、对比、权益曲线、HTML 页与合并资产页）、统一报告 `run.json`（`Unified`）与因子时间线、订单生命周期、信号、日志、卡片曲线，以及网格展开（`ExpandGrid`/`GridYAML`/`GridLimit`）与批次标记（`BatchInfo`）；`Layout` 的路径解析转调 `workspace/task` 的报告路径约束；读取器返回 `ErrNotFound`/`ErrCancelled`/`ErrUnavailable`/`ErrConflict`/`ErrUnprocessable`/`*ArgError`，由 `devapi.ReportErr` 映射为 404/409/503/409/422/400；`Delete`/`TaskOptions`/`DisplayLocation` 负责报告删除、任务筛选项与显示时区；`Layout.Determinism` 比对两个已完成回测的报告目录。
- **`workspace/artifact`**：回测 artifact 的全部业务：`Store`（显式 `Deps`：数据库连接、输出目录、任务目录解析、配置装载、幂等凭据 `Ticket`、调度通知）负责 `SubmitBatch`（批量与参数网格，单事务写入全部任务行与幂等回执后才通知调度）、`Rerun`（按已保存配置重跑）、`ReadBatch`，以及受 `os.Root` 约束并拒绝符号链接的读取器（`ReadConfig`、`ConfigSnapshot` 脱敏、`ReportSnapshot`、`OrderEvents`、`OpenFactorEvents`、`FactorTimeline`）；参数网格与统一报告复用 `workspace/report`；`ValidateConfigs`/`ValidateRuns` 校验内联 YAML；错误为带 `Kind` 的 `*artifact.Error`，由 `web/dev` 映射为 `APIError`。
- **`workspace/task`**：任务状态生命周期（`StatusCancelled`、`StatusInterrupted`、`Lifecycle`）、模式常量（`ModeBacktest` 等、`CenterMode`）、日志脱敏与读取（`SafeText`、`LogTail`、`ReadLog`、`ResearchLog`、`RecordFailureLog`）、失败摘要；任务参数（`BacktestArgs`、`RerunArgs`、`OptimizeArgs`、`OptimizeRunArgs`，一律 `--flag` 形式；`workspace/report.BacktestArgs` 只在其上追加因子引擎的 `/run` 输出目录，不另建拼装逻辑）与旧行迁移（`NormalizeArgs`、`MigrateLegacyArgs`，幂等）；报告路径约束（`ResolveReportRoot`、`BaseDir`、`ReportDirs`、`PathWithin`）；报告发现与回写（`CollectResults`、`CollectTask`、`CollectSeparate`）；任务状态触发器与读取（`EnsureStatusLog`、`LoadStatus`、`WaitStatus`）；任务中心列表（`ListCenter`、`Row`）；幂等提交键存储（`Submission`）；构建任务记录与产物校验（`BuildInfo`）；数据维护任务详情（`Maintenance`、`MaintenanceFailure`）。
- **`workspace/task/sched`**：回测调度器（`Scheduler`：队列、最多 3 个并发回测、进度节流写库、结果收集、取消与强杀宽限 `CancelGrace`；`Executor` 接口承载进程内执行，`Deps.Executor` 为空时每个回测一个子进程，执行器返回 `ErrNotInProcess` 时回退到子进程）、优化派发与启动（`StartOptimize`、`EnqueueOptimize`、`OptimizeLaunch`）、执行租约（`Lease`，数据目录 `.dev-task-executions` 下的 flock/句柄继承文件锁，跨平台）与启动恢复（`Recover`：先迁移旧参数，再把执行者已不存在的 running 行标为 interrupted，仍被子进程持锁的行后台复查；无主的排队回测重新入队）。另含回测提交（`SubmitBacktest`：快照内联配置、按配置哈希分配输出目录、`backup` 归档旧报告、单事务写行与幂等回执后入队；`SubmitReruns`：批量/重跑单事务写入）与数据维护运行（`TrackMaintenance`/`MaintenanceRun`：下载/导入任务的阶段、进度、记录数与终态写库，`CancelMaintenance`/`CanCancelMaintenance`）。失败以 `*Fault`（`ErrNotFound`/`ErrConflict`/`ErrInvalid`/`ErrBusy`/`ErrUnavailable`）返回，由适配层映射状态码。`Deps` 含上下文、WaitGroup、任务库连接、日志、目录、配置快照与装载函数（`PrepareConfigs`/`LoadSpec`）、进度推送、报告读取器与 info 装饰函数。
- **`workspace/optimize`**：优化请求校验为启动计划（`PrepareLaunch`）、试验与窗口结果读取（`ReadResults`、`ReadDetail`）；只经 `opt` 的公开 API。
- **`workspace/scriptrun`**：脚本运行任务：`Runner`（`Submit` 幂等入队与异步执行、`Status`、`Cancel`、`Result`、`CanCancel`）与落盘结果分页（`WriteResult`、`ReadPage`、`ViewOf`）。
- **`workspace/data`**（包名 `data`，导入时别名 `wdata`）：存储数据服务，依赖显式传入的 `*data.RuntimeDeps`。`AuditReader`（数据审计报告的目录、大小与并发上限）、`SourceCapabilities`/`SeriesDiagnostics`（数据源能力与单序列 schema、覆盖、值）、`PreviewDerived`（派生序列声明的编译与绑定预览）、`PlanDownload` 与 `DownloadAvailable` 等下载规则、`SeriesInfo`/`SeriesSchema`/`QuerySeries`（MCP 序列读取，分页游标为末行时间）、`Palette`（命令面板检索）、`CheckTool`/`ToolPlan`/`ToolProgress`/`ToolFolder`（数据工具参数校验、计划文本、进度阶段、数据目录内的导出导入文件夹）、`AuditReader.ListFrom`/`ReadReport`/`AuditFailure`（审计报告分页与状态映射）、`PreviewDerivedFields`。`web/dev/data/ops_diag.go` 把它们挂成操作并映射错误（`devapi.WsBind` 统一把工作区错误映射为 API 错误），任务表与调度（`StartTool` 的任务登记、`submitSeriesDownload`）留在 `web/dev/data`。
- **`workspace/research`**：因子与研究服务。`ValidateExpression`/`EditDraft`/`EditParams`（因子表达式校验与 YAML 草稿编辑，只返回文本）、`FactorJobs`（因子研究子进程任务：一次一个、32 个任务目录上限、结果分页，依赖 `FactorDeps` 注入数据目录、后台工作登记与进程组配置）、`Space`/`WithRun`/`SelectProtocol`（研究 run 目录边界、工作区校验与协议选择）、`Workflow`（研究 MCP 工具的参数类型 `RunArgs`/`InitArgs`/`StageArgs`/… 与 `Init`/`Stage`/`Advance`/`Audit` 等流程；`Backtests` 把服务端回测任务适配为研究后端）、`DraftSecrets`/`RedactOptimize`/`RestoreOptimize`/`Evidence`/`DraftConfigPaths`/`DraftSource`（回测与优化草稿的凭据脱敏、占位符还原与来源标识；还原只接受同源请求，缓存一小时、最多 64 项）、`ParamsArgs.Check`/`CheckJobID`（因子参数与任务 ID 校验）、`BarSource`（审计用执行 K 线）、`OptimizeDraft`/`DataDraft`/`TrialDraft`（回测与优化草稿的 YAML 变换）、`BacktestCoverage`/`CoverageGaps`、`Benchmark`/`HoldBenchmark`、`WithRuntime`（研究运行元数据；配置与输入指纹使用 `workspace/report` 的 `ConfigFingerprint`/`InputFingerprint`）。
- **`workspace/fail`**：工作区服务的单一错误词汇：`*fail.Error` 带 `Kind`（invalid/not_found/unavailable/conflict/busy/forbidden/failed）、`Stage`、`Field`、`Reason`，可带显式 HTTP 状态（`New`/`WithStatus`）与表单字段原因（`WithFields`）。`devapi.WorkspaceError`（`web/workspace/devapi/errors.go`）是唯一映射：有显式状态按状态（REST 保留状态、表单字段进 `details`），否则按 `Kind` 映射为 `mcp.ToolError`；`workspace/fail` 自身不导入 Fiber 或 MCP。

**作为操作挂载的开发端路由**：`/api/kline` 的 `hist`、`symbols`、`data_sources`、`series`、`all_inds`、`calc_ind`；开发端 `symbol_info`、`symbol_gaps`、`symbol_data`、`strategy_catalog`、`series_ranges`、`palette`、`script/{list,history,runs,get,run,confirm_preview,activate,rollback,disable}`、`data_source_capabilities`、`data_series_diagnostics`、`connect/{code,tokens,revoke}`、`confirms`、`confirms/decide`。

- **回测域**（`web/dev/backtest/ops_bt.go`、`web/dev/research/ops_optimize.go`、`web/dev/tasks/ops_tasks.go`）的全部路由：`bt_tasks`、`bt_options`、`bt_detail`、`bt_orders`、`bt_order_summary`、`bt_config`、`bt_strat_tree`、`bt_strat_text`、`bt_order_lifecycle`、`bt_logs`、`bt_signals`、`logs`、`update_note`、`del_bt_reports`、`backtest_preflight`、`run_backtest`、`backtest_snapshot`、`cancel_backtest`、`rerun_backtest`、`run_backtest_grid`、`backtest_batch`、`compare_metrics`、`compare_backtest_results`、`bt_benchmark`、`bt_research_curve`、`bt_factor_timeline`、`bt_data_draft`、`bt_optimize_draft`、`opt_*`、`run_optimize`、`cancel_optimize`、`download_task` 与任务中心。
- **界面与 MCP**：仅界面使用的路由声明 `NoMCP`，同名 MCP 工具（`list_backtests`、`get_backtest_summary` 等）经 `op.RegisterTool`/`op.Tool` 注册为只含 MCP 的操作，沿用 `mcp.Source` 报告任务与游标。
- **流式响应**：返回 `op.Reply`：`bt_html` 与 `compare_assets` 返回供界面按 URL 嵌入框架的 HTML 页，`download` 返回二进制附件（`btops.Host.FileOps`，经 `Handlers.ReportFileOps` 挂载），文件仅经 `Layout.OpenReportFile`/`OpenWorkspaceFile` 读取（拒绝链接与非常规文件）。
- **回测分页游标**：`bt_orders`（同时是只读 MCP 工具 `get_backtest_orders`；游标是排序后行的偏移，回包另有 `total`，页码表格用 `offsetCursor((page-1)*limit)` 跳页，`limit` 上限 1000）与 `bt_signals`（游标是信号文件字节偏移）同样使用 `op.PageIn`/`op.Page`。`bt_factor_timeline`、`get_backtest_factor_timeline` 与 `get_backtest_order_lifecycle` 使用决策或事件偏移游标；`get_optimize_trials`（REST `opt_trials`）的试验与滚动窗口两个列表共用一个复合游标（base64url 的 `{t,w}`）和同一个 `limit`（≤ 500，默认 100），任一列表未读完即返回 `next_cursor`。`search_backtest_logs` 的 `limit` 是每页扫描的字节窗口（≤ 32768，默认 8192）。
- **响应约定**：操作返回裸输出对象，纯写入返回 `{ok:true}`（`op.Ack`）；前端经 `withData`（`web/ui/src/lib/netio.ts`）把裸对象读成 `data`。
- **`op.Tool`**：MCP 专用工具的过渡写法，保持 `mcp.Register` 签名，输入 schema、严格解码与权限由操作层提供，结果原样传递；新接口应写成带 `In`/`Out` 结构体的 `op.Operation`。
- **数据与研究 MCP 工具**：`get_series_schema`、`query_series`（`Paging` ≤ 998，超出报 `invalid_argument`）、`submit_data_download`、`run_data_maintenance`、全部 `research_*` 与 `get_strategy_research_guide` 都是带 `validate` 标签与类型化输出的 `op.Operation`（`web/dev/data/mcp_data*.go`、`web/dev/research/mcp_research_tasks.go`、`web/workspace/devapi/resources.go`）。`research_*` 经 `runOp` 打开并关闭 run，run 目录按 `Space.RunPath` 限定在项目上级目录或 `--research-root` 下。

**开发端手写的 Fiber 路由**：都经与操作路由相同的鉴权（`base.BasicAuth`/`base.LoopbackOnly`）与 `base.SameOriginWrites` 同源中间件，各自原因：`/ws` 与 `/api/ws`（WebSocket）、`/api/kline` 的 CSV 上传（multipart）、Agent 对话（`agent.Server.Mount`，SSE 流式，另挂 `devapi.AgentLocalGuard` 做回环与来源检查）。`bt_html`、`download`、`compare_assets`、`task_artifact` 与部署包下载返回 `op.Reply`，属于操作。MCP HTTP 与 stdio 传输由 `web/mcp` 提供。

**作为操作挂载的实盘端路由**（与 MCP 工具同一定义）：

- **共享与连接**：`/api/kline/*` 同上；实盘 `/api/bot` 的 `version`、`risk_summary`、`palette`、`script/{list,history,runs,get}`、`agent/order`、`kline/{data_sources,series}`、`connect/{code,tokens,revoke}`。
- **账户读写**：`bot_info`、`balance`、`account_snapshot`、`stg_jobs`、`today_num`、`statistics`、`task_pairs`、`group_sta`、`performance`、`equity_curve`、`strategy_equity`、`orders`、`exchange_orders`、`exchange_positions`、`incomes`、`close_preview`、`trade_summary`、`refused_entries`、`exec_status`、`hub_diagnostics`、`lifecycle`、`exs_map`、`private_exchange_data`、`order_detail`、`order_lifecycle`、`factor_state`、`remote_audit`、`log`、`ops`、`order_halt`、`kill_switch`（`get_kill_switch_status`/`update_kill_switch`）、`approvals`、`approval`、`approval/{approve,reject,verify}`、`approval_rules`、`script_approvals*`、`script_preauth*`、`force_enter`、`set_job_params`、`set_job_enabled`、`set_entry_pause`（`remote_*`，管理员角色，先于输入解码判定）、`config`（YAML 文本为 `{yaml}`）、`config_edit*`、`settings_notifications*`、`refresh_wallet`、`calc_profits`、`exit_order`、`close_exg_pos`、`delay_entry`、`start_trade_download`、`trade_download`。
- **公开路由**：`/api/connect/exchange`、`/api/ping`、`/api/auth_options`、`/api/captcha_challenge`、`/api/login`（`Access.PublicOps`，经 `RequestPrincipal`，限速错误携带 `Retry-After`，应答 `Cache-Control: no-store`）及 `/api/inspect_result`（`get_inspect_report`，查询串 `account` 决定账户，Agent 的 `get_inspect_result` 只报告发现代码与计数）。
- **仅 MCP 的操作**（无路径）：`get_config`、`query_series`、`get_kill_switch`、`trip_kill_switch`、`get_inspect_result`，以及审批写工具与 `get_operation`、`list_operations`（见「实盘审批包」）。
- **通用约束**：`Meta.NoStore` 的路由在成功与失败应答上都带 `Cache-Control: no-store`。写路由不接受查询串，带请求体时声明的 `Content-Type` 必须是 JSON（415），`Principal.IdempotencyKey` 承载 `Idempotency-Key` 头。
- **手写路由及原因**：`POST /api/strat_call`（请求体是策略自定义的自由 JSON，经 `OnPostApi` 回调，自带限速与令牌校验；回调得到的调用方记录是 `strat.ApiCaller`：用户名与调用方在所传 job 的账户上的角色，令牌、客户端地址与其他账户的角色留在 web 层）、`/api/bot/ws` 与 `/api/ws` 的 WebSocket、`/api/mcp`（MCP HTTP 传输，`mcpTokenAuth` 先认 API 密钥再回落 JWT）、网关读取与网关链路（协议端点）、Agent 对话（SSE 流）、`openapi.json`（返回预生成文档，经账户状态鉴权）；它们与操作路由共用 JWT 鉴权和账户检查。

| 获取文档 | 鉴权 | 内容 |
| --- | --- | --- |
| `/api/dev/openapi.json` | 继承开发 WebUI 的 Basic Auth。启用 `--password` 时用户名为 `banbot`。未配置密码时限本机回环监听。 | `/api/dev/*` 与 `/api/kline/*` 的全部带路径操作 |
| `/api/bot/openapi.json` | `X-Authorization: Bearer <JWT>`、用户 IP 规则和 `X-Account`。账户须在用户角色内，并符合当前机器人账户绑定。 | `/api/bot/*`、`/api/bot/kline/*`、`/api/kline/*` 与 `/api/connect/exchange` 的全部带路径操作；账户相关操作声明必填的 `X-Account` 请求头，`version` 只校验 JWT 和 IP |

文档为 OpenAPI 3.1.0，`info.version` 与 BanBot 发行版本独立（当前 `2.0.0`）。文档在服务启动时由已挂载的操作生成，路由与文档不会漂移；测试核对每个带路径的操作都在文档中、文档中的路由都已挂载，并用输出 schema 校验真实响应。

- `GET /api/bot/palette?q=` 校验 JWT、`X-Account` 和节点账户边界，从该账户的主策略任务快照查找策略任务及其标的，并返回该账户的入口。单次最多 24 条。响应带 `Cache-Control: no-store`，同时返回日志、配置、流水和工具的页面能力标记。模拟实盘与需要 Hub 私有凭据的节点隐藏流水及工具入口。

#### 路由鉴权审计表

默认拒绝由三层保证，新增路由无法绕过：

1. 鉴权中间件：实盘为 JWT `AuthMiddleware`；开发端为 `base.NewGuardedApp`，设置密码时 Basic Auth 加全局同源写检查，无密码时只服务回环主机名并同样检查同源写。
2. `op.Fiber` 适配器：检查 `Principal.Level >= Meta.Level`；`FiberOptions.Principal` 为 nil 时只允许 `Read` 级操作，否则挂载时 panic（`TestFiberRefusesWriteOperationWithoutPrincipal`）。
3. 账户归属（`common.WrapAccount`、`AccountPrincipal`）：`X-Account` 必须在登录的 `acc_roles` 内且为本机器人服务的账户；未经过鉴权中间件的请求没有授权表，一律拒绝，只有 `live.RegisterBotAPI` 挂载的委托路由例外。

流式回复（报告页、文件下载）实现 `op.Reply`，由适配器在等级检查、解码与校验通过后写出，因此与 JSON 路由同样受保护（`TestReplyRoutesAreCheckedByTheAdapter`）。

实盘 `/api` 路由（`web/live/route_audit_test.go` 的 `liveRouteTable` 是权威清单，`TestLiveRoutesAreClassified` 要求每条已注册路由都有分级且清单不含未注册路由，`TestLiveRoutesRefuseUnauthenticatedForeignAndUnderprivileged` 逐路由断言）：

| 分级 | 路由 | 等级 / 账户检查 | 断言 |
| --- | --- | --- | --- |
| public | `GET /ping`、`/auth_options`、`/captcha_challenge`；`POST /login`、`/strat_call`、`/connect/exchange` | 无登录；路由自己验凭据（用户名密码加登录锁定与验证码、API 密码加 `strat_call` 限流与写角色、一次性配对码） | 不得返回 401 |
| user | `/kline/*`（`all_inds`、`calc_ind`、`csv/list`、`csv/data`、`data_sources`、`hist`、`order_excursion`、`series`、`symbols`）、`/ws/ohlcv`、`/bot/version`、`/bot/connect/tokens`、`/bot/connect/revoke` | 需要登录，不绑定账户（行情数据；令牌只列出/撤销当前用户自己创建的）。`api_server.allow_unauthenticated_chart_api` 打开时仅 `/kline/*` 与 `/ws/ohlcv` 免登录 | 无令牌或未知用户 401 | `csv/data` 要求 `tf_secs` 为正且不超过 366 天、`end_ms` 大于 `start_ms`（范围内没有数据行时同样校验，不返回空结果），单次最多 500000 个周期。
| user-write | `POST /kline/csv/upload` | 登录且需要任一账户的 `operate`/`trade`/`admin` 角色（`requireAnyWriteRole`）；即使图表读取免登录，上传仍需登录 | 只读角色 403（`TestLiveCSVUploadNeedsWriteRole`） |
| account | 全部 `GET /bot/*`（余额、订单、统计、收益、日志、配置、审批/脚本只读、`ws` 等）、`GET /inspect_result?account=`、`POST /bot/agent/model_test` | 登录且 `X-Account`（`inspect_result` 用查询 `account`）在 `acc_roles` 内、属于本机器人；读类操作 `Level: Read`，仪表盘主体等级为最高 | 无令牌 401、无授权账户 403、缺 `X-Account` 为 4xx |
| account-write | `calc_profits`、`close_exg_pos`、`delay_entry`、`exit_order`（`trade`）；`refresh_wallet`、`start_trade_download`（`operate`）；`set_position_mode`（`admin`，`POST /position_mode`，另有只读 `get_position_mode`，仅看板路由不是 MCP 工具）；`open_gate`（`operate` 或 `trade`）；`force_enter`、`set_entry_pause`、`set_job_enabled`、`set_job_params`（仅 `admin`）；`advice/posture`（`admin`，仅 `dry_run`，见「AI 决策接口」） | 前三组经 `AccountWriteOp`/`AccountWriteOpAny`：要求该角色或 `admin`；最后一组经 `adminOnly`。都在解码输入之前检查 | 只读角色 403（含无授权账户 403） |
| account-self | `kill_switch`、`order_halt`、`risk_freeze`、`config_edit_preview/apply`、`approval/{approve,reject,verify}`、`script_approvals/*`、`script_preauth*`、`settings_notifications_test`、`connect/code`、`agent/chat`、`agent/ui_result`、`/mcp` | 账户归属由适配器检查；角色在处理函数内判定（管理员加密码、写角色，或 MCP 令牌等级与 Agent 的 MCP 等级封顶），各自的专项测试（`approval_api_test`、`script_preauth_api_test`、`order_halt_api_test`、`config_edit_test`、`connect_api_test`、`agent_api_test`、`mcp_*_test`）覆盖角色拒绝 | 无令牌 401、无授权账户 403 |

开发 `/api/dev` 路由只有一个信任等级（机器所有者）：每个请求先过 `NewGuardedApp`（设置密码时全部要 Basic Auth，无密码时仅回环主机名，且带 `Authorization` 头的请求一律 401；写请求与 WebSocket 升级强制同源），再由 `op.Fiber` 以 `base.OwnerPrincipal` 解析。`web/dev/route_audit_test.go` 遍历 `RegAPI` 注册的全部路由：`TestDevRoutesRequireAuthenticationAndSameOriginWrites` 断言无凭据或错误用户 401、带正确凭据的跨来源或 `Sec-Fetch-Site: cross-site` 写请求 403，`TestDevRoutesRefuseNonLoopbackAuthorityWithoutPassword` 断言无密码时非回环主机名 403。

不经 `op.Fiber` 的手写路由同样在上述中间件之内：实盘为 `POST /api/strat_call`（自由 JSON 体）、CSV 上传（multipart）、三个 WebSocket 升级、`/api/bot/openapi.json`、Agent 路由（`agent/status`、`agent/chat` 的 SSE 对话、`agent/ui_result`、`agent/settings`、`agent/model_test`）与 `/api/mcp` 传输，都列在上表；开发端的手写路由清单及原因见下文。

#### 实盘审批包

`web/approval` 是实盘审批领域包：SQLite 审批账本与额度占用、规则策略与预览、派发守卫、派发和对账。它不导入 fiber 和 `web/live`（`web/` 下只依赖 `web/mcp`），包内无可变全局，运行时服务全部由宿主经 `Ports` 注入。HTTP 契约见 [审批 JSON API](#审批-json-api)，运维行为见 [真实账户审批与熔断](#真实账户审批与熔断)，派发执行与账本持久化语义见 [MCP 写入审批](05_biz_orders_live.md#mcp-写入审批)。

| 文件 | 内容 |
| --- | --- |
| `service.go` | `Service`、`Options`、`Ports`、`Remote`，`New(Options, Ports)`；阻断判定 `Blocked`/`MarkerBlocked`/`SyncBlockMarker`；账本错误到 `mcp.ToolError` 的映射 `ToolError` |
| `types.go` | `Record`（含配对密钥信息 `Key`）、`PairedKey`、`Command`、`Target`、`Preview`、`Result`、`DispatchLimits`；常量 `TTL`（待审批有效期 2 分钟）、`Window`（滚动窗口 1 小时）、`MaxTargets`（预览目标上限 100）、`ReconcileInterval`（10 秒）、`DispatchTimeout`（2 分钟） |
| `store.go` | `Store`：账本 `live-approvals.sqlite`（`StoreFilename`） |
| `policy.go`、`rules.go` | 策略函数 `ActionLevel`、`Violation`、`Fingerprint`、`ValidNode`/`ValidKey`/`ValidID`，`ReasonCode`、`RuleStatus`、规则视图 `RuleView`/`RuleItem` |
| `preview.go` | `Service.ReadPreview`、`JobTarget`、`ValidJobParams`、`TargetWithin`、`PreviewWithin` |
| `flow.go` | `Service.Request`、`Lookup`、`Decide`、`Verify` |
| `dispatch.go` | 派发协程、`CurrentCheck`、规则匹配 `Rule`、`PrincipalPaused`、`AfterDispatch`、`Notify` |
| `reconcile.go`、`lock_unix.go`、`lock_windows.go` | 派发守卫 `ClaimDispatchGuard`（进程间文件锁）、`StartReconciliation`/`ReconcileAll`、`ReconcileOrderTargets` |
| `view.go` | 类型化视图 `View`（`Service.View`/`Detail`）、`RulesView`（`Service.Rules`）、`OperationStatus`、`Settled`、`OrderEvidence` |

**端口**。`Ports` 由 `web/live/safeguard` 的 `approvalPorts` 实现：远程命令服务子集 `Remote()`（`CanOperate`、`EntryPauseUntil`、`MCPApprovalJobState`、`MCPApprovalEvidence`、`MCPApprovalOutcome`、`MCPApprovalAudit`、`DispatchApprovedMCP`）、用户表 `Users()` 与 MCP 等级 `LevelOf`、配对密钥查询 `PairedKey(id, account)`、未平仓订单及其锁 `OpenOrders`、报价币 `OrderQuote`、行情价 `Price`/`PriceSid`、时钟 `NowMS`、`DefaultAccount`、`DryRun`/`CoreReady`、熔断实例 `Kill()` 与触发 `TripKillSwitch`。

**账本 `Store`**。方法：`Create`、`Get`、`GetByKey`、`List`、`Transition`、`Reconcile`、`Verify`、`Unresolved`、`DailyUsage`、`WindowUsage`、`PausedApproval`。

- 主键 `(node, account, id)`，幂等唯一键 `(node, account, applicant, idempotency_key)`；记录整体存为 JSON `payload`，人工核实另写 `approval_verification_audit` 行。文件权限 0600，单连接。
- `Create` 在同一事务内去重（同键同指纹返回原记录，异指纹 `ErrConflict`）并限流：额度主体（规则的 `principal`；`agent:*` 按全部配对密钥合计）滚动一小时内的申请数不超过规则 `max_calls`，未过期的待审批不超过 10 条，超出为 `LimitError`（`errors.Is(ErrLimit)`，日额度另匹配 `ErrDaily`），带键名（`max_calls`、`max_cumulative.<币种>`、`daily_max_calls` 等）、上限和已用量。
- `List` 以账本行号为键集游标倒序分页，`MaxListLimit=50`，同时返回未过期待审批数（`TestStoreListPaging`）。
- `Transition(record, from, limits)` 是唯一的状态迁移入口；迁移到 `dispatching`（派发认领）时在同一事务内检查 `DispatchLimits`：UTC 日调用数与名义金额、`max_in_flight`、滚动窗口内的调用数与累计名义金额，因此并发批准不会超额（`TestApprovalStoreDispatchBudgetAndExpiry`、`TestApprovalStoreCrossConnectionRaces`、`TestRealApprovalDailyQuotas`）。
- 额度口径：日额度统计当日已派发且状态不是 `failed`/`stale`/`expired`/`rejected` 的记录（`dispatching`、`unknown` 持续占用到对账，`TestRealApprovalDailyQuotaReleasesNonExecuted`）；滚动窗口统计窗口内全部已派发记录，不看状态。`DailyUsage`/`WindowUsage` 与认领事务使用同一查询。
- 限流、派发限额（`DispatchLimits.Scope`）和用量统计按额度主体计数；幂等键仍按申请人。
- `PausedApproval` 找出申请人（配对密钥时为全部配对密钥）名下未核实的 `unknown` 或派发超过 `DispatchTimeout` 的 `dispatching` 记录。

**申请人身份**。登录用户以用户名申请。配对密钥（`web/live/mcp_auth.go`）以 `config.PairedPrincipal(密钥 id)`（`agent:<id>`）为独立申请人，不持有任何账户角色；读取仍按创建人的角色与等级。`Identity.KeyID` 标记这种身份，登录用户不能以 `agent:` 前缀申请。`safeguard.pairedKey` 要求密钥未吊销未过期、scope 含该账户、创建人仍是该账户 `admin`，级别取密钥级别与创建人 `mcp_level` 的较小值；该检查在申请、批准和派发时都重做。`web/live/mcp_auth.go` 对密钥的每次 MCP 请求把级别压到 `PairedKeyLevel`（密钥无效或创建人不再是管理员时为 `read`），因此所有写工具受同一道检查（`TestDemotedCreatorsKeyOnlyReads`）。`refresh_wallet`、`start_trade_download`、`get_trade_download` 另要求密钥级别不低于 `operate`，前两个按密钥限频（6 次/分钟、10 次/小时，`web/live/orders/handler.go:limitKey`）。密钥不能调用 JWT 路由，因此不能批准、拒绝或核实任何事项。`agent:` 前缀保留：用户名、有 API 登录的账户名不得使用，形似的规则 principal 拒绝加载（`config/approval_real.go:looksPaired`）。MCP 路由经 `common.WrapAccount` 按 `X-Account` 校验账户角色与密钥 scope（`TestPairedKeyReadsOnlyItsAccounts`）。成交记录下载按发起身份记名（`orders/handler.go:noteDownload`/`ownDownload`，内存）：密钥只能取自己发起的下载链接，重启后取不到。

**规则匹配 `Service.Rule`**。记录的节点须等于 `Policy.Node`，账户须是运行时唯一账户（真实账户时为 `RealAccount`）；动作等级（`ActionLevel`）不超过服务等级。登录用户须是已配置用户、`mcp_level` 足够、对该账户有角色，且在任何账户上都不持有 `admin`/`operate`/`trade` 角色；配对密钥须通过 `PairedKey` 且级别足够。`configuredRule` 取同 `account` 且 `principal` 等于申请人的唯一规则；配对密钥没有专属规则时取 `agent:*` 规则。规则须含该动作，`max_calls` 在 1–600、`max_in_flight` 在 1–8。任一不满足即无规则。

**拒绝理由**（`ruleFor`、`violation`、`limitDetail`、`safeguard.fileApproval`）返回给申请方，写明挡住它的配置键与它自己这次请求的值：审批未启用时为 `api_server.mcp.approvals.enable`/`node` 等（`ApprovalsOff`），阻断时为 `approvals.blocked` 或标记文件名，之后是级别、密钥级别、缺少规则或动作、交易对、策略、限额及其已用量。只含申请人自身与适用于它的那条规则（按 `principal` 指称），不含他人规则。

**策略与预览**。

- `ReadPreview` 生成预览：平仓逐笔定价（数量为未退出的已成交量，名义金额乘 `1+滑点缓冲`，按订单 ID 排序，超过 `MaxTargets` 或无法定价即拒绝）；账户入场开关以当前暂停截止时间为目标状态；策略任务以任务控制状态的 SHA-256 为目标状态，`force_enter` 另附暂停截止时间、按 `legal` 记请求金额并加滑点缓冲，真实账户要求交易对有当前价；`set_job_params` 经 `ValidJobParams` 限定在策略声明区间（至多 64 个参数）。
- `Violation(rule, action, preview, now)` 返回违规名：`no_rule`、`rule_not_active`、`reduce_only`、`pair_not_allowed`、`symbol_not_allowed`、`strategy_not_allowed`、`order_limit`（目标币种缺少正的 `max_order`/`max_cumulative`，或单目标超过 `max_order`）、`cumulative_limit`（单次预览合计超过 `max_cumulative`）、`daily_limit`（合计超过 `daily_max_notional`）、`param_not_allowed`、`param_range`（`TestApprovalViolationRules`、`TestRealApprovalRuleLimits`）。
- `Fingerprint` 是动作与命令参数的 SHA-256；`TargetWithin`/`PreviewWithin` 要求当前目标与已批准目标同一身份和状态，且名义金额、数量不超过已批准值。
- `CurrentCheck` 用最新价重算预览：指纹或目标不符返回 `preview_changed`，违反规则返回 `rule_` 加违规名（`TestRealApprovalRechecksLatestPriceBeforeDispatch`）。
- `ReasonCode` 把记录的 `reason` 归一为稳定代码（`TestApprovalReasonCodes`），取值见审批 JSON API。

**流程**。

交给 MCP 客户端的链接（`approval_url`，脚本审批为 `/dash/ai/safety?id=…`）对仪表盘外的客户端（`op.Principal.External`，实盘 `/api/mcp`）拼上 `LiveMCPConfig.DashboardOrigin`（`gateway_link.dashboard_url`，连接未启用时也读取）；未配置时返回路径并附 `approval_url_note`（`safeguard.dashboardLink`）。仪表盘助手与网关链路仍收相对路径，网关自行改写。

1. `Request(Identity, key, cmd)`：校验幂等键、熔断、环境与阻断、规则、申请人暂停，按幂等键返回已有记录，否则生成预览并经 `Violation` 检查后 `Create` 待审批记录。不派发。
2. `Decide(account, user, id, admin, approve, authenticate)`：只有非申请人的管理员可决定（密钥是独立申请人，其创建人可以决定），记录须待审批且未过期，随后才调用宿主传入的 `authenticate`（密码重验）。拒绝直接记 `rejected`。批准依次检查环境/阻断、规则、申请人暂停、`CurrentCheck`（不通过即结案为 `stale` 或 `failed`），占用派发并发槽（进程内 8 个）和派发守卫，先登记活动派发再提交认领事务，然后异步派发。
3. 派发协程调用 `Remote.DispatchApprovedMCP`，传入 `check`（规则、有效期、熔断、阻断、`CurrentCheck`）、`admit` 与逐目标的 `boundary`（`TargetWithin`）；结果结案为 `succeeded`、`partial`、`stale`、`expired`、`failed` 或 `unknown`，先提交回执再退出活动集并删除守卫文件。panic 时保留认领，结果按未知处理。`AfterDispatch` 发通知并累计连续 `unknown`/`partial` 次数，达到 `FailureTripLimit` 触发熔断，`succeeded` 清零（`TestRealConsecutiveFailuresTripKillSwitch`）。
4. `StartReconciliation(interval)` 启动时执行一次 `ReconcileAll`，此后每个间隔执行 `SyncBlockMarker` 与 `ReconcileAll`（每批 64 条 `dispatching` 或未核实的 `unknown`，环境未放行时不执行）。结论依次取自订单管理器证据（`order_manager`）、远程幂等结果（`remote_idempotency`）、远程审计（`remote_audit`），都没有则为 `needs_review`（`insufficient_evidence`）；`dispatching` 记录须先取得其派发守卫，且证据不足时在认领后 `DispatchTimeout` 内不下结论（`TestApprovalReconcileProcessCrash`、`TestApprovalReconcilePeriodicActiveGuard`、`TestApprovalReconcileOrderTargets`、`TestApprovalReconcileRemoteCommandOutcome`、`TestApprovalReconcileAuditAfterRestart`）。
5. `Verify` 由非申请人的管理员在密码重验后把 `needs_review` 的 `unknown` 记录标记为已核实（`TestApprovalReconcileVerification`）。

**派发守卫**。`ClaimDispatchGuard(id)` 在数据目录的 `.live-approval-dispatch/`（须为 0700 私有目录）下以审批 ID 为名建文件并加非阻塞独占锁，被占用时返回 `ErrConflict`。派发协程从认领到回执提交期间持有，对账只处理能取得该锁的 `dispatching` 记录。

**阻断**。`Blocked()` 在熔断已触发、配置 `blocked` 为真或数据目录存在 `mcp-approvals.block` 时为真（`TestMarkerMutationPaths`）；真实账户上 `SyncBlockMarker` 把后两者转成熔断触发。

**视图**。`OperationStatus` 给出有效状态：过期的 `pending` 读作 `expired`；没有本地派发协程的 `dispatching` 读作 `unknown`（`dispatch_interrupted`），判定前由 `Settled` 重读账本行（`TestApprovalViewOfStaleDispatchingRecordUsesCurrentRow`）。`View` 附匹配规则与申请人当日用量，`Detail` 在派发结果未决（`unknown`/`partial`）或由订单管理器结案时再附订单证据。

**错误**。统一为 `mcp.ToolError`：未找到 `not_found`，状态冲突与过期 `conflict`，额度与并发 `rate_limited`，账本故障 `unavailable`；批准时熔断（`kill_switch`）与申请人暂停（`principal_paused:<审批 ID>`）为 `forbidden` 加 HTTP 状态 423。`Request` 的拒绝不带代码，由 `web/mcp` 按阶段归类（`authorization` 为 `forbidden`、`validation` 为 `invalid_argument`、`rate_limit` 为 `rate_limited`）。

**宿主适配（`web/live/safeguard`）**。

- `approval.go`：`InitApprovals` 初始化审批服务（含真实账户前置条件 `realApprovalPolicy`）、`approvalPorts`、`ApprovalDryRun`/`ApprovalEnvOK`。
- `approval_ops.go`：仪表盘操作 `ApprovalOps`（`list_approvals`、`get_approval`、`approve_approval`、`reject_approval`、`verify_approval`、`list_approval_rules`）和 MCP 专用操作 `WriteOps`。仪表盘决定类路由等级为 `Read`，管理员身份、密码重验（`checkPassword`，并发上限为 `Service.PasswordSlots` 的 2 个）、申请人不得自批均在处理函数与 `Service` 内判定（配对密钥见 `TestPairedKey*`）（`TestLiveApprovalDecisionAuthorization`、`TestRealApprovalSelfApprovalAndExpiry`）。
- 脚本审批（`mcp_script_preauth.go`、`script_preauth_ops.go`、`script_agent.go`）中密钥同样以 `agent:<id>` 为申请人，记录带密钥信息 `key`；批准时密钥已吊销或过期则置为过期。密钥与网关主体（`gateway:<subject>`）都不是人：须经 `Service.ScriptRule`（`web/approval/script.go`），即规则写明该申请人、动作含 `script_preauth`/`script_change`、级别足够，申请与批准时各检查一次。
  - 脚本变更（`Safeguard.gateScriptChange` + `ScriptRule`）：进程服务多个账户时拒绝（脚本注册表进程级共享）；启用须指明版本或哈希；`signal` 脚本须给出非空 `symbols`，全部在规则内且覆盖 `meta.subs`；其它 slot 不受品种限制，规则的 `strategies` 须含 `js:<脚本名>`；停用只需规则。回滚未给 `symbols` 时沿用当前触发配置，沿用的列表同样须通过上述检查。
  - 预授权提案：须带哈希，`carrier`/品种在规则内，`max_cost` ≤ `max_order`，有效期不超过规则 `valid_until`。同一申请人（`agent:*` 规则下为全部密钥）已生效与待批准的授权合计：`daily_max_count` 之和 ≤ `daily_max_calls`（未设则拒绝），各报价币 `daily_max_notional` 之和 ≤ 规则值（`preauthBudget`，入队与批准时检查）。密钥只能撤销自己提出的规则。
  - `symbols`/`timeframes`/`cron` 在申请时按语法校验（`validTriggers`）。队列限额：每密钥 4、全部密钥合计 12、每申请人 10、总数 20，并按规则 `max_calls` 限每小时次数；相同提案返回原条目；队列在内存中，重启后丢弃。执行审计记录 `requested_by=agent:<id>`（`TestPairedKeyScript*`）。
  - 脚本的 `ScriptPreAuthGuard` 对进出场一视同仁：熔断或规则撤销/过期时脚本平仓同样被拒（守卫没有持仓信息，无法确认只减仓）。
- `WriteOps`：写工具 `set_trading_switch`、`close_order`、`close_all_orders`、`force_enter`、`set_job_params`、`set_job_enabled` 经 `fileApproval` 调用 `Service.Request`，只建立审批申请；另含 `get_operation`、`list_operations`。它们没有 HTTP 路径，`Exposure` 声明 `ExposeGatewayWrite`。
- `killswitch_api.go`：熔断状态文件绑定（`InitKillSwitch`）与熔断 REST 操作 `KillSwitchOps`；`mcp_killswitch.go`：MCP 工具 `get_kill_switch`、`trip_kill_switch`。
- 组合根 `web/live/main.go` 以 `approval.ReconcileInterval` 调用 `StartReconciliation`。

**列表分页**。审批列表（`list_approvals`、`list_operations`，每页至多 50）和脚本审批列表（`list_script_approvals`，每页至多 100、缺省 50）都是 `{cursor, limit}` → `{items, next_cursor}` 游标分页（`TestLiveApprovalListPagesByCursor`）。仪表盘 `dash/approvals.ts` 的 `refreshApprovals` 与脚本页的 `loadApprovals` 经 `lib/dash/paging.ts` 的 `loadAllPages` 沿 `next_cursor` 逐页读取：页数预算 20，超出时保留 `next_cursor`，审批页的「加载更多」调用 `loadMoreApprovals` 继续；重复游标或后续页失败时保留已读条目。

### 4.8 通知

**发送链路**

1. 业务调用注入的 `notify.Notifier.Notify`（`RuntimeDeps.Notifications`，实现为 `channel.Session`，首次调用惰性 `Start`）。`Session` 用 `webhook[type]` 模板渲染 payload（`FormatWithMap`），并写入 `name`（配置名，带账户时为 `名称/账户`）；没有配置模板时 `script_notify` 与 `approval_notify` 使用内置模板（`DefaultWebhook`），其它类型记错误日志并丢弃。
2. 每个渠道的 `WebHook.Send`（`notify/channel/webhook.go`）按禁用状态、`msg_types`、`accounts` 与 `keywords` 过滤后入队；`doSend` 按 `min_intv_secs` 节流，上一批全部失败时间隔取它与 `retry_delay` 的较大值，失败消息保留重试。
3. Telegram（`newTelegram`，`notify/channel/telegram.go`）先按自建 bot 初始化（`initCustomTgBot`），缺少必填参数时改用仪表盘模式（`initDashBot`，通过 banconn 中转 `telegram_cmd`）；两者都在 `notify/channel/telegram_transport.go`。仪表盘模式连接的站点由渠道键 `api_url`（取密钥的 HTTP 基址）与 `dash_addr`（BanConn `host:port`）决定（`dashEndpoints`）：都不写用官方站点；只写其一则渠道初始化失败，不外连。
4. 异常日志：`ExcNotify`（`notify/channel/exc_notify.go`）作为 zap core 挂接 ERROR 及以上日志，按调用位置聚合：首条延迟 1 秒发出，同一位置此后每 60 秒至多一条并带累计次数。
5. Telegram 和异常通知的时间使用通知会话的展示时区。回测文字报告和订单导出使用运行时展示时区，供资产合并读取的无偏移图表标签按 UTC 编码。

**渠道状态与测试**

- `GET /api/bot/settings_notifications`（`get_notification_status`，同一操作也是只读 MCP 工具）校验 JWT 和机器人账户范围，返回当前账户可见的通知渠道编号、类型、作用范围、启用状态及测试权限。编号对应当前启动配置中的列表位置。响应禁止缓存。
- `POST /api/bot/settings_notifications_test`（`test_notifications`，`web/live/portfolio/notify_ops.go`，不是 MCP 工具）由可交易账户的管理员发起一批测试。请求只接受 JSON `idempotency_key`（1–128 位字母、数字、`_`、`-`），由 `RemoteCommandService` 进行进程内去重、限频（超限 `429`）和审计。响应 `{results, idempotent}`，禁止缓存。
- 测试按当前账户的渠道白名单和覆盖配置选择目的地，直接测试邮件、企业微信和自建 Telegram Bot，独立于异步通知队列及事件过滤。它逐渠道报告 `sent`、`failed` 或 `skipped` 及脱敏原因。禁用渠道、未知渠道和无法验证接收结果的 Telegram 官方中转均跳过。成功表示服务商接受，超时后投递状态可能未知。

审批与熔断事件的 `approval_notify` 取值见 [真实账户审批与熔断](05_biz_orders_live.md#真实账户审批与熔断)。

### 4.9 前端静态资源
`ServeStaticAt`（`web/ui/run.go`）从数据目录的 `uidist` 提供前端：`uidist/index.html` 不存在或 `version.txt` 与 `core.UIVersion`（`core/data.go`）不一致时，仅在 `Options.Download` 为真时调用 `downNewUI` 下载 `releases/download/{UIVersion}/dist.zip` 并解压到 `uidist`，再写入 `version.txt`；`Download` 只有 `bot web`（`web/dev`，核心未 `NetDisabled`）设置。`trade`（`web/live`）传零值 `Options{}`：不下载，`uidist` 缺失时 `ServeStaticAt` 返回 `core.ErrIOReadFail` 类型化错误（名为 `bot tool install-ui`），live 服务只记警告并仅提供 API，过期的 `uidist` 照常使用并告警。`InstallAt` 供 `bot tool install-ui [--datadir] [--net-off]`，`--net-off` 在请求前返回 `errs.CodeNetDisable`。简体中文环境（`zh-CN`）优先 Gitee，Gitee 返回 404 时回退 GitHub。`bot web` 下载失败而旧 `uidist` 仍在时记警告并继续使用旧版；`uidist` 缺失且拿不到（`--net-off` 或下载失败）时照常启动 API 与 MCP，界面页面由 `ui.ServeMissing` 回 503 说明页（提示 `bot tool install-ui`，装好后重启生效），`/api` 路径不受影响。静态文件的缓存策略由 `setCachePolicy` 设置：带内容哈希的 `/_app/immutable/` 下文件回 `Cache-Control: public, max-age=31536000, immutable`，其余文件（页面 HTML、`version.txt`、图片等）回 `no-cache`，浏览器每次加载都重新校验，`uidist` 更新后不会继续使用缓存的旧页面。构建与发布步骤见 [7.8 修改前端 web/ui](#78-修改前端-webui)。

前端页面结构、主题与外壳、导航分组、数值与时间格式、命令面板、K 线图与各页行为约定见 [web/ui/README.md](../../web/ui/README.md)。与后端契约相关的约束：

- 机器人连接信息保存在 localStorage 的 `dash` 键（`BotTicket`：地址、用户名、token、账户、`needs_login`），不保存密码；token 失效（账户请求返回 401）时标记 `needs_login`，程序不会用保存的凭证后台自动重登。登录前读 `GET /api/auth_options`，按 `captcha`（`none|pow|turnstile`）渲染验证码，登录体带 `pow_token` 或 `turnstile_token`；内置 PoW 在浏览器内求解（`src/lib/dash/pow.ts`），token 在 salt 的 `expires` 前 10 秒作废并重新出题。
- 部署包导出对话框（`ExportPackage.svelte`）：访问密钥只在页面内存与开发端进程内存中，不写磁盘、localStorage、URL 或日志；打开对话框时经 `deploy_package_resume` 续接进行中或已就绪的包（刷新页面不丢失密钥），复制密钥或连接码后释放服务端明文，关闭对话框或返回表单时释放并不再续接；每 1.5 秒轮询 `deploy_package_status`。
- `/dash/kline`（实盘）点分组行按该组时间范围查 `/orders`；`start_ms`/`stop_ms` 对已平仓订单按 `exit_at` 左闭右开筛选，上界取组内末笔出场 +1ms（`groupFilter.ts` 的 `orderStopMS`）。
- `/dash/board`：资金与持仓面板读 `GET /account_snapshot`，快照不可读时退回 `/balance`；运行告警取自 `exec_status` 的 `risk_frozen`（带风控页链接）/`settlement`/`order_halt`/`roll_failures`；账户只读（`no_trade`）、风控冻结、未就绪、下单速率熔断或开仓闸门关闭时（`entryBlockReasons`）页头徽标显示「开单已暂停」并列出全部原因，否则沿用机器人侧 `delay_entry` 的状态；风控页 `risk_summary.entry_enabled` 对未就绪账户同样为 false；权益曲线读 `GET /equity_curve`（选择按账户存 localStorage `banbot-dash-curve:<账户 id>`，404/405 视为旧版机器人）。
- 账户切换：Dash 外壳的账户菜单列出该机器人登录返回的全部账户（按名称排序，带角色），选中后整页重载，因此每个页面、WebSocket（`events.ts` 以子协议 `account.<base64url>` 重连）都只读所选账户的数据；账户尚未挂接时请求返回 403（`updateAcc` 把它标为 `starting`，机器人列表显示「启动中」），只影响该账户，其他账户照常。页面内容放在以 `[id, url, account, token]` 为键的 `{#key}` 内，令牌或账户在页内变化时同样重新挂载。
- 实盘账户的内存订单表会保留已平仓订单直到归档清理；看板「今日开仓数/浮盈」、`/stg_jobs` 的持仓数、`calc_profits` 与持仓模式切换的占用判断只计 `status < FullExit` 的订单。
- 角色：服务端是唯一裁决（`read` < `operate` < `trade` < `admin`，`admin` 拥有全部）；UI 只把会被拒绝的写入口藏起来或禁用（`src/lib/dash/roles.ts` 的 `holdsRole`）：看板「入场控制」（`delay_entry`，`trade`）与钱包刷新（`refresh_wallet`，`operate`）、`/dash/tool` 的下载（`start_trade_download`，`operate`）、持仓模式切换（`admin`）；订单页的平仓（`exit_order`、`close_exg_pos`）与更新利润（`calc_profits`）按 `trade` 角色；手动开单与策略任务页沿用服务端的 `can_write`（`admin` 且账户可远程操作）。
- 看板「持仓模式」面板（`PositionMode.svelte`，`GET/POST /position_mode`）：复选框确认后才能点切换；服务端的类型化拒绝（错误体 `error.details.reason`：`open_positions_or_orders`、`no_permission`、`unsupported`、`hub_robot`、`invalid_mode`、`mode_unreadable`、`venue_refused`）由 `netio` 以 `reason` 带出，面板按 `position-mode.ts` 的 `refusalReason` 显示本地化文案，未知原因显示服务端消息（`position-mode.test.mjs` 校验每个原因两种语言都有文案）；`read` 等非 `admin` 角色只看到状态与「需要管理员」提示。账户由 Hub 持有时（含 `bot trade` 的进程内 Hub，本进程没有场所凭据），读写都返回 `hub_robot`。
- `/dash/strat_job`：窄屏（`md` 以下）下任务的开仓状态与暂停/编辑操作叠在品种下方，对应两列隐藏。
- `/dash/perf`：合计、胜率与「盈利/持平/亏损平均持仓时长」都取自 `GET /performance` 的 `total`、各组 `winRate` 与 `durations`（秒，`perfDurations`/`fmtHold` 只做显示格式化）；其下的「分策略 / 分市场贡献」读 `GET /strategy_equity`（`LiveStrategyEquity.svelte`，范围随页面的起止时间）。回测报告「收益」页读 `detail.json.strategyEquity`；二者共用 `StrategyEquity.svelte`（复用 `ResearchChart`）：账户线为 `equity − initial`（与累计贡献同轴，仅作图偏移），其后是各策略（或各市场）线与单独列出的「未归属余额」，可在按策略与按市场间切换；没有该字段的旧报告显示一行说明，没有至少两天数据显示另一行说明（`strategy-equity.ts`、`strategy-equity.test.mjs`）。
- 文案完整性：`scripts/messages.test.mjs` 要求 `project.inlang/settings.json` 里每个语言都有基准语言的全部键、占位符一致、无空文案。
- 配对密钥提出的申请在审批页详情与 AI 安全面板的脚本审批中由 `lib/dash/ClientKeyNotice.svelte` 标明密钥标签、id 与创建人。审批面板的脚本项按授权/变更使用不同提示，复述句写明 carrier（未指定即任何策略），客户端备注标为 AI 撰写并经 `visibleText` 显出控制与双向字符，`lib/dash/ScriptSource.svelte` 按版本加载脚本源码；限额规则表给 `agent:*` 加覆盖全部密钥的标记，吊销密钥的确认处说明已批准的授权与脚本不受影响。「连接 AI」页（`lib/ai/ConnectAI.svelte`）研究端提示未设密码时密钥不是沙箱并给出 `bot web --password`，实盘端说明密钥独立申请、管理员输入密码批准及 `agent:*` 规则。
- 审批页 `/dash/approvals` 在待审批详情显示剩余时间；手动开仓另以字段列出方向、金额、限价、止损，原始参数 JSON 保留。`requested` 通知只给动作、编号、申请人、品种与名义金额，并提示到审批页查看完整内容。
- 连接页 `/dash/ai` 按实盘语义说明各级别；实盘端说明连接码得到的密钥以自己的身份 `agent:<密钥 id>` 提出申请，审批规则须写明 `agent:*` 或 `agent:<密钥 id>`，由账户管理员（含创建人）输入密码逐条批准。
- 看板 AI 页面中带状态与撤销列的表格（接入列表、限额规则、脚本授权）在窄于 640px 时按行堆叠（`style.css` 的 `.bb-cards`，单元格以 `data-label` 标列名）。
- AI 安全面板 `/dash/ai/safety` 经 `kill_switch`、`approvals`、`script_approvals`、`script_preauth*` 操作；状态由 `src/lib/dash/ai-safety.ts` 每 20 秒轮询（页面不可见时暂停）。
- 命令面板的动态结果来自开发端 `GET /api/dev/palette` 与实盘 `GET /api/bot/palette`；切换节点、账户或令牌会清除仪表盘面板状态。

- 开发端 `/setting` 默认显示配置表单，通过 `/api/dev/setup/config` 加载字段及摘要，显示配置来源、保存值、运行值和生效时机。保存只提交变更与摘要。切换账户保留非账户普通字段草稿并清除凭据输入。新账户默认禁止交易。API 密钥的替换针对所选交易所的生产环境配置。尚无运行策略且当前二进制已经注册时序策略时，表单可添加一条首个回测策略，并在没有模拟钱包配置时设置起始余额。
- 密码字段仅在明确替换时可输入。设置模式下，回测开始日期提示新数据目录需要填写 `time_start`，例如 `20260101`。`time_end` 可选。高级 YAML 通过 `/api/dev/setup/yaml` 读取及提交 `local` 或 `base` 文件，使用摘要检测并发修改。设置页面使用开发端认证，凭据以掩码或环境变量引用展示。

开发端数据诊断页 `/data/diagnostics` 使用 `GET /api/dev/data_derived_diagnostics` 预览派生表达式或 JSON 声明，展示声明与流标识、来源腿和字段、对齐规则及预热根数。依赖 Go 策略回调的声明可使用已编译策略的 `internal inspect-data-plan`。

`/data` 的数据源目录显示历史可见性与下载能力，覆盖摘要可携带标的、周期和区间跳到 `/data/series`。序列页可单独读取 schema，也可按 SID 检查区间并查看原值。成功提交下载后显示可重新打开的任务链接。窄屏表格在各自容器内滚动。

序列查询结果可在浏览器下载 CSV，时序数据页的导出标签页和命令面板的「导出时序数据」打开 `/data/series?view=export`。导出读取已返回的至多 1,000 行及所选字段，沿用 `data_series_diagnostics` 的工作区访问边界。固定列 `time_ms,end_ms,closed` 后按投影顺序追加 `values.<字段>`。单元格用 JSON 字面值表达数值、字符串、布尔、对象和 `null`，保留大整数十进制文本，未提供的字段留空。

`/data/diagnostics/audit` 使用 `GET /api/dev/data_audit_reports` 按暂存归档文件名或证据时间窗筛选报告。`?id=<报告ID>` 使用 `GET /api/dev/data_audit_report` 打开已有刷新审核或资金费报告，展示计数、来源和 JSON 证据。时间筛选使用界面显示时区。运维人员将 CLI 的 JSON 输出保存至实例数据目录 `audit-reports/<ID>.json`，该目录下的报告共享给有权访问该开发端实例的用户。接口省略原始暂存路径与资金费账户标识。读取上限为每份 4 MiB，单次目录扫描最多 512 个条目与 32 MiB 文件内容。

### 开发端 MCP

#### 启动与传输

- **stdio**：`banbot mcp` 复用开发 Web 的运行时装配，协议消息走 stdout，诊断走 stderr。初始化需要可用的研究配置和运行时；无效配置或无法装配运行时会终止启动并返回脱敏错误。配置恢复模式只属于开发 Web（`SetupOnly`，不启动 MCP 监听器）。
- **Streamable HTTP**：`banbot web` 默认在独立的 `net/http` 监听器提供 `/api/mcp`，固定绑定 `127.0.0.1`，默认端口 `8001`。`--mcp-port` 改端口，`--mcp=false` 关闭。默认端口被占用时仅告警并继续启动 Web；显式指定 `--mcp` 或 `--mcp-port` 时占用则启动失败。
- **认证**：不设 `--password` 时回环直连的无令牌客户端权限高于研究 API 令牌，令牌不构成沙箱。设置 `web --password` 时，MCP 的每个请求使用同一组 Basic Auth 凭据，用户名为 `banbot`。请求带浏览器 `Origin` 头一律拒绝，请求体上限 4 MiB。HTTP 还接受 `Authorization: Bearer bbk_...` API 令牌（见「一键连接」）。请求只要带了 `Authorization` 或 `X-Authorization` 就必须校验通过（有效令牌，或设了密码时正确的 Basic Auth），否则 401，从不退回匿名权限（`web/mcp/transport.go:authenticatedHTTP`）；免密匿名只给不带这两个头的回环直连客户端，MCP 监听本身固定在 `127.0.0.1`。

#### 权限、传输与注册表

`web/mcp.Registry` 经官方 Go SDK 提供工具发现、JSON Schema、参数校验和调用。研究权限按 `read < run < edit` 累加（即 `mcp.Read < Operate < Trade` 的别名 `Run`、`Edit`）。

| 级别 | 可用工具 |
|---|---|
| `read` | 查询策略、配置 schema、预检、数据、任务与报告 |
| `run` | 提交回测、优化、下载，重跑、批量提交和取消研究任务；`research_advance` |
| `edit` | 保存已有 Go 源码及构建；其余写入类 `research_*`（`research_init`、`research_stage`、`research_set_protocol`、`research_plan`、`research_revalidate`、`research_audit`、`research_register_metrics`、`research_prune`） |

- **默认级别**：本机 stdio 默认 `run`，`mcp --mcp-write` 开启 `edit`；`--read-only` 与 `--mcp-write` 互斥。`banbot web` 的 `--mcp-write` 默认为 `true`，因此回环 HTTP 默认 `edit`，`--mcp-write=false` 降为 `run`。
- **HTTP 路由**：回环直连（无 `Forwarded`、`X-Forwarded-For`、`X-Real-IP` 头）按上述级别服务。带转发标记或来自非回环连接的请求需要 Basic Auth 或 API 令牌，权限为 `read`，会话与本机隔离；外部反向代理须保留转发标记。设置密码且监听回环主机时，直连回环主机名的请求另有一个注册表，额外包含部署控制与 `list_deployments`、`get_deployment`（见「Web UI 覆盖工具」）。
- **API 令牌**：研究端经 `Registry.LocalHTTPWithTokens` 验证，`operate` 令牌映射为 `run`，其余令牌为 `read`；令牌级别只会收窄路由级别，非回环仍受只读规则。
- **只读集合**：`Registry.ReadOnly()` 由注册表声明派生（等级为 `read` 且对本地传输暴露），新增 read 工具无需维护名单。`WithAllowedTools`/`ReadOnly` 得到的受限注册表保留服务名、服务端说明、资源与提示。`mcp --read-only` 用该集合：不启动研究调度器（仅恢复任务记录），并移除提交、下载、取消、源码写入和构建工具。守护测试：`cli/mcp/mcp_coverage_test.go` 的 `TestReadOnlyToolsFollowDeclaredLevels`、`TestResearchProfileFollowsDeclaredLevels`。
- **服务端说明**：`initialize` 响应的 `instructions`（`web/mcp/instructions.go`）按服务名取默认值：研究端、单机器人实盘端与舰队网关各一份英文说明（先调用的只读工具、写操作的批准方式、数字须引用工具结果），每份含受限提示不超过 1500 字符。`Registry.SetInstructions` 覆盖默认值；受限注册表在末尾注明工具集受限，说明与提示中提到的工具可能不在其中。其它服务名不发送说明。
- **提交配置叠加工作区配置**（`web/workspace/runcfg/workspace.go:Workspace.Under`、`config/workspace_layer.go`）：`backtest_preflight`、`submit_backtest`、批量/网格工具与带内联 `configs` 的 `submit_optimize`，以服务端数据目录的 `config.yml`、`config.local.yml`、`--config` 文件与 `--config-data` 为底层（`web/dev/common.Workspace`）。`CleanSubmitted`：空或掩码的 `database.url`/`sid_registry_url` 删除（取工作区值），其他掩码返回 `MaskedValueError`（指明键名）。`WorkspaceLayer`：唯一带入的凭据是上述两个数据库连接串，删除凭据键名、DSN/webhook、含口令的值、`mail`、`rpc_channels`、`api_server`、`signal_push`、`llm_models`、账户 `prod`/`test`、市场与场所 `options`；客户端声明了 `markets`、`accounts`、`wallet_amounts`、`pair_params`、`pairs`/`pairlists`、`stake_amount`/`stake_pct` 时整体替换；客户端自带 `database.url` 时工作区连接串都不带入。`${VAR}` 按运维者权限展开后转义。`rerun_backtest` 只叠加 `database` 段。错误文本经 `config.Scrub` 去除连接串，落盘与任务行仍经 `SnapshotText` 剔除凭据，`artifact.Store` 通过 `Deps.Hold` 把完整配置留在内存供本进程运行。缺省合并顺序 `config.OrderLayers`：`config.yml` 最先、`config.local.yml` 最后。预检失败与提交失败一样经 `McpResearchTaskError` 返回原因与 `next`。
- **任务失败原因与结果体积**：失败任务视图带 `failure`（`task.PublicFailure`：首行、≤240 字符、无堆栈/密钥/服务器目录）与指向 `search_backtest_logs` 的重试建议。`get_backtest_report_snapshot` 返回核心指标、`warnings`、`run_card`；`get_backtest_summary` 默认去掉大段（`btops/summary.go:compactSummary`），以 `include`（`equity`/`groups`/`symbols`/`all`）追加，省略项列在 `omitted_bytes`。
- **工具声明**：每个工具在 `tools/list` 里带 `annotations.readOnlyHint`（等于其级别是否为 `read`）与 `idempotentHint`。`read` 工具另带 `destructiveHint: false`；`registry.go` 的 `destructiveTools` 列出删除、平仓、停用或暂停、取消、启停部署的写工具，注册时声明 `destructiveHint: true`；其余写工具与全部 `openWorldHint` 不声明（按协议默认解释）。`Registry.Annotate` 为已注册工具设置这两个标注，须在构建传输之前调用。两端工具描述以 `[research]` 或 `[live]` 开头（`Registry.LabelDescriptions`，在注册完成后调用，可重复调用），便于同时挂载两个服务的 Agent 区分。

源码写入要求读取时返回的摘要。源码和显式构建目标解析符号链接后仍须位于策略项目根目录内，默认构建输出沿用当前可执行文件路径。时序查询透传 `DataSeries.Values`，K 线扩展列通过 `fields` 选择，自定义序列默认返回全部注册字段。

#### 工具结果、错误与任务

工具结果保留 `StructuredContent`、文本副本、`isError` 和 `source`，另带服务器生成的 `request_id`。固有来源字段包括版本、时区、任务 ID、Unix 毫秒时间窗和分页游标。失败为 `ToolError`：保留 `stage`、`field`、`reason`，另有 `code`、`retryable`、`retry_after_ms`，以及可选的 `next`（给 Agent 的下一步）：`unauthorized`、`forbidden`、`rate_limited`、`conflict`、`in_progress`、`not_found` 有默认值（`errors.go:normalizeError`），返回方设置的值优先。REST 错误体不含 `next`。

- **错误码**：`invalid_argument`、`unauthorized`、`not_found`、`forbidden`、`conflict`、`in_progress`、`rate_limited`、`unavailable`、`internal`。状态码映射在 `web/mcp/errors.go`（`StatusOfCode`、`CodeOfStatus`、`CodeOfErrs`；`TestErrsCodeTable`）。
- **授权失败**：调用已登记但无权访问的工具返回 `forbidden`，未登记的工具返回 `not_found`。HTTP 鉴权失败使用 HTTP 状态码。

提交操作要求 `idempotency_key`。同一数据目录内相同操作、键与参数的重试返回原任务或批次，参数不同返回 `conflict`。

- **`get_task`**：按持久任务 ID 返回 `stage`（`queued`、`running`、`succeeded`、`failed`、`cancelled`、`interrupted` 或 `unknown`）、`progress`、`terminal`、`updated_at_ms`、`artifacts` 和 `retry_suggestion`。SQLite 伴随表记录状态和进度更新时间，旧任务缺少历史更新时 `updated_at_ms` 可为 `null`。运行中带 `run_progress`（`web/workspace/report/progress.go:ProgressOf`，任务中心行与详情同）：`elapsed_ms`（`dev_task_run` 触发器记录的开始时间）、`progress_basis`（`progress` 是加权流程阶段而非 K 线条数，不给 ETA；服务端不知道 K 线总条数）；单报告纯时序回测另带 `phase`（`preparing`/`replaying`）、`replay_pct` 和按 `opt.BacktestReplayFraction` 推出的 `simulated_date`（估算，随 `progress` 写库节流滞后）。已完成任务只带 `elapsed_ms`（`runDurationMS`）；排队中不带。
- **进度通知**：客户端提供 `_meta.progressToken` 和 `wait_ms`（0–5000）后，可在单次请求内接收 `notifications/progress`；断线后按同一 ID 轮询。
- **中断**：stdio 成功任务响应的 `notice` 提示宿主退出会中断运行中的任务。中断是终态，客户端可按 `retry_suggestion` 使用新幂等键提交替代任务。

开发 HTTP 检查参见 [scripts/mcp-smoke/README.md](../../scripts/mcp-smoke/README.md)。

#### 资源与提示

原生资源由 `resources/list`、`resources/templates/list`、`resources/read` 提供。

- 静态 URI：`banbot://knowledge/v1/{en|cn}/{topic}`、`banbot://config/v1/schema`。
- 模板 URI：已授权研究客户端可在当前数据目录内通过 `banbot://reports/v1/backtests/{task_id}/config` 和 `/summary` 读脱敏快照，`summary` 对应首个结果；`banbot://reports/v1/optimizations/{task_id}/trials` 返回优化试验首屏，后续读取使用工具 `get_optimize_trials`；`banbot://tasks/v1/{task_id}/status` 返回任务中心状态。
- 工作流提示由 `prompts/list`、`prompts/get` 提供：开发端 `backtest_review`、`optimization_review`，实盘端 `readonly_inspection`。

#### 客户端配置与诊断

- **`mcp config --client`**：输出 Claude Code、Claude Desktop、Cursor 的 JSON 或 Codex TOML。配置使用绝对二进制、项目、数据和可选 YAML 路径；生成内容只有启动参数与管理标记（环境变量 `ManagedConfigEnv`）。默认带 `--read-only`；`--allow-research-run` 生成研究任务模式的配置，仍关闭源码写入和构建；`--project-dir` 显式设置策略项目目录。手动调用原 stdio 命令仍沿用原权限。
- **路径探测**（`cli/mcp/mcp_config.go:detectProjectDir`）：未给 `--project-dir` 时，`config`/`install`/`doctor` 依次取 `BanStratDir`、当前目录、可执行文件目录（后两者须有 `main.go` 与引用 banbot 的 `go.mod`）；stdio 服务只在收到空的 `--project-dir`（插件未配置）时探测，完全省略该参数时行为不变。数据目录取 `--datadir` 或 `BanDataDir`（安装类命令要求环境变量指向现有目录）。探测失败返回带补法的错误。
- **`mcp install` / `--uninstall`**：只有显式 `--apply`（或 `--yes`）才写入，单独 `--dry-run=false` 仍预览，`--apply` 与显式 `--dry-run` 同用报错。Claude Code 写项目 `.mcp.json`，其它客户端写用户配置。`--skills`（仅 `claude-code`、`codex` 的 stdio 安装）同时安装或卸载 skills，Claude Code 写项目 `.claude/skills`，Codex 写用户目录；项目目录由探测得到且不是当前目录时，拒绝写 Claude Code 的 `.mcp.json`。只编辑带归属标记的 `banbot` 条目，保留其它条目，写入前保存原文件备份；Codex 在管理区块之外保留原文本。配置根目录、客户端子目录和目标文件拒绝符号链接，目标须为普通文件；已存在的非管理同名条目及无法合并的配置返回错误。 同一客户端配置的并发安装由 `<配置文件>.banbot.lock` 上的文件锁串行化（锁随进程结束释放，被中断的安装残留的锁文件不需手工删除）。
- **`mcp doctor`**：启动指定策略二进制，检查目录、协议、工具清单和策略注册，`--strategy` 检查注册名；省略子进程日志及工具错误正文。工具是否只读先看服务端声明的 `readOnlyHint`，缺失时按研究注册表中同名工具的等级。研究模式（`--allow-research-run`）放行等级不高于 `run` 的研究工具（`mcpResearchProfileTool`）。
- **`mcp scaffold --apply`**：在含普通文件 `main.go` 和 `go.mod` 的策略项目中补齐 `AGENTS.md` 与只读 `.mcp.json.example`。已鉴权的 `POST /api/dev/new_strat` 可通过 `agent_scaffold: true` 启用同一行为，开发 UI 默认不勾选。脚手架保留已有普通文件，拒绝符号链接及其它特殊文件。
- **打包与冒烟**：Claude Code 插件和独立 skills 位于 [packaging/mcp](../../packaging/mcp/README.md)，仓库根 `.claude-plugin/marketplace.json` 列出插件（`claude plugin install banbot --marketplace banbox/banbot`）。插件根 `claude-plugin/` 的 `binary`、`project_dir`、`data_dir` 均可选（缺省 `banbot`、空、空），带 18 个工作流 skill；生成器 `go run ./packaging/mcp` 用 `kb/skills` 内嵌工作流的英文版生成 `claude-plugin/skills` 与 `skills` 两个目录，`-check` 只检查漂移（`packaging/mcp/generate_test.go`、`plugin_test.go`）。skill 以同一名称提供英文（默认）与中文：`kb/skills/<名>_en.md`、`<名>_cn.md`（`kb/skills.go:GetSkillIn`，缺中文时返回英文），描述在 `kb/skills.go:SkillDescription`；`kb/skills_lang_test.go` 核对两种语言（含策略研究技能）的标题层级、代码块、行内代码与链接目标一致，锚点可达，仅列明的文件允许只有英文。`kb` 测试核对 skill 交叉引用、反引号内工具名（研究端注册表加 live/gateway/部署源码声明）、`confirm: true` 只能出现在禁止语句、评审与毕业清单不含写工具。离线 CI 冒烟（`scripts/mcp-smoke`，`.github/workflows/mcp-smoke.yml`）解析 Claude Code、Codex、Cursor 三种客户端的只读与研究任务两种配置，并通过 stdio 运行开发工具、任务调度器和 SQLite 状态存储，回测子进程使用可控 fixture；fixture 的 stdio 服务进程与 `list_strats` 一样注册 fixture 策略 `smoke`，否则提交预检报 strategy not found。研究任务提交（`submit_*`）被配置校验拒绝时返回 `invalid_argument`（stage `validation`，`reason` 含各字段问题，`details` 为 Issue 列表），不再归为 `internal`；冒烟程序的失败信息带上 code、reason 与 details。

#### 外部策略研究支持包

`research/` 内嵌 [strategy-research](../../research/strategy-research/SKILL.md)（`SKILL.md`、`references/*.md` 为英文默认版，同名 `_cn.md` 为中文版；`research/kit.go:GuideIn`/`InstallIn` 按语言读取，安装后的文件名不带后缀）、可选 Python 分析工具（`scripts/`）及工作区模板（`workspace/main.go.txt`、`strategy.go.txt`、`build.sh`）。`banbot research init SOURCE RUN_DIR --config YAML --markets JSON --protocol PRESET_OR_FILE` 冻结源码、基础配置与市场快照，暂存后原子发布 schema 3 的私有 Go 工作区。`research install SKILLS_DIR` 发布技能；`init` 与 `install` 的 `--lang en|cn` 选择语言，不传时按 `sysx.PrefersChinese` 取中文或英文（MCP `research_init` 用英文）。现有因子回放参数继续有效。

##### 协议

`protocol.json` 包含当前声明式协议、带理由的修改历史和相对默认路径的偏离。协议描述阶段开关（`conversion`、`compile`、`backtest`、`optimize`、`report`）、必需和可选 phase（`probe`、`screen`、`tune`、`holdout`、`stress`、`prefix`）、试验预算、目标指标（`objective`：`steady` 默认 | `upi` | `sharpe` | `return`；`steady` 读 `detail.json` 的 `steadyScore`，旧报告没有该键时由日权益与 `showDrawDownPct` 现算；改用其他取值记为 `objective_changed` 偏离）、候选周期、训练和留出窗、压力档、复验数量及评级阈值。

- **预设**：`default` 提供完整路径；`smoke` 缩减试验预算；`light` 关闭 `optimize` 阶段，必需 phase 只剩 `probe`，只做转换、编译、短跑和报告。
- **偏离标签**：`timeframes_changed` 对应候选周期列表变化，`screen_minimum_reduced` 对应筛选下限低于默认值。读取旧 schema 3 协议时会修正合并标签，已有审计和指标可用原始证据重新生成与登记。
- **校验**：已完成试验可按历史协议核对，当前协议决定必需证据。冻结输入、留出顺序、trial ID 和路径边界始终校验。

##### 工作区快照

初始化在原子发布的 `run.json` 中记录 `research_snapshot.init_binary_sha256` 与 `research_snapshot.skill_tree_sha256`，分别对应初始化程序和实际安装的技能树。技能摘要按目录深度优先、同层名称字节序遍历文件，对每个文件依次写入相对 POSIX 路径、NUL、内容 SHA-256 小写十六进制和换行，再对整段计算 SHA-256。试验记录单独追踪用于回测的工作区二进制。

##### MCP 与 CLI 共用的流程

- **共用函数**：MCP `research_*` 调用与 CLI 共用 schema 3 清单校验及阶段、矩阵、复验和验收函数。回测适配器复用 DevServer 预检、提交、任务查询及摘要。MCP 单次推进一步，运行进程与工作区二进制摘要不一致时返回结构化错误。`--research-root` 可允许额外的 run 根。`get_strategy_research_guide` 返回技能内容及可用参考。
- **只读查询**：`research_status`、`research_protocol`、`research_check`、`research_summary`、`research_prune_preview` 为 `read`，随派生只读集合进入 stdio `--read-only`；写入类按上表级别区分。
- **规划**：`replace_failed` 归档终态失败记录并以新 ID 补跑，归档仍占矩阵预算。单独向 `research_plan` 的 `plan` 或 `banbot research plan RUN_DIR PLAN.json` 提交 `{"withdraw":{"id":"试验 ID","reason":"撤销理由"}}` 可撤销无提交或产物的矩阵行；预检落盘后的行保留原输入与任务恢复入口。撤销记录的时间、理由和原行写入 `matrix-withdrawals.json`，由矩阵写入确认撤销，后续规划会处理未完成的历史写入。撤销释放预算，ID 可重新规划。推进遇到不符合当前协议且可撤销的行时提示使用此操作。

##### 审计、核查与清理

- **`research audit`**：从时序账本复算费用、归因、UI、UPI、前缀、成本与成交时序，并比对冻结费率和可配对的压力入场。在线价域使用与 `query_series` 共用的数据层（`web/workspace/research/barsource.go`），单根查询（含连接获取）各有 5 秒超时，整个审计遵从调用上下文。在线审计同步执行，耗时随待查询 K 线数量增加，取消或超时后可用相同参数重新计算；`--offline` 只校验本地证据。
- **`research check`**：离线重算并比对发布的指标、评级与报告证据，列出缺少二进制或数据源时跳过的检查。
- **`research register-metrics`**：写入每 run 指标登记，可由 `research summary --registered` 汇总。
- **`research prune`**：用可恢复的收据清理工作区二进制和未引用的冗余试验结果，并压缩大体积信号和可见性证据；`--apply` 应用或续跑已保存的计划。
- **边界**：产物路径由 `os.Root` 限制，写操作使用 SQLite 事务互斥和原子发布。

##### Python 工具与研究指南

`verify_fills.py`、`coverage.py`、`random_entry_baseline.py` 随技能安装，分别用于补充成交分析、经 `psql` 只读连接（`PGSERVICE` 或 `PGDATABASE`）检查物理 K 线覆盖（面向 TimescaleDB 的 `kline_*` 表结构）和随机入场基准。`run_io.py` 提供分析文件读写，`mcp_stdio.py` 以 `--read-only` 启动工作区二进制，为成交工具提供可选的只读行情连接。Python 工具的测试在 `research/strategy-research/tests/test_tools.py`。Go 自动核查读取时序 `detail.json`、订单 CSV 和信号日志。统一因子引擎的组合账本使用原有报告路径。

工作区研究指南要求短跑核对生效的初始权益和到期回调的实效。固定保护价按实际订单保留恰触与未触一档的对照。能在最短持仓门槛内到期的策略需核对实际入场成交、到期准入和退出成交。覆盖不足记入研究报告。见 [回放](../../research/strategy-research/references/replay_cn.md#试验协议)和 [BanBot API](../../research/strategy-research/references/banbot-api_cn.md#按策略核对首笔)。

#### 一键连接（配对码与令牌）

共享包 `web/mcp/pairing` 提供令牌存储、一次性配对码、TTL 策略、条目命名和提示词模板；`web/connect` 在其上提供两端共用的签发、列出、吊销与兑换服务（`connect.Service`）。

**令牌与配对码**

- **存储**：令牌只存 SHA-256；字段 `id`、`label`、`level`、`audience`、`scope`、`owner`、`created`、`expires`、`last_used`、`revoked_at`、`sha256`；JSON 文件 0600、目录 0700（研究端 `<datadir>/mcp/tokens.json`，实盘端为机器人数据目录下同名文件）；进程内加锁并在文件变化时重载，吊销记录保留 30 天。令牌前缀 `bbk_`。
- **配对码**：80 位（16 个字符，显示为四组）、15 分钟、内存存放，兑换成功后即删除，过期、未知、已用均报同一错误（`ErrInvalidCode`），不可重放；同时待兑换至多 64 个。按来源 5 分钟窗口内累计 8 次失败则锁该来源 15 分钟，另有全局上限（每分钟 60 次失败则全局锁 1 分钟）。
- **TTL 策略**（`pairing.DefaultPolicy`）：`read` 默认 7 天、上限 30 天，`operate` 默认 24 小时、上限 24 小时，`trade` 默认 8 小时、上限 24 小时。
- **命名与受众**：条目命名 `banbot-research`、`banbot-live-<name>`、`banbot-fleet`；受众 `research`、`live`、`fleet`。
- **创建约束**：创建令牌或配对码要求 `Creator.Human`（仅由已认证的人的路径设置）且级别不超过 `Creator.MaxLevel`，否则返回 `ErrNotHuman`/`ErrLevelExceeded`；研究端不接受 `trade`。令牌只是通道，不绕过实盘审批与真实账户限制。
- **实盘密钥的身份**：读取权限同创建人，写入与审批申请以 `agent:<id>` 记名（见「实盘审批包」）；`Store.Lookup(id)` 只返回可用令牌。
- **请求字符串复制**：fiber/fasthttp 的请求头、参数指向复用缓冲区，处理函数之后仍要保留的值须先复制。实盘应用开启 `fiber.Config.Immutable`；`web/op/clone.go`（`CloneStrings`、`CloneRequest`）覆盖绑定参数与转换成 `net/http` 的 MCP 请求；身份、客户端 IP、配对库写入处各自 `strings.Clone`（`web/live/request_copy_test.go`）。
- **提示词**：`BuildPrompt` 生成一句话提示词（只含配对码，中英文）。它让 Agent 用 `bot mcp connect <code> --client X --apply --skills` 一次性完成兑换、写配置、装 skills（仅 Claude Code 与 Codex 有已验证的 skills 目录）与自检，再运行 `bot mcp doctor`，中途不向用户确认。VS Code 的提示词带 `--token-env BANBOT_MCP_TOKEN` 并要求设置该环境变量；`generic` 同样带该参数，只保存令牌并打印片段，让 Agent 自行加入。结尾示例与写操作规则按研究端、单机器人、多机器人分别措辞。
- **守护测试**：`web/mcp/pairing/pairing_test.go`（`TestTokenStoresOnlyHash`、`TestTTLCaps`、`TestPrivilegeEscalationRefused`、`TestCodeSingleUseExpiryReplay`、`TestCodeConcurrentRedeemOnce`、`TestExchangeRateLimit`、`TestGlobalRateLimit`、`TestPromptSnapshotHasNoLongLivedToken`）。

**HTTP 接口**

- **兑换**：`POST {base}/api/connect/exchange`，请求 `{code, preview?}`，响应 `{server_name,url,auth:{type,token},level,role,node?,account?,expires_at}`；`preview:true` 只返回将授予的内容而不消耗配对码、不含令牌。研究端兑换接口挂在 `--mcp` 监听器上（`web/connect/service.go` 的 `WithExchange`，请求体上限 4096 字节、限流来源为 TCP 对端地址、响应 `no-store`），实盘端为公开的 `/api/connect/exchange`（`web/live/access/connect_api.go`）。
- **研究端管理**（沿用 Web 登录与同源检查）：`POST /api/dev/connect/code`、`GET /api/dev/connect/tokens`、`POST /api/dev/connect/revoke`（`web/dev/deploy/ops_setup.go`、`web/workspace/access/keys.go`）。研究端创建者固定为 `web-ui`，上限 `operate`；MCP 地址在每次调用时读取（`bot web` 先注册路由、后启动 MCP 监听），MCP HTTP 未监听时创建配对码返回 `conflict`。
- **实盘端管理**：`POST /api/bot/connect/code`（JWT 须为刚登录验证过的会话，账户角色 `admin`，body 带 `password` 重新验证并受登录限流；`api_server.mcp.enable` 必须开启；级别不超过 `min(api_server.mcp.level, 用户 mcp_level)`，超限时 403 指出限制它的键 `api_server.mcp.level` 或该用户的 `mcp_level` 及现值（`levelRefusal`）；scope 默认当前账户，其中每个账户都须是调用者管理的账户）、`GET /api/bot/connect/tokens`（仅自己创建的）、`POST /api/bot/connect/revoke`（同样要求刚登录验证过的会话）。
- **创建响应**：`{code,expires_at,token_ttl_seconds,level,role,client,server_name,url,prompt}`。
- **MCP 传输**：研究端见上文「API 令牌」。实盘端经 `mcpTokenAuth`（`Access.McpTokenAuth`，仅用于 `/api/mcp`），令牌以创建者身份运行，受用户 `allow_ips`、`mcp_level`、`acc_roles`、令牌 scope 与 `api_server.mcp.level` 约束，不带 JWT 过期与验证标记，因而不能审批、创建令牌或访问其它仪表盘接口。

**CLI**（`cli/mcp/mcp_connect.go`、`mcp_install.go`、`mcp_skills.go`）

- **`bot mcp connect <code|URL> [--client auto|…] [--from BASE] [--apply|--yes] [--token-env V] [--scope user|project] [--skills]`**：默认只预览（不消耗配对码），`--no-doctor` 跳过自检。应用时先对所有目标做预检再兑换；`--client generic --apply` 不带 `--token-env` 时在任何请求前拒绝（没有配置文件可写，避免白白用掉配对码）；令牌写入用户级客户端配置（0600）与 `~/.banbot/mcp/<name>.token`（目录可由 `BANBOT_MCP_HOME` 改），并记录 `connections/<name>.json`（不含令牌）。`--from` 缺省为 `http://127.0.0.1:8001` 或 `$BANBOT_CONNECT_URL`。兑换请求被拒且回应不是兑换接口的（401 JSON 错误）时，用免登录的 `GET /api/ping` 辨认对端并说明配对码未消耗：研究 Web 界面端口（`{"status":"dev","mcp":…}` 或 `realm="BanBot WebUI"` 的 401）给出应用的 MCP 地址，MCP 关闭的机器人仪表盘（`pong`）指出 `api_server.mcp.enable`，其它地址指出端口不对。服务端返回的 MCP 主机必须与签发主机一致，非本机明文 http 须 `--allow-insecure-http`；项目级配置写明文令牌须 `--force`。VS Code 的默认写入位置是项目的 `.vscode/mcp.json`，按项目级处理：用 `--token-env`（写 `${env:V}` 引用）或 `--force`，否则在兑换前拒绝；`auto` 下只跳过 VS Code 并继续配置其他客户端；写了明文时提示文件位置并要求不纳入版本控制。
- **`bot mcp install --role/--name/--url/--token-env/--token-file/--scope --client auto|vscode|gemini|windsurf|…`**：复用同一安全编辑器（拒绝符号链接、锁文件、备份、原子替换）。HTTP 条目仅在名称为 `banbot-*` 且 URL 以 `/api/mcp` 结尾时视为受管，其它同名条目保留并报错；Codex 用 `# BEGIN/END BANBOT MCP <name>` 标记块。
- **`bot mcp doctor --url/--name`**：检查 HTTP 握手、服务名前缀 `banbot`、工具集（`readOnlyHint` 为 `false` 的工具计入可写；缺少该声明的旧服务端按研究注册表同名工具的等级判定）和令牌有效期。`--name <条目> --client <客户端>` 在握手通过后还会确认该客户端自己的配置文件里确实包含该条目（`generic`/`auto` 无固定文件则跳过）。
- **`bot mcp status [--datadir] [--config …] [--account A] [--expect read|operate|trade] [--url BASE] [--json]`**（`cli/mcp/access.go:buildAccessReport`）：不需要运行中的服务。用与 `trade` 相同的加载器和静态预检读配置，读 `<datadir>/mcp/tokens.json`（不创建、不显示密钥），输出环境类型、MCP/审批状态、用户与密钥，以及每个账户上 `agent:*` 与每个可用 `agent:<id>` 可申请的动作、品种/策略/限额、脚本动作、通知是否能到达人和问题列表。规则选择用 `web/approval/select.go:ConfiguredRule`（服务自身的 `configuredRule`），其余按 `InitApprovals` 与 `Violation` 的条件判断；熔断、暂停、脚本预授权等运行期状态不读。模拟与真实账户都发 `approval_notify`，`notification.channels` 列出能送达的渠道，没有则告警；`server.dashboard_url` 是 `api_server.mcp.gateway_link.dashboard_url`，开启审批而未配置时告警（审批链接为相对路径）。弱口令是问题项（`users[].weak_password`）：默认 warning，仪表盘绑定非回环地址时、或非纸面且 `--expect trade` 时为 error，error 使 `--expect` 失败。`--url` 另探测公开的 `/api/ping` 与仅在 MCP 开启时挂载的 `/api/connect/exchange`。`--expect` 做不到时退出码 2。
- **`bot mcp setup --pairs P[,…] [--account A] [--strategies …] [--client C] [--key tk_…] [--user U] [--exit-only] [--max-order X] [--replace-rule] [--allow-real] [--allow-weak-password] [--apply]`**（`cli/mcp/setup.go`）：默认只打印脱敏差异与改后可做的事。账户任一可登录管理员口令弱（或所有管理员都没有口令）时方案标为 `BLOCKED` 并给出要改的键，`--apply` 不写入、退出码 2；仅纸面且绑定回环地址时 `--allow-weak-password` 可放行。最小改动：开启 `api_server`、`mcp`（级别 `trade`，`--exit-only` 为 `operate`）与 `approvals`（缺节点时写 `main`），按需把创建密钥的用户提到同级 `mcp_level`，过短的 `jwt_secret_key` 换成随机值，不创建用户或口令；添加一条规则（`force_enter`+`close_order`，品种按账户市场补全成完整符号，不接受通配）。限额以单笔本金 S（`stake_amount`×账户 `stake_rate`、受 `max_stake_amt` 限制；`stake_pct` 用配置钱包）计：`max_order` 入场 `legal`=S、平仓报价币=2S，`max_cumulative` 为其 3 倍，`max_calls` 6、`max_in_flight` 1；非纸面另写 `daily_max_calls` 10、`daily_max_notional` 为 `max_order` 的 5 倍、`valid_until` 7 天。非纸面要求配置已有 `allow_real_account`（从不代写），`env: prod` 另须 `--allow-real`。同账户同主体已有不同规则时保留，除非 `--replace-rule`。写入只改 `config.local.yml`（不含 `api_server` 时仅追加一段，否则改 YAML 节点树保留注释），先备份再原子写；被 `--config` 文件覆盖时拒绝。
- **`bot mcp token create|list|revoke`**：管理本机研究端令牌（`--level` 为 `read` 或 `operate`），提升到 `operate` 需要交互式终端。
- **`bot mcp skills install`**：把内嵌 skills 写入 Claude Code/Codex 的 skills 目录（其它客户端需 `--dir`），不覆盖手写目录；`skills install` 与带 `--skills` 的 `mcp install`/`connect` 接受 `--lang en|cn`，不传时按 `pkg/sysx.PrefersChinese`：`LC_ALL`/`LC_MESSAGES` 指明语言时以其为准，否则 `LANG` 或 macOS 界面语言为中文即取中文。中文配对提示词（`web/mcp/pairing/prompt.go:BuildPrompt`）显式带 `--lang cn`，研究端另要求调用 `get_skill`/研究指南时传 `lang: "cn"`。MCP `get_skill` 与 `get_strategy_research_guide` 接受 `lang`，默认 `en`。
- **客户端格式**（`web/mcp/client_remote.go` 的 `RemoteEntry.Entry`）：Claude Code `{type:http,url,headers}`（用户级 `~/.claude.json`、项目级 `.mcp.json`）、Cursor `{url,headers}`、VS Code `.vscode/mcp.json` 的 `servers`（`type:http`，已核实）、Gemini CLI `~/.gemini/settings.json` 的 `httpUrl`+`headers`（已核实，headers 中环境变量展开未核实）、Windsurf `~/.codeium/windsurf/mcp_config.json` 的 `serverUrl`+`headers`（未核实）、Claude Desktop 经 `npx mcp-remote` 桥接且不支持环境变量引用（未核实）、Codex `url`+`bearer_token_env_var`/`http_headers`。
- **安装脚本**：`scripts/install/`（`install.sh`、`install.ps1`，支持 dry-run（`--dry-run`、`-DryRun`）、校验 `checksums.txt`、`install.sh` 仅在 `--sudo` 时使用 sudo），依赖 Release 附带 `banbot_<tag>_<os>_<arch>.tar.gz`（Windows `.zip`）与 `checksums.txt`，由 `.github/workflows/release-binaries.yml` 在推送 `v*` 标签时构建上传（可手动触发补发）；Release 缺少这些资产时安装脚本会 404。

#### Web UI 覆盖工具

这些工具与 REST 路由共用同一核心：已迁移的读工具直接是 `op.Operation`（`op.MCP` 注册，见「Web Operation 层与 OpenAPI」），其余工具调用从 REST 处理器抽出的核心函数（`xxxCore(ctx, …)`），REST 路由是其薄包装。核心返回的错误按统一错误表映射（`ToolError` 原样保留，`errs.Error` 按 `CodeOfErrs`，实盘读核心中无分类的内部错误报告为 `unavailable`，见 `web/live/common/mcp_bridge.go`）。写工具使用 `mcp.Idempotency`（进程内账本，256 条，同键同参数重放首个成功结果，异参 `conflict`，失败不缓存）。描述前缀 `[research]`、`[live]` 见「权限、传输与注册表」。研究任务类工具（提交、比较、查询、数据任务）的失败经 `devapi.McpResearchTaskError` 分两类：调用方的问题（参数、配置校验、对象不存在、冲突、限流）原因原样返回并带 `next`，其中的绝对路径只保留文件名、连接串凭据打码；其余一律为 `internal`，原因是固定文字加错误 ID，完整错误按该 ID 记入服务端日志。

研究端在 `DevServer.MCPRegistry`（`web/dev/mcp_tools.go`）汇总注册。各工具所在文件：

| 注册入口 | 文件 |
|---|---|
| `RegisterMCPKline`、`RegisterMCPData`、`RegisterMCPDataMaintenance` | `web/dev/data/{mcp_kline,mcp_data,mcp_data_maint,ops_symbols}.go` |
| `RegisterArtifactTools`、`RegisterMCPBacktestManagement` | `web/dev/backtest/mcp_tools.go`、`web/workspace/btops/mcp.go` |
| `RegisterMCPSetup`、`RegisterMCPDeployControls`、`RegisterMCPPackageStatus` | `web/dev/deploy/{ops_setup,ops_deploy,ops_package}.go` |
| `RegisterMCPFactor`、`RegisterMCPResearchTasks` | `web/dev/research/{ops_factor,mcp_research_tasks}.go` |

| 工具 | 级别 | 说明 |
|---|---|---|
| `get_kline`、`get_indicator_catalog`、`calc_indicator` | read | K 线读取（参数 `market` 可选，为运行时市场标签，缺省在全部市场内查找 `symbol`；范围至多 1500 根，即 `base.KlineToolOp`）与纯计算指标（至多 20000 行）。 |
| `list_symbols`、`get_data_coverage`（与 `GET series_ranges` 同一操作）、`submit_data_download` | read、read、run | 品种页（`market` 标签可选，按 SID 排序，每项为 `SymbolView`）、按 `source`/`timeframe`/`sid` 查询存储覆盖，`submit_data_download` 以 `market` 标签（运行时有多个市场时必填）、`pairs`、`periods` 排队幂等下载。 |
| `get_symbol_info`、`get_symbol_gaps` | read | 品种数据范围与缺口分页（按 `id`（sid）选品种，`limit` ≤ 1000；缺口按品种所在表族与存储周期的 `bar_<family>_<tf>` 范围行查询，市场由品种决定）。 |
| `run_data_maintenance` | edit | `export`/`import`/`purge`/`correct`，任务化，`folder` 须在数据目录内；`purge`/`correct` 的 `market` 为市场标签（多市场运行时必填）。批准前只返回计划（`wdata.StartTool` 的非强制路径），见「研究端破坏性操作确认」；下载仍用 `submit_data_download`。 |
| `get_backtest_benchmark`、`get_opt_trial_detail`、`get_task_artifact` | read | 基准对比、优化 trial 详情、构建产物名称与大小（不返回文件）。 |
| `update_bt_note`、`delete_bt_reports` | edit | 备注（≤ 2000 字符）与删除已结束回测（≤ 50 个；运行中拒绝；删除须经确认）。 |
| `create_strategy`、`manage_strategy_file` | edit | 新建策略（固定模板，不生成 agent 脚手架）；`.go` 文件重命名或删除（删除须经确认）。 |
| `get_onboarding_status`、`get_setup_config`、`get_setup_yaml` | read | 首检状态与脱敏配置，密钥保持脱敏；与对应 REST 路由是同一个 Operation。 |
| `preview_setup_config`、`apply_setup_config`、`test_setup` | read、edit、run | 配置 YAML 编辑须先预览（校验与行 diff，不写入）再经确认应用，摘要过期返回 `conflict`；`test_setup` 的 `target` 为 `database` 或 `market`（可带 `market` 标签），检查数据库或该市场数据场所的公开行情连通性。校验共用 `setup.Service` 的 YAML 准备流程。 |
| `factor_validate`、`factor_draft`、`factor_params_draft` | read | 因子表达式编译、草稿编辑与参数草稿，只返回文本。 |
| `factor_research_submit`、`factor_research_status`、`factor_research_artifact` | run、read、read | 因子研究任务，须开启研究开关（`web --factor-research`，未开启返回 `forbidden`），一次一个任务，结果分页。 |
| `get_deploy_options`、`preview_deploy`、`start_deploy`、`stop_deploy` | read、run、edit、edit | 仅模拟盘部署，注册在回环认证注册表（同 `list_deployments`）。`start_deploy` 返回脱敏预览，`start_deploy`/`stop_deploy` 须经确认，实盘账户由预览服务拒绝。 |
| `get_deploy_package_status` | read | 只读服务器包构建状态。不提供包创建：响应带一次性访问密钥，不能进入模型上下文。 |

**研究端破坏性操作确认**（`web/workspace/confirm`）。`apply_setup_config`、`delete_bt_reports`、`manage_strategy_file`（delete）、`run_data_maintenance`、`start_deploy`、`stop_deploy` 经 `Store.Ask`/`Store.Run`：

- MCP 客户端（任何未经 `confirm.InUI` 标记的调用）：`confirm: true` 返回 `forbidden`；首次调用返回 `confirmation_required`、`confirm_id`、`confirm_url`（`/ai#confirm=<id>`；`bot web` 按自身监听地址给出绝对 URL，通配地址取 `127.0.0.1`，从不取请求头）、`expires_at_ms`、`preview`，不执行；用户批准后以相同参数加 `confirm_id` 重发。确认项绑定工具名、参数哈希（不含 `confirm`/`confirm_id`）与目标状态摘要（报告为 ID/状态/创建时间/路径，策略文件为内容摘要，数据维护为计划、品种与目录文件清单，部署为预览或运行摘要及运行是否已存在，配置为两个工作区文件的摘要与改动项），TTL 5 分钟、一次性、仅内存、每进程至多 50 个。同一请求复用同一项；被拒绝的请求在过期前不能重提。未批准或被拒返回 `forbidden`，过期、已用、换参数或目标变化返回 `conflict`，均带 `next`。消费发生在幂等段内，已执行调用按同一 `idempotency_key` 重发得到原结果。确认项记录发起方（`mcp.Caller`，仅供展示、不参与授权）：研究 API 密钥取签发时的标签（`Registry.SetKeyLabels`、`connect.Service.TokenLabels`），否则取客户端在 `initialize` 中自报的名称并标注为自报；去掉控制与不可见字符、至多 64 字符，相同请求的不同发起方一并列出。
- 配置预览（`setup/review.go:ReviewYAML`）逐键列出改动，值按编辑视图遮盖（密钥改动仍列出），超过 500 项拒绝。研究端启用脚本不在此列：客户端回传 `fingerprint` 确认，研究节点上没有人参与。
- 浏览器内置助手：`dev/api_dev.go:regAgentAPI` 以 `confirm.InUI` 标记其调用，沿用对话内确认后传 `confirm=true`。
- 批准接口（`dev/ops_confirm.go`，仅 REST）：`GET /api/dev/confirms`、`POST /api/dev/confirms/decide`（`{id,approve}`）。后者在开发端鉴权与同源校验之上要求带匹配的 `Origin`、JSON 请求体、无 Bearer 凭据。它区分不了持有 Web 密码（或无密码时本机任意进程）而伪造请求头的客户端。
- `Store` 仅在 `RegAPI` 挂载批准接口后启用；`bot mcp`（stdio）下这些工具返回 `forbidden`。
- 界面：`/ai` 页的 `ui/src/lib/ai/PendingConfirms.svelte` 轮询列表，预览与发起方一律按纯文本显示；开发端布局另在标签页可见时每 10 秒查询一次（`ui/src/lib/visible-poll.ts`），导航的 `/ai` 项以角标显示待批准数（`ui/src/lib/ai/pending.ts`）。卡片按固定字段顺序展示预览与剩余时间（m:ss）；批准后提示让 AI 重发请求，拒绝有回执，没有待批准项时显示一行说明。
- 测试：`web/dev/confirm_test.go`、`web/dev/deploy/confirm_test.go`。

守护测试：`web/dev/mcp_coverage_test.go` 的 `TestMCPCoverageToolsAreLabelledAndLeveled`（表中工具的级别、`[research]` 前缀、写工具必有 `idempotency_key`，部署控制与包导出不在默认注册表）、`TestMCPCoverageWritesNeedWriteLevel`（写工具在 `run` 级别被拒）。研究端 `--read-only` 集合见「权限、传输与注册表」：上表所有 read 工具自动在内（`factor_research_*`、`get_deploy_package_status` 仍受研究开关约束）；研究档诊断放行等级不高于 `run` 的工具，`test_setup` 与 `factor_research_submit` 属其中。模型外发白名单（`web/agent/privacy.go`）对本表工具只含元数据：`get_onboarding_status`、`get_symbol_gaps`、`get_symbol_info`、`get_indicator_catalog`、`factor_validate`，`factor_research_submit/status` 只回传任务 ID 与状态，其余结果（配置、K 线、报告、部署预览）仅在浏览器可见。

实盘端的读工具与仪表盘路由是同一批 `op.Operation`（`web/live/{portfolio,orders,dashboard,gwlink}/ops_*.go`，`get_kline` 在 `web/live/gwlink/mcp_kline.go`，注册入口 `Link.LiveMCPRegistry`）：REST 经 `Core.AccountPrincipal`（写操作再按账户角色检查），MCP 经 MCP 身份。

- **`read`**：`get_equity_curve`（直接调用 `ReadEquityCurve`）、`get_strategy_equity`（`/strategy_equity`，`start_ms`/`end_ms`，`portfolio.ReadStrategyEquity` 读 `trader.ReadStrategyEquity`，返回 `metrics.StrategyEquity` `schema_version` 1，市场取 `SymbolMarket(symbol).Label`，含当前时刻的实时点；无任务返回空数组）、`get_today_stats`、`get_statistics`、`get_group_stats`（`group_by` 为 `symbol`、`strategy`、`enter_tag`、`exit_tag`）、`get_task_pairs`、`list_incomes`（`/incomes`，收益与返佣页的收益历史，`type` 如 `REALIZED_PNL`，`next_cursor` 是不透明的复合游标：末条时间加该毫秒内已返回行的摘要，下一页从该时间（含）重取并剔除已返回行，同一毫秒的多条记录跨页不丢不重；仍接受旧的纯时间游标；单一毫秒超过 1000 条时跳到下一毫秒，见 `web/live/orders/income_cursor.go`。分页假定交易所适配按 `since`（含）返回最早的若干条）、`list_exchange_orders`（`/exchange_orders`）、`get_exchange_positions`、`get_close_preview`（平仓前预览，不平仓）、`get_trade_download`、`get_notification_status`（只返回渠道状态，不含凭据）、`get_kline`。
- **`operate`**：`refresh_wallet` 与 `start_trade_download`（须 `idempotency_key`）。二者只读取交易所数据，不下单。
- **未提供**：`close_exchange_position`、`apply_config_edit`、`test_notification` 与 `calc_profits`。前两者须经审批流（新增审批动作，属审批模块）；`calc_profits` 会更新订单浮盈与移动止损，并非只读；通知测试按既有约定仅限仪表盘管理员。
- **守护测试**：`web/live/mcp_coverage_test.go` 的 `TestLiveCoverageToolsAreLabelled`（上述工具存在、`[live]` 前缀，四个未提供工具不可达）、`TestLiveCoverageWritesNeedOperateLevel`、`TestLiveNotificationStatusHidesCredentials`。

#### 脚本 MCP 工具与确认

脚本工具实现在 `web/scriptmcp`，开发端与实盘端共用同一套处理器，各自注册到自己的 `mcp.Registry`；实盘只读网关不含任何脚本工具（`gateway.IsAccountRead` 白名单不包含）。存储、版本注册表、Providers、审批与审计经 `scriptmcp.Env` 注入：

- 开发端：`scriptrun.NewEnv`（`web/workspace/scriptrun/fromscript.go`）建立脚本目录（`config.ResolveScriptDir`）文件库（`Backend` 适配 `script.Store` 与 `script.Registry`），`web/dev/editor/script_task.go` 注册工具；没有数据目录时无 Env，工具返回 `unavailable`。
- 实盘端：`entry/script_host.go` 在运行时装配时经 `scriptmcp.BindLiveEnv` 绑定宿主接线模板（`scriptmcp.LiveEnvOf` 读取），`web/live/safeguard/mcp_script.go` 的 `ScriptEnv()` 从模板派生出带账户身份、`Approver` 与 `PreAuth` 的 Env；未绑定模板则不注册脚本工具。`scriptShared` 按账户登记各运行时（`bind`/`depsFor`）：脚本通知（`stratNotifier`）按任务的账户、预授权守卫的消息（`scriptShared` 作为守卫的 `Notifier`，按消息的账户）经该账户自己的通知会话发出，MCP 读取提供者绑定在各自运行时上；不带账户且存在多个运行时的消息被丢弃而不是走最后启动的运行时；`allow_real_account` 要求全部运行时都允许（`TestScriptHostRoutesByAccount`、`TestScriptHostAllowRealNeedsEveryRuntime`）。

`get_kb` 的 `script` 主题由 `script.Specs()` 生成槽位契约，样例经 `script.Compile` 验证（`script/kb_ref_test.go` 的 `TestScriptKBGeneratedFromSpecs`）。

| 工具 | 级别 | 说明 |
|---|---|---|
| `script_api_ref` | read | 槽位契约（入口、输入输出、能力上限、超时）、能力说明、限制和样例，数据取自 `script.Specs()`，可按 `slot` 过滤 |
| `script_validate` | read | 只编译，返回 meta、哈希、能力；用户可修复的失败作为 `ok:false` 结果返回，带 `error.hint` 与 `suggestion` |
| `script_run` | run | 校验加试跑一步完成，恒为 dry run（通知、意图、UI 命令只捕获）。入参为 `source` 或 `name`+`version`，加 `slot`、`params`、`input`、`asof_ms`、`hash`（钉住版本哈希）、`async`、`idempotency_key`。同步预算 8 秒（`SyncBudget`），结果 JSON 上限 1 MiB（`MaxResultBytes`）；非 research/ui 槽位按槽位自身预算试跑。research/ui 槽位超时或 `limit` 类失败、或任何槽位的结果超过上限时，转任务档并返回 `limit` 与 `task_id`；`async:true` 直接走任务档。任务档经 `scriptmcp.Env.TaskSubmitter` 提交，未给 `idempotency_key` 时由请求内容派生；没有提交器返回 `unavailable` |
| `put_script` | edit | 校验后追加版本，返回 `version` 与 `hash`；名称须匹配 `^[a-z][a-z0-9_-]{0,63}$`，`note` 至多 500 字节，源码至多 256 KiB（`MaxSourceBytes`）；源码相同于最新版本时不新增 |
| `get_script`、`list_scripts`、`get_script_history`、`get_script_runs` | read | 读取版本源码、列表（含 `active`）、历史和最近运行记录（游标分页，`source.next_cursor`） |
| `activate_script`、`rollback_script`、`disable_script` | edit | 经确认策略（见下）判定后生效、等待确认或拒绝。实盘节点上 `slot:signal` 脚本的启用与停用经信号执行器（`entry/script_signal_registry.go`）：`symbols`/`timeframes`/`cron` 与调用者账户随启用落盘并开始触发。待批准项带 `symbols`/`timeframes`/`cron`/`capabilities`，AI 安全页展示给批准人 |
| `propose_script_preauth` | edit | 实盘端专有：提出预授权规则提案（脚本、哈希、品种、carrier、`max_cost`、每日名义与次数、`valid_hours`≤168、`reduce_only`），只生成待批准项，返回 `approval_id` 与限额摘要；Agent 无法创建或批准规则 |
| `list_script_preauth`、`revoke_script_preauth` | read / operate | 列出规则（含当日用量、待批准提案）；撤销规则（降权，允许 Agent） |

实盘节点上 signal 槽脚本的启用、回滚与停用经 `RemoteCommandService`（`script_activate`/`script_disable`）作用到调用账户的信号运行器（`web/live/scriptreg/registry.go:Registry`）：`activate_script` 带 `symbols`+`timeframes`、`cron`、`tick_ms`（`onTick`）或 `order_events`（`onOrder`）（交易脚本另带 `carrier`、`max_cost`）后立即运行或热替换，回滚沿用当前运行配置，停用即停止；熔断时拒绝启用与回滚。没有信号运行器时启用返回错误。

三个预授权工具是 `web/live/safeguard` 的 `scriptPreAuthAgentOps` 中的 MCP 专用操作，返回类型化对象（提案含 `summary`、`tell_user`）；`propose_script_preauth` 可经网关写转发。待批准项（提案与脚本变更确认）按申请人、类别、脚本与 `idempotency_key` 去重：参数相同返回原待批项，参数不同（限额、品种、有效期、脚本哈希/版本、指纹、说明）返回 `conflict`（`key already used with different parameters`）；原项已决定或过期后同键可新建。

**确认策略**。`script.Confirm`（`script/confirm.go`）是 MCP、Telegram 与界面共用的纯函数，返回 `ConfirmDecision`：`Required`、`Blocked`、`BlockedWhy`/`BlockedCode`，以及与 `Reasons`/`PreviewHints` 平行的 `ReasonCodes`/`HintCodes`。规则：

- `put` 永远无需确认。
- 免确认：只含 data.read、query、notify、ui、kv 的 research/ui 脚本，以及仅含 notify 的 signal 脚本（生效后附 `notify_user` 并写审计）。
- 需要确认：strategy 槽、含 trade 能力、实盘账户上的 filter 槽、替换正在生效的 strategy 或 trade 脚本、含 net 能力；dry_run/paper 环境含 trade 仍需确认。
- `Blocked`：真实账户含 trade、且没有覆盖该脚本哈希的预授权规则（`disable` 不受阻）。有预授权规则时仍需人工确认本次变更。

**处置**。`Blocked` 返回 `forbidden` 并带 `blocked_why`。`Required` 在研究端返回 `confirmation_required`、`fingerprint`、原因与预览提示，用户同意后以相同参数加 `confirm_fingerprint` 重发；实盘端交给 `Env.Approver`（`web/live/safeguard` 的 `liveScriptApprover`）：生成待批准项（有效期 10 分钟），返回 `approval_id`、`approve_path`，只有 admin 输入密码经 `POST /api/bot/script_approvals/approve`（体含 `id` 与 `password`）才执行，执行前用 `Recheck` 重算指纹，脚本、激活范围或预授权规则已变化、或熔断已触发时置为过期而不执行。未接入审批通道的实盘节点返回 `unavailable`，不接受指纹回填。无需确认则直接生效并附 `notify_user` 提示。

**指纹**覆盖环境、操作类型、脚本名、哈希与版本、槽位、能力清单、meta 订阅与周期、触发的品种、周期与 cron、账户、carrier、`max_cost`、被替换版本的哈希和覆盖该脚本的预授权规则 ID。

**实盘预授权 REST**（`web/live/safeguard/script_preauth_ops.go`，前缀 `/api/bot`，均为 `op.Operation`，输入体用 JSON，错误为统一信封）：

| 路由 | 操作名 | 说明 |
|---|---|---|
| `GET /script_preauth[?script=&include_inactive=1]` | `list_script_preauth_rules` | 返回 `{enabled, real_account, can_create, items[], kill_switch, latched, paused, max_valid_hours}` |
| `POST /script_preauth` | `create_script_preauth` | admin + `password`；体 `{script, hash, carrier?, symbols[], max_cost, daily_max_notional, daily_max_count, reduce_only?, valid_hours \| valid_until_ms, valid_from_ms?, password}` |
| `POST /script_preauth/revoke {id}` | `revoke_preauth_rule` | 写角色 |
| `POST /script_preauth/resume {password}` | `resume_script_trading` | admin；熔断复位后恢复脚本交易 |
| `GET /script_approvals?cursor=&limit=` | `list_script_approvals` | 返回 `{items[], next_cursor?, pending_count, can_approve, ttl_seconds}`；提案与激活/回滚审批按创建时间倒序，非 admin 只见自己的，`limit` 最大 100（缺省 50） |
| `POST /script_approvals/approve {id, password}` | `approve_script_approval` | admin，不得自批；预授权提案批准后规则从批准时刻起算有效期 |
| `POST /script_approvals/reject {id}` | `reject_script_approval` | admin，不得自驳 |

**级别、幂等与审计**。开发端 `edit` 级别随 `--mcp-write` 开启（`web` 默认开启，`--mcp-write=false` 关闭；`mcp` stdio 默认关闭）。实盘端 `edit` 对应 `trade` 级别，`script_run` 对应 `operate`。写工具要求 `idempotency_key`（1–128 字节，无空白），同键同参数重放原结果（进程内账本，限 2048 条），异参返回 `conflict`。`--read-only` 集合由工具声明的等级派生（`Registry.ReadOnly`），脚本读工具（`script_api_ref`、`script_validate`、`get_script`、`list_scripts`、`get_script_history`、`get_script_runs`）为 `read` 级自动在内；研究档诊断（`run` 级及以下）额外放行 `script_run`（`cli/mcp/mcp_doctor.go`）。每次状态变更、拒绝和等待用户确认都写审计（默认日志，可由 `Env.Audit` 接入）。浏览器助手对脚本工具结果的外发规则见「浏览器助手」。

**脚本管理页 REST**（均为 `op.Operation`）：

- 研究端（`web/dev/editor/script_task.go` 的 `ScriptOps()`，沿用开发鉴权，前缀 `/api/dev`）是 `scriptmcp.ReadOps` 与 `scriptmcp.WriteOps`：`GET /script/{list,history?name=,get?name=&version=}`；`POST /script/run`（`{name,version?|source,slot,params}`，用户可修复的失败以顶层 `error` 返回）、`/script/confirm_preview`（`{kind,name,version}`，返回 `ConfirmDecision`）、`/script/{activate,rollback,disable}`（`{name,version,confirmed}`，登录用户即确认人；需要确认而 `confirmed` 为 false 返回 409，`Blocked` 返回 403）。写操作为仅 REST（`NoMCP`）。
- 实盘端（`web/live/safeguard/script_api.go` 的 `ScriptReadOps()`，前缀 `/api/bot`，沿用账户状态鉴权）只有读路由 `GET /script/{list,history,get}`；节点未安装脚本环境时 `list`/`runs` 返回空数组，其余返回 404。
- 两端另有 `GET /script/runs?name=&limit=&before=`：`limit` 默认 50、最大 200，`before` 为运行 ID 游标，复用 `get_script_runs` 的运行记录，返回 `{data: RunRecord[]}`。实盘端的运行记录是进程内 500 条环形缓冲（`entry/script_host.go`）：除 `script_run` 外，signal 槽的每次 bar/cron 触发（`scriptsignal.Options.OnRun`，`origin: runtime`，含失败）也写入，重启后清空。
- `list` 项含 `auto_rolled_back`（当前状态是否为最近一次自动回滚的结果，真时带 `auto_rolled_back_at_ms`、`auto_rolled_back_from`）；`active.activated_ms` 与 `history` 项的 `activated_ms`（仅生效版本）取自 `index.json` 的 `activatedMS`，`history` 项含 `author`。自动回滚事件由 `script.Shared` 的 `RecordAutoRollbacks` 写入 `<name>/events.json`（最多 50 条，原子写）。回滚只落到曾经生效过的版本（`index.json` 的 `activated`，按最近生效排序）：自动回滚取最近生效过且未标记失败的版本，手动回滚未指定版本时取编号更低者中最近的一个；只保存过的版本不会因回滚生效。
- `confirm_preview` 的 `ConfirmDecision` 含 `reason_codes`、`hint_codes` 与 `blocked_code`。
- 页面（`ScriptManager.svelte`）：刷新时重读所选脚本的版本列表（在看最新版本且未编辑时跟到新版本）；启用/回滚后停在该版本；状态只依据运行中版本的最近一次运行判定失败，试跑其他版本不影响。

**`script_run` 的 Providers** 与任务档一致（`scriptrun.DefaultProviders`）：有数据运行时时提供数据读取，另加一个无依赖的 `Querier`，`ctx.orders`、持仓与余额读取返回 `unavailable in this environment` 错误；research 槽的 `query` 能力因此在试跑中不可用。

**任务中心读取**。`list_tasks` 按任务 ID 倒序读取任务中心，可按 `mode`（`data_download`、`data_import`、`data_export`、`build`、`backtest`、`optimize`、`script_run`）和数值 `status` 过滤，翻页将 `source.next_cursor` 传为 `cursor`。`get_task_center_status` 用 `task_id` 查询单条记录，`banbot://tasks/v1/{task_id}/status` 提供同一状态快照，返回 ID、类型、状态、阶段、进度和创建时间；日志、参数、配置和文件路径不在该视图中。`--read-only` 包含这两个工具（等级为 `read`）。

**托管部署读取**。`list_deployments` 和 `get_deployment` 读取托管模拟部署最近 50 条记录或指定 `id` 的状态，返回 ID、账户、状态和可用的退出码。仅当开发 Web 在回环地址启用密码保护及部署功能时，直接连接回环 MCP HTTP 的认证客户端可发现和调用（`web/dev/mcp_tools.go` 的 `mcpHTTPHandler`）；转发请求、stdio 和浏览器助手无此入口。

**数据下载与维护任务**。下载、导入、导出各记一条任务中心记录（`data_download`/`data_import`/`data_export`），失败时状态与分类原因落在该记录上；导出目录已含归档时提交直接返回 400。开发 UI 从助手的下载任务引用进入 `/data/download?id=`，经 `GET /api/dev/download_task` 读取 `data_download` 类型的任务。页面展示品种、周期、创建时间、数据时间窗和状态，运行中每三秒刷新，并可打开任务中心的同一任务。`purge` 只按周期删除：它清除所选周期的全部 K 线（与 `kline purge` 相同），请求带 `startMs`/`endMs` 返回 400，确认文案写明删除全部，并会一并删除这些品种的复权因子与公司行为。确认执行的 `POST /api/dev/data_tools` 下载和导入返回 `task_id`，分别以 `data_download`、`data_import` 写入数据目录的 SQLite；MCP 下载的任务与幂等索引在同一事务提交。

- 阶段：维护任务详情（`web/workspace/task/maintenance.go`）记录阶段、综合进度、最近保存时间、写入记录数和最多八条固定事件代码。下载为 `preparing` → `downloading` → `completed`，导入为 `preparing` → `importing` → `updating_ranges` → `completed`。失败或取消保留最后执行阶段，并追加 `failed` 或 `cancelled` 事件；重启后仍为运行中的任务显示 `interrupted`，不会自动续跑。
- 记录数：统计存储写入返回的已接收 K 线行，包含覆盖写入，不代表数据库的净增行数或 QuestDB WAL 的即时可见行数；旧任务的计数可能缺失。
- 失败：界面按 `failure_code` 显示 `archive_read`、`archive_invalid`、`storage`、`exchange`、`selection`、`timeout` 或 `unknown` 类别，详细原因保留在开发服务日志。
- 取消：只作用于当前实例正在执行的任务，重复取消返回原取消状态。下载在请求、批次和所有权等待边界检查取消，导入在归档预检之后及数据块和范围处理边界检查取消；正在执行的交易所 REST 调用、写入或归档预检可能先完成。已写入的数据保留，运行槽位在后台退出后释放。数据库记录可在重启后查询。

**回测与优化工具**：

- `cancel_task` 接收 `task_id`，通过 Web 取消服务处理排队或由当前实例运行的回测、优化、数据下载导入和脚本运行；与 REST `POST /cancel_task` 是同一操作。重复取消返回同一状态。
- `rerun_backtest` 从已保存的配置快照新建任务。`submit_backtest_batch` 接收内联配置列表，`submit_backtest_grid` 展开时序数值参数网格，单批最多 64 个任务。批次收据和任务原子写入，`get_backtest_batch` 按 `batch_id` 查任务 ID。
- `get_backtest_config_snapshot` 和 `get_backtest_report_snapshot` 提供脱敏产物。`get_backtest_order_lifecycle` 和 `get_backtest_factor_timeline` 支持按结果索引查询和有界翻页，旧产物缺失可单独辨认。
- `search_backtest_logs` 按 `cursor`（字节游标）和 `limit`（字节窗口）分页搜索日志。失败任务优先搜索脱敏的子进程输出 `command-error.log`，缺失时搜索报告日志 `out.log`。
- `compare_backtests` 接收 2 至 8 个互异的 `task_ids`，沿用 `compare_metrics` 的输入差异和指标，`metric_deltas` 按任务顺序给出相对首项的差值，缺失指标的差值为 `null`。
- `compare_backtest_results` 是只读工具，接收 `left_task_id` 和 `right_task_id`，沿用开发 API 的任务状态和文件范围校验，返回两份结果产物是否相等及首个差异的 JSON Pointer。
- `submit_optimize` 复用工作台服务，要求 `idempotency_key`，可用实例配置或内联 YAML，重试同一键返回原任务 ID。`get_task` 可查询优化状态。`get_optimize_trials` 返回进度、试验和滚动窗口，按不透明 `cursor` 与 `limit` 分页（两个列表同步前进）；运行中的结果随子进程输出增长，终态结果可稳定分页。

守护测试：`script/confirm_test.go`（`TestConfirmTable`、`TestConfirmCodes`）、`web/scriptmcp/tools_test.go`（等级与注册、`script_run` 转任务、幂等与校验、读工具）、`web/scriptmcp/change_test.go`（实盘策略、指纹覆盖、预授权规则）。账本 2048 条上限、`Blocked` 的 `disable` 例外、预授权提案 168 小时上限由实现保证，未发现专门的上限用例。

### 浏览器助手

**设置页**。开发端 `/agent` 与仪表盘 `/dash/agent` 提供 Agent 设置，从导航或助手面板进入。页面展示模型配置状态、各模型条目（默认条目、不可用原因）、交易数据与策略源码外发状态、当前账户、可见工具及权限上限。仪表盘窄屏顶栏将机器人列表和添加入口显示为图标，截断过长的账户名称。开发端的浏览器工具目录在 HTTP MCP 关闭时仍可查看。设置 API 与 `mcp config/install` 共用 `web/mcp` 的 Go 配置生成器（`NewStdioConfig`、`HTTPConfigSnippet`），页面提供 Claude Code、Claude Desktop（仅 stdio）、Codex、Cursor、VS Code、Gemini CLI、Windsurf 与通用客户端的片段。开发 HTTP 使用已启用的回环监听地址，本机 stdio 示例默认使用 `--read-only`，须填写本机二进制、项目和数据目录的绝对路径。实盘 HTTP 在浏览器内将所选机器人地址（含代理路径前缀）填入服务端生成的片段。认证头通过客户端环境变量注入。

**助手面板**（`ui/src/lib/agent/AgentPanel.svelte`）。会话下拉项为标题加最后更新时间；失败的工具卡显示服务端给出的原因；后台任务续跑说明中的任务状态按语言显示。会话开关关闭时，输入框上方列出仍在等待的任务（最多三个），可为单个任务开启完成后续跑。开发端布局在标签页可见时每 10 秒查询会话列表（`ui/src/lib/agent/unread.ts`，已读位置存浏览器），抽屉关闭期间有运行结束时在助手按钮上显示未读点，打开即清除。

**路由**。`web/agent` 的 `Server.Mount` 在各自 API 前缀下注册 `GET /agent/status`、`POST /agent/chat`（SSE）、`POST /agent/ui_result`、`GET /agent/settings`、无请求体的 `POST /agent/model_test`，以及会话路由 `GET /agent/sessions`、`GET /agent/events?session_id=&after=`、`POST /agent/sessions/update`、`POST /agent/sessions/delete`、`POST /agent/cancel`（开发端经 `AgentLocalGuard`）；实盘端另有 `GET /agent/order?id=`。开发端前缀为 `/api/dev`（`web/dev/api_dev.go`），实盘端为 `/api/bot`（`web/live/gwlink/agent_api.go`）。

- 设置响应包括 `model_configured`、`share_trading_data`、`share_strategy_source`、`default_model`、`models`、`account`、`level`、`tools`、`mcp` 与 `mcp_snippets`。
- 开发端设置与连通性测试路由经 `AgentLocalGuard`：沿用 Web Basic Auth 或无密码的回环访问，并拒绝跨源浏览器请求；开发端助手工具的写权限随 `--mcp-write`（源码编辑与构建工具）。
- 实盘请求沿用 JWT 和当前账户授权；助手工具的权限上限取 `api_server.mcp.level` 与用户 `mcp_level` 的较小者，`api_server.mcp.enable` 关闭时 `Access.Registry` 为空，状态为 `access_disabled`。
- 连通性测试使用助手选中的服务端模型，发送一条固定消息，占用助手的并发配额，受模型超时和 10 秒上限约束，探测时不带 `payload` 覆盖。结果仅含 `ok` 和 `reason`；`reason` 为 `model_unconfigured`、`model_key_missing`、`model_unsupported`、`busy`、`timeout`、`authentication_failed`、`model_not_found`、`rate_limited`、`provider_unavailable` 或 `model_error`。

**模型配置**（`config/llm_models.go` 的 `LLMModelConfig`，配置键 `llm_models.<名>`，示例见 `doc/config.yml`）：

- `web/agent`（`models.go`）读取全部 `llm_models` 条目，默认使用按配置键排序的第一个可对话条目；页面可在可对话条目间选择（聊天请求的 `model`）。每条并发配额取 4 与该项 `concurrency` 的较小者，单次模型调用超时取 90 秒与该项 `timeout`（秒）的较小者。
- `api_type: anthropic` 与无法加载的条目列为不可用并带原因（`anthropic_chat_unsupported`、`invalid_entry`），不会被默认选中；显式选择返回状态 `model_unsupported`，没有可对话条目但存在条目时状态接口同样返回 `model_unsupported`。
- `extend` 继承按非零值合并；`agent_share_trading_data` 与 `agent_share_strategy_source` 不继承，须在实际选用的模型项上显式设置。
- `api_type: glm-plan` 走 GLM 适配器（`llm/glm.go`，流式工具调用；密钥与地址缺省时读 `ZAI_API_KEY`/`ZAI_CODING_API_KEY`/`GLM_API_KEY`、`ZAI_API_BASE_URL`）；`anthropic` 只支持结构化调用（§2.5），助手不使用；其它值走 eino-ext 的 OpenAI 兼容适配器（`temperature`、`payload` 作为额外字段透传）。`llm/model_dependency_test.go` 守护 eino 依赖的兼容性。
- 缺 `api_key`（含引用的环境变量未设置或为空）的条目列为不可用（`api_key_missing`，`llm/model.go:MissingAPIKey`），显式选择或没有其它可用条目时状态为 `ready: false` + `model_key_missing`。`base_url` 指向本机或私网（回环、私有地址、单段主机名、`.local`/`.internal`）的条目允许无密钥；`glm-plan` 先取上述环境变量。
- 无模型配置时，状态接口返回 `model_unconfigured` 配置引导。

**对话循环**（`web/agent/agent.go`）。聊天请求体至多 128 KiB，`messages` 至多 24 条、每条至多 16 KiB 且最后一条为用户消息；`Server.run` 经 Eino 流式接口与 `web/mcp.Registry` 循环交互：把当前权限可见的 MCP 工具、页面 UI 工具和 `agent_result_page` 作为工具交给模型，单次回复至多 2048 个 token、64 KiB。超出模型轮数或工具调用次数返回 `step_limit`；总超时返回 `timeout`；并发配额用尽返回 `busy`；模型服务失败按连通性测试的类别返回（`authentication_failed`、`model_not_found`、网络不通与 5xx 为 `provider_unavailable`、`rate_limited`、应答无法使用为 `model_error`、`timeout`）；其它失败为 `chat_failed`。每次失败写一条 warn 日志（`web/agent/runs.go:finished`：模型条目、类别、HTTP 状态、错误），密钥与 URL 中的凭据会替换掉，认证失败不记服务商应答原文。SSE 事件为 `text`、`tool_call`、`tool_result`、`ui_cmd`、`sources`、`status`、`error` 与 `done`，会话模式另有 `session`、`user`、`notice` 与 `idle`。请求带 `share_trading_data`/`share_strategy_source` 且与服务端设定不一致时返回 409 `sharing_policy_changed`。

- 无会话请求（不带 `session_id`/`new_session`）：请求自带历史，随请求结束而结束，不保存；最多 8 轮模型调用、12 次工具调用，总超时同单次模型调用超时。
- 会话请求（`new_session:true` 或 `session_id`，`messages` 只含一条新问题）：运行脱离请求（`runs.go`），最多 16 轮、32 次工具调用、总计 5 分钟，断开浏览器不停止，`POST /agent/cancel` 或服务停止时结束（错误码 `cancelled`）。发起请求的连接一旦断开（监听连接关闭，写失败亦同），运行在此后只能用 `Registry.ReadOnly()` 内的工具且不能调用 UI 工具：其余调用返回 `forbidden`（`needs you present — reopen the page to continue this step`）并记录 `paused` 事件，不排队、重连也不恢复写权限；断开时已在执行的调用照常完成。未发 FIN 的静默断网要到写失败才能发现。一个会话同时只有一个运行。事件按会话内递增的 `seq` 编号（文本按批合并），`GET /agent/events` 返回 `after` 之后的已存事件并跟随进行中的运行，结束时发 `idle`。

**会话存储**（`web/agent/session`）。`<datadir>/agent/sessions.sqlite`，首个会话创建时生成，权限 0600。所有者为账户与登录用户（开发端单一所有者）；读取、续聊、修改、删除和停止都按所有者过滤，他人的会话返回 404。每个所有者最多 100 个会话、每会话最多 2000 个事件，30 天未使用的会话删除。保存用户问题、回复文本、工具调用与结果、来源回执和提示；不保存页面上下文与 `ui_cmd`。工具结果只保存模型收到的内容：被外发开关挡下的结果只存占位（事件带 `withheld`）。无数据目录或数据库打不开时会话请求返回 `sessions_unavailable`。

**任务续跑与每日检查**（`background.go`）。会话开关 `follow_tasks`、`daily_check` 默认关闭。`submit_backtest`/`submit_optimize` 提交的任务被记入会话；`web/workspace/task.SubscribeFinished` 轮询任务表，任务结束且 `follow_tasks` 开启、或该任务单独开启了续跑（`sessions/update` 的 `follow_task_id`，只对仍在等待的任务有效，否则 404）时运行一轮续跑并写入会话（重启后仍能发现，记录 7 天过期）。`GET /agent/sessions` 的 `tasks` 列出等待中的任务及其单独开关。`daily_check` 每个会话每 24 小时一轮（每个所有者最多 5 个会话，超出返回 409 `daily_limit`）。两类运行使用 `Registry.ReadOnly()` 且级别为 `read`，不提供 UI 工具；沿用会话的模型与外发开关约束，无法运行时写入 `notice`（`access_disabled`、`sharing_policy_changed`、模型状态码）。开发端提供两者；实盘端只有每日检查，运行时按当前配置复核账户、用户角色与 `api_server.mcp`。

**来源回执**（`receipt.go`）。每轮结束发 `sources`：本轮数据工具（MCP 工具）的名称、对象（参数中的品种、周期、名称、路径、ID）、数据时间与 `failed`/`withheld`/`truncated` 标记，由代码生成；没有查询数据时为空列表。`marks` 列出各段回复中 `pkg/cite` 在本轮模型所见结果里找不到的数字位置（UTF-16 偏移；超过 100 项的数组只取前 100 项参与匹配，用户自己说过的数不标）。标记仅为提示，不改回复文本，匹配到也不代表结论正确。

**实盘写工具**。实盘 `/api/bot/agent/*` 的助手与直接 MCP 调用共用审批服务和当前登录用户身份。助手拒绝带 `confirm` 字段的写工具调用，通过 `tool_result` 事件将完整预览发给浏览器；即使开启交易数据外发，模型也只收到 `confirmation_required`、`approval_id` 和 `approval_url`。决定由仪表盘审批页提交。

**数据外发**（`web/agent/privacy.go`）。两个开关按模型条目设置，默认都关闭。

- `agent_share_trading_data` 关闭时，订单、余额、持仓、风险、日志、时序、报告及操作预览等工具结果保留在浏览器，模型只收到 `visible_in_browser_only` 占位。模型侧可接收已审核的配置、目录、知识、覆盖结果和任务状态等字段（研究端白名单工具）；实盘端额外放行 `get_config`、`get_bot_info`、`list_approval_rules` 这类只含限额的结果。
- `agent_share_strategy_source` 单独决定 `get_strategy_source`、`migrate_strategy_source`、`save_strategy_source` 的结果能否给模型，与交易数据开关无关。
- 脚本工具：`script_run` 只向模型返回结构、摘要、错误与修复建议，输出、日志、通知与意图留在浏览器；`get_script_runs` 去除输出与日志（`scriptmcp.ModelView`）；契约、源码、版本与确认预览不含交易数据，原样外发。
- 实盘页面上下文也留在浏览器；用户输入的聊天消息仍发送给模型。
- 状态接口和面板显示当前设定。会话记录它向模型发送过哪类数据，当前模型的开关不覆盖时拒绝续聊（409），需新建会话。
- 守护测试：`web/agent/privacy_test.go`、`privacy_script_test.go`、`sessions_test.go`（`TestSavedResultsFollowTheSharingSwitches`、会话隔离与续读）、`readonly_registry_test.go`（研究端与实盘端每个非读工具在续跑中失败）。

**页面 UI 通道**。聊天请求可带 `ui:{v:1,ops:[...]}`，表示页面能执行 `ui_cmd`。

- 提供条件：仅在协商成功时，`web/agent` 才向模型提供 `ui_navigate`、`ui_set_watchlist`、`ui_add_overlay`、`ui_highlight`、`ui_clear`、`ui_open_page`、`ui_focus_item`、`ui_prefill_form` 与 `ui_open_task_panel`；`ops` 非空时只提供页面声明的操作。这些工具不进 MCP 注册表。不带 `ui` 的旧页面看不到这些工具，若调用则返回 `{applied:false,reason:"no_ui_session"}`。
- 执行：服务端校验参数（只接受已知键、`tf` 格式、最多 500 项、参数不超过 32KB），发出 SSE 事件 `ui_cmd{id,op,args}`（`id` 为随机 128 位，op 为 `navigate`、`setWatchlist`、`addOverlay`、`highlight`、`clear`、`openPage`、`focusItem`、`prefillForm`、`openTaskPanel`），等待页面经 `POST /agent/ui_result {id,applied,reason,detail}` 回传，最长 10 秒，超时为 `ui_timeout`；待决命令至多 64 个。结果接口按账户匹配待决命令，未知或他人账户的 `id` 返回 404。
- 只展示：命令从不下单、提交或批准；实盘页拒绝 `ui_set_watchlist`、`ui_prefill_form`、`ui_open_task_panel`（`readonly_live`，实盘端也不向模型提供这些工具）。页面无处理器时返回 `ui_op_unsupported`。
- 模型只收到 `applied` 与 `reason`，页面返回的 `detail` 仅在开启交易数据外发时才给模型。
- `ui_open_page{route,id}` 只接受固定路由名，不接受 URL 或路径：研究端 `backtest_item`（须数字 `id`）、`backtest`、`backtest_new`、`tasks`、`strategy`、`data`、`optimize`、`factor`、`deploy`、`script`、`setting`；实盘端 `order`（可选数字 `id`）、`approvals`（可选 `[A-Za-z0-9_-]{1,64}` 的 `id`）、`script`、`setting`。页面经 `lib/agent/uiroutes.ts` 映射为应用内路径并用 `goto` 打开。
- `ui_focus_item{kind,id}` 在当前页高亮一行（`kind` 为 `opt_trial`、`order`、`approval`、`bt_task`、`factor_draft`、`symbol`），页面用 `registerFocusTarget` 登记，未登记返回 `no_target`。
- `ui_prefill_form{form,fields}` 只把草稿填入当前页已打开的表单，不提交。`form` 为 `backtest_new`（仅 `yaml`）、`optimize`、`factor`（仅 `config`）、`deploy`，页面未登记（表单未打开）时返回 `form_not_open`；`fields` 至多 32 个标量（字符串、数字、布尔），键为 `[a-z][a-z0-9_.]{0,63}`，单值至多 32KB。`ui_open_task_panel` 打开 `/tasks`。
- 大结果分页：模型可见的工具结果超过 64KB 时，服务端按单次对话暂存（单项最多 4MB、最多 4 项），返回首页和 `ref`，模型用 `agent_result_page{ref,offset,limit}` 以 UTF-8 边界分页读取（默认 8KB、单页最多 16KB）；浏览器事件仍受 64KB 上限。`agent_result_page` 不依赖 UI 协商，总是提供。
- 页面侧的 `{markers,overlays,series,symbols,table}` 结果协议与 K 线映射见 [web/ui/README.md](../../web/ui/README.md)「行为约定」。守护测试：`web/agent/ui_test.go`（`TestUICmdRoundTrip`、`TestUIResultRejectsForeignAccountAndUnknownID`、`TestLargeResultPaging`）、`ui_nav_test.go`（`TestUIToolsAreAllDisplayOnly`）。

**页面上下文**。聊天请求的 `context` 除页面、任务、品种和时间窗外，还可带 `selection{kind,id}` 与 `draft{kind,summary}`。`selection.kind` 为 `opt_trial`、`factor_draft`、`order`、`approval`、`compare_batch`、`data_source`、`symbol`、`bt_task`、`bt_draft`，`id` 匹配 `[A-Za-z0-9_.:/@,+-]{1,128}`；`draft.kind` 为 `backtest_yaml`、`optimize`、`factor`、`deploy`，`summary` 不超过 2000 字节；非法值使整个请求返回 400 `invalid_messages`。未开启交易数据外发时，实盘端整个页面上下文（含选中项）不进入模型，研究端保留选中项但去掉 `draft.summary`（`TestPageContextSelectionAndDraftPrivacy`）。前端 `lib/agent/context.ts` 在上报前裁剪，优化页上报所选 trial，回测新建页上报 YAML 草稿摘要，因子页上报所选策略序号与配置摘要，对比页上报批次或任务 ID，实盘订单与审批页上报所选 ID。

**对话保存与引用**。面板使用服务端会话（可切换、删除、设置两个开关和选择模型），浏览器只记住当前会话 ID；服务端未报告 `sessions` 时（旧版机器人），历史按开发端地址或实盘机器人、账户与用户保存在浏览器。回测、优化和下载引用跳转到对应任务，实盘订单引用经 `GET /api/bot/agent/order?id=` 读取当前账户下的订单详情。`list_skills` 与 `get_skill` 通过开发 MCP 注册表提供嵌入工作流。

### 报表的交易日与基础货币

报表按**品种自己的交易日**分组、金额统一为**账户基础货币**、年化因子取自**日历**。24x7 日历（加密货币）的交易日就是 UTC 日，年化因子恒为 365。

**交易日**

- `Instrument.Calendar().TradingDay(ts)`：收盘时刻属于当日；两交易日之间取下一交易日，实盘“今日”取上一交易日。`ormo.TradingDate(cal, ts, prev)`（`orm/ormo/dayreport.go`）是封装，日历语义见 [09_calendar.md](09_calendar.md)。
- 使用方：`groupByDates` 按订单出场时间归组（日粒度 `1d` 下取订单品种的出场交易日；`bt_legacy_date_groups`/`bt_compat: v0.9` 经 `Config.LegacyDateGroups()` 改回入场时间）；`web/live/portfolio` 的 `get_today_stats`（`/today_num`）统计出场落在品种当前交易日的完成订单（`dayDone*`：已实现盈亏，扣费）与当前持仓（`dayOpen*`：`openPositions` 取已成交未完全出场的订单，按现价重估的浮动盈亏，扣入场费，不限当日开仓；订单表里保留的已平仓订单与未成交入场单不计，两部分不重叠；`orderRejects` 为启动以来按原因码计的下单拒绝数，如 `size_rejected` 低于交易所最小量）（`web/live/common/tradingday.go` 的 `OnCurrentTradingDay`，回看 10 天）；`get_statistics`（`/statistics`）把完成订单利润按出场交易日（`realisedByDay`，与 `/today_num` 同口径）汇总成日盈亏序列，再算期望值与最大回撤（执行账户下先把未落库的未平仓投影并入已落库订单，首末入场时间按订单的实际入场时间取最早与最晚）。日口径约定：已实现盈亏归出场日，`groupByDates` 同口径（v0.9.7 夹具 212 单的季度分组：11 行全部不同，20 单换了季度；`bt_compat: v0.9` 下的行数与订单数与 v0.9.7 报告完全一致，测试 `TestLegacyDateGroupsReproduceTheV097Report`）。
- 浮动盈亏的价格时间（`web/live/portfolio/stats.go:openPriceAge`）：`/today_num` 与 `/statistics` 在有持仓且有价格源时返回 `price_at_ms`（持仓所用价格/汇率中最旧的时间，毫秒），任一持仓无价格或价格早于 `marketstate.DecisionPriceMaxAgeMS`（5 分钟）时 `stale=true`；两字段为零值时省略。`/today_num` 在无现价时用最后已知价格估值。

**日收益网格**

- `ormo.NewDayGrid(startMS, endMS, cals...)` = 各日历交易日的并集（含 24x7 成员则每个 UTC 日）；`ormo.CalcDayReturns` 在网格上计算单品种订单的日收益（入场日到出场日逐日，非本品种交易日的网格日沿用上个收盘，收益为 0）。
- `calcCumCurveFX`（`opt/curves.go`）只在时间框架为 `1d` 且含非 24x7 日历时用日网格；其余情形（全为 24x7 或时间框架不是 `1d`）用 `ormo.CalcUnitReturnsConv`，单币种账户逐位等于 `CalcUnitReturns`。

**基础货币与缺汇率**

- 订单结算币取 `InOutOrder.Currency()`（账本 `OrderLedger.Currency`）。`ormo.BaseConv{Base, Rate}` 由 `biz.RuntimeDeps.BaseConv` 构造：基础币取钱包基础币，其次配置 `base_currency`，再次首单结算币；汇率依次为固定 `fx_rates`、存储的 FX 序列在订单时刻的汇率、钱包当前汇率。每单按其出场时刻汇率折算；基础币或无币种订单不折算。
- 报表的初始权益（`wallet_amounts` 折算，`orderEquityCurve`）先取运行时价格（基准币与 `pegged_currencies` 为 1），无价格再用同一 `BaseConv` 在首单时刻折算（含固定 `fx_rates`），仍无汇率则报 `no valid runtime price for wallet currency`。
- **缺汇率不按 0、也不静默跳过**：该币种订单被排除出金额合计，并记入 `BTResult.FXUnavailable`、`RowPart.FXUnavailable`（`opt/report`）、`TradeSummary.FXUnavailable`（`fx_unavailable`，`ormo.SummarizeTradesIn`）与 `/today_num`、`/statistics` 的 `fxUnavailable`；文本报告多一行 `FX Unavailable (excluded)`。`SummarizeTradesIn(orders, conv)` 不解析符号字符串，订单须同币种或传入 `conv`。
- **初始投入的估值**：`TotalInvest` 是初始资金按基础货币的价值。资金含非基础货币且构建钱包时尚无价格（如 `base_currency: USD`、资金只有 BTC）时，`BackTestLite.priceInvest` 在首根非预热 bar 处按当时价格（预热末收盘，无预热则为该 bar）估值一次；此后最终余额随该币种汇率波动，`calcDiff` 记 0、不报账实不符。始终得不到汇率时 `totalInvest=0`、`totProfitPct=0`、`returnUnavailable="investment_unpriced"`（仅此时出现），文本报告与页面显示 n/a，试验指标的收益为 `null`；任何情况下不输出 `Inf`/`NaN`（无订单时均值行同样为 n/a）。爆仓钳位在无投入估值时不改写利润。

**年化因子**

- 唯一入口 `opt/metrics.AnnualFactor(endMS, cals...)` → `calendar.DaysPerYear`：组合的日频序列建立在所有涉及品种交易日的并集上，因子 = 并集每年的日期数（过去 365 个日期内至少一个日历开市的日期数，按 365 折算，日历未覆盖的日期不计）。单一市场等于其每年交易日数（美股约 252、A 股约 243），含 24x7 品种恒为 365。算法见 [09_calendar.md](09_calendar.md)「报表年化与交易日并集」。
- 用法：`CalcMeasuresByReal(.., "1d", factor, ..)`（`BTResult.AnnualDays` 输出，非 365 时指标表显示 `Trading Days / Year`）、`metrics.MeasuresByCurve(curve, factor)` 的 Sharpe/Sortino。`pkg/stats` 的夏普/索提诺只有 `SharpeRatioBy/Adv`、`SortinoRatioBy/Adv` 与 `DecSharpeRatioAdv`/`DecSortinoRatioAdv`，没有默认 252：调用方必须显式给出每年周期数。`offline.CalcFilePerfs`（`cli/tool/offline/perf.go`）用文件自身的采样（观测数 / 已过年数）年化，采样未知时输出未年化的逐期比率。
- 前端与后端同口径：`web/ui/src/lib/results/return-stats.ts` 的 `sharpeByReturns`、`periodsPerYear` 与 `metrics.MeasuresByReturns`、`FactorPeriods` 是同一公式，年化因子取报告的 `annualDays`（不再有常数 √365）。共享夹具 `opt/metrics/testdata/return_measures.json`（11 个用例：365/242/252 天、非整数 `annualDays`、30 天边界、不足 30 天、权益归零、无下跌日、零波动、空序列、单期年）由 Go 的 `TestReturnMeasuresFixture`（`opt/metrics/return_measures_fixture_test.go`）与前端 `return-stats.test.mjs` 逐值断言（容差 1e-12）；改公式后用 `UPDATE_RETURN_MEASURES_FIXTURE=1 go test ./opt/metrics -run TestReturnMeasuresFixture` 重新生成。`bt_research_curve` 的 `Curve`（`web/workspace/report/service.go`）带回 `dailyReturns`、`annualDays`、`annualDaysSource` 与 `annualReturn*` 字段，名称与 `detail.json` 相同，对比页不必再取整份详情。

**`detail.json` 的增量字段**（`schema_version` 仍为 1，只增字段，恒输出，空为 `[]`/`{}`，除非另注）

- `dailyReturns` 与 `feeBreakdown`（`opt/result_extras.go`，`BTResult` 内嵌 `DetailExtras`）：
  - `dailyReturns` 由 `DailyUlcer.ObservationReturns(obsCals)` 在 `collectUlcer` 里从 `dailyEquity` 取观测日（与 `AnnualFactor` 同一日期集：含非 24x7 日历时只留并集交易日）相邻收盘的简单收益；初始权益是基准、无收益，前值 ≤ 0 记 0。`metrics.MeasuresByReturns(returns, annualDays)` 用调用方给的年化因子算 Sharpe/Sortino，组合站点用组合日历的 `annualDays`，不用 365。`ReplayParams.AnnualDays` 为 0 时按 365 年化（离线重放不带日历，调用方应传 `detail.json` 的 `annualDays`）。
  - `annualReturnPct`/`annualReturnDays`/`annualReturnMethod`/`annualReturnReason`：`collectUlcer` 在得到 `dailyReturns` 后调 `DetailExtras.setAnnualReturn(AnnualDays)` → `metrics.AnnualReturnOf`。定义只有一个（`AnnualReturnMethod = "cagr_observation_days"`）：`exp(Σln(1+r) · annualDays / n) − 1`，`r` 为观测日收益、`n` 为其个数，`annualDays` 即报告的年化因子（不取整），与 Sharpe/Sortino 同一组观测日。不给数值而给原因的情形按此顺序判定：`no_observations`（`n = 0`）、`no_annual_days`（因子非正）、`total_loss`（任一 `1+r ≤ 0`，权益归零无法复利，爆仓钳零属此类）、`too_short`（`n < MinAnnualReturnDays = 30`）、`overflow`（结果非有限数）。`annualReturnPct` 为百分数指针（`null` 即无数值）。`normalizeDetailShape` 对 `annualReturnMethod` 为空的结果（未 collect，或读自早于该字段的文件后重写）按现有 `dailyReturns` 与 `annualDays` 补算。文本报告 `Annual Return %` 行恒输出（`report.Summary.annualReturn`）。分组行不输出年化收益：分组曲线只覆盖该组订单的时间段且以账户初始资金为基数。`ReplayEquity` 不带日历，不输出。`MeasuresByReturns` 的 `AnnualReturn` 用同一函数。
  - `feeBreakdown` 由 `collect` 里的 `feeAccumulator` 把每单 `Ledger().EnterFees/ExitFees`（`ormo.FeeItems`）按 `orderBaseRate` 折算累加；`unitemised` = 费用合计（`ExOrder.FeeQuote`）减去分项和（账本没有分项的订单），故六项之和等于 `TotFee`。`daily[]` 把入场费记在入场成交、出场费记在出场成交所在交易日（`ormo.TradingDate` 按品种日历）。
- `strategyEquity`（`opt/strategy_equity.go` + `opt/metrics/strategy_equity.go`，`omitempty`，旧文件没有）：每个策略、每个市场按 `dailyEquity` 日网格的累计贡献，另有 `unattributed` 余项，使 `equity = initial + Σseries + unattributed` 在每个维度上逐日精确成立。形状：`schema_version`（1）、`currency`、`initial`、`dates`（UTC 日末毫秒，等于 `dailyEquity` 第一列）、`equity`（等于 `dailyEquity` 第二列）、`strategies` 与 `markets`（各为 `{series: {名: [累计贡献…]}, unattributed: […]}`）、`sum_rule`。贡献 = 该组订单到当日末已平仓的净利润（含手续费、资金费，订单自身币种）+ 当日末仍持仓订单的 `Profit`（未平仓盈亏），在日末快照时用当时汇率折基础货币；缺汇率的币种不计入而落入 `unattributed`。持仓订单的浮动盈亏在同一次日末读取里按各订单的策略与市场归属，不进 `unattributed`。`unattributed` 只装没有订单归属的部分，回测（账户权益）穷举为：入金/出金/转账、闲置现金利息、不在任何订单上的费用与资金费、汇兑重估（非基础货币现金随汇率变动）、缺汇率的币种（订单金额不折算）、强平后权益清零、浮点舍入；实盘/模拟（bot 曲线，充提不在其中）为：浮点舍入、订单库里已不存在或事后改写的订单、改动前写入且没有持仓拆分（`equity_snapshot.open_attr` 为 NULL）并且当日多个策略（市场）同时持仓的快照的持仓盈亏（实盘读取见 [05](05_biz_orders_live.md)「实盘权益曲线」）。所以和不变式不依赖订单是否覆盖了所有现金流。成本：不读 K 线、不重放分组；逐步只做一次 `due()`（整数运算、0 分配），仅在 UTC 日的最后一步（由相邻 `logState` 时间差的最小值学得步长）遍历自上次以来新平仓订单与持仓订单一次；`Collect` 末尾再按最终订单状态重算末行。无快照的日子沿用前一快照。无订单时 `series` 为 `{}`、`unattributed` 即 `equity - initial`。形状由 `opt/testdata/golden/strategy_equity.json` 固定，求和不变式由 `opt/strategy_equity_test.go` 验证。
- `annualDaysSource` 说明 `annualDays` 怎么来的：`calendar`（所有涉及品种的日历都已解析，含 24x7 的 365）、`calendar_unresolved`（有非加密品种没有可解析的日历：`calendar_id` 为空，或命名的日历未装载，`Instrument.Calendar()` 退回 24x7，年化按 365 算）、`calendar_uncovered`（日历有但未覆盖回测末尾）、`no_orders`、`no_bars`（没有订单/K 线，年化取默认 365）。每个未解析的日历在一次回测内只 WARN 一次（`orm/calendars.go` 的 `warnNoCalendar`、`lazyLoad`，以及报告对出现在订单里的品种）；未解析日历的来源见 [02_data_storage.md](02_data_storage.md)。命名但没有覆盖回测窗口的日历由 `Calendars.Ensure` 报错（`calendars [...] do not cover`）；空 `calendar_id` 的非加密品种只会来自 `Factless()`/迁移行，离线主表模式以 `ErrFactsMissing` 拒绝（见 02），其余路径保持 WARN 与可机读的来源，由调用方决定是否接受。守护：`opt/annual_source_test.go`。
- `tfScoreMisses`（无低分品种时省略）列出最后一次加载中 K 线评分低于 `min_tf_score` 的品种：`policy`、`symbol`、`minTfScore`、`scores`（周期 → 评分，空表示没有存储 K 线）、`action`（`dropped` 无 Job，`kept_fixed_pool` 见 [04](04_strategy_runtime.md)）。
- 图表页本地化（`opt/report_lang.go`、`opt/report.Chart`）：语言取 `BTResult.ReportLang`，否则运行配置的 `show_lang_code`；`zh*` 为中文，其余（含未设置、由 `detail.json` 重新生成且未指定）为英文。标题、切换按钮、坐标轴标题与失真横幅按语言输出，右轴仅在其上有可见曲线时显示，系统深色模式下用深色（嵌入页自带的 `html,body`/`button` 样式与 `Chart.defaults` 覆盖它）。内嵌 `chartData` 的数据集 `label` 保持原值（解析方依赖 `Real`/`Available`），图例显示名经 `labelNames` 在页面脚本里替换；入场标签图的显示名取 `BTResult.TagNames`，否则配置 `report_tag_names`（键为 `策略:标签` 或标签），未列出的显示原标签。
- `distortionWarnings`（无警告为 `[]`）：`opt/distortion.go` 的 `DetectDistortions(DistortionInput)` 纯函数在 `BTResult.collect` 末尾汇总，每项 `{code, severity(high|medium|low), message, messageZh, detail, suggest?}`；`opt/report` 的 `Chart.Banner` 把它显示在 `assets.html` 顶部，`printBtResult` 的 `logDistortions` 用红/黄/青色打印；code 与阈值见 bandoc 回测指南“疑似失真警告”。`COARSE_BAR_NO_REFINE` 的受影响订单由 `SimBroker.PathStats().AffectedOrders` 去重计数（入场 bar 内离场、止损止盈同 bar 可触及；入场竞争：同品种同 bar 成交 ≥2 个止损/限价入场 `MultiTriggerEntries`、OCO 入场两侧同 bar 可触发 `OCOBothReachable`、同 bar 有入场因 insufficient_funds 被拒时该 bar 成交的触发入场 `FundsRejectEntries`；这些在 `biz/orders/path_stats.go` 中以成交确认后才计入，被拒单不计），分母为历史订单记录数；占比 ≥`DistCoarseMinRatio`（5%）且 ≥`DistCoarseMinCount`（3 笔）才告警并给 `suggest`，`refine_tf` 不应预先开启（性能）。`ADVERSE_FALLBACK_WHOLE_BAR`（medium）：`PathStats.AdverseFallbackBars > 0`（入场 bar 取不到 `bt_intrabar_adverse_tf` 周期的可用 K 线，adverse 裁决退回整根 bar；`detail` 含 `fallbackBars`、`subBarWindows`、`adverseTF`）。`BTResult.IntrabarPolicy`/`IntrabarAdverseTF`（`intrabarPolicy`/`intrabarAdverseTF`）在 `collectDistortion` 中记录实际生效的裁决：`adverse|legacy` 与周期（`bar` 为整根 bar，legacy 时为空）。Web 回测详情概况页在指标上方用 `ui/src/lib/results/DistortionWarnings.svelte` 列出非 `ADVICE_` 项（级别、本地化消息、`suggest`、代码），`ADVICE_` 项由 `AdviceBlock` 显示。
- `rejectCounts`（无拒单为 `{}`）：`BTResult.RejectCounts` 按类型化原因码计数。原因码是封闭列表 `rule.RejectCodes()`（常量在 `market/rule/reject_codes.go`，`strat.Reject*`、`ledger.Reject*`、`rolls`/`orders` 的换月码都是它的别名；文档表由 `TestReportsDocListsEveryRejectCode` 对照）。来源按优先级：策略状态的计数器（`Enter` 预检、账本拒绝、Hub 丢弃），其次订单管理器的 `RejectCounts()`（键 `symbol code`，按 code 汇总），都没有时退化为历史订单的 `Info[Reject]`。文本报告对应 `Rejections` 行。
- `entryFunnel`（旧文件无此键）：`BTResult.EntryFunnel`，入场漏斗的纯诊断计数（`strat/funnel.go`，由 `State.EntryFunnel()` 汇总全部 Job，含中途轮出池的），键 `mainBars`（交给策略回调的已收盘主周期 bar，含预热）、`warmBars`（其中预热 bar）、`dataEvents`（交给 `OnData` 的辅助/参考/自定义数据事件）、`enterCalls`（策略的 `Enter` 请求数，在调用入口计数：选项校验失败、缺 tag、数值非法、方向被关闭、检查类 Job 等所有提前返回的路径都已计入，所以 0 才表示“从未请求入场”）、`enterWarm`（因仍在预热而被丢弃的 `Enter`）、`enterErrors`（`Enter` 在入队前返回错误，如缺 tag、尺寸非法、选项冲突）、`enterBadOpts`（`enterErrors` 中选项校验失败的部分，无则省略；其余错误原因看日志，市场规则拒单看 `rejectCounts`）、`refMissing`（`Feeds().Env` 查不到环境的次数）、`auxOrdersDropped`（辅助回调 Info/Trades/Depth/Live、OnWs* 里排队却没调用 `ProcessJobOrders` 的订单数，由 `CheckJobInOutNum` 计数，无则省略；非零时回测给出高严重度失真告警 `AUX_CALLBACK_ORDER_DROPPED`）。市场规则拒单仍看 `rejectCounts`。计数只读不改任何决策、价格或订单，回调顺序不变；Host 不实现 `strat.FunnelHost` 时不计数。回归 `strat/engine/funnel_test.go`（同输入下有无计数的排队请求与拒单一致；`Enter` 每条提前返回路径都计入请求与错误）。
- 回撤字段分工：`maxDrawDownPct` / `maxDrawDownIntrabarPct` 是真实最大回撤，用于风险评估；`showDrawDownPct` 是图表降采样点上的回撤，有意用于评估长期整体稳定性；两者用途不同、各自保留、互不替代。
- bar 级盯市指标：`BackTest.FeedDataSeries` 在每根非预热 K 线喂入前调用 `BTResult.observeIntrabar`，`metrics.IntrabarEquity.Observe` 在 bar 结束时间前进时取一次 `equityNow`（含未平仓浮盈亏），流式累计 `UlcerAccumulator` 与峰谷（O(1) 内存），并为 Steady 保留一条有界曲线（每 `stride` 个观测留一点，满 4096 点时隔点抽稀、`stride` 翻倍，因此点在观测序上等距），采样周期为所见 bar 周期的最小者；`Collect` 经 `collectIntrabar` 写入 `steadyScore`、`upiIntrabar/ulcerIntrabar/maxDrawDownIntrabarPct/equitySamplingTF/upiFloorApplied`（UPI 分母 `max(ulcer, 0.5)`，`stats.PerformanceFloored`），并写别名 `upiDaily/maxDrawDownDailyPct`。只新增字段，`ulcerPerformanceIndex/showDrawDownPct/maxDrawDownPct` 语义不变，compat 与默认都输出。回归 `opt/metrics/intrabar_test.go`。
- **Steady 稳健分**（`steadyScore`，`pkg/stats/steady.go`）：默认的回测/策略质量分，衡量净值上升的平稳程度，不含收益大小。`Steady = R² × C/(1+C) × (1−MDD)²`：曲线按等间隔线性插值到 `SteadySamples`（100）段，取 `ln(E/E0)`；`R` 是它与时间的 Pearson 相关（`R ≤ 0` 记 0 分）；`C` 是把采样曲线等分为 `SteadyBlocks`（12）段后各段对数收益的均值 / 样本标准差（段内噪音不计）；`MDD` 是最大回撤比例，由调用方在更细的曲线上测得时用 `CalcSteadyScoreWith` 传入（短促的深回撤不能被采样丢掉），与输入曲线自身的回撤取大。盈利曲线取值 [0, 1)，期末不高于期初时取总对数收益（负数，亏损曲线仍有序）；≤ 0 的权益按期初的 1e-6 计（爆仓约 −13.8）。少于 13 个点、期初非正或含非有限值时无定义（`null`）。回测中取 bar 级盯市曲线（上条的有界曲线，末点为期末权益）与 `maxDrawDownIntrabarPct`；没有 bar 观测时退回 `plots.real` 与 `maxDrawDownPct`。它出现在 `BriefLine`、文本报告 `Steady` 行、优化试验 `metrics.steady`、任务表 `info.steadyScore`、对比指标 `steadyScore`、`tool calc-perfs` 的 `steady` 行；Web 列表与详情优先显示 Steady 与夏普。优化器的试验得分（`BTResult.Score()`，滚动选参同用）就是 Steady（无定义记 0），输出里的 `loss`/`# score` 保留 3 位小数；Steady 不含收益大小，只靠它会偏向低仓位的平稳曲线，需要时由参数范围约束仓位。研究报告（`research/report.go`、`assessment.go`）的试验表、留出证据表和复验表显示 `Steady` 与夏普（不再显示 UPI；旧试验记录没有 Steady 则显示 —），复验汇总句取 Steady 的中位数与最差值。文本报告的分组表和汇总只保留 Ulcer Index，`BriefLine` 不再含 `upi`；Web 列表、详情、分组表不再显示 UPI（`ulcerPerformanceIndex` 字段仍在 `detail.json`/API 中）。参考值回归 `pkg/stats/steady_test.go`（`testdata/steady_cases.json` 由选型时的参考实现生成）、`opt/metrics/intrabar_test.go`。
- 文件形状：`dumpDetail` 先 `normalizeDetailShape`，把 `fxUnavailable`、`rejectCounts`、各分组（含行的 `fxUnavailable`）、`drawDowns`、`entLabels`、`entDatasets`、`tfHits` 的 nil 变为空值；`liquidated*`、`fundShortage`、`ulcerSource`、行的 `market/asset/settle/profitShare` 按“出现时才有”省略。形状由 `opt/result_dims_test.go` 固定。

**Ulcer**。`dailyEquity` 仍逐 UTC 日采集；含非 24x7 品种时，`collectUlcer` 经 `calendarUlcer` 只保留 UTC 日期是并集交易日的收盘（初始权益总计入），周末/假日的重复收盘不稀释指数。`UlcerPerformanceIndex` 的年数是日历时间（365.2425 天/年），不随市场变化。

**订单偏移**。`web/base/order_excursion.go`：非 24x7 品种的 K 线网格取 `Grid.NextBucket`（`cal.Bind(周期毫秒)`，跳过午休/休市日），24x7 仍为 epoch 对齐。

守护测试：`orm/ormo/dayreport_test.go`、`opt/reports_day_test.go`、`opt/result_extras_test.go`、`opt/metrics/annual_return_test.go`、`opt/ulcer_test.go`、`opt/annual_source_test.go`、`opt/result_dims_test.go`。

## 5. 配置项与外部依赖

### 5.1 Spec / 配置键（与本模块直接相关）

键的权威定义在 `config/`（结构体标签与 `config/advanced.go` 的高级段规则），示例见 `doc/config.yml`；配置加载链与 `${VAR}` 展开策略见 [01](01_foundation.md)。本节只列本模块直接读取的键。

**引擎与执行（`execution` 段；账户下的同名键覆盖公共值，允许的键为 `config/advanced.go` 的 `accountExecutionKeys`）**

- `run_policy[].engine`：`time_series` 或 `factor`（`config/policy.go`）。
- `execution.mode`：`weights` 或 `events`。因子回测默认 `events`，`backtest --mode` 覆盖 YAML；含时序策略的混合回测只接受 `events`（`factorBacktestMode`，`entry/engine_factor_backtest.go`）。
- `execution.live_provider`：空值、`banexg`、`hub` 走 Hub；其他值走以该名注册的内嵌绑定（未注册即报错）。优先级为 `trade --live-provider` > 账户覆盖 > `execution` 公共值 > 默认（`resolveFactorLiveFactories`，`entry/engine_factor_live.go`）。同一机器人内 Hub 与内嵌 provider 不能混用（`liveProviderTopology`，`entry/run_plan.go`）。
- `execution.sender_lease_dir`、`execution.store`：execution 账户的发送所有权锁目录与持久账本，均可省略：未设时由 `resolveTSExecution`（`entry/execution_derive.go`）取 `<数据目录>/execution/ledgers/<env>/<场所>-<类型>/<账户>/ledger.db` 与 `<数据目录>/execution/sender-leases`（Hub 的租约目录同样缺省为后者，租约在目录内按账户键区分）；两个内嵌账户指向同一账本文件报 `execution_store_duplicate`。相对路径相对于声明该键的配置文件所在目录解析（`Spec.ResolvePath`；`$`/`@` 前缀相对数据目录）。
- `execution.ts_facade`：已移除的键。它留在 `accountExecutionKeys` 白名单里，只为让 `validateAdvanced`（`config/advanced.go`）在 `execution` 或 `accounts.<名>` 下出现它时（任何取值）报 `... was removed: the shared order facade no longer exists ... delete this key`，而不是通用的未知字段错误。时序订单的门面没有开关，见下「时序订单门面」。
- `entry_gate.allow_open`（顶层键，`config.EntryGateConfig`，由 `orders.EntryGateOf` 读入 execution 账户选项）：账户开仓闸门的启动状态。`false` 启动时关闭新开仓，`true` 重新打开此前存储的关闭，省略则保持已存状态。运行时接口见 §4.7 的 `open_gate`，闸门本身见 [06](06_execution.md)。
- `data.pit_policy`：因子输入的可见性策略。归档输入（`entry/factor_config.go`）接受 `available-at`（默认）或 `strict`；普通历史存储（`preflightFactorStorageConfig`，`entry/factor_storage.go`）必须显式写 `static-approximation`，`strict` 被拒绝（需不可变修订归档或经证明的 `HistoricalInputFactory`）。

*时序订单门面*：时序订单在回测、实盘与 Hub 下都由同一个 `biz/orders.TSOrderMgr` 管理（管理器本身见 [05](05_biz_orders_live.md)），区别只在桥：

| 场景 | 入口 | 桥与账户 |
| --- | --- | --- |
| 混合回放（回测） | `entry/engine_mixed_replay.go` | `runtime.Options.SharedOrderBridge`（仅 `Mode=backtest` 被接受）。 |
| 内嵌生产时序账户（`env: prod` 且 `live_provider` 为注册的自定义内嵌名；混合机器人中没有因子策略的时序账户同样走此函数） | `runTimeSeriesExecutionAccount`（`entry/engine_ts_embedded.go`） | `BorrowAccount` 取得账户 → `hub.NewEmbeddedHub(ctx, 账户, 1s)` → `tsHubLocalBridge` → 以 `SharedExecution` + `HubOrderBridge`（`LocalAccount`）构造 runtime，不传 `SharedOrderBridge`。 |
| 内嵌同账户混合因子+时序 | `runFactorsLiveWithStartup`（`entry/engine_factor_embedded.go`） | 时序部分走同一 Hub 门面（`BorrowAccount` + `NewEmbeddedHub` + `tsHubLocalBridge`，runtime 以 `SharedExecution` + `HubOrderBridge` 构造）；因子 runner 直接使用 runtime 借用的同一账户，策略 ID 与时序桥不同。 |
| 默认 socket Hub 下的时序部分 | `runFactorHubAccount`（`entry/engine_factor_hub.go`） | `robotTSHubBridge`（`entry/engine_ts_hub.go`）让时序部分走 Hub 机器人桥，与纯时序 Hub 机器人一致。 |

- 关闭顺序：`EmbeddedHub` 在 runtime 关闭之后关闭；账户由原借用者释放，不会被关闭两次。
- 报价源：内嵌路径的桥 `QuoteContext` 与账户注册的报价源（首次注册生效）是同一个 `account.ReuseRecentQuotes(adapter.Observe, account.EmbeddedQuoteReuse)`（1 秒内同品种复用一次读取），纯时序与混合账户相同。因子 runner 的读取带 `account.WithQuoteNotBefore`（`factor/account/account_sink.go`，不早于其可执行时间），所以不会拿到更早观测的报价。
- journal：带 `"Imported":true` 或 `"Migrated"` 标记的 journal（共享检查点导入的产物）被 `TSOrderMgr.loadJournal` 拒绝，须先平仓、撤单并删除该 journal。
- 启动与停止：管理器构造中的 panic 由 `bindTimeSeriesJobs`（`entry/engine_ts_embedded.go`）转为该账户的启动错误。runtime 自行停止（`rt.Context().Done()`）即结束账户循环（`waitTimeSeriesEmbedded`）；此时管理器有错误（`LastError`）则同时冻结账户。

**实盘 API 与通知**

- `api_server` 包含 `bind_ip`、`port`、`jwt_secret_key`、`trusted_proxy_header`、`login_guard.{max_failures,window_seconds,lock_seconds,max_lock_seconds,global_per_minute}`、`turnstile.{enable,site_key,secret_key,secret_env}`、`pow_captcha.{enable,max_number,ttl_seconds,challenge_per_minute}`、`CORS_origins`、`allow_unauthenticated_chart_api` 和 `users[].{user,pwd,pwd_hash,allow_ips,acc_roles,exp_hours}`。账户下的 `api_server` 支持 `{pwd,pwd_hash,role}`。
- 实盘 MCP 配置为 `api_server.mcp.{enable,level}` 与 `api_server.users[].mcp_level`。端点默认关闭，启用后权限按全局和当前用户的最低上限计算。默认级别为 `read`，`acc_roles` 验证账户归属，MCP 动作用 `mcp_level` 分级。写审批另需配置 `api_server.mcp.approvals`，见 [配置项](01_foundation.md#配置项与外部依赖)。
- `rpc_channels.*`：`type`、`msg_types`、`accounts`、`keywords`、`retry_delay`、`min_intv_secs`、`disable`、`proxy`；Telegram 另有 `token`、`chat_id`。
- `llm_models.*`：`api_type`（`glm-plan` 或 OpenAI 兼容）、`name`、`base_url`、`api_key`、`timeout`、`concurrency`、`temperature`、`payload`。

### 5.2 CLI 参数（节选）

完整的命令与 flag 清单以 `cli/testdata/cli_surface.golden` 为准（`TestCLISurfaceGolden`），JSON 查询命令的参数见 §4.1「CLI 查询的 JSON 契约」。

- 根级：`--error-format text|json`（持久 flag，可写在子命令前或后）、`--version`。
- 通用（`cmdkit.Common`，运行类命令共有）：`--datadir`、`--config`（可多次）、`--config-data`、`--no-default`、`--no-env-expand`（`${VAR}` 报 `env_expand_disabled`，不读进程环境）、`--tz`、`--logfile`、`--level`、`--max-pool-size`、`--cpu-profile`、`--mem-profile`（pprof 服务监听 `:6060`）、`--net-off`（不发网络请求，并保证不下载、不安装任何软件：缺存储后端报 `storage_backend_missing`；没有命令会隐式安装，安装只经 `tool install-questdb`/`tool install-ui`）；`--dlock`（`cmdkit.Deadlock`）只在嵌入该组的命令上。
- `backtest`：`--mode weights|events`（覆盖因子 `execution.mode`）、`--separate`、`--out`、`--order-lifecycle`（在时序回测报告旁写 `order-lifecycle.jsonl`）、进度参数 `--prg`、`--progress-format text|json`、`--progress-fd`（见 §4.1「机器可读的进度与错误」）。
- `trade`：`--dry-run`（用历史输入与模拟执行回放因子与混合策略）、`--live-provider`（覆盖注册的因子实盘绑定）。
- `hub`（别名 `spider`）：`--execution-socket`（默认 `<datadir>/execution/hub.sock`；必须是绝对路径，受 Unix socket 路径长度限制，见 [06](06_execution.md)）。
- 回放（`backtest`、`trade --dry-run` 的因子回放）要求时间范围：`Config.Apply`（`config/overrides.go`）在 `run_policy` 为空或含时序策略时要求 `time_start`/`timerange`，缺少时返回 `` `time_start` in yml is required ``。实盘（`trade` 非 `--dry-run`、`hub`、`validate-config --for live`）不要求：三者都经 `entry.LiveLoadOptions`（`TimeRangeOptional`）加载，实盘档位从当前时钟起算，实盘侧所有 `cfg.TimeRange` 读取都容忍 nil；`TestLiveStartupNeedsNoTimeRange` 守卫。
- `optimize` / `bt-opt`：`--sampler`（默认 `bayes`，`cli/opt`）、`--opt-rounds`、`--concur`、`--parallel`、`--picker`、`--each-pairs`；`bt-opt` 另有 `--review-period`、`--run-period`、`--alpha`、`--pair-picker`。
- `web`：
  - 监听：`--host`（默认 `127.0.0.1`，Docker 下为 `0.0.0.0`）和 `--port`（默认 8000）。
  - 认证：`localhost` 和回环地址可省略 `--password`，其它绑定地址必须指定密码。设置密码时，含 K 线、CSV 和 WebSocket 的开发端路由共用 Basic Auth，并同样套用全局同源检查（跨站携带凭据的写请求返回 403），不发送任何 CORS 头；用户名固定为 `banbot`，密码摘要以常量时间比较。认证失败返回 `401` 和 `WWW-Authenticate: Basic realm="BanBot WebUI"`。不设密码时服务只能绑定回环地址，且没有可校验的凭证，带 `Authorization` 头的请求返回 401。
  - `--open`（默认开）：`runWebWithFactory`（`web/dev/main.go`）经 Fiber `OnListen` 钩子在监听成功后调用 `cliui.OpenBrowser` 打开 WebUI（系统语言为 zh-CN 时带 `/zh-CN`）；`base.OpenURL` 仅在回环地址、非 Docker、有桌面会话（Windows/macOS，或其他系统设置了 `DISPLAY`/`WAYLAND_DISPLAY`）时返回地址，否则不打开。
  - MCP：`--mcp`（默认开）、`--mcp-port`（默认 8001，只监听 `127.0.0.1`）和 `--mcp-write`（默认开）。
  - `--env-expand`（默认关）：允许经 Web UI 或 API 提交的配置里的 `${VAR}` 读取服务端环境；服务自己的 `--config` 文件始终展开。
  - `--factor-research`：启用开发端的归档研究任务，要求同时给 `--password`。
- `mcp`（stdio）：`--datadir`、`--project-dir`、`--config`、`--config-data`、`--tz`、`--logfile`、`--level`，权限参数 `--read-only` 或 `--mcp-write`（二者互斥）。
- 隐藏参数：`--workbench-spec`（优化类命令，见 §5.3）、`--no-lifecycle`（关闭机器人生命周期日志）。

### 5.3 环境变量

| 变量 | 读取位置 | 作用 |
| --- | --- | --- |
| `BanDataDir`、`BanStratDir` | `config.ResolveDataDir` 等；`web/workspace/task/sched` 启动回测/优化子进程时显式写入子进程环境 | 数据目录与策略目录（定义见 [01「数据目录与环境变量」](01_foundation.md)）。 |
| `BANBOT_ERROR_FORMAT` | `cmdkit.ErrorFormatJSON` | 值为 `json` 时启用 JSON 错误模式，等同 `--error-format json`。 |
| `BANBOT_PLAN_HISTORY_KEEP` | `store.PlanHistoryKeep` | 账户库保留的无订单旧计划序号数，默认 500，负数全部保留（见 06）。 |
| `BANBOT_BACKTEST_EXECUTOR` | `entry/inprocess_backtest.go`（`BacktestExecutorEnv`） | 值为 `inprocess` 或 `in-process` 时工作区回测在开发服务进程内执行；默认子进程，见 §4.6。 |
| `BANBOT_INSPECT_RESULTS_DIR` | `web/live/dashboard/inspect_api.go`（`InspectResultsEnv`） | 只读定时巡检的结果目录，见 §4.7「只读定时巡检」。 |
| `BANBOT_MCP_HOME`、`BANBOT_CONNECT_URL`、`CODEX_HOME` | `cli/mcp/mcp_connect.go`、`mcp_install.go`、`mcp_skills.go` | `mcp connect` 的本地状态目录、配对服务地址默认值（`--from`），以及 Codex 客户端配置/技能目录的位置。 |
| `ZAI_API_BASE_URL` | `llm/glm.go` | `glm-plan` 模型未配置 `base_url` 时的接口地址。 |
| `GOPROXY` | `web/workspace/editor/build.go` | 未设置且连不上 `google.com:443` 时，开发端构建改用 `https://goproxy.cn,direct`。 |
| `DISPLAY`、`WAYLAND_DISPLAY` | `web/base/httpguard.go` | 判断是否有桌面会话（`web --open`）。 |
| 配置指名的变量 | `api_server.turnstile.secret_env`、巡检与网关配置的 `token_env`、配置文本中的 `${VAR}` | 变量名由配置给出；`${VAR}` 的展开策略见 [01 §1.1](01_foundation.md)。 |

子进程不经环境变量传递控制面设置：工作台 worker 的参数由 `sched.OptimizeArgv` 生成，设置写入任务目录的 `workbench.json` 并以 `--workbench-spec @<path>`（隐藏）传入；机器人生命周期日志默认开启，`--no-lifecycle`（隐藏）关闭；订单生命周期用 `backtest --order-lifecycle`；工作台启动的回测子进程带隐藏的 `--offline-fallback`（见 §4.6）。`entry` 不读取这类环境变量。

### 5.4 外部服务
- 站点 token 接口 `<api_url>/api/banconn/token`（`notify/channel/telegram_transport.go`），默认 `https://www.banbot.site`，用于 Telegram 仪表盘模式与信号推送（`signal_push.api_url`/`addr`）。
- 发布资源 GitHub / Gitee `dist.zip`（`web/ui/run.go`）。
- Telegram Bot API、企业微信 API、SMTP、通用 Webhook。
- 交易所（经 banexg，间接经 biz/execution 使用）。
- 本机 Go 工具链：开发 Web 的构建接口执行 `go build`（`web/workspace/editor/build.go` 的 `GoBuild`），目标平台列表来自 `go tool dist list`（`web/workspace/editor/buildout.go`）。

## 6. 与其他模块的交互边界

分层由 `internal/archtest/layers_test.go` 的 `TestLayerRules` 守护：包只能导入同层或更低层，`layerOf` 中 `entry`、`cli`、`web`、`research` 为 L7，`runtime` 为 L6，`opt`、`notify/channel`、`strat`、`script`、`biz` 为 L5，`config`、`core`、`notify`、`btime`、`pkg/*` 为 L0。禁止的同层边包括 `entry`→`cli`（`cli` 导入 `entry`，反之不可）、`web`→`cli`、`biz`→`notify/channel`、`script/hosts`→`opt`/`web`。以下各条是 `go list` 得到的直接导入。

- `entry`：`config`（Spec、Snapshot）、`runtime`（Process、Runtime）、`biz/*`、`strat`、`script`、`data/*`、`execution/*`、`factor/*`、`market/*`、`orm/*`、`opt`、`notify`、`notify/channel`、`web`、`web/dev`、`web/workspace/deploy`、`web/workspace/task/sched`、`web/scriptmcp`。`entry` 是唯一做装配的地方，下游组件通过 `RuntimeDeps` 接收依赖。
- `opt`：`biz`（含 `biz/account`、`biz/orders`、`biz/trader`、`biz/dataio`）、`strat`、`strat/engine`、`data`、`orm`（`ormo`、`catalog`、`series`、`storage`、`download`）、`script`、`rtenv`、`config`。不导入 `entry` 与 `runtime`：`opt` 通过 `BacktestFactory`（`opt/runtime_factory.go`）与 `entry` 解耦，由 `entry` 注入运行时构造。
- `web/dev`：不直接导入 `entry`、`opt`、`orm/ormu`。研究逻辑在 `web/workspace/*`，任务表与报告经 `web/workspace/task`、`web/workspace/report`、`web/workspace/task/sched`（后者导入 `opt`、`orm/ormu`）访问；回测默认以子进程方式运行，可选的进程内执行器由 `entry` 经 `DevDeps.BacktestExecutor` 注入。`data`（`RuntimeDeps`）、`config`、`script`、`research` 由 `web/dev` 直接导入。
- `web/live`：入口包导入 `biz`、`config`、`data/spider`、`web/approval`、`web/base`、`web/mcp`、`web/op`、`web/wshub` 和五个领域子包；领域子包按需导入 `biz.RuntimeDeps`、`strat`、`strat/engine`、`orm/ormo`、`execution/account`、`exg/market`/`exg/venue`（下载交易记录与交易所读取）和 `web/base`（K 线与 WebSocket 复用）。
- `notify/channel`：`config`、`notify`、`pkg/banio`（仪表盘 ClientIO）、`btime` 等；不依赖 `biz`，订单/钱包/脚本经 `notify` 端口由 `runtime` 装配注入。
- `llm`：只依赖 `config`（`config.LLMModelConfig`）与 `internal/goroutine`；由 `web/agent` 与 `cli/tool/inspect.go` 导入，`config` 不依赖它。
- 进程级状态与静态注册表均基于 `internal/registry`（重复注册报错，`MustRegister` 用于 init，需要时 `Unregister`；`TestGlobals` 把它视为唯一合规的扩展点状态）：`notify/channel` 的渠道注册表（`RegisterChannel`）与 webhook 客户端、企业微信凭据缓存（`GetOrCreate`）、`opt` 的 `RegisterPairPicker`/`RegisterFactor` 注册表、`opt/search` 的采样器（`RegisterSampler`）与选择器（`Pickers`）、`entry` 的引擎注册表（`RegisterEngine`）与 `factorLiveBindings`。命令组与命令属于 `cli.App`（`AddGroup`/`AddCommand`/`AddCommandFactory`）；熔断开关、进程登记、脚本注册表（`script.SharedSet`，同一 `Root` 内按数据目录共享）属于 `entry.Root`；`entry` 的脚本主机状态（运行时依赖 `deps`、`allow_real_account`、预授权守卫及其锁）归 `scriptShared`，由 `Root` 持有。
- 边界规范：`AGENTS.md` 要求交易所差异全部在 banexg 内处理，本模块不含交易所分支。

## 7. 扩展与修改指南

### 7.1 新增 CLI 命令
- 在 `cli/<group>` 中定义命令的 `Options`（嵌入 `cmdkit.Common` 与所需 flag 组，实现 `Bind`/`Validate`），用 `cmdkit.Command` 构造命令，再在 `registerBuiltInCommands`（`cli/cli.go`）中挂载；嵌入场景用 `App.AddGroup` 新增命令组，再用 `App.AddCommand`/`AddCommandFactory` 挂载命令（父组须已存在，否则 panic；多根树或并发构建根时优先用工厂）。
- 配置型命令经 `entry` 暴露的入口函数运行（如 `entry.RunCompareOrders`），入口内部由 `openExplicitEntrySession*`（`entry/runtime_entry.go`）装配 `config.Spec`、`runtime.Process`、市场与 `Runtime`；配置只经快照读取，`config` 包没有保存配置的包级变量。
- 别名直接设置 `cobra.Command.Aliases`。注意 `cmp_orders`、`collect_opt` 等别名挂在 `tool` 组下，不会出现在根命令；兼容性由 `cli/cli_test.go` 的 `TestLegacyUnderscoreCommandsRemainAliases` 守护。
- 若 Web 工作区要回放某命令的参数，须按 `--flag value` 写入任务记录，并同步更新 `cli/cli_test.go` 的 `TestWorkspaceTaskArgsParseAsCobraFlags`。
- 面向 worker 的内部开关用隐藏 flag（如 `cli/opt` 的 `--workbench-spec`、`cmdkit.NoLifecycleFlag` 的 `--no-lifecycle`），不要新增环境变量通道。

### 7.2 新增或替换因子实盘 provider
- 用 `entry.RegisterFactorLiveBinding(name, factory)`（`entry/engine_factor_live.go`）注册，factory 必须返回完整的 `FactorLiveBinding`（账户、传输、`TS.Bridge`、Absence、funding 校验）；重复注册返回错误。新的策略引擎用 `entry.RegisterEngine`（`entry/engine.go`，`Engine.Name()` 须等于注册名）。
- 只需 stock SDK 能力时，用自定义名注册 `entry.NewBanexgLiveBinding`（`entry/embedded_banexg_binding.go`）并设 `execution.live_provider: <名>`，账户即走内嵌执行路径。内嵌入口（`entry/engine_ts_embedded.go`）：拒绝已声明的 `leverage`（`planTimeSeriesExecution`，须在交易所侧设置）；Bridge `QuoteContext` 与账户注册的报价源均经 `execution/account` 的 `ReuseRecentQuotes(adapter.Observe, EmbeddedQuoteReuse)`（`execution/account/quote_reuse.go`，1 秒内同品种复用）包装，因子 runner 的读取另带 `account.WithQuoteNotBefore`（不早于其可执行时间）；入口自身不轮询资金费，由账户私有报告 worker 恢复（见 [06](06_execution.md)）。
- 时序账户复用同一绑定结构（`prepareMixedLiveBinding`，`entry/engine_mixed_live.go`），新增字段需同时考虑 `runTimeSeriesExecutionAccount` 的校验（`entry/engine_ts_embedded.go`）。

### 7.3 新增优化采样器
- 在 `opt/search` 用 `RegisterSampler(name, factory)` 注册（`Factory` 接收 `search.Spec` 返回 `Sampler`：`Ask(n)`/`Tell`，结果按 ask 顺序告知）；重复名称 panic，非法名称返回错误而不是 panic（`search.New` 的错误列出已注册名）。`cli/opt` 中 `--sampler` 的帮助文本和 bandoc 的优化指南同步更新。
- 新增优化结果选择器（`--picker`，缺省 `good3`）：在 `opt/common.go` 的 `newOptPickers` 表中增加一个 `search.Picker[*OptInfo]`，`OptPickerNames`/`HasOptPicker` 自动包含；新增选品器用 `opt.RegisterPairPicker(name, picker)`（重复名称返回错误）。

### 7.4 新增回测报告指标
- 在 `BTResult`（`opt/result.go`）中增加字段，由 `ReportDeps`（`NewReportDeps(biz.RuntimeDeps)`，`opt/report_deps.go`）提供数据；不要引入包级状态。
- 若影响 `run.json` 或报告结构，同步检查 `web/workspace/task/collect.go`、`web/workspace/report/unified.go` 的结果收集与前端读取。

### 7.5 新增开发 Web API
- 新接口优先写成 `op.Operation`（入参结构体用 `json`/`query`/`validate` tag），加入所属领域 `Handlers` 的操作列表，并由 `DevServer.apiMounts()`（`web/dev/ops.go`）汇总：读操作在 `readOps()`，回测、优化与任务中心在 `btOps()`；`RegAPI`（`web/dev/api_dev.go`）用 `op.Fiber` 挂载。需要 MCP 工具时用 `op.MCP` 注册同一个操作。随后运行 `go generate ./web/opgen`。流式回复（文件、HTML 页）让处理函数返回 `op.Reply`（`op.Stream`/`op.Document`），仍是 `op.Operation`；WebSocket 升级与 CSV 的 multipart 上传（`web/base/api_csv.go`）是直接登记的 Fiber 处理器。
- 处理用户路径时必须做包含校验：参考 `web/workspace/task` 的 `PathWithin` 与 `filepath.IsLocal`。`editor.Project.ParsePath`/`FileOp` 等文件操作入口必须经过该校验，禁止路径穿越与符号链接逃逸。

### 7.6 新增实盘 API
- 账户维度接口写成 `common.AccountOp(h, meta, fn)`（`web/live/common/ops.go`，`fn` 带账户、入参结构体，返回出参结构体），加入所属领域包的操作列表：`dashboard.DashboardOps` 同时是 MCP 工具，`orders.DashboardOnlyOps`、`orders.ControlOps`、`safeguard.ConfigEditOps`、`dashboard.MCPCallsOp` 仅 REST，`dashboard.ToolOps` 含仅 MCP 的工具；汇总在 `gwlink.Link.ApiMounts`。写操作用 `common.AccountWriteOp`（单一角色）或 `AccountWriteOpAny` 声明角色，然后运行 `go generate ./web/opgen`。新增路由必须同时在 `web/live/route_audit_test.go` 的 `liveRouteTable` 登记分级，否则 `TestLiveRoutesAreClassified` 失败。
- 仍手写的路由（`strat_call`、WebSocket、MCP HTTP、网关协议端点、Agent 对话）放在 `RegApiBiz` 下并使用 `WrapAccount`；公开接口放 `Access.PublicOps`（`web/live/access/auth.go`，经 `RegApiPub` 挂载，`/strat_call` 除外）。只读历史曲线类接口（如 `equity_curve`）用 `OrderReadConn` 读订单库，不占用写连接。
- `/api/kline` 与 `/api/ws` 仅放共用图表接口，两组可由 `api_server.allow_unauthenticated_chart_api` 公开。账户动作使用 `/api/bot` 及对应角色校验。

#### 实盘 MCP

`POST /api/mcp`（`mcp.HTTPPath`）使用实盘 API 的同一监听地址，无状态 Streamable HTTP，GET 返回 405，带 `Origin` 头的请求返回 403。每个请求携带 `X-Authorization: Bearer <JWT>` 和 `X-Account`，复用 JWT 用户、允许 IP、账户权限及单账户机器人校验。`MCP-Client-Name` 可指定审计客户端名，缺省使用 `User-Agent`，两者皆空或超过 128 字节时使用 `mcp`。注册入口是 `web/live/mcp_auth.go` 的 `regMCP`（`api_server.mcp.enable` 打开时才挂载），`web/live/access/mcp_auth.go` 的 `McpIdentity` 从请求主体取账户与审计身份；工具由 `gwlink.Link.LiveMCPRegistry` 注册进 `web/mcp.Registry`，直接调用 live 服务，网关契约不一致时启动 panic。

级别：全局上限 `api_server.mcp.level`（缺省 `read`）与用户的 `mcp_level` 取较小者，决定该请求可发现和调用的工具。下表由 `TestLiveMCPToolLevels` 守护，每一级包含更低级别的全部工具。

| 最低级别 | 工具 | 写审批 `actions` 值 |
| --- | --- | --- |
| `read` | `get_bot_info`、`get_balance`、`get_account_snapshot`、`list_orders`、`list_refused_entries`、`get_performance`、`list_strat_jobs`、`get_config`、`tail_log`、`get_exec_status`、`get_hub_diagnostics`、`get_risk_summary`、`query_series`、`list_exchange_orders`、`list_incomes`、`get_exchange_symbols`、`get_private_exchange_data`、`get_operation`、`list_operations`、`get_inspect_result`、`get_order_detail`、`get_order_lifecycle`、`get_shutdown_progress`、`get_factor_state`、`get_trade_diagnostics`、`query_audit`、`list_approval_rules`、`get_advice_status`、`list_advice`、`score_advice` | |
| `read` | 覆盖类读工具：`get_equity_curve`、`get_strategy_equity`、`get_today_stats`、`get_statistics`、`get_group_stats`、`get_task_pairs`、`get_exchange_positions`、`get_close_preview`、`get_trade_download`、`get_notification_status`、`get_kline`（见「Web UI 覆盖工具」） | |
| `read` | `get_kill_switch` | |
| `operate` | `trip_kill_switch` | |
| `operate` | `set_trading_switch`、`close_order` | `pause_entries` / `resume_entries`、`close_order` |
| `operate` | `refresh_wallet`、`start_trade_download`（只读取交易所数据，不下单，须 `idempotency_key`） | |
| `trade` | `close_all_orders`、`force_enter`、`set_job_params`、`set_job_enabled` | `close_all_orders`、`force_enter`、`set_job_params`、`enable_job` / `disable_job` |

脚本相关工具（`propose_script_preauth` 等）见「脚本 MCP 工具与确认」。

写审批：表中带 `actions` 的写工具不直接执行，只在启用审批（`api_server.mcp.approvals.enable`）、账户运行环境放行（`dry_run`，真实账户须按「真实账户审批与熔断」放行）且精确规则放行时创建审批记录。传入 `confirm: true` 会被拒绝。`idempotency_key` 为 1–128 字节，不能包含空白或控制字符。节点、账户和申请人相同的同键、同动作、同参数请求返回原审批，异参返回冲突。预览响应包括 `account`、`node`、`action`、`confirmation_required`、`approval_id`、`approval_url`、`expires_at_ms`、`preview` 和 `status`。审批有效期为两分钟（`approval.TTL`）。账户入场开关支持恢复或暂停 1 至 168 小时。

结构化结果与错误：工具调用的结构化内容是 `mcp.Result`（`request_id`、`source`、`data` 或 `error`），失败时同时标记 `isError`。`error` 为统一的 `mcp.ToolError`：`code`（`invalid_argument`、`unauthorized`、`forbidden`、`not_found`、`conflict`、`in_progress`、`rate_limited`、`unavailable`、`internal`）、`stage`、`field`、`reason`、`retryable`、`retry_after_ms`。REST 经同一张表映射 HTTP 状态并输出 `{"error":{"code","field","message"}}`。

读结果的 `source` 包含版本、时区及适用的任务 ID、时间边界和下一页游标。列表统一用 `{cursor, limit}` → `{items, next_cursor}`（`op.PageIn`/`op.Page`，上限由 `Meta.Paging` 声明，超出为 `invalid_argument`；`source.next_cursor` 与回包同值）：
- `list_orders`（`web/live/portfolio.BotOrder`，同样用于 `order_detail` 与 Agent 订单读取）的每项除订单字段与 `curPrice`（只来自 60 秒内的行情，时间在 `cur_price_ms`）外带 `order_ref`（账本批次 `shared_lot`，未平仓投影与归档行一致；`id` 在平仓归档时由账本派生 ID 换成订单库自增 ID）、`enter_intent` 与（有出场腿时）`exit_intent`（`ormo.LegIntent`：`is_exit`、`position_side`，引擎在创建腿时的角色，不由站点推断），游标是上一页最后订单 ID（按 ID 倒序）。
- `query_series` 的游标是上一页最后一行时间（保留原始 `Values`）。
- `tail_log` 的 `limit` 是字节数，游标是向文件头方向的偏移（回包另有 `start`），内容是机器人的进程日志。 超过文件末尾的游标按文件末尾处理。
- 诊断类（`get_order_lifecycle`、`get_factor_state`、`query_audit`）的游标是偏移，传 `offset` 与 `limit` 分页，单页最多 200 条（`liveDiagnosticPageLimit`）。诊断读取当前授权账户的订单、成交统计、因子状态、停机快照和远程命令审计；审计覆盖最近 200 条匹配记录并省略调用者字段。
- 配置工具只公开运行概要及所选账户的禁交易标记。

#### 审批 JSON API

审批路由都在 `/api/bot` 下，使用仪表盘 JWT 和 `X-Account`，应答带 `Cache-Control: no-store`；领域实现见 [实盘审批包](#实盘审批包)。账户 `admin` 可查看当前节点与账户的全部审批记录，其余用户只能查看自己申请的记录。审批人必须是区别于申请人的同账户 `admin`，批准、拒绝与核实都要重新输入审批人自己的仪表盘密码。

| 路由（操作名） | 契约 |
| --- | --- |
| `GET /api/bot/approvals?cursor=&limit=`（`list_approvals`） | 按账本行倒序的游标分页，`limit` 最大 50、缺省 50。返回 `enabled`、`can_approve`、`can_verify`、`pending_count`（未过期的待审批数）、`real_account`、`kill_switch`、`items`（`approval.View`）与 `next_cursor`。 |
| `GET /api/bot/approval?id=`（`get_approval`） | 按 32 位小写十六进制 ID 读取详情：预览、状态、时间戳，以及可用的回执 `result`、`evidence` 和 `reconciliation`。 |
| `POST /api/bot/approval/approve`、`POST /api/bot/approval/reject`（`approve_approval`、`reject_approval`） | 请求体 `{id, password}`，`password` 非空且长度不超过 1024。批准先持久化派发状态再异步执行，返回已认领的记录；拒绝记录 `rejected`。 |
| `POST /api/bot/approval/verify`（`verify_approval`） | 请求体同上。把待人工核实（`unknown` 且结论 `needs_review`）的记录标记为已核实，返回更新后的详情。账本在同一事务写入核实人、时间和独立审计行。 |
| `GET /api/bot/approval_rules`（`list_approval_rules`，同一操作也是 `read` 级 MCP 工具，`data` 即该对象） | 当前账户适用规则的只读视图，任意可访问该账户的登录用户可读，不含密钥，只有限额不含持仓：`{account, real_account, approvals_enabled, kill_switch, slippage_buffer, ttl_seconds, window_seconds, rules[]}`。 |

**记录视图 `approval.View`**（列表项、详情与决定响应共用）：`id`、`node`、`account`、`action`、`applicant`、`status`、`created_at_ms`、`expires_at_ms`、`preview{parameters, targets[], notional}`，可选的 `approver`、`reason`、`reason_code`、`approved_at_ms`、`dispatched_at_ms`、`completed_at_ms`、`result`、`reconciliation`、`evidence`，以及：

- `rule_ref`：匹配规则 id，未匹配为 `null`；`daily_used{notional, calls}`：申请人当日已用；`daily_limit{notional, calls}`：规则未配置日限额时为 `null`。
- `status`：`pending`、`rejected`、`expired`、`stale`、`dispatching`、`succeeded`、`failed`、`partial`、`unknown`。过期的 `pending` 读作 `expired`，没有本地执行者的 `dispatching` 读作 `unknown`。
- `reason_code`（有 `reason` 时给出，`reason` 文本原样保留）：`kill_switch`、`principal_paused`、`daily_limit`、`rule_order_limit`、`rule_cumulative_limit`、`rule_reduce_only`、`rule_not_active`、`rule_symbol`、`rule_strategy`、`rule_param`、`rule_missing`、`preview_changed`、`approval_expired`、`authorization_changed`、`targets_unconfirmed`、`execution_unconfirmed`、`dispatch_interrupted`、`remote_command_limit`、`entry_rejected`（订单管理器拒绝了已批准的开仓），其余为 `other`（`TestApprovalReasonCodes`）。
- `result{submitted, close_count, failed_count, entry_until_ms, targets[]}`：平仓批次已提交部分目标时状态为 `partial`，回执保留逐目标结果；恢复开仓成功时用 `entry_until_ms: 0` 表示已允许开仓。
- `reconciliation{conclusion, source, checked_at_ms, verified_by, verified_at_ms}`：`conclusion` 为 `executed`、`not_executed` 或 `needs_review`；人工核实后带 `verified_by` 和 `verified_at_ms`，状态保留 `unknown`、结论保留原值。已核实记录可查阅。
- `evidence`：仅详情给出，派发结果为 `unknown`、`partial` 或由订单管理器结案时附本地 Hub 证据。
- `preview.targets[].state` 是内部目标指纹，只用于服务端复核。仪表盘用当前语言展示回执、Hub 证据和审批原因。

**规则视图**（`rules[]` 每项，类型 `approval.RuleView`）：`{id:"rule-N", index, principal, account, actions[], pairs[], strategies[], max_order, max_cumulative, daily_max_notional|null, daily_max_calls|null, max_calls, max_in_flight, valid_from_ms|null, valid_until_ms|null, reduce_only, allow_symbols[]|null, allow_params|null, status:"active|not_started|expired", used_today:{notional,calls}, used_window:{notional,calls}}`。用量与派发认领事务扣额使用同一查询：`used_today` 按 UTC 日，不计 `failed`/`stale`/`expired`/`rejected`；`used_window` 为滚动 1 小时，所有状态都计（`TestApprovalRulesReadOnlyAndUsage`、`TestMCPListApprovalRules`）。

**状态码**

| 状态码 | 情形 |
| --- | --- |
| `400` | 请求体无效 |
| `401` | 未登录、登录过期或密码错误 |
| `403` | 非管理员决定或核实、申请人自批、审批已关闭或阻断、规则不再匹配 |
| `404` | ID 无效、不存在或对调用者不可见 |
| `409` | 记录不在待审批状态或已过期、预览失效或违反规则（记录同时结案）、派发守卫被占用、重复核实或记录不待核实 |
| `423` | 批准时熔断已触发（`kill_switch`）或申请人被暂停（`principal_paused:<审批 ID>`） |
| `429` | 认领时额度或并发超限（日额度的 `reason` 为 `daily_limit`）、派发并发槽或密码校验并发已满 |
| `503` | 审批库故障 |

决定类请求先判定管理员身份，再查记录，最后校验密码。已认领的审批在每笔写入前仍受有效期、熔断和阻断约束。阻断时，已初始化审批库的记录仍可读取，符合条件的管理员仍可拒绝待审批记录或核实结果（`TestLiveApprovalDecisionAuthorization`、`TestLiveApprovalDispatchFailsClosed`）。

#### 真实账户审批与熔断

默认关闭。`api_server.mcp.allow_real_account: true` 且 `api_server.mcp.enable`、`approvals.enable`、该运行时恰有一个可交易账户同时满足时（多账户进程里每个账户的运行时各自判定，各有审批服务、日志与熔断），`web/live/safeguard` 才对真实账户放行（`ApprovalEnvOK`；`ApprovalDryRun` 只表示模拟盘，脚本环境依赖这一含义）。放行的闸门：审批服务初始化、`Service.ReconcileAll`、`GET approvals` 的 `enabled`/`can_approve`、`verify`、批准与派发的 `authorize`、`Service.Request`、`DispatchApprovedMCP` 与 `checkMCPBoundary`。前置条件缺失时启动日志逐条给出原因并保持关闭；缺少硬限额的规则逐条拒绝加载，一条不剩时同样保持关闭。两种情况都不阻止 API 启动（`TestRealApprovalsDefaultOff`、`TestRealApprovalsPrerequisites`、`TestRealApprovalRulesAreRejectedWithoutHardLimits`）。配置键与限额见 [配置项](01_foundation.md#配置项与外部依赖)。

- **额度**：申请与批准时 `approval.Violation` 校验单目标 `max_order`、单次预览合计 `max_cumulative` 与 `daily_max_notional`；`max_in_flight`、滚动一小时的 `max_calls` 与 `max_cumulative`、UTC 日的 `daily_max_calls` 与 `daily_max_notional` 在 `approval.Store.Transition` 的派发认领事务内检查，并发批准不会超额。`failed`、`stale`、`expired`、`rejected` 释放日额度，`dispatching`、`unknown` 继续占用至对账。申请另受限流：每个申请人滚动一小时内至多 `max_calls` 次申请、至多 10 条未过期待审批。
- **重算**：名义金额含滑点缓冲，批准前与每笔写入前用最新价重算。超出已批准预览即 `stale`（`preview_changed`）；违反规则则 `failed`，`reason` 为 `rule_` 加违规名（如 `rule_order_limit`、`rule_reduce_only`、`rule_param_range`），`reason_code` 给出归一后的代码。
- **自动保护**：真实账户上，申请人名下存在未核实的 `unknown`，或 `dispatching` 超过两分钟的审批时，该申请人的新申请被拒绝（MCP 工具错误 `forbidden`，字段 `principal`），批准返回 `423 principal_paused:<审批 ID>`，由管理员 `verify` 后解除（`TestRealInterruptedDispatchIsReconciledAndPauses`）。对账只认订单管理器、远程幂等结果和审计证据，没有证据保持 `unknown` 并发 `unknown` 通知。连续 `unknown`/`partial` 派发触发熔断，阈值见配置键说明。
- **熔断接口**：`GET /api/bot/kill_switch`（`get_kill_switch_status`，`Safeguard.KillSwitchOps`）返回 `{on, reason, by, at_ms, can_trip, can_reset, block_marker, approvals_enabled, real_account}`。`POST /api/bot/kill_switch`（`update_kill_switch`）请求体 `{"action":"trip","reason":"…"}`（任意 `admin`/`operate`/`trade` 账户角色；`reason` 截断为 200 字符，缺省 `manual`）或 `{"action":"reset","password":"…"}`（仅 `admin`，重新输入自己的密码；真实账户上 `blocked` 配置或 `mcp-approvals.block` 仍存在时返回 `409`；复位同时清零连续失败计数）。`reason`、`password` 长度各不超过 1024。其它状态码：角色不足 `403`，密码错 `401`，缺密码或未知动作 `400`。两个路由都不是 MCP 工具。已触发时再次触发返回原状态，不重复通知也不写审计。
- **Agent 工具**：`get_kill_switch`（`read`）、`trip_kill_switch`（`operate`，必填参数 `reason`）供 Agent 自我保护，没有复位工具（`TestMCPKillSwitchTools`）。
- **熔断效果**：熔断期间 MCP/脚本写入、审批创建、批准（`423 kill_switch`）和派发（`kill_switch`，批次中途触发时后续目标不再提交）均被拒绝；仪表盘与 Telegram 的人工平仓不受影响（`TestRealKillSwitchLifecycle`、`TestRealKillSwitchTrippedMidDispatch`）。真实账户启动时 `blocked` 配置或阻断文件存在即触发熔断，运行中出现由 10 秒对账循环触发（`TestRealKillSwitchBlockedConfigAndMarker`）。熔断状态的持久化与通知见 [真实账户审批与熔断](05_biz_orders_live.md#真实账户审批与熔断)。
- **写工具的限制**：`force_enter` 的规则必须有正的 `legal` 单笔与累计上限，真实账户另要求交易对有当前价，`reduce_only` 规则不放行；`set_job_params` 仅限策略声明区间，规则可用 `allow_params` 进一步限定；`close_*` 只减仓；`resume_entries`、`enable_job` 同样受熔断约束。

MCP 申请人用 `list_operations` 分页读取同一节点与账户内自己的审批记录（按时间倒序，每页至多 50 条，`{cursor, limit}` → `{items, next_cursor}`），每项为 `id`、`action`、`status`、`created_at_ms`、`expires_at_ms`；再用 `get_operation` 的 `id` 参数读取详情（`approval.View`，含可用的本地 Hub 证据）。账户级审计查询省略审批 ID。批准、拒绝和人工核实均由仪表盘提交。查询与对账均不触发派发。执行和持久化细节见 [MCP 写入审批](05_biz_orders_live.md#mcp-写入审批)。

`get_inspect_result` 和 `banbot://live/v1/inspector/latest` 读取 `X-Account` 选定账户已保存的巡检快照。未配置或无快照时返回 `available: false`。有快照时返回采集时间、已知巡检代码与计数，区分巡检发现和不可用项。读取不触发巡检。

#### 独立只读 MCP 网关

`banbot mcp gateway --config /path/to/gateway.json`（`cli/mcp/mcp_gateway.go`）只加载网关 JSON，不读机器人配置。实现在 `web/mcp/gateway`：

| 文件 | 内容 |
| --- | --- |
| `config.go`、`gateway.go` | `Load` 校验配置，`Handler`/`Serve` 路由与监听，`list_nodes` |
| `auth.go`、`nodeauth.go` | 客户端令牌清单 `tokenStore`；节点令牌清单 `nodeTokenStore`、`IssueNodeToken`、`RevokeNodeTokens` |
| `node.go`、`tools.go`、`fleet.go` | 单节点读取与缓存、逐节点只读工具、聚合只读工具 |
| `link.go`、`ws.go` | `banbot.node.v1` 帧、反向注册连接的握手、心跳与复检 |
| `write.go` | 工具契约 `Contract`、写申请透传 |
| `pair.go` | 配对令牌认证、`/api/connect/exchange` 与 `/api/connect/code` |

机器人一侧在 `web/live/gwlink`：`mcp_gateway_read.go`（被拉取的 HTTP 入口）、`gateway_link.go`（主动出站的反向注册）、`gateway_contract.go`（契约自检）。

**监听与传输。** 默认监听 `127.0.0.1:8010`，只允许数字回环地址；非回环监听须显式设置 `behind_trusted_proxy: true`，并在部署网络中限制为仅可信代理可达（`TestGatewayListenerPolicy`）。`POST /api/mcp` 是无会话的 Streamable HTTP JSON 响应：请求恰有一个 `Authorization: Bearer <token>` 头，带 `Origin` 的请求返回 403，令牌无效返回 401，其它方法返回 405，请求体上限 16 KiB。远程客户端通过 HTTPS 反向代理接入。同一监听器还提供 `GET /api/node/ws`（配置了 `node_token_file` 时）与 `/api/connect/exchange`、`/api/connect/code`（配置了 `pairing_file` 时），其余路径 404。

**网关配置。** 单个 JSON 文档，不接受未知字段：

| 键 | 说明 |
| --- | --- |
| `listen`、`behind_trusted_proxy` | 见上 |
| `audience`、`token_file` | 必填：客户端令牌的受众与清单文件 |
| `max_token_hours` | 客户端令牌最长寿命，默认 24，范围 1–720（30 天） |
| `nodes` | 静态拉取节点，最多 32 个 |
| `node_token_file` | 节点令牌清单，启用反向注册；`nodes` 与它至少配置一个 |
| `pairing_file`、`public_url`、`admin_token_env`/`admin_token_file` | 启用配对令牌，见「配对令牌」 |

每个静态节点有 `id`、可选 `label`、`url` 和凭据来源 `token_env` 或 `token_file`（二选一），节点之间 ID、URL、凭据互不相同。`url` 必须是 HTTPS origin 或数字回环地址的 HTTP origin，网关拼接固定路径 `/api/mcp/gateway-read`，出站客户端不使用代理环境变量、不跟随重定向。限额：`timeout_ms` 默认 3000（1–15000），`max_concurrency` 默认 4（1–16），`max_page_size` 默认 100（1–200），`cache_ttl_ms` 默认 2000（0–30000，0 禁用缓存）。节点凭据在进程启动时加载，轮换需重启网关并重新加载节点入口。标识（节点 ID、主体、账户）为 1–128 个字母、数字、`-`、`_`、`.`；凭据为 32–256 个 base64url 字符。

**客户端令牌清单**（`token_file`）为 `{"tokens":[{sha256,subject,audience,issued_at,expires_at,grants,write_actions}],"revoked_sha256":[]}`，只存 SHA-256 摘要。`grants` 是节点到账户列表；可选 `write_actions` 是节点到写工具名列表，键必须出现在 `grants`，值必须是契约内的写工具（见「写申请透传」）。寿命超过 `max_token_hours` 的记录使整份清单无效。每次请求重读清单并检查 `revoked_sha256`，文件不可读或无效时拒绝请求，因此部署者用原子替换更新清单。客户端令牌不得带节点令牌前缀 `bbn_`，也不得等于任何静态节点凭据（`TestGatewayTokenChecks`、`TestClientTokenLifetimeIsConfigurable`）。

**机器人的拉取入口。** `api_server.mcp.gateway_read`（`token_env` 或 `token_file`，`grants` 主体到账户列表）在实盘 API 端口挂载 `POST /api/mcp/gateway-read`，由 `GatewayReadMux` 按 `X-Account` 选择各账户的读取器，凭据不得等于 `jwt_secret_key`；注册失败只告警，不影响 API 启动。入口独立校验专用凭据、`X-Gateway-Subject`、`X-Account` 与工具是否声明了 `mcp.ExposeGateway`，账本绑定的账户也须一致，带 `Origin` 的请求被拒绝（`TestGatewayReadAPIEnforcesCredentialSubjectAccountAndTools`、`TestGatewayReadAPIRejectsMismatchedLedgerAccount`）。同时最多处理 4 次读取，超出返回 429（`TestGatewayReadAPIConcurrentLimit`）。调整 `grants` 后需重启机器人。脱敏配置省略 `gateway_read` 与 `gateway_link`。普通仪表盘及嵌入式 MCP 仍使用 JWT 鉴权。

**工具。** `list_nodes` 列出令牌获准的节点，每项含 `node`、`label`、`mode`（`pull`/`link`）、`online`、`last_seen`、`accounts`、`write_actions`、`timeout_ms`、`max_concurrency`、`max_page_size`、`cache_ttl_ms`。静态节点恒为 `online: true`、`write_actions: []`，`last_seen` 是最近一次成功读取的时间；反向注册节点的 `accounts` 是令牌授权与节点自报的交集，`write_actions` 是令牌被授予的写工具，节点离线或未声明任何写工具时为空。其余只读工具要求显式 `node`、`account`：`get_bot_info`、`get_balance`、`list_orders`、`get_performance`、`list_strat_jobs`、`get_exec_status`、`get_risk_summary`。这份清单取自网关注册时声明的暴露位（`gateway.Contract`，`TestContractComesFromRegistrations`）；机器人构建 MCP 注册表时用 `checkGatewayContract` 比对自身工具的暴露声明，不一致即 panic。

成功结果的 `data` 包含 `node`、`account`、节点开始读取的 UTC 时间 `data_at`、网关完成取数的 UTC 时间 `updated_at`、`cached`、节点 `source` 及节点 `data`；节点未返回 `data_at` 时该字段为 `null`。`list_orders` 的 `limit` 缺省为 `min(50, max_page_size)`，下一页的 `cursor` 取顶层 `source.next_cursor`，为 `null` 表示已到末页（`TestGatewayFixedTargetsAndPagination`）。经网关读取时，余额取现有快照，账本估值依赖本地价格；订单省略策略自定义元数据，策略版本限定在账户的任务范围，未平订单按品种、周期和策略一次遍历计数。

**节点侧限额。** 节点读取使用网关发来的 UTC 截止时间（HTTP 头 `X-Gateway-Deadline` 或帧字段 `deadline`），同时限制本地执行最多 3 秒，未带截止时间时只用本地上限，SQLite 订单读取沿用同一 context（`TestGatewayReadUsesUpstreamDeadline`）。网关与节点各自校验 `get_performance` 的时间窗，最多 31 天、最多 100 个交易对。节点最多读取 5,000 条匹配订单和 10,000 条关联子订单，超出返回 `stage: "read_limit"`，可缩短时间窗或按交易对筛选；范围内的查询用全部匹配结果计算绩效（`TestGatewayPerformanceRowLimit`、`TestGatewayNodePreservesPerformanceLimitError`）。

**缓存与授权确认。** 缓存按节点、令牌摘要、主体、账户、工具和参数隔离，每节点最多 8 个成功结果，单个节点响应最多 1 MiB。命中时网关先校验客户端令牌，再向节点发授权确认（HTTP 头 `X-Gateway-Authorize-Only: 1`，或帧字段 `authorize_only`），确认占用该节点的并发槽；节点以 204 加确认标记应答后返回缓存，保留原始 `data_at` 和 `updated_at`。不识别确认请求的节点会执行完整读取，网关返回这份新结果并标记 `cached: false`。节点拒绝授权时，立即清除该节点同一主体与账户的全部缓存，并丢弃授权失效前发起的在途结果；确认时节点不可用同样清除这组缓存并返回错误（`TestGatewayNodeCacheRequiresAuthorizationConfirmation`、`TestGatewayNodeRevocationInvalidatesGrantAndPendingReads`）。

**错误。** 网关工具错误使用共用 MCP 错误契约（见「开发端 MCP」）。节点并发槽占满返回 `rate_limited`，超时（`stage: "timeout"`）或节点不可用返回 `unavailable`，两者都带重试标记与 1 秒间隔。节点错误详情在网关内替换为固定文案（`TestGatewayRedactsNodeToolError`）。Docker 镜像与配置见 [docker/gateway.md](../../docker/gateway.md)。

##### 反向注册节点（`banbot.node.v1`）

配置 `node_token_file` 后机器人可主动出站注册，与静态 `nodes` 并存；清单文件缺失视为空清单，注册节点 ID 不得与静态节点相同，文件不得与 `token_file` 相同。

**节点令牌。** 清单为 `{"node_tokens":[{sha256,node_id,accounts,label,dashboard_url,issued_at,expires_at}],"revoked_sha256":[]}`，只存 SHA-256，寿命最长 366 天，每条 1–16 个账户，`dashboard_url` 须为 HTTPS origin 或回环 HTTP origin。节点令牌前缀 `bbn_`（客户端令牌建议 `bbc_`），不得与静态节点凭据相同。每次使用都重读文件。

- `banbot mcp gateway node-token issue --file F --node-id ID --account A [--account …] [--label L] [--dashboard-url U] [--days 90]` 追加一条记录（文件不存在则创建，0600，原子替换）并只打印一次明文。
- `banbot mcp gateway node-token revoke --file F --node-id ID` 撤销该节点的全部令牌并打印撤销条数。

**握手。** `GET /api/node/ws`（WebSocket，子协议 `banbot.node.v1`）用 `Authorization: Bearer bbn_…` 认证；请求没有 `Authorization` 头时可改用 `bearer.<token>` 子协议。带 `Origin` 的请求返回 403，令牌无效或其节点 ID 属于静态节点返回 401。升级后清除连接期限，不受 `Serve` 的 Read/WriteTimeout 约束，改用帧级读写期限与心跳。节点须在 5 秒内发出 `hello`。

**帧。** 每帧是一个 JSON 文本帧（≤2 MiB）`{type,id,...}`：

| `type` | 方向 | 字段与语义 |
| --- | --- | --- |
| `hello` | 节点先发 | `{v:1,node_id,label,accounts,dashboard_url,bot_version,write_actions,max_inflight}`。`node_id` 须等于令牌绑定的节点，`accounts` 须是令牌账户的非空子集，否则网关发 `bye{code:"rejected"}` |
| `hello` | 网关应答 | `{v:1,node_id,label,accounts,ping_interval_ms,offline_after_ms,max_inflight,server_time_ms}`。`label`、`dashboard_url` 以令牌清单为先，清单为空才用节点自报值 |
| `req` | 网关到节点 | `{id,name,arguments,subject,account,authorize_only,write,deadline,nonce,ts}`。`id` 在连接内唯一，每帧都带随机 `nonce` 与毫秒时间 `ts` |
| `res` | 节点到网关 | `{id,status,ack,body}`，按 `id` 关联，可乱序并发（`TestReverseNodeOutOfOrderConcurrentReplies`）。`status` 沿用 HTTP 入口语义（200、204 加 `ack:true`、400、403、409、413、429、500），`body` 为 `mcp.Result` 加 `data_at`，超过 1 MiB 按节点不可用处理 |
| `ping`/`pong` | 双向 | 网关每 15 秒 ping；任一方 45 秒收不到任何帧即判定对端失联 |
| `bye` | 双向 | `{code,reason}`；网关使用的 `code`：`rejected`、`replaced`、`revoked`、`timeout`、`protocol`、`shutdown` |

**连接生命周期。** 握手后网关每 5 秒复检令牌：撤销、过期、节点 ID 变化或账户不再被令牌覆盖时发 `bye{code:"revoked"}` 并断开（`TestReverseNodeRevocationDisconnects`）；心跳丢失发 `bye{code:"timeout"}`（`TestReverseNodeHeartbeatTimeout`）。同一 `node_id` 再次上线时，旧连接收到 `bye{code:"replaced"}`（`TestReverseNodeDuplicateKicksOlderConnection`）。每次上线新建节点对象：超时 3 秒、缓存 2 秒、页大小 100，并发槽取节点 `max_inflight` 与 4 的较小值，读取沿用上文的缓存与授权确认逻辑。离线时清除该节点缓存；断开时的在途请求返回可重试 `unavailable`（`TestReverseNodeDropFailsPendingRetryably`），之后的请求返回 `unavailable`、`stage: "offline"`，`list_nodes` 用上次连接的 `label` 与 `last_seen` 显示该节点。

**机器人侧** `api_server.mcp.gateway_link`（`config.GatewayLinkConfig`，连接实现在 `web/live/gwlink/gateway_link.go`）：

| 键 | 说明 |
| --- | --- |
| `enable` | 开启出站连接 |
| `url` | 网关来源，`wss://`（仅回环或 `localhost` 允许 `ws://`），`https://`/`http://` 自动转为 `wss://`/`ws://`，不带路径 |
| `node_id`、`label` | 节点 ID（须与节点令牌绑定一致）与显示名 |
| `token_env`/`token_file` | `bbn_` 节点令牌，不得等于 `jwt_secret_key`，每次连接重新读取 |
| `dashboard_url` | 审批链接使用的 dashboard 来源；规则与网关校验 hello 的规则是同一个函数 `config.ValidDashboardURL`（无凭据/路径/查询/片段，`https`，`http` 仅回环或 `localhost`，不超过 256 字符，尾部 `/` 先去掉），加载配置（`APIServerConfig.Validate`）与启动链接时都据此报错 |
| `grants` | 可选的主体到账户白名单；空表示接受网关已授权的任何主体 |
| `write_actions` | 接受转发的写工具（契约内的名字）；空表示不接受写 |

一个进程一条链路，`hello` 报全部已挂接的账户（`AddAccount`/`RemoveAccount` 动态增减，账户在连接建立后才挂接时重连一次以重发 hello）；节点令牌绑定与 `grants` 须覆盖这些账户，否则网关拒绝（账户未绑定）。没有任何账户时不连接（`TestMultiAccountGatewayLinkAnnouncesEveryAccount`）。配置无效只告警，不影响 API 启动。网关以 `bye{code:"rejected"}`（hello 无效，或账户未绑定到节点令牌）拒绝时，同一份配置每次都会被拒，链接记一条错误日志（含网关给的原因）并停止重连，修正配置或令牌后重启（`TestGatewayLinkStopsOnPermanentRejection`）；其余断线（`replaced`、`timeout`、`revoked`、网络错误）按指数退避重连，1 秒起、上限 60 秒，另加至多 25% 抖动，连接稳定 30 秒后复位（`TestGatewayLinkServesReadsAndReconnects`）；出站连接遵循代理环境变量。节点同时处理 4 个请求（读写共用），超出回 429。

节点对每个 `req` 依次校验：`ts` 与本地时间（以 `hello` 的 `server_time_ms` 校正）相差不超过 60 秒，否则 409；帧 `id` 与 `nonce` 两分钟内不得重复，重复 409（去重表上限 4096 条，满时回 429）；`account` 是已挂接账户之一、主体通过 `grants`、该账户的账本绑定一致，否则 403（`TestGatewayLinkRejectsReplaysAndOverreach`）。读请求只放行声明了 `mcp.ExposeGateway` 的工具，以 `mcp.Read` 调用本地注册表，错误脱敏规则与 `gateway_read` 相同。

##### 聚合只读工具

`get_fleet_overview`（每个节点账户的余额与风险）、`get_fleet_risk`、`list_fleet_orders`（每节点最近订单，无游标；`status`，`limit` 缺省 20、最大 50，且不超过节点页大小）对令牌授权的每个（节点，账户）并发扇出：全局并发 8，每次读取仍占用节点自己的并发槽，节点忙时该项报错而不排队（`TestFleetFanOutHonorsNodeConcurrencySlots`）。可用 `nodes`（最多 32 个，须在授权内）限定子集。

结果为 `{partial, nodes:[{node,account,label,online,last_seen,data_at,data,error}]}`。节点离线、忙或失败时该项带 `error`，整体 `partial: true`，其他节点的结果照常返回（`TestFleetToolsReportPartialResults`）。

##### 写申请透传

客户端令牌的 `write_actions` 非空时，网关改用 `operate` 级传输，额外暴露写申请工具：`set_trading_switch`、`close_order`、`close_all_orders`、`force_enter`、`set_job_params`、`set_job_enabled`、`propose_script_preauth`、`trip_kill_switch`，以及读取本人申请的 `get_operation`、`list_operations`（任一写授权即隐含）。工具集是封闭的：网关不提供也不转发 approve、reject、execute 或熔断复位；`trip_kill_switch` 作为自我保护允许经网关触发。

一次写调用须同时满足：参数不带 `confirm: true`（网关与节点都拒绝）；令牌对该节点被授予此工具；节点是在线的反向注册节点（静态拉取节点不支持写）；节点在 `hello` 的 `write_actions` 中声明了此工具。转发帧带 `write: true`，写调用超时 10 秒，结果不缓存。

节点在上述 `req` 通用校验之外要求 `nonce` 为 16–64 个字符，再按本机 `write_actions` 放行，最后以 `mcp.Trade` 调用本地注册表。申请人为 `gateway:<subject>`（actor 为 `gateway:<subject>/<node_id>`），能否建立申请由本机 `api_server.users` 中的同名用户与 `approvals.rules` 的 `principal` 决定，审批仍须本地管理员在 dashboard 完成（`TestGatewayWritesStillNeedLocalAdministrator`、`TestGatewayWriteWithoutLocalUserIsDenied`，审批流程见「实盘审批包」）。

网关把响应中的相对 `approval_url` 改写为 `dashboard_url` 加原路径并附 `approval_notice`，没有 `dashboard_url` 时删除该链接。超时返回可重试错误，用同一 `idempotency_key` 重试是安全的。节点错误只保留 `code`、`stage`、`field`、`reason`（截断）及重试标记（`TestWriteForwardingFilesRequestsOnly`、`TestWriteTimeoutAndNodeDeclaredActions`）。

##### 配对令牌

网关配置 `pairing_file`（须独立于另两份令牌清单）、`public_url`（对外来源）与 `admin_token_env`/`admin_token_file`（不得等于节点凭据）后启用 `web/mcp/pairing` 令牌；令牌存储、配对码与限速规则见「一键连接（配对码与令牌）」。

- `POST /api/connect/exchange` 兑换一次性配对码，限速来源取 TCP 对端地址，`behind_trusted_proxy` 时取最后一个 `X-Forwarded-For` 的最后一项。
- `POST /api/connect/code` 需要管理员令牌（`Authorization: Bearer`，带 `Origin` 的请求拒绝），请求体为 `pairing.CodeRequest`（`level`、`client`、`ttl_hours`、`lang`、`label`、`scope` 为节点 ID 列表），返回 `pairing.CodeResponse`（含可粘贴提示词、`server_name: "banbot-fleet"`、`url: <public_url>/api/mcp`）。
- `banbot mcp gateway pair --config F [--level read|operate|trade] [--client C] [--node N …] [--ttl-hours H] [--lang zh|en] [--label L]` 读取同一份配置中的管理员令牌与 `listen`，向正在运行的网关请求配对码并打印提示词；缺省 `--level read`、`--client generic`、`--lang en`。

配对令牌（前缀 `bbk_`）受众为 fleet，主体为 `pair-<令牌 ID>`。每次请求由配对包校验有效期与撤销，再按节点令牌清单中未过期、未撤销的记录授予账户：`scope` 为空表示全部注册节点，静态拉取节点不在其内，没有任何可授予节点时认证失败。`read` 无写入；`operate` 授予 `set_trading_switch`、`close_order`、`trip_kill_switch`、`get_operation`、`list_operations`；`trade` 授予全部写申请工具。令牌寿命的缺省值与上限都不超过 `max_token_hours`（`TestPairingTokensAndExchange`）。

网关的协议 serverInfo 名与客户端条目名同为 `banbot-fleet`（`mcp.ServerFleet`，经 `mcp.Registry.SetServerName` 设置）；各端命名规则见「一键连接（配对码与令牌）」。

### 7.7 新增通知渠道
- 实现 `Channel`（内嵌 `WebHook` 即得队列与生命周期），在 `init` 中 `RegisterChannel("<type>", factory)`；工厂拿到 `Deps`（`Session`、`Mailer`）与配置项，无需改 `buildChannels`。
- 字段解析参考 `webHookItem`（`webhook.go`）。模板变量由 `FormatWithMap` 渲染，`msg` 中的 `account`、`type`、`name` 可用。

### 7.8 修改前端 web/ui
- 新增或调整页面时沿用 `src/lib/ui/` 的页面骨架与共享原语（`Tip`、`Trunc`、`Disclosure`、`Notice`、`StatusBadge`、`Pagination` 等，清单见 `web/ui/README.md`「界面约定」）和 `src/style.css` 的令牌（字号 `text-label/text-caption`、`--bb-field-border`、页面宽度三档），不写死色值，不各页自写折叠、截断、提示条与分页；导航入口在两端 `+layout.svelte` 的 `navGroups` 中登记。新增文案用 `node scripts/add-msg.mjs <key> "<中文>" "<English>"` 同步写入两种语言。
- Dashboard 导航在 `dry_run` 账户下显示订单和配置，隐藏返佣和工具。订单页 `/dash/order` 在此模式下仅显示机器人订单。
- 前端修改后需编译打包，并更新 `core/data.go` 中的 `UIVersion`：`web/ui/run.go` 只在数据目录 `uidist` 记录的版本与 `UIVersion` 不同时才下载替换，版本号不变则已部署的 `uidist` 不会更新。
- 提交前 `npm run lint`（prettier + eslint，0 错误）、`npm run check`、`npm run build` 与 `node --test` 的纯函数/脚本测试（`src/**/*.test.mjs`、`scripts/*.test.*`）须全部通过；eslint 禁用须带理由并限定到行。
- 前端 API 请求集中在 `src/lib/netio.ts`；页面路由与行为约定见 [web/ui/README.md](../../web/ui/README.md)。

### 7.9 新增 LLM 提供方
- 聊天模型在 `createChatModelFromConfig`（`llm/model.go`）按 `api_type` 分支；非 OpenAI 兼容协议参考 `glm.go` 实现 `model.ToolCallingChatModel`。
- 结构化调用在 `NewStructuredCaller`（`llm/structured.go`）增加分支，参考 `anthropic.go` 用 `jsonClient` 实现 `StructuredCaller`。

### 7.10 易踩坑
- 发布版本使用 `git tag`，先修改 `core/data.go` 的 `Version`；改过 `web/ui` 时同时更新 `UIVersion`（见 §7.8）。
- 工作台的回测、优化与因子研究任务以子进程运行 `banbot backtest|optimize|research`（`web/workspace/task/sched/backtest.go`、`web/workspace/task/sched/optimize.go`、`web/workspace/research/factor_jobs.go`）；`opt` 包自身不派生子进程。
- Web 回测任务通过 `strings.Split(task.Args, " ")` 构造子进程参数（`web/workspace/task/sched/backtest.go`），参数中的路径不能含空格。
- QuestDB WAL 是写后读模型，规则见 [02_data_storage.md](02_data_storage.md)。本章的例子是 `entry/series.go` 写入后用 `series.WaitForSeriesCoverageVisible` 等待覆盖范围可见；新增“写入后立即判断、删除或重命名”的逻辑必须同样等待。
- 实盘路径不得绕过订单管理器与 `account.SharedAccount` 直接下单或改账，否则破坏账户归属与对账（单写者模型见 [06_execution.md](06_execution.md)）。
- 后台 goroutine、根 context 与墙钟的使用规则见 [01_foundation.md](01_foundation.md)「横切约定」及其 §7.1：本章各包的 goroutine 经 `internal/goroutine` 启动（`TestGoroutineLauncher`）；`context.Background()`/`TODO()`/`WithoutCancel` 与 `time.Now` 在组合根之外出现须分别登记在 `internal/archtest/xc7_ctxbg_allowlist.txt`、`xc7_timenow_allowlist.txt` 并写明理由（`TestXC7`）。
- **`*errs.Error` 与 `error` 不可混用**（仓库级门禁 `scripts/typednil_test.go`，见 [01_foundation.md](01_foundation.md)「常见易踩坑」）。本章的高发点是 `Runtime.NewFactorLiveProvider`、`runtime.NewShell`、`LiveShell.StartWebAPI`：它们返回 `*errs.Error`，把结果赋给 `error` 类型变量（例如函数里已有的 `err`）会把 nil 指针变成非 nil 接口，机器人启动后立即以空错误退出。必须用专用变量（`providerErr`、`shellErr`、`apiErr`）接收。`entry/typed_nil_error_test.go` 的 `TestNewFactorLiveProviderErrorNotAssignedToErr` 静态检查 `entry/engine_ts_hub.go`、`entry/engine_ts_embedded.go`，`TestFactorHubBindAndStopTypedNil` 检查 `entry/engine_factor_hub.go`。
- Hub 时序机器人的等待循环（`entry/engine_ts_hub.go` 的 `waitTimeSeriesHub`，由 `runTimeSeriesHubAccount` 调用）返回前记录一条原因告警：`time-series robot stopping: market data subscription ended`（行情订阅出错，返回该错误），或 `time-series robot stopping: context ended`（入口 context 或 runtime context 结束，附 `hubRobotRuntimeError` 的结果与 runtime 的取消原因 `cause`）。单纯的取消被上游当作正常停止，排查退出原因看这条日志。

## 8. 已知限制与设计取舍

- 受管模拟盘的市场范围：`deploy.DeployMarkets`（`web/workspace/deploy/market.go`）取配置的全部市场（1–16 个，须各自写明 `type` 与下单场所，任意市场类型都通过，能否纸面交易由部署预检的检查项判定）；`managedConfig`（`paper.go`）要求研究与部署的 `markets` 相同，`deploy_process_storage.go` 的 `deploySections` 用它校验进程规格。运行记录（`Record`）有一份 `markets[]` 分节（标签、场所、类型、账户、该账户 lifecycle journal 的候选名）；journal 名哈希了结算币，只有机器人知道，所以记录保存基础币与 `wallet_amounts` 各币种下的候选名，读取时取第一个存在的。旧记录（顶层 `account` + `journal`）读取时归一为一个无标签分节，写回只写新形态。`Run` 视图带 `markets[]`（各分节的 lifecycle），`account` 与 `lifecycle` 是第一个分节的；停止是否干净要求每个账户的 journal 都记录了正常停机。每个市场的日净值走机器人自己的 `GET /api/bot/strategy_equity`（带 `X-Account` 取账户），运行记录不重复保存。单市场部署的接口形态不变（`markets` 只有一项）。受管模拟盘仍只含 `env: dry_run`；`env: test` 实盘走 `bot trade`（见 06）。
- 实盘 MCP 在 Fiber 的同端口路由使用无会话 Streamable HTTP 的 JSON 响应。GET 和 DELETE 返回 405，不提供 SSE 推送或 stdio。审批写入默认仅支持 `RuntimeDeps` 的 `dry_run` 运行时，真实账户须按 §7.6「真实账户审批与熔断」显式开启，否则仅可读取。
- dry_run 的 paper 成本由 `entry/hub_robot_config.go` 的 `applyHubExecutionMode`（`registerRobotHubAccount` 调用）写入账户注册：纯时序账户（全部 `runner.Config.StrategyID` 为空）在 `Manifest.Costs.FeeRate` 为 0 时取 `configuredTakerFee`（账户 broker 会话的 `venues.<场所 id>.fees.<type>.taker`，可被该场所同类型市场的 `options.fees` 覆盖），未配置则为 0 并告警；含因子策略的账户沿用策略的 `fee_rate`/`slippage_rate`，同一账户的各任务成本不一致时拒绝注册。滑点不另设：Hub 的 dry_run 使用 `PaperBidAsk` 按买一/卖一成交。费率属于注册内容，变更后既有 dry_run 账本因注册不一致而拒绝启动。
- 实盘图表路由 `/api/kline/*` 与 `/api/ws` 默认需要登录；`api_server.allow_unauthenticated_chart_api: true` 时这两组读取免登录（`POST /api/kline/csv/upload` 仍需登录与写角色），此时部署应绑定 `127.0.0.1` 或在反向代理处认证，也不要把需要登录的接口挂到这两个分组下。分级见「路由鉴权审计表」。
- Telegram 命令的授权只比对渠道当前的 `chat_id`（消息或回调的会话 ID 或发送者 ID 与之相等即放行，`notify/channel/telegram_auth.go` 的 `isAuthorized`）：自建 bot 模式取配置值；仪表盘模式下 `chat_id` 取自中转来的 `telegram_cmd` 消息本身（`telegram_transport.go`），授权完全依赖上游通道。两种模式都没有按用户或按命令的白名单。
- 进程级状态：`notify/channel` 的渠道注册表（另有 Webhook 客户端与企业微信凭据缓存）、`opt` 的 `factorFuncs` 与 `pairPickers`、`entry` 的 `factorLiveBindings`（均为 `internal/registry`）；命令注册表属于 `cli.App`，熔断开关、进程登记与脚本接线属于 `entry.Root`（`entry/root.go`）。
- 在 macOS 上临时目录经 `/var`→`/private/var` 符号链接，路径比较类测试需先做 `EvalSymlinks`。
- 因子-only 的 Hub 机器人（没有时序任务，`HubOrderBridge` 未设置）在 `entry/engine_factor_hub.go` 绑定只读的 `orders.HubAccountReader`（`05_biz_orders_live.md`），`ExecutionAccountBalance` 因此判定为 execution 账本支持：`/balance`、`/refresh_wallet` 返回账本每币种现金与账户权益。`web/live/common/runtime.go` 的 `Core.UnboundAccount` 仅在 data 模式运行时既无订单管理器、也无 execution 绑定（含读取器）时为真，余额、订单、交易所数据类接口才返回 `ErrNoAccountBinding`。读取器只读、不提供订单管理器；运行时没有订单管理器时 `/exit_order` 返回 `ErrNoOrderManager`。
- **仪表盘在 execution 路径上的行为**（`web/live/common`、`web/live/portfolio`，`trader.ExecutionAccountBalance` 判定）：
  - 余额（`/balance`、`/refresh_wallet`）与统计的账户总值取自 execution 账本：`items` 每个币种一行（另有 `price_ms`：该币种估值所用价格的时间；顶层 `stale`、`price_at_ms` 表示账户总值含过期价格；其余字段为 `symbol`、`total`、`upol`、`free`、`used`、`total_fiat`、`frozen`、`unsettled`、`receivable`、`rate`，`total_fiat` 按账户基准币折算，无汇率为 0，`rate` 为 null；`free` 为现金扣除订单冻结与保证金（Hub 快照无保证金明细时，由账户可用额 `Available` 反推基准币行的保证金），`total` 为该币种结算现金加在该币种结算的持仓浮盈亏 `upol`（任一持仓缺标记价时 `upol` 记 0；`account_snapshot` 的现金行 `total` 是不含浮盈亏的现金、浮盈亏在 `unrealized`，页面分列并标注）；账本不可读时退回结算币种一行。没有按币种的钱包可刷新。模拟账户（`VenueBalances.Ledger()` 非空）的 `/balance` 同样直接取账本现金；只有真实账户且无 execution 账本时才是场所余额的逐币种快照（`walletItems`）。
  - `GET /account_snapshot`（MCP `get_account_snapshot`）返回账户的账本视图 `ledger.AccountView`（`execution/ledger/account_view.go`）：`account`、`source`（`ledger` 模拟账本、`execution` 内嵌 execution 账户、`hub` 远端 Hub 快照、`wallet` 真实账户场所余额）、`positions_available`、`buckets_known`（今/昨/可卖是否已知）、`base`、`equity`（无法估值时为 null，缺失项见 `missing_rates`/`missing_marks`）、`cash[]`（`currency`、`total`、`free`、`frozen`、`unsettled`、`receivable`、`margin`、`unrealized`、`rate`、`total_base`、`free_base`）、`positions[]`（`instrument`、`symbol`、`currency`、`long`/`short`：`qty`、`sellable`、`today`、`yesterday`、`frozen`、`locked`、`cost`、`avg_price`；`mark`、`value`、`value_base`、`unrealized`、`unrealized_base`、`buckets_assumed`）。内嵌账户由 `SharedAccountBorrow.AccountView` 读 `Store.BookView`，`margin` 由规则集按默认杠杆计（全额现金品种为 0，缺标记价为 null），模拟账本由 `AccountLedger.AccountView`（`margin` 含各持仓杠杆），Hub 只有账户快照（`account.SnapshotAccountView`：按方向的有符号数量，无今/昨/可卖，无汇率时外币 `rate` 为 null）。缺少标记价或汇率的金额为 null，不按 0 计。 「可用」统一为 `free − margin`（已结算现金扣除挂单冻结与持仓保证金）：`/balance` 的 `free` 与看板「分币种资金」同口径；execution/Hub 账户的 `margin` 由账户可用资金反推（`impliedBaseMargin`）。
  - `/orders`：历史取订单库（Hub 归档行），未平仓订单取内存投影的副本（它们不在订单库中）。
  - `/exit_order` 经 `RemoteCommandService` 走时序订单管理器。
  - `/close_exg_pos` 一律拒绝（`ErrExecutionOwnedPosition`：仓位归 execution 账户，不允许绕过账本直接下单）。
  - Hub 机器人（含单进程实盘的进程内 Hub）不持有账户凭据：`/exchange_orders`、`/exchange_positions`、`/incomes`、`/start_trade_download`、`/trade_download` 经 `DashboardLedger.ExchangeData` → Hub `/v1/exchange-data` → `BanexgAdapter.ReadExchangeData`（用账户 owner 的场所会话，只读与对账单下载，参数见 `core.ExchangeDataRequest`；每账户同时只读一个请求，相同查询 3 秒内复用结果，避免挤占交易请求额度）；模拟账户或 Hub 不应答时返回错误。内嵌 provider 路径直接用机器人的场所连接，两条路径共用 `exg/venue.ReadAccountData`。持仓模式切换与 `/close_exg_pos` 等写操作仍要求凭据在本进程。
  - `live.RegisterBotAPI` 把上述路由挂到任意 fiber 路由上（鉴权委托给调用方，请求被标记为 delegated 以通过 `WrapAccount`），供嵌入与测试；机器人使用带鉴权的 `StartApi`。
- Hub 时序订单的 facade ID 为 52 位随机正整数，保证在按 float64 读取数字的 JSON 消费方（浏览器）中精确。
- 仪表盘配置页的账户入场开关即时生效，控件旁展示操作回执。白名单字段 `display_timezone`、`show_lang_code` 只能保存为重启覆盖（见「仪表盘重启配置」）。任务参数热更依赖策略的明确确认，重启后按启动配置初始化。
