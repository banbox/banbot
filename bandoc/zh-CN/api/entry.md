---
title: "entry 包"
---

策略应用通过 `entry` 构建命令行入口。常规使用请看[命令指南](../guide/bot_usage.md)；扩展示例见[自定义命令](../advanced/custom_cmd.md)。

本页属于宿主/引擎 API。策略项目的稳定 import 集合只含 `cli.RunCmd`（`main.go` 入口，见[稳定的 import 集合](../guide/strat_custom.md#sdk_imports)），其余签名可能随版本调整。

## 入口与命令注册

以下函数位于包 `github.com/banbox/banbot/cli`（命令定义在 `cli/<group>`，`entry` 是它们调用的组合根）。

| API | 用途 |
| --- | --- |
| `RunCmd()` | 程序入口（`NewApp().RunCmd()`）：解析进程参数、处理信号及错误退出 |
| `NewApp() *App` | 创建一个独立的命令行：自带进程根对象（`entry.Root`：熔断开关、进程登记、脚本接线）与命令注册表；没有包级默认实例 |
| `(*App).RunCmd()` / `ExecuteContext(ctx, args)` / `Execute(args)` / `NewRootCommand()` | 在该 App 上运行；`ExecuteContext` 传入不含可执行文件名的参数并接收错误，命令经上下文取得 App 的进程根；包级同名函数各用一个新 App |
| `(*App).AddGroup(name, help string)` | 注册父命令组 |
| `(*App).AddCommand(parent string, command *cobra.Command)` | 注册命令；空 parent 表示根 |
| `(*App).AddCommandFactory(parent string, factory CommandFactory)` | 为每棵命令树创建新命令，适合重复/并发构树 |

`type CommandFactory func() *cobra.Command`。先在 App 上注册组和命令，再创建根命令或调用 `RunCmd`；自定义参数由命令自己的 `Flags()` 和局部变量持有。复用同一 `*cobra.Command` 构造第二棵树会报错，改用工厂。不同 App 互不共享熔断开关、进程登记和脚本注册表。

`ExecuteContext` 接受规范的双横线长参数，并兼容旧单横线长参数。无子命令时启动开发 Web；只传普通选项也可能进入隐式 Web 分支。工具集成应显式提供子命令，如 `[]string{"backtest", "--datadir", dataDir}`，并检查返回错误。未被命令处理的参数约束错误（`*config.BadParamError`）会转换为返回的错误，其他 panic 原样抛出。`RunCmd` 将错误以 `Error: <msg>` 写入 stderr 并以退出码 1 结束。

`RunBackTest(RunOptions)`、`RunTrade` / `RunTradeWith(RunOptions, startup runtime.ShellStartupFunc)`、`RunHub(Process, socket)`、`RunDownData(Process)`、`RunSeriesDown(Process, names)` 等函数接收类型化的 `entry.Process`（`config.LoadOptions` + `config.LogOptions` + 进程开关 + `Root`：所属进程根对象，为空时该次运行自建一个）与各自的选项/请求结构，宿主可直接运行对应任务。其余任务入口形式相同：`RunSimulation`、`RunOptimization`、`RunReport`、`RunBtFactors`、`RunInit`、`RunVerifyData`、`RunKlineCorrect`、`RunKlineAdjFactors`、`RunRepairKlineRanges`、`RunExportKlines`、`RunPurgeKlines`、`RunExportAdjFactors`、`RunDataExport`、`RunDataImport`、`RunDataServer`、`RunCorrelation`、`RunFinDown`、`RunRefSync`、`RunImportRules`、`RunCompareOrders`、`RunDownOrders`、`RunCloseOrders`；`NewDevWebServer`、`NewDevMCPServer` 构造开发端的 server factory。

## 统一策略分派

配置先由 `config.LoadSpec` 读取。`backtest` / `trade` 按 `run_policy[].engine` 选择时序、因子或混合执行，时序路径只读 `Config.TimeSeriesPolicies()`，不能代替整个策略列表。

| 命令/选项 | 合同 |
| --- | --- |
| `backtest --mode weights\|events` | 覆盖因子 `execution.mode`；未指定时取 YAML，再默认 `events` |
| 混合 `backtest` | 必须 events；`--separate` 只支持纯时序 |
| 纯时序 `trade` | `env: dry_run` 经 Hub 实时模拟；不接受因子专用的 `--dry-run` / `--live-provider` |
| 因子/混合 `trade --dry-run` | 历史输入的 events 回放 |
| 因子/混合真实 `trade` | 需要已验证的实时 binding；能力不足报错，不回退为 paper |
| `research` | 因子研究，输出成熟标签和诊断，使用相同 YAML 加载规则 |
| `optimize` / `bt-opt` | 时序优化，不是 factor runner 超参搜索 |

`ValidateBacktestRunSpec(spec *config.Spec) error` 与执行共用无资源预检。`InspectBacktestRunSpec` 提供 Web 回测预检信息；通过预检不证明数据库覆盖或场所已可用。`RegisterFactorLiveBinding(name, factory FactorLiveBindingFactory) error` 注册自定义实时绑定工厂，配置引用未注册名称会失败；`NewBanexgLiveBinding` 是默认的 banexg 账户绑定，以自定义名称注册后，该账户经内嵌执行路径（`env: prod`、`execution.live_provider: <name>`）运行而不经 Hub。详见[因子 API](./factor.md)。

## 资源与取消

配置型入口为任务装配 Process/Runtime、存储、市场、时钟和订单依赖：按根 `markets` 创建各场所会话，并执行 `Runtime.SyncMarkets` 同步证券主表、解析配置中的品种名。嵌入调用传递取消上下文，并等待执行返回，使输出刷新和资源回收完成；自行创建的 Runtime 按 `Close` 后 `Join` 释放。不要通过修改 `config` / `core` 全局变量切换并行任务。

同账户的引擎消费者可以共享账户执行与策略归因；释放一个借用者不能停止其他消费者。运行时所有权约定见 [Runtime API](./runtime.md)。

默认实时入口（含纯时序）使用共享 Hub，要求 `env: prod` 或 `dry_run`、已配置的 `markets` 和完整的执行声明；`test` 在启动时被拒绝，Hub 缺失不会回退本地发送。品种按账户逐个注册：期权、实物交割合约和结算货币不同于账户结算货币的品种按品种被拒绝，不影响同账户的其他品种。杠杆只能在账户声明。部署与恢复见[共享账户与 Hub](../guide/execution.md)。
