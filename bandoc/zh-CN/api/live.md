---
title: "live 包"
---

实盘机器人的外壳位于 `runtime` 包（`runtime/live_*.go`、`runtime/script_signal.go`），没有独立的 `live` 导入路径；下文的 `LiveShell` 等名称均属 `runtime` 包。它提供 Dashboard API、维护定时任务、脚本信号，账户体检在 `entry/preflight`，平仓工具在 `biz/control`。订单语义在 execution 和 biz 的订单管理器，Web 请求/响应在 web/live，截面驱动在 factor/runner。

本页属于宿主/引擎 API，不在[策略稳定 import 集合](../guide/strat_custom.md#sdk_imports)内，签名可能随版本调整；策略代码只依赖稳定集合。

## CLI 入口与执行归属

`trade` 只接受 `env: prod` 与 `dry_run`，并要求显式 execution 声明（持久账本、发送租约、正风险限额等）；其他环境（含 `test`）在启动时被拒绝。`live_provider` 省略、为 `banexg` 或 `hub` 时使用 Hub：`hub`（别名 `spider`）启动公共行情与私有 Unix socket，机器人注册账户并消费已提交投影，不拥有账户私有流或发送权。Hub 缺失明确失败，不回退本地发送；`dry_run` 只能经 Hub 模拟执行。

一个任务可以交易多个市场。账户按声明逐个注册品种：现货与现金类品种（加密现货、股票、ETF、债券）、线性/反向永续和带到期日的合约可以注册；期权、实物交割合约以及结算货币不同于账户结算货币的品种按品种被拒绝并告警，不阻止账户启动。账户结算货币取其品种共同的结算货币，否则取 `base_currency`；初始资本取 `wallet_amounts.<货币>`，必须为正。只有账户含永续品种时才要求资金费策略：生产使用 `required-stream`，`dry_run` 使用 `explicit-zero`。杠杆只能在账户声明，由 Hub 的账户 owner 应用；`fatal_stop` 由账户 owner 按权益回落度量并暂停入场。含因子的 `trade --dry-run` 另走历史 events 回放，纯时序不接受此标志。

Hub 账户生命周期独立于机器人。Stop/Join 机器人仅关闭自己的借用与回调；已提交挂单/保护由 Hub 继续推进。Hub 重启恢复无凭据身份后等待注册认证，期间本地保护未激活。操作步骤与故障边界见[共享账户指南](../guide/execution.md)。

## LiveShell

`runtime.NewShell(deps *biz.RuntimeDeps) (*LiveShell, *errs.Error)` 是唯一构造入口；`deps.Callbacks` 必须同时实现该任务的 `runtime.RuntimeLifecycle`（`Context()`、`OnClose(func())`、`OnCloseWait(func())`），依赖缺失返回错误。`LiveShell` 内嵌 `biz/trader.Trader`，自身不下单也不驱动数据 provider。`runtime.ShellStartupFunc`（`func(context.Context, *LiveShell) error`）由 entry 在交易器创建后、开始喂入数据前调用，经 `entry.RunTradeWith(opts RunOptions, startup)` 传入。

| API | 用途 |
| --- | --- |
| `(*LiveShell).StartWebAPI(start WebAPIStarter) *errs.Error` | 经 entry 提供的 `WebAPIStarter`（`func(ShellLifecycle, *biz.RuntimeDeps) (SeriesPublisher, *errs.Error)`）启动 Dashboard API（`runtime` 不依赖 `web`）；`start` 为 nil 或 `api_server` 未启用时不做任何事 |
| `(*LiveShell).PublishSeries(msg *spider.SeriesMsg)`（`spider` 为 `data/spider`） | 向 Dashboard 订阅者推送一行实时数据 |
| `(*LiveShell).SetDashboardLifecycle(account, journal, owner)` | 在 `StartWebAPI` 之前绑定只读的账户时间轴 |
| `runtime.StartExecutionRobotCrons(trader *LiveShell, dp *data/live.LiveProvider, opts ExecutionRobotCronOptions) *errs.Error` | 注册维护任务并启动任务的 scheduler |
| `preflight.VerifyLiveAccounts(deps *biz.RuntimeDeps) error` | 启动时的账户体检，以错误返回失败项 |
| `preflight.CheckAccount(exchange, account, expected, settleCoins, marginAware) AccountCheckReport` | 对一个场所会话上的单个账户执行体检 |
| `control.CloseOrders(deps, TradeCloseRequest) (*TradeCloseResult, *errs.Error)` | 按账户、品种、策略平仓；`TradeCloseResult{Closed, Failed}` |
| `runtime.StartScriptSignal(trader *LiveShell, opts ScriptSignalOptions) (*ScriptSignal, *errs.Error)` | 启动脚本信号运行器，随交易器停止 |

Trader 使用 Runtime.Accounts 与同一把锁，不修改 Config Snapshot。

## 启动与实时循环

entry 创建独立 Process/Runtime 后绑定交易器、通知、实例 Web API、数据 provider 和策略 jobs；账户恢复、私有报告和对账由账户 owner（默认是 Hub）负责。账户体检中提币权限或未限制 IP 只是告警；体检不替代对账。历史预热和当前数据在任务自己的 clock/状态下执行。

`StartExecutionRobotCrons` 只注册依赖公共行情和任务自身策略状态的任务：小时线补齐、市场重载、K 线延迟监控、收数汇总、策略输出落盘，以及任务有订单状态时的实盘权益曲线记录。`ExecutionRobotCronOptions.HourOnlySymbols`（`func() map[int32]*orm.Instrument`）返回最细订阅周期为 1h 或更粗的品种，`Received *marketstate.PairCopiedState` 是延迟监控读取的收数进度，为 nil 时不启用延迟监控。scheduler 属于 Runtime，随 `Runtime.Close` 停止；注册失败属于辅助性错误，调用方记录后继续交易。定时任务不读取别的任务的状态。

## 停机合同

`runtime.RuntimeLifecycle` 暴露 Context、OnClose、OnCloseWait。取消先禁止新 batch/provider/socket 工作；等待已接纳回调和网络监听后，入口再 Close/Join Runtime 并释放共享依赖。自建 goroutine 需注册真实 stop/join，Runtime 不自动拥有所有外部工作。

## 因子与混合策略

因子使用 runner.NewLive、Observe/Flush/FlushAt 和订阅代际，时钟由调用者提供；混合策略可进入共享账户，但保留目标、预算和 TS 投影。真实执行需要 verified transport、资金费证据及启动对账；缺能力失败，不自动降级 paper。

见[runtime](runtime.md)、[biz](biz.md)、[Web API](web.md)及[因子指南](../guide/factor.md)。