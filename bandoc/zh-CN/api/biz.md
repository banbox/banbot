---
title: "biz 包"
---

biz 包族提供业务逻辑层，依赖只向下（由 `internal/archtest` 强制）：

本页属于宿主/引擎 API，不在[策略稳定 import 集合](../guide/strat_custom.md#sdk_imports)内，签名可能随版本调整；策略代码只依赖稳定集合。

| 包 | 职责 |
|---|---|
| `biz/dashboard` | 实盘仪表盘的订单/余额变动流 |
| `biz/account` | `AccountLedger`、`VenueBalances`、`Account`、`IOrderMgr` 契约 |
| `biz` | 共享运行时状态：`RuntimeDeps`、`TradingState`、桥配置 |
| `biz/control` | 远程命令、审批、审计、脚本预授权、熔断、`CloseOrders` |
| `biz/audit` | 只读的资金费与行情刷新复核报告（`FundingReport`、`FlatPolicy`），不写库也不发单 |
| `biz/rolls` | 连续合约换月状态机 |
| `biz/orders` | `SimBroker`、`TSOrderMgr`、时序投影与准入 |
| `biz/trader` | `Trader`、`NewTrader`、`BindRuntimeDeps`、任务刷新、权益曲线 |

离线工具在 `biz/dataio`，gRPC 特征服务在 `data/feaserver`，数据目录初始化在 `entry/datadir`，启动前账户体检在 `entry/preflight`。下文名称在归属不明显处标注所在包。

## 任务依赖

当前交易器通过 `biz.RuntimeDeps` 接收一个 Runtime 的核心状态、时钟、市场、策略、订单、钱包、配置、存储与交易所依赖；`NewTrader` 不会回退查找缺失状态。订单处理和钱包等可变业务状态因此归属创建它们的任务。

订单管理器、钱包和交易器只能通过 `RuntimeDeps` 构造，没有未绑定任务的模式。依赖的取用约定：市场为 `deps.Markets`（品种所在市场 `deps.Symbols.MarketOf(ins)`，其行情场所 `DataExchange()`、下单场所 `TradeExchange()`，后者在市场没有 broker 时返回错误；账户的场所 `deps.Markets.AccountExchange(account)`），市场身份为 `deps.Core.MarketRefs()`（`[]core.MarketRef`），品种为 `deps.Symbols`（`*catalog.Catalog`，按 sid 标识品种），价格为 `deps.Market.Prices`，订单为 `deps.Orders`，策略为 `deps.Strategies`，配置为 `deps.Config` 快照，时钟为 `deps.Clock`。

## 主要结构体

### SimBroker
`biz/orders` 中回测与无下单场所的模拟账户使用的本地订单管理器，由 `InitSimOrderMgr` 创建，账本为 `AccountLedger`。

### IOrderMgr
订单管理器接口,定义了订单管理的基本方法。

主要方法:
- `ProcessOrders`: 处理订单请求
- `EnterOrder`: 处理入场订单
- `ExitOpenOrders`: 处理退出订单
- `ExitOrder`: 处理单个订单的退出
- `UpdateByDataSeries`: 根据K线更新订单状态
- `ExitAndFill`: 对指定订单提交退出请求；本地（回测/模拟）管理器随即按最新价成交（回测为最后一根K线价），execution 管理器仅提交退出
- `OnEnvEnd`: 环境结束时的处理
- `CleanUp`: 清理资源

`SimBroker` 另实现 `RelayOrders(orders)`（接口 `SimOrderMgr`），把已有订单复制为当前管理器下的新订单；`TSOrderMgr` 另有 `EditOrder(od, action)`，提交订单修改（止损止盈、追踪止损变更），转为待发命令。

### AccountLedger
模拟账户（回测、没有下单场所的 dry_run）的现金、持仓与费用账本：一个内存 `execution/ledger.Book`，由品种的规则集驱动，是该账户的唯一事实来源。下单准入与数量换算、成交、账户估值和强平都经过它；`InOutOrder` 的数量、费用和币种取自账本返回的结果。它不支持并发调用，由模拟订单管理器串行访问。通过 `VenueBalances.Ledger()` 取得，真实账户返回 nil。

常用只读方法:
- `Base() string`: 账户基准货币（配置 `base_currency`）
- `Book() *ledger.Book`: 底层账本
- `Value() (ledger.AccountValue, error)`: 以基准货币估值；`Available` 为 false 表示缺少标记价或汇率，`MissingRates`/`MissingMarks` 列出缺失项
- `Balances() map[string]LedgerBalance`: 各币种现金，`LedgerBalance{Free, Margin, Unsettled, Unrealized, Withdrawn}`
- `Exposure(sid int32) Exposure`: 品种持仓，`Exposure{Long, Short, LongSellable, ShortSellable, LongToday, ShortToday, LongYesterday, ShortYesterday}`；可卖数量已扣除 T+N 锁定与挂单占用
- `FreeFunds() (float64, bool)`、`OpenPositions() []string`、`Rate(from, to string) (float64, bool)`
- `Deposit(currency string, amount float64, atMS int64) error` / `Withdraw(...)`: 入金与出金

### ItemWallet
`VenueBalances` 展示的单个币种余额，是只读快照：模拟账户由账本导出，真实账户来自场所的余额报告，自身不记账。

主要字段:
- `Coin`: 币种代码
- `Available`: 可自由使用的现金
- `Frozens`: 已占用为保证金的现金；真实账户把场所的 used 金额记在键 `*` 下
- `Pendings`: 尚未结算的现金（T+N 卖出款、已宣告的分红）
- `UnrealizedPOL`: 以此币种结算的保证金持仓的未实现盈亏
- `UsedUPol`: 已占用的未实现盈亏
- `Withdraw`: 已从交易中取出的现金

### VenueBalances
账户资金的只读视图。模拟账户以 `AccountLedger` 为后端，真实账户以场所余额报告（`UpdateWalletByBalances`）为后端；订单只通过订单管理器改变账本，视图自身不记账。

主要字段:
- `Items`: 币种到 `ItemWallet` 的映射
- `Account`: 账户名称
- `IsWatch`: 是否正在监听余额变化

名称带 `Legal` 的方法（`TotalLegal`、`AvaLegal`、`UnrealizedPOLLegal`、`LegalValue(kind LegalValueKind, symbols []string, withUPol bool)`）返回基准货币金额，按账户汇率换算：先用配置 `fx_rates` 的固定汇率，否则用报价该货币对的品种价格。没有汇率的币种不计入估值，由 `Unpriced() []string` 列出，不会被当作 1 或 0。`Base()` 返回基准货币，`RateToBase(currency) (float64, bool)` 返回单位币种的基准货币价值，`Value() (ledger.AccountValue, error)` 返回模拟账户的完整估值。

### Trader

`trader.NewTrader(deps *biz.RuntimeDeps) (Trader, *errs.Error)` 构造交易器。`FeedDataSeries(evt *orm.DataSeries) *errs.Error` 驱动策略、指标与订单处理，DataSeries.Values 保留扩展字段及 NULL/类型；不要转换成固定 OHLCV 再喂入。

连续合约换月时的持仓处理（`rolls.RollPositions`，由 `SimBroker` 与 `TSOrderMgr` 的观察者调用，回测、内嵌与 Hub 托管的实盘/模拟盘使用同一函数）按 `run_policy[].roll`（`auto`/`manual`/`close_only`）执行，`auto` 与 `close_only` 以退出标签 `roll`（`core.ExitTagRoll`）平掉旧合约订单，`auto` 再在新合约按相同方向和数量重开，`manual` 只投递事件；`Trader` 把当前生效合约的原始 bar 交给订单管理器撮合，并对持仓中的定期期货在距到期不足 `guard_days` 个交易日时以标签 `expiry_guard`（`core.ExitTagExpiryGuard`）平仓。详见[连续合约](../guide/strat_custom.md#continuous)。


## 公开方法

以下入口都显式接收所属任务的 `RuntimeDeps` 或 `*TradingState`；依赖缺失时返回错误或空值，不查找任何进程级状态。命令行装配（配置、存储、交易所、Runtime）由 `entry` 完成。

### InitOdSubs
`trader.InitOdSubs(deps *biz.RuntimeDeps)` 初始化订单订阅。

实现细节：
- 收集需要监听订单变化的策略
- 为每个账户添加订单订阅回调
- 在订单状态变化时通知相关策略
- 用于实时监控订单状态变化

### AddBatchJob
`trader.AddBatchJob(deps *biz.RuntimeDeps, state *engine.BatchState, account, tf string, job *strat.StratJob, infoEnv *ta.BarEnv)` 添加批量任务。

参数：
- `deps`: *RuntimeDeps - 所属任务依赖
- `state`: *engine.BatchState - 所属任务的批量队列
- `account`: string - 账户名
- `tf`: string - 时间周期
- `job`: *strat.StratJob - 策略任务
- `infoEnv`: *ta.BarEnv - 辅助周期环境；主周期传 nil

### TryFireBatches

`trader.TryFireBatches(deps *biz.RuntimeDeps, state *engine.BatchState, currMS int64, isWarmUp bool) int`
尝试触发批量任务。

参数：
- `currMS`: int64 - 当前毫秒时间戳
- `isWarmUp`: bool - 是否处于预热阶段；预热中批量回调仍执行，但不处理其产生的订单请求

返回：
- `int` - 尚待处理的任务数量

### InitDataDirAt
`datadir.InitDataDirAt(dataDir string) *errs.Error` 在指定目录初始化数据目录结构；`dataDir` 为空字符串时返回错误。

### GetOdMgr
`GetOdMgr(state *TradingState, account string) IOrderMgr` 获取所属任务中指定账户的订单管理器；`state` 为 nil 或账户没有管理器时返回 nil。

### GetAllOdMgr
`GetAllOdMgr(state *TradingState) map[string]IOrderMgr` 返回账户名到订单管理器映射的快照。

### CleanUpOdMgr
关闭指定任务状态下的订单管理器：`CleanUpOdMgr(state *TradingState) *errs.Error`。

### InitSimOrderMgr
`orders.InitSimOrderMgr(deps *biz.RuntimeDeps, callBack FnOdCb, showLog bool, stops ...func())` 初始化本地订单管理器。

参数：
- `callBack`: func(od *ormo.InOutOrder, isEnter bool) - 订单回调函数
- `showLog`: bool - 是否显示日志
- `stops`: ...func() - 可选的停止回调

### InitFakeWallets
`InitFakeWallets(deps *RuntimeDeps, symbols ...string) *VenueBalances` 初始化所属任务的模拟账户：清空账户账本并按配置 `wallet_amounts` 入金。

### TradingState.Wallet
`(s *TradingState) Wallet(account string) *VenueBalances` 获取所属任务中指定账户的钱包，不存在时创建空钱包；`LookupWallet(account)` 只读取已注册的钱包，不存在返回 nil。

## 因子引擎集成

Trader.FeedDataSeries 驱动时序 jobs；共享账户桥接是 execution 投影，不是第二套账户。因子策略经 `factor/account.AccountSink` 向同一账户投递目标。

[因子 API](factor.md) / [指南](../guide/factor.md)


## 策略订单处理与账户状态

策略通常只调用 `job.Enter`/`job.Exit`。它们排队请求（即下面管理器方法接收的内部 `strat.EnterReq`/`strat.ExitReq` 值；预先构造的请求由引擎经 `engine.Of(job).SubmitEnter/SubmitExit` 提交），订单管理器负责校验、撮合或发送。显式处理使用 `engine.Of(job).ProcessRuntimeOrders()`，订单管理器按所属任务的 `TradingState` 和账户名获取。

```go
// IOrderMgr method signatures:
ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error)
EnterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq) (*ormo.InOutOrder, *errs.Error)
ExitOpenOrders(pairs string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error)
ExitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error)
UpdateByDataSeries(allOpens []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error
ExitAndFill(orders []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error
OnEnvEnd(evt *orm.DataSeries) *errs.Error
CleanUp() *errs.Error
```

嵌入程序用 `GetOdMgr(rt.Trading, account)`、`GetAllOdMgr(rt.Trading)` 和 `rt.Trading.Wallet(account)` 获取所属任务状态。`ExitOpenOrders` 的 `pairs` 是逗号分隔的品种代码；订单与持仓状态按 sid 归属，`EnterOrder` 接收 `*orm.Instrument`。检查 nil；禁用的账户不保证有 manager。

Runtime.Accounts/AccountsMu 是 manager、wallet、job 共用的可变执行配置，Config 快照只读。

实盘与 dry_run 的订单管理器一律由 execution 模块提供（`TSOrderMgr`）；各项实盘能力的支持情况见[实盘交易](../guide/live_trading.md)的支持矩阵。回测与没有下单场所的模拟账户由 `SimBroker` 和 `AccountLedger` 记账。本地回测/模拟钱包不能证明真实可成交余额。共享执行对结果不明确的发送保留 `Unknown` 等状态并阻止普通增减仓，不允许用新命令乱重试；应使用原命令 ID 与一致内容恢复并核实交易所证据。详见[共享账户与 Hub](../guide/execution.md)。

见 [Runtime API](runtime.md) 与[策略指南](../guide/strat_custom.md)。
