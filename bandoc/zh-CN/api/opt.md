---
title: "opt 包"
---

`opt` 提供时序回测、超参优化、滚动优化和报告工具。因子/混合 `backtest` 由统一入口另行装配，不能直接复用此处的时序优化 API 搜索因子参数。使用命令行时参见[回测](../guide/backtest.md)、[优化](../guide/hyperopt.md)及[滚动回测](../guide/roll_btopt.md)。

本页属于宿主/引擎 API，不在[策略稳定 import 集合](../guide/strat_custom.md#sdk_imports)内，签名可能随版本调整；策略代码只依赖稳定集合。

## 回测实例

```go
func NewBackTest(
    deps *biz.RuntimeDeps, opts BacktestOptions,
) (*BackTest, *errs.Error)

func NewBackTestLite(
    deps *biz.RuntimeDeps, mode BacktestMode, onBar data.FnDataSeries,
    getEnd data.FnGetInt64, pBar *cliui.StagedPrg,
) (*BackTestLite, *errs.Error)
```

`BacktestOptions{Mode, OutDir, Logger}`：`Mode` 为 `ModeFull`（完整报告运行，输出写入 `OutDir`，空串在数据目录下自动分配）或 `ModeTrial`（超参试验/研究：无进度条、转储与调度，结果由 `BTResult` 读取）。使用同一 Runtime 的完整依赖；缺少必要状态时报错。`BackTest` 公开 `Init()`、`RunContext(context.Context)`、`FeedDataSeries(*orm.DataSeries)` 和 `SetAfterBacktest(callback func(*BackTest))`；轻量 `FeedDataSeries` 返回 bool。不要把私有历史 provider、进度字段当作可构造参数。

每个运行器绑定自己的时钟、订单、钱包和数据。一次回测可以覆盖多个市场：品种以 sid 标识，行情经各自市场的行情场所读取。`orm.DataSeries.Values map[string]any` 传递扩展字段及类型/NULL 语义，不能将输入收窄为固定 OHLCV 结构。

## 优化与工厂

```go
type BacktestFactory func(
    snapshot *config.Spec, opts BacktestOptions,
) (*BackTest, func(), *errs.Error)

func RunOptimize(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error
func RunBTOverOpt(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error
func RunRollBTPicker(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error
func CollectOptLog(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error
func RunSimBT(args *Options, snapshot *config.Spec, runner *TrialRunner) *errs.Error
```

这些入口均需注入 Snapshot 和隔离工厂：`NewTrialRunner(factory, parallel)` 用工厂为每轮创建独立运行时，`NewSharedTrialRunner(open BaseOpener, TrialRunnerOptions)` 从同一个基础运行时派生每轮；`TrialRunner.Backtest(snapshot, opts)` 返回回测、cleanup 与错误。工厂为每轮创建独立 Runtime，返回 cleanup；运行器完成后调用 cleanup，失败也必须释放资源。派生 Snapshot 复制时间范围、pairs 和 policies，不能让不同试验共享可变账户/钱包状态。

`RunOptimize` 使用 `OutPath` 日志文件并打印所选策略 YAML；`RunBTOverOpt` 结转窗口间余额并积累报告；`RunRollBTPicker` 输出各窗口挑选器分数与排名。`RunSimBT` 从日志提取各区间的交易品种并逐段回放。`CollectOptLog` 单文件排序写回，目录递归收集 `.log`；见[优化指南](../guide/hyperopt.md)的文件边界和输出细节。

`OptInfo` 保存 `Params`、`Score`、方向、试验 ID 和 `BTResult`；`OptGroup` 关联来源策略、周期和品种。`DescGroups(items)` 按分数分为非负与负数组；`AvgGoodDesc(items, startRate, endRate)` 对所选排名区间平均参数，无非负分数时回退负分数组。它们不是按原始收益率分位筛选。

## 报告与结果字段

`NewBTResult() *BTResult` 创建结果结构；报告依赖通过 `NewReportDeps(deps *biz.RuntimeDeps) *ReportDeps` 绑定同一任务的配置、订单、钱包、时钟、存储和市场（`Markets`，品种经其所在市场的行情场所读取），不能靠安装全局配置补齐。

| Go 字段 / JSON 字段 | 含义 |
| --- | --- |
| `TotProfit` / `totProfit`、`TotProfitPct` / `totProfitPct` | 总收益金额、百分比 |
| `WinRatePct` / `winRatePct` | 交易胜率百分数，不是 0–1 比例 |
| `MaxDrawDownPct` / `maxDrawDownPct` | 全过程权益最大回撤百分比 |
| `ShowDrawDownPct` / `showDrawDownPct` | 图表采样口径回撤，可能与全过程不同 |
| `SharpeRatio`、`SortinoRatio` | 收益风险比率 |
| `AnnualDays` / `annualDays` | Sharpe/Sortino 的年化因子（每年的日观测数），由 `metrics.AnnualFactor(endMS, cals...)`（`opt/metrics`） 按所交易品种的日历计算：全天候市场为 365，否则为每年交易日数 |
| `UlcerIndex`、`UlcerPerformanceIndex` | 指针指标，无法定义时可为 null |
| `DailyEquity` / `dailyEquity` | `[UTC 日末毫秒, 权益]`，逐日不抽样 |
| `DailyReturns` / `dailyReturns` | `[UTC 日末毫秒, 收益]`，观测日（`annualDays` 所计的日期）上相邻收盘的收益；`metrics.MeasuresByReturns(returns, annualDays) (metrics.ReturnMeasures, error)`（`opt/metrics`）按给定年化因子算 `Sharpe`、`Sortino` 与 `AnnualReturn` |
| `AnnualReturnPct` / `annualReturnPct`、`AnnualReturnDays`、`AnnualReturnMethod`、`AnnualReturnReason` | 年化收益率（百分数，指针，无可靠数值时为 null 并给出原因）、所用观测日数、定义名 `cagr_observation_days`、为空原因；由 `metrics.AnnualReturnOf(returns, annualDays) metrics.AnnualReturn`（字段 `Rate`、`Days`、`AnnualDays`、`Method`、`Reason`，方法 `Pct()`）计算，口径见[回测报告](../guide/reports.md#sampling) |
| `FeeBreakdown` / `feeBreakdown` | 手续费按 `commission/tax/transfer/exchange/other/unitemised` 的基础货币合计及逐交易日 `daily[]`，之和等于 `totFee` |
| `StrategyEquity` / `strategyEquity` | `*metrics.StrategyEquity`（`opt/metrics`）：每个策略与市场在 `dailyEquity` 日网格上的累计贡献与 `unattributed` 余项，`equity = initial + Σseries + unattributed`；旧文件缺省。形状见[报告说明](../guide/reports.md#strategy_equity)。实盘/模拟账户用 `trader.ReadStrategyEquity(ctx, conn, taskID, trader.StrategyEquityArgs) (*metrics.StrategyEquity, *errs.Error)`（`biz/trader`；纯函数 `BuildStrategyEquity`）读取同形结果 |
| `GapExits`、`DelistExits` | 数据空洞/退市强平单数 |
| `GapExitPnlShare`、`DelistExitPnlShare` | 对应退出的绝对利润和占全部订单绝对利润和的比例 |
| `FXUnavailable` / `fxUnavailable` | 缺少到基础货币汇率的结算货币；它们的订单不计入金额合计（`TotProfit`、`TotFee`、`TotCost`），非空表示报告不完整 |
| `RejectCounts` / `rejectCounts` | 被拒绝的入场/出场次数，按原因码统计；键取自封闭列表 `rule.RejectCodes() []rule.RejectCode`（`market/rule`，`RejectCode{Code, Layer}`，`Layer` 为 `rule`/`sizing`/`ledger`/`roll`），`strat.Reject*`、`ledger.Reject*` 与换月码都是它的别名；完整原因表见[报告说明](../guide/reports.md) |
| `FundShortage` / `fundShortage` | 追加保证金失败和被拒绝/缩减的入场记录；没有时省略 |
| `Liquidated` 等 | 爆仓/破产时的可选证据字段，见[回测指南](../guide/backtest.md) |

`PlotData` 包含 `Labels`、`OdNum`、`JobNum`、`Real`、`Available`、`Profit`、`UnrealizedPOL`、`WithDraw` 和 `More`。`RowPart`（`opt/report`）保存分组订单计数、收益、成本、风险指标和该分组的 `FXUnavailable`；`Orders` 类型为 `[]*ormo.InOutOrder`，不序列化到 JSON。

`BTResult.Score()` 用总收益百分比与展示回撤计算优化分数；`loss` 是其负值。普通回测写不出 `detail.json` 会返回错误并令命令非零退出；不可将缺失报告当成成功。爆仓按正常回测终止输出结果，不能只看退出码判断收益。

## 工具接口边界

订单对比使用 CLI `tool cmp-orders` 或 `CompareExgBTOrders(options CompareOrdersOptions, deps CompareOrdersDeps) error`；`CompareOrdersDeps{Runtime, Identity *orm.Instrument, Logger}` 中的 `Identity` 由入口用 `ReadBacktestOrderSID(path)` 读出的 sid 解析。报告与工具函数只有接收 `biz.RuntimeDeps` 的形式：`BuildBtResult(args, deps)`、`CalcPairStats(pairOrders, startMS, endMS, tf, deps)`（`pairOrders` 是 `map[int32][]*ormo.InOutOrder`，按 sid 分组）、`CalcGroupEndProfits(odList, genKey, xNum, deps)`、`DumpEnterTagCumProfits(path, odList, xNum, deps)`、`DumpOrdersCSV(orders, outPath, deps)`、`BtFactors(options BtFactorsOptions, deps)`；品种挑选器用 `RegisterPairPicker(name, picker)` 注册。`RegisterFactor(name string, factor FactorFunc)` / `GetFactor` / `SnapshotFactors` 管理 `tool bt-factor` 的滚动筛选函数，与原生 factor runner 不同。

因子回测的 `events.jsonl`、`resolved.json`、`run.json` 和账户审计文件不是时序 `orders.gob`，不能据后者是否存在判断因子任务成败。见[因子 API](./factor.md)与 [Runtime API](./runtime.md)。
