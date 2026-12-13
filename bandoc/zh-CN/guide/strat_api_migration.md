# 策略 API 迁移（SDK 与引擎拆分）

策略 SDK 与引擎拆开：策略作者只面对 `TradeStrat`（`Spec` + `Handlers`）、单一数据入口 `OnData`、选项式 `Enter/Exit` 和 `strat/kit` 会话函数；引擎内部方法与 `State`/注册表/批量池移到 `strat/engine`（`engine.Of(job)`、`engine.State`），逐 bar 少数入口在 `engine.Of(job).Eng()`。旧策略需要按下表修改，行为不变。

| 旧写法 | 新写法 |
| --- | --- |
| `&strat.TradeStrat{WarmupNum: 100, OnBar: f}` | `&strat.TradeStrat{Spec: strat.Spec{WarmupNum: 100}, Handlers: strat.Handlers{OnBar: f}}`（Go 1.26 的字面量不能直接写提升字段） |
| `RefineTF: "5m"` / `12` / `"3-6"` | `RefineTF: strat.RefineTo("5m")` / `strat.RefineSplit(12)` / `strat.RefineRange(3, 6)` |
| `WsSubs: map[string]string{core.WsSubTrade: "_cur_"}` | <code v-pre>WsSubs: []strat.WsSub{{Kind: strat.WsTrade}}</code>（空 `Pairs` 为当前品种，`Kind` 为 `WsTrade/WsDepth/WsKline`） |
| `OnData func(s, data strat.DataEvent)` | `OnData func(s, ev *strat.DataEvent)`；事件由 Job 复用，仅在回调内有效 |
| `OnInfoBar(s, e, pair, tf)` | `OnData` 里 `ev.Role == strat.DataRoleInfo`：`ev.Env`、`ev.Symbol.Symbol`、`ev.TimeFrame` |
| `OnWsTrades` / `OnWsDepth` / `OnWsKline` / `OnWsData` | `OnData` 里 `DataRoleTrades`（`ev.Trades`）、`DataRoleDepth`（`ev.Depth`）、`DataRoleLive`（`ev.Row`、`ev.LiveBar()`） |
| `OnData` 与 `OnBar` 互斥 | 可同时设置：主周期交给 `OnBar`，其余进 `OnData` |
| `s.Orders().Open(&strat.EnterReq{Tag: "x", CostRate: 1.5, StopLoss: p})` | `s.Enter(strat.Long, strat.Tag("x"), strat.Cost(1.5), strat.StopLoss(p))`（原写法仍可用） |
| `s.Orders().Close(&strat.ExitReq{Tag: "y", Dirt: core.OdDirtLong})` | `s.Exit(strat.Tag("y"), strat.OnSide(strat.Long))` |
| `s.OpeningRange(a, n)`、`SessionRange`、`PrevDayOHLC`、`PrevNDaysStats`、`DualThrustBands`、`RBreakerLevels(By)` | `kit.OpeningRange(s, a, n)` 等（`github.com/banbox/banbot/strat/kit`） |
| `s.MinutesSinceOpen()` / `s.MinutesToClose()` | `kit.MinutesSinceOpen(s)` / `kit.MinutesToClose(s)` |
| `s.SetData`、`s.InitBar`、`s.BeginOrderProcessing` 等引擎方法 | `engine.Of(s).…`（只给 biz/runtime/opt；`engine.Of(s).Eng()` 背后的内核只有本模块可达，策略不应调用） |
| `strat.State`、`strat.NewState`、`strat.NewBatchState`、`strat.FinalizePairRotation`、`strat.CheckPolicy`、`strat.DataJobs`、`(*TradeStrat).UpdatePairs` | `engine.State`、`engine.NewState`、`engine.NewBatchState`、`engine.FinalizePairRotation`、`engine.CheckPolicy`、`engine.DataJobs`、`engine.UpdatePairs(stgy, req)`（`github.com/banbox/banbot/strat/engine`） |
| `s.BarHistory()`、`s.Local(key, mk)`、`s.JobKey()`、`s.LastBarEndMS()`、`s.OrderCounts()` | `strat.Bars(s)`、`strat.Local(s, key, mk)`（供 `strat/kit` 等 SDK 扩展包使用）；`engine.Of(s).JobKey()/LastBarEndMS()/OrderCounts()` |
| `strat.ScriptHost`、`strat.NewScriptRegistrySource`、`state.SetScriptSource` | `stratjs.Host`、`stratjs.NewRegistrySource`、`stratjs.SetSource(state, src)`（`github.com/banbox/banbot/script/stratjs`，先调用 `stratjs.Register()`） |
| `strat.ListStrats` / `NewListStratsCommand` | 命令行 `tool list-strats` 在 `cli/tool`；程序内用 `strat.SnapshotStrategyFactories()` |

分面 API：`StratJob` 面向作者的方法收敛为四个值视图（零分配、访问器可内联，开销与原直接调用相同）。顶层保留 `Enter/Exit`、`Data(sub)`、`Position`、`IsLive/IsBacktest/IsRealLive`、`NowMS`。

| 旧 | 新 |
| --- | --- |
| `s.OpenOrder` / `CloseOrders` / `CanOpen` / `GetOrders` / `GetOrderNum` / `PositionAvgPrice` / `GetAvgCostPrice` / `SetAllStopLoss` / `SetAllTakeProfit` / `OrderLists` / `OrdersOn` / `RollEntry` | `s.Orders().Open` / `Close` / `CanOpen` / `List` / `Count` / `AvgPrice` / `AvgCost` / `SetStopLoss` / `SetTakeProfit` / `Lists` / `On` / `RollEntry` |
| `s.RefKlineSub` / `RefEnv` / `DeriveSub` / `Fin` / `RefFinSub` / `GetTmpEnv` | `s.Feeds().Ref` / `Env` / `Derive` / `Fin` / `RefFin` / `TmpEnv` |
| `s.Rules` / `Cal` / `TradingDay` / `IsOpen` / `Exposure` / `Option` / `OptionChain` / `Bond` / `YieldCurve` / `Continuous` / `Mapped` / `RollPolicy` / `ContractSymbols` | `s.Facts().Rules` / `Cal` / ...（同名） |
| `s.AccountEquity` / `AvailableBalance` / `AccountDrawdown` / `MarginMode` | `s.Wallet().Equity` / `Available` / `Drawdown` / `MarginMode` |
| `s.IsWarmUpState()` | 字段 `s.IsWarmUp`（引擎代码用 `engine.Of(s).IsWarmUpState()`） |

`Enter/Exit` 的选项互斥规则：尺寸选项 `Amount/Cost/Notional/Risk` 至多一个，`StopLoss/StopLossDist` 与 `TakeProfit/TakeProfitDist` 各二选一；放错位置的选项（入场用 `Rate`）或冲突会在入队前返回参数错误。

并发约定：同一个 `StratJob` 的回调串行执行，不同品种的任务可并行；策略对象及其闭包由所有任务共享，逐品种状态放 `StratJob.More`。

完整可运行的模式示例见 `strat/examples`：`ma_cross`、`multi_tf`、`session_breakout`、`rank_pick`、`ws_flow`、`derived_spread`、`quality_stock`，JS 版见 `script/stratjs/examples/ma_cross.js`。
