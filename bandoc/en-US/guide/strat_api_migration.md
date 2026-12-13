# Strategy API migration (SDK and engine split)

The strategy SDK is separated from the engine: strategy authors face `TradeStrat` (`Spec` + `Handlers`), the single data entry `OnData`, option-style `Enter/Exit` and the `strat/kit` session functions; engine internals plus `State`, the registries and the batch pool moved to `strat/engine` (`engine.Of(job)`, `engine.State`); a few per-bar entry points stay on `job.Eng()`. Old strategies need the changes below; behavior is unchanged.

| Old | New |
| --- | --- |
| `&strat.TradeStrat{WarmupNum: 100, OnBar: f}` | `&strat.TradeStrat{Spec: strat.Spec{WarmupNum: 100}, Handlers: strat.Handlers{OnBar: f}}` (Go 1.26 literals cannot set promoted fields directly) |
| `RefineTF: "5m"` / `12` / `"3-6"` | `RefineTF: strat.RefineTo("5m")` / `strat.RefineSplit(12)` / `strat.RefineRange(3, 6)` |
| `WsSubs: map[string]string{core.WsSubTrade: "_cur_"}` | <code v-pre>WsSubs: []strat.WsSub{{Kind: strat.WsTrade}}</code> (empty `Pairs` is the current symbol; `Kind` is `WsTrade/WsDepth/WsKline`) |
| `OnData func(s, data strat.DataEvent)` | `OnData func(s, ev *strat.DataEvent)`; the event is reused by the job and valid only during the callback |
| `OnInfoBar(s, e, pair, tf)` | `ev.Role == strat.DataRoleInfo` in `OnData`: `ev.Env`, `ev.Symbol.Symbol`, `ev.TimeFrame` |
| `OnWsTrades` / `OnWsDepth` / `OnWsKline` / `OnWsData` | in `OnData`: `DataRoleTrades` (`ev.Trades`), `DataRoleDepth` (`ev.Depth`), `DataRoleLive` (`ev.Row`, `ev.LiveBar()`) |
| `OnData` and `OnBar` were exclusive | both may be set: main events go to `OnBar`, the rest to `OnData` |
| `s.Orders().Open(&strat.EnterReq{Tag: "x", CostRate: 1.5, StopLoss: p})` | `s.Enter(strat.Long, strat.Tag("x"), strat.Cost(1.5), strat.StopLoss(p))` (the old form still works) |
| `s.Orders().Close(&strat.ExitReq{Tag: "y", Dirt: core.OdDirtLong})` | `s.Exit(strat.Tag("y"), strat.OnSide(strat.Long))` |
| `s.OpeningRange(a, n)`, `SessionRange`, `PrevDayOHLC`, `PrevNDaysStats`, `DualThrustBands`, `RBreakerLevels(By)` | `kit.OpeningRange(s, a, n)` etc. (`github.com/banbox/banbot/strat/kit`) |
| `s.MinutesSinceOpen()` / `s.MinutesToClose()` | `kit.MinutesSinceOpen(s)` / `kit.MinutesToClose(s)` |
| `s.SetData`, `s.InitBar`, `s.BeginOrderProcessing` and other engine methods | `engine.Of(s).…` (for biz/runtime/opt only; the kernel behind `engine.Of(s).Eng()` is reachable only from this module; strategies must not call them) |
| `strat.State`, `strat.NewState`, `strat.NewBatchState`, `strat.FinalizePairRotation`, `strat.CheckPolicy`, `strat.DataJobs`, `(*TradeStrat).UpdatePairs` | `engine.State`, `engine.NewState`, `engine.NewBatchState`, `engine.FinalizePairRotation`, `engine.CheckPolicy`, `engine.DataJobs`, `engine.UpdatePairs(stgy, req)` (`github.com/banbox/banbot/strat/engine`) |
| `s.BarHistory()`, `s.Local(key, mk)`, `s.JobKey()`, `s.LastBarEndMS()`, `s.OrderCounts()` | `strat.Bars(s)`, `strat.Local(s, key, mk)` (for SDK extension packages such as `strat/kit`); `engine.Of(s).JobKey()/LastBarEndMS()/OrderCounts()` |
| `strat.ScriptHost`, `strat.NewScriptRegistrySource`, `state.SetScriptSource` | `stratjs.Host`, `stratjs.NewRegistrySource`, `stratjs.SetSource(state, src)` (`github.com/banbox/banbot/script/stratjs`; call `stratjs.Register()` first) |
| `strat.ListStrats` / `NewListStratsCommand` | the `tool list-strats` command lives in `cli/tool`; in code use `strat.SnapshotStrategyFactories()` |

Facet API: the author-facing methods of `StratJob` are grouped into four value views (no allocation, inlined accessors; same cost as the old direct calls). Top level keeps `Enter/Exit`, `Data(sub)`, `Position`, `IsLive/IsBacktest/IsRealLive`, `NowMS`.

| Old | New |
| --- | --- |
| `s.OpenOrder` / `CloseOrders` / `CanOpen` / `GetOrders` / `GetOrderNum` / `PositionAvgPrice` / `GetAvgCostPrice` / `SetAllStopLoss` / `SetAllTakeProfit` / `OrderLists` / `OrdersOn` / `RollEntry` | `s.Orders().Open` / `Close` / `CanOpen` / `List` / `Count` / `AvgPrice` / `AvgCost` / `SetStopLoss` / `SetTakeProfit` / `Lists` / `On` / `RollEntry` |
| `s.RefKlineSub` / `RefEnv` / `DeriveSub` / `Fin` / `RefFinSub` / `GetTmpEnv` | `s.Feeds().Ref` / `Env` / `Derive` / `Fin` / `RefFin` / `TmpEnv` |
| `s.Rules` / `Cal` / `TradingDay` / `IsOpen` / `Exposure` / `Option` / `OptionChain` / `Bond` / `YieldCurve` / `Continuous` / `Mapped` / `RollPolicy` / `ContractSymbols` | `s.Facts().Rules` / `Cal` / ... (same names) |
| `s.AccountEquity` / `AvailableBalance` / `AccountDrawdown` / `MarginMode` | `s.Wallet().Equity` / `Available` / `Drawdown` / `MarginMode` |
| `s.IsWarmUpState()` | field `s.IsWarmUp` (engine code: `engine.Of(s).IsWarmUpState()`) |

Exclusion rules of `Enter/Exit` options: at most one size option of `Amount/Cost/Notional/Risk`, one of `StopLoss/StopLossDist` and one of `TakeProfit/TakeProfitDist`; a misplaced option (`Rate` on an entry) or a conflict returns a parameter error before anything is queued.

Concurrency contract: the callbacks of one `StratJob` run serially, jobs of different symbols may run in parallel; the strategy object and its closures are shared by all jobs, so keep per-symbol state in `StratJob.More`.

Complete runnable pattern examples are in `strat/examples`: `ma_cross`, `multi_tf`, `session_breakout`, `rank_pick`, `ws_flow`, `derived_spread`, `quality_stock`; the JS version is `script/stratjs/examples/ma_cross.js`.
