---
title: "Strategy API migration (v0.9.6 and later)"
---

Configuration, database and payload upgrade steps are in [Upgrading from v0.9.x](./upgrade_0_4.md); this page covers only strategy code. A step-by-step project upgrade is in [Walkthrough: upgrading a strategy project](./strat_project_upgrade.md).

The strategy SDK is separated from the engine: strategy authors face `TradeStrat` (`Spec` + `Handlers`), the single data entry `OnData`, option-style `Enter/Exit` and the `strat/kit` session functions; engine internals plus `State`, the registries and the batch pool moved to `strat/engine` (`engine.Of(job)`, `engine.State`); a few per-bar entry points are on `engine.Of(job).Eng()`. Old strategies need the changes below; behavior is unchanged except where a row says otherwise.

**Order of application.** The tables are chained: a strategy written for v0.9.6 applies Step 1, then Step 2, then Step 3, and ends on the API of the last table (Step 4 is independent of the order). Each row is a mechanical rewrite unless its New column starts with `manual:` (a human decision is needed; the reason follows) or `info:` (a behavior note, nothing to rewrite). `banbot tool migrate-strategy <dir or file>...` applies every mechanical row (and converts the old configurations alongside) and lists each `manual:` site it can detect, with `file:line`, rule and a suggested replacement (see [Upgrade guide](./upgrade_guide.md)). A row quotes the call or field form before and after; `…` stands for unchanged arguments. The last section lists the common v0.9.6 forms end to end.

## Step 1: SDK and engine split

| Old | New |
| --- | --- |
| `&strat.TradeStrat{WarmupNum: 100, OnBar: f}` | `&strat.TradeStrat{Spec: strat.Spec{WarmupNum: 100}, Handlers: strat.Handlers{OnBar: f}}` (Go 1.26 literals cannot set promoted fields directly) |
| `RefineTF: "5m"` / `12` / `"3-6"` | `RefineTF: strat.RefineTo("5m")` / `strat.RefineSplit(12)` / `strat.RefineRange(3, 6)`; `RefineTF: name` for a package-level constant holding a string or integer literal becomes `strat.RefineTo(name)` / `strat.RefineSplit(name)` |
| `WsSubs: map[string]string{core.WsSubTrade: "_cur_"}` (the kind may also be written as the string `"trade"`, `"depth"` or `"uohlcv"`) | <code v-pre>WsSubs: []strat.WsSub{{Kind: strat.WsTrade}}</code> (empty `Pairs` is the current symbol; `Kind` is `WsTrade/WsDepth/WsKline`) |
| `OnData func(s, data strat.DataEvent)` | `OnData func(s, ev *strat.DataEvent)`; the event is reused by the job and valid only during the callback; named helper functions with a `*strat.StratJob` first and a `strat.DataEvent` last parameter change the same way |
| `OnInfoBar(s, e, pair, tf)` | manual: `ev.Role == strat.DataRoleInfo` in `OnData`: `ev.Env`, `ev.Symbol.Symbol`, `ev.TimeFrame` |
| `OnWsTrades` / `OnWsDepth` / `OnWsKline` as a function literal | the body moves into `OnData` under the role guard `ev.Role == strat.DataRoleTrades` / `DataRoleDepth` / `DataRoleLive` (an existing `OnData` function gets the guards at the start of its body, a `strat.RouteData` gets `Trades` / `Depth` / `Live` entries, otherwise an `OnData` is created); the parameters become `pair := ev.Symbol.Symbol`, `trades := ev.Trades`, `dep := ev.Depth`, `k := ev.LiveBar()` |
| `OnWsData` | manual: in `OnData`, role `DataRoleLive`: `ev.Row` (`*orm.DataSeries`) |
| `OnData` and `OnBar` were exclusive | info: both may be set: main events go to `OnBar`, the rest to `OnData` |
| `s.Orders().Open(&strat.EnterReq{Tag: "x", CostRate: 1.5, StopLoss: p})` | `s.Enter(strat.Long, strat.Tag("x"), strat.Cost(1.5), strat.StopLoss(p))` (`Orders().Open` is removed in Step 3) |
| `s.Orders().Close(&strat.ExitReq{Tag: "y", Dirt: core.OdDirtLong})` | `s.Exit(strat.Tag("y"), strat.OnSide(strat.Long))` |
| `s.OpeningRange(a, n)`, `OpeningRangeWithOpts`, `SessionRange`, `PrevDayOHLC`, `PrevNDaysStats`, `DualThrustBands`, `RBreakerLevels(By)`; `strat.OpeningRangeOptions` / `OpeningRangeSnapshot` | `kit.OpeningRange(s, a, n)` etc. (`github.com/banbox/banbot/strat/kit`); the two types become `kit.OpeningRangeOptions` / `kit.OpeningRangeSnapshot` |
| `s.MinutesSinceOpen()` / `s.MinutesToClose()` | `kit.MinutesSinceOpen(s)` / `kit.MinutesToClose(s)` |
| `s.SetData`, `s.InitBar`, `s.BeginOrderProcessing` and other engine methods | `engine.Of(s).…` (`SetData` and `InitBar` live on the kernel: `engine.Of(s).Eng().SetData(evt)`) (for biz/runtime/opt only; the kernel behind `engine.Of(s).Eng()` is reachable only from this module; strategies must not call them) |
| `strat.State`, `strat.NewState`, `strat.NewBatchState`, `strat.FinalizePairRotation`, `strat.CheckPolicy`, `strat.DataJobs`, `(*TradeStrat).UpdatePairs` | `engine.State`, `engine.NewState`, `engine.NewBatchState`, `engine.FinalizePairRotation`, `engine.CheckPolicy`, `engine.DataJobs`, `engine.UpdatePairs(stgy, req)` (`github.com/banbox/banbot/strat/engine`) |
| `strat.RebalanceBatchWeights(jobs, targets, opts)` / `strat.InverseVolWeights(...)` with symbol-keyed `map[string]float64` | the helpers stay in `strat` (same names, `strat.BatchRebalanceOpts`, `strat.BatchRebalanceResult`); the weights and signals are keyed by sid (`job.Ins.ID`, `map[int32]float64`) and the dust threshold is `BatchRebalanceOpts.MinCost`. The migrator re-keys a local map that is declared with `make(map[string]float64)`, filled with `m[job.Symbol.Symbol] = w` and passed to the call (declaration type and keys); any other use of the map is manual |
| `s.BarHistory()`, `s.Local(key, mk)`, `s.JobKey()`, `s.LastBarEndMS()`, `s.OrderCounts()` | `strat.Bars(s)`, `strat.Local(s, key, mk)` (for SDK extension packages such as `strat/kit`); `engine.Of(s).JobKey()/LastBarEndMS()/OrderCounts()` |
| A local function variable such as `onCheckExit := func(...) *strat.ExitReq {...}` that is not declared directly in the `OnCheckExit` body, or a package function whose result is also used elsewhere | manual: port the helper by hand (return a request built with the new options, or call `s.Exit(...)` from the callback). A closure declared directly in the `OnCheckExit` body, and a package function the handler only returns the result of, are converted together with the handler (row above) |
| `strat.OdChgNew` | manual: the engine never dispatches it, so a callback waiting for it never runs; use `OdChgEnter` (entry order created), `OdChgEnterFill` or `OdChgExit` |
| `StopLoss` / `StopLossVal` / `TakeProfit` / `TakeProfitVal` taken from a parameter or a negative literal | info: a negative threshold is now used by its absolute value and reported as `NEG_STOP_PARAM` (0 still disables it); the migrator flags for review the values that can be negative: a negation or a run parameter, also through local variables and products, in `StopLossVal`/`TakeProfitVal` and the strategy ratios; in an entry request's `StopLoss`/`TakeProfit` (trigger prices) only a negated value or a parameter used as the price itself. Computed stop prices and `math.Abs(...)` are not flagged (rule `stop-from-param`) |
| `strat.ScriptHost`, `strat.NewScriptRegistrySource`, `state.SetScriptSource` | manual: `stratjs.Host`, `stratjs.NewRegistrySource`, `stratjs.SetSource(state, src)` (`github.com/banbox/banbot/script/stratjs`; call `stratjs.Register()` first) |
| `strat.ListStrats` / `NewListStratsCommand` | manual: the `tool list-strats` command lives in `cli/tool`; in code use `strat.SnapshotStrategyFactories()` |

## Step 2: facet API

The author-facing methods of `StratJob` are grouped into four value views (no allocation, inlined accessors; same cost as the old direct calls). Top level keeps `Enter/Exit`, `Data(sub)`, `Position`, `IsWarmUp`, `IsLive/IsBacktest/IsRealLive`, `NowMS`.

| Old | New |
| --- | --- |
| `s.OpenOrder` / `CloseOrders` / `CanOpen` / `GetOrders` / `GetOrderNum` / `PositionAvgPrice` / `GetAvgCostPrice` / `SetAllStopLoss` / `SetAllTakeProfit` / `OrderLists` / `OrdersOn` / `RollEntry` | `s.Orders().Open` / `Close` / `CanOpen` / `List` / `Count` / `AvgPrice` / `AvgCost` / `SetStopLoss` / `SetTakeProfit` / `Lists` / `On` / `RollEntry` |
| `s.RefKlineSub` / `RefEnv` / `DeriveSub` / `Fin` / `RefFinSub` / `GetTmpEnv` | `s.Feeds().Ref` / `Env` / `Derive` / `Fin` / `RefFin` / `TmpEnv` |
| `s.Rules` / `Cal` / `TradingDay` / `IsOpen` / `Exposure` / `Option` / `OptionChain` / `Bond` / `YieldCurve` / `Continuous` / `Mapped` / `RollPolicy` / `ContractSymbols` | `s.Facts().Rules` / `Cal` / ... (same names) |
| `s.AccountEquity` / `AvailableBalance` / `AccountDrawdown` / `MarginMode` | `s.Wallet().Equity` / `Available` / `Drawdown` / `MarginMode` |
| `s.IsWarmUpState()` | `s.IsWarmUp()` (engine code: `engine.Of(s).IsWarmUpState()`) |

## Step 3: one way to do each thing

`EnterReq`/`ExitReq` are the engine's internal request values, not an author API; strategies submit with `Enter`/`Exit` options. Defaults for stops live in `Spec` and per-order options only. `StratJob` exports only `Strat`, `Env`, `DataHub`, `Ins`, `TimeFrame`, `Account` and `More`. Subscriptions are declared in `OnDataSubs` only. Batch mode follows the presence of the batch callbacks. `OnShutDown` is the one stop hook.

### 3.1 Order submission

| Old | New |
| --- | --- |
| `s.Orders().Open(&strat.EnterReq{K1: v1, K2: v2, ...})` (literal with keyed fields) | `s.Enter(side, opt1, opt2, ...)`: `side` is `strat.Short` when the literal has `Short: true`, else `strat.Long`; each remaining keyed field becomes one option (table 3.2), in any order; zero-valued fields are dropped; add `strat.Quiet()` when the literal does not set `Log: true` (the old literal did not log a failed request, `Enter` does by default). The result is the same `*errs.Error` |
| `s.Orders().Close(&strat.ExitReq{K1: v1, ...})` (literal with keyed fields) | `s.Exit(opt1, opt2, ...)`: each keyed field becomes one option (table 3.3); add `strat.Quiet()` when the literal does not set `Log: true` |
| `s.Orders().Open(req)` / `s.Orders().Close(req)` where `req` is a variable, a function result or a mutated struct | `req := &strat.EnterReq{...}` followed by field assignments (also inside `if` / `else`, repeated per branch) and `OpenOrder(req)` calls becomes an option list `enterOpts := []strat.Opt{...}` that each assignment appends to and `s.Enter(side, enterOpts...)`; a non-literal `Short` and reads of `req.Short` / `req.Limit` etc. go through local mirror variables; `ActivationPrice` + `CallbackPct` become `strat.Trail`. Manual when the request escapes, is reassigned, sets a field with no option, two fields of one sizing group (`Amount` / `CostRate` / `LegalCost` / `RiskRate`, the two stop-loss or take-profit fields) on one path, or reads itself in an assigned value; the reason is in the site message. A request built from a function result or `ExitReq` variable stays manual: rebuild it as an option list |
| `&strat.EnterReq{...}` / `&strat.ExitReq{...}` stored, returned or passed anywhere except directly into `Orders().Open/Close` | manual: use `[]strat.Opt` instead of the struct |
| `engine.Of(s).…`-side code (remote commands, tests, host code) calling `s.Orders().Open(req)` / `s.Orders().Close(req)` with a prebuilt request | manual: `engine.Of(s).SubmitEnter(req)` / `engine.Of(s).SubmitExit(req)` (engine ingress; strategies must not call it) |
| `OnCheckExit: func(s *strat.StratJob, od *ormo.InOutOrder) *strat.ExitReq { ...; return &strat.ExitReq{Tag: t, ...}; ...; return nil }` | `OnCheckExit: func(s *strat.StratJob, od *ormo.InOutOrder) []strat.Opt { ...; return []strat.Opt{strat.Tag(t), ...}; ...; return nil }`; fields map by table 3.3; drop `OrderID` and `Dirt` (the engine sets both to the checked order) |

### 3.2 `EnterReq` field → `Enter` option

| Old | New |
| --- | --- |
| `Short: true` / `Short: false` | side argument `strat.Short` / `strat.Long` |
| `EnterReq` literal with `Short: expr` (not a literal bool) | `side := strat.Long; if expr { side = strat.Short }` inserted before the statement holding the call (an expression, assignment, declaration or return statement directly in a block), then `s.Enter(side, ...)`; manual when the call sits in an `if`/`for`/`switch` header |
| `Tag: x` | `strat.Tag(x)` |
| `Amount: x` | `strat.Amount(x)` |
| `CostRate: x` | `strat.Cost(x)` |
| `LegalCost: x` | `strat.Notional(x)` |
| `RiskRate: x` | `strat.Risk(x)` |
| `Leverage: x` | `strat.Leverage(x)` |
| `Limit: x` | `strat.Limit(x)` |
| `Stop: x` | `strat.Stop(x)` |
| `OCOGroup: x` | `strat.OCO(x)` |
| `StopLoss: x` | `strat.StopLoss(x)` |
| `StopLossVal: x` | `strat.StopLossDist(x)` |
| `StopLossLimit: x` | `strat.StopLossLimit(x)` |
| `StopLossRate: x` | `strat.StopLossRate(x)` |
| `StopLossTag: x` | `strat.StopLossTag(x)` |
| `ActivationPrice: a, CallbackPct: c` | `strat.Trail(a, c)` (one option for the pair; either field alone: the other argument is `0`) |
| `TakeProfit: x` | `strat.TakeProfit(x)` |
| `TakeProfitVal: x` | `strat.TakeProfitDist(x)` |
| `TakeProfitLimit: x` | `strat.TakeProfitLimit(x)` |
| `TakeProfitRate: x` | `strat.TakeProfitRate(x)` |
| `TakeProfitTag: x` | `strat.TakeProfitTag(x)` |
| `TakeProfits: []strat.TakeProfitTarget{t1, t2}` | `strat.TakeProfitLadder(t1, t2)` |
| `StopBars: n` | `strat.StopBars(n)` |
| `ClientID: x` | `strat.ClientID(x)` |
| `Infos: map[string]string{k: v, ...}` | one `strat.Info(k, v)` per entry; an `Infos: m` map variable becomes an option list built before the call (`opts := []strat.Opt{...}`, `for k, v := range m { opts = append(opts, strat.Info(k, v)) }`, `s.Enter(side, opts...)`) |
| `OrderType: x` | `strat.OrderType(x)` |
| `CommandID: x` | `strat.CommandID(x)` |
| `Log: true` | no option (default); `Log: false` or absent: `strat.Quiet()` |
| `StratName: x` | delete the field (the engine sets it from the strategy) |
| `Rolled`, `SignalSid` | manual: engine-owned fields (contract roll and continuous-instrument routing); strategies roll positions with `s.Orders().RollEntry` |

Option exclusion rules are unchanged: at most one of `Amount/Cost/Notional/Risk`, one of `StopLoss/StopLossDist`, one of `TakeProfit/TakeProfitDist`; a literal that set two of a group (the old struct applied a silent precedence) is a parameter error now: manual: keep the one that used to win (`StopLossVal` over `StopLoss`, `TakeProfitVal` over `TakeProfit`, `LegalCost` over `CostRate`).

### 3.3 `ExitReq` field → `Exit` option

| Old | New |
| --- | --- |
| `Tag: x` | `strat.Tag(x)` |
| `EnterTag: x` | `strat.EnterTag(x)` |
| `Dirt: core.OdDirtLong` / `core.OdDirtShort` / `core.OdDirtBoth` (or `1` / `-1` / `0`) | `strat.OnSide(strat.Long)` / `strat.OnSide(strat.Short)` / no option (default both) |
| `ExitReq` literal with `Dirt: d` (a variable) | `strat.OnSide(strat.Side(d))` (check `d` is `-1`, `0` or `1`; dropped in `OnCheckExit`) |
| `ExitRate: x` | `strat.Rate(x)` |
| `Amount: x` | `strat.Amount(x)` |
| `Limit: x` | `strat.Limit(x)` |
| `OrderType: x` | `strat.OrderType(x)` |
| `OrderID: x` | `strat.OrderID(x)` |
| `UnFillOnly: true` | `strat.UnfilledOnly()` |
| `FilledOnly: true` | `strat.FilledOnly()` |
| `Force: true` | `strat.Force()` |
| `CommandID: x` | `strat.CommandID(x)` |
| `Log: true` | no option (default); `Log: false` or absent: `strat.Quiet()` |
| `StratName: x` | delete the field |
| `GapNextOpen`, `GapRecoverMS`, `SignalSid` | manual: engine-owned (data-gap exits, continuous-instrument routing); delete from strategy code |

### 3.4 `StratJob` fields

| Old | New |
| --- | --- |
| `s.IsWarmUp` (field read) | `s.IsWarmUp()` (a `*strat.DataEvent`'s `ev.IsWarmUp` field is unchanged) |
| `len(s.LongOrders)` / `len(s.ShortOrders)` | `s.Orders().Count(strat.Long)` / `s.Orders().Count(strat.Short)` |
| `s.LongOrders` / `s.ShortOrders` (read) | `s.Orders().List(strat.Long)` / `s.Orders().List(strat.Short)`; both lists: `s.Orders().Lists()` |
| `s.OrderNum` (read) | `s.Orders().Count(strat.Both)` (differs only for an entry queued earlier in the same callback; manual if the strategy relies on that) |
| `s.EnteredNum` (read) | `enteredNum(s)`: a package-level helper added to the file that counts the orders of `s.Orders().List(strat.Both)` with `od.Enter != nil && od.Enter.Filled > 0`; an assignment to it is manual |
| `s.CheckMS` (read) | `s.NowMS()` |
| `s.LastBarMS` (read) | `s.Env.TimeStop` |
| `s.Symbol` (field read) | `s.Ins` (`*orm.Instrument`; `ID` and `Symbol` keep their names) |
| `s.Symbol.Exchange` / `ExgReal` / `Market` | `ins.Market == "spot"` becomes `ins.Kind == "spot"` and `e.MarketType == s.Symbol.Market` becomes `e.MarketType == s.Env.MarketType`; otherwise manual: `Instrument.Scope` (exchange), `Asset` / `Kind` / `Inverse` (market); `Combined` is unchanged; the rename to `s.Ins` is applied |
| `s.MaxOpenLong` / `s.MaxOpenShort` (read) | manual: `s.Orders().CanOpen(false)` / `s.Orders().CanOpen(true)` where the code tested for a disabled direction; manual otherwise |
| `s.MaxOpenLong = n` / `s.MaxOpenShort = n` (write) | manual: set `Spec.EachMaxLong` / `Spec.EachMaxShort` (`-1` disables a direction, `0` is unlimited) in the strategy declaration |
| `len(s.Entrys)` / `len(s.Exits)` | `s.Orders().PendingEntries()` / `s.Orders().PendingExits()` (the number of requests queued by `Enter` / `Exit` and not yet submitted; a read-only count) |
| `s.Entrys` / `s.Exits` / `s.TPMaxs` | manual: the queues are engine-owned: to inspect or edit the queued requests keep your own list of what you submitted (in `s.More`); `s.TPMaxs` is drawdown bookkeeping with no author equivalent |
| `s.ExgStopLoss = false` (or `ExgStopLoss: false` in a job literal) | the statement is deleted and `Spec.LocalStopLoss: true` is added when it is a top-level statement of a callback of the strategy literal (a later write of `false` anywhere in the literal is then redundant and deleted too); manual when the write is conditional or in a helper outside the literal |
| `s.ExgTakeProfit = false` (or `ExgTakeProfit: false`) | the same with `Spec.LocalTakeProfit: true` |
| `s.ExgStopLoss = true` / `s.ExgTakeProfit = true` / `s.CloseLong = true` / `s.CloseShort = true` (or the same in a job literal) | delete (these were the defaults) |
| `s.CloseLong = false` / `s.CloseShort = false` | manual: closing can no longer be switched off per job; guard the `Exit` calls instead |
| `s.LongSLPrice = p` / `s.ShortSLPrice = p` | manual: an absolute default stop price per job has no equivalent; use `Spec.StopLoss` (ratio of the entry price) or pass `strat.StopLoss(p)` to each `Enter` |
| `s.LongTPPrice = p` / `s.ShortTPPrice = p` | manual: use `Spec.TakeProfit` (ratio of the entry price) or pass `strat.TakeProfit(p)` to each `Enter` |

### 3.5 Spec and Handlers

| Old | New |
| --- | --- |
| <code v-pre>Spec{BatchInOut: true}</code> | delete the field; batch mode follows `Handlers.OnBatchJobs != nil` |
| `OnBatchJobs: f` without `BatchInOut: true` | delete the handler (it never ran) |
| <code v-pre>Spec{BatchInfo: true}</code> | delete the field; batch mode follows `Handlers.OnBatchInfos != nil` |
| `OnBatchInfos: f` without `BatchInfo: true` | delete the handler (it never ran) |
| `OnStratExit: f` (no `OnShutDown`) | `OnShutDown: func(_ *strat.StratJob) { f() }`; it now runs once per job instead of once per strategy: manual if `f` is not idempotent |
| `OnStratExit: f` together with `OnShutDown: g` | manual: merge both bodies into one `OnShutDown` (per-job work first, then `f`'s work) |
| `OnPairInfos: func(s *strat.StratJob) []*strat.PairSub { return []*strat.PairSub{ {Pair: p, TimeFrame: tf, WarmupNum: w}, ... } }` (no `OnDataSubs`) | `OnDataSubs: func(s *strat.StratJob) []*strat.DataSub { return []*strat.DataSub{ s.Feeds().Ref(p, tf, w), ... } }`; an omitted `WarmupNum` is `0`, pass it explicitly (an omitted `Ref` warm-up would default to `Spec.WarmupNum`); `Market: m` becomes the pair `m + "@" + p` |
| `OnPairInfos: f` together with `OnDataSubs: g` | manual: one `OnDataSubs` returning the `Ref` subscriptions first, then `g`'s result (`append(refs, g(s)...)`) |
| `OnPairInfos: nil` / `WsSubs: nil` | delete the field (nothing was subscribed) |
| `PairSub` values built outside `OnPairInfos` | manual: `s.Feeds().Ref(pair, tf, warmup)` |
| <code v-pre>Spec{WsSubs: []strat.WsSub{ {Kind: K, Pairs: []string{p1, p2}} }}</code> | delete the field; in `OnDataSubs` return `s.Feeds().Ws(K, p1), s.Feeds().Ws(K, p2)` (merge into an existing `OnDataSubs` body); `Pairs` empty or `_cur_` becomes `s.Feeds().Ws(K, "")` |
| `strat.WsSub{...}` values | manual: `s.Feeds().Ws(kind, pair)` |

### 3.6 Side-typed order queries

`Orders().List/Count/AvgPrice/SetStopLoss/SetTakeProfit` and `Position` take a `strat.Side` instead of a float direction.

| Old | New |
| --- | --- |
| `s.Orders().List(d)` / `Count(d)` / `AvgPrice(d, tag)` / `SetStopLoss(d, args)` / `SetTakeProfit(d, args)` / `s.Position(d, tag)` with `d` = `1` or `core.OdDirtLong` | the same call with `strat.Long` |
| the same calls with `d` = `-1` or `core.OdDirtShort` (also inside a numeric conversion: `float64(core.OdDirtShort)`) | the same call with `strat.Short` |
| the same calls with `d` = `0` or `core.OdDirtBoth` | the same call with `strat.Both` |
| the same calls with a `float64` variable `d` | manual: convert at the call site with `strat.Side(d)` after checking it is `-1`, `0` or `1` |

## Step 4: moved packages and removed globals

Package-level identifiers that moved or disappeared while the SDK was split. `tool migrate-strategy` rewrites the mechanical rows and reports every `manual:` occurrence with `file:line`, rule `manual` and the reason (see [Upgrade guide](./upgrade_guide.md)).

| Old | New |
| --- | --- |
| `strat.StratMake[name] = f` | `strat.RegisterStrategy(name, f)` |
| `strat.StratMake` (read, or any other use) | manual: the map is gone; `strat.GetStrategyFactory(name)` returns `(factory, ok)`, `strat.SnapshotStrategyFactories()` lists all |
| `btime.InUTCWindow`, `btime.SessionDayIndex`, `btime.SessionStartMS`, `btime.MinutesIntoSession`, `btime.IsNearSessionEnd`, `btime.BarInUTCWindow`, `btime.BarTouchesUTCWeekdays`, `btime.NormalizeDayMinutes`, `btime.UTCSessionWindow`, `btime.MinuteMS` / `HourMS` / `DayMS` / `MinutesPerDay` and the UTC calendar helpers (`DayOfWeekUTC`, `DaysInMonthUTC`, `IsMonthlyExpiryDayUTC`, ...) | the same name in `calendar` (`github.com/banbox/banbot/market/calendar`), same signature |
| `btime.UTC0Minutes`, `AsiaOpenMinutes`, `AsiaCloseMinutes`, `LondonOpenMinutes`, `LondonCashOpenMinutes`, `LondonCloseMinutes`, `NYKillzoneOpenMinutes`, `NewYorkOpenMinutes`, `USCashCloseMinutes`, `NewYorkCloseMinutes`, `CMEOpenMinutes`, `CMECloseMinutes` | the value in minutes from 00:00 UTC with the old name as a comment: `0`, `0`, `480`, `420`, `480`, `960`, `720`, `810`, `1200`, `1260`, `1380`, `1320` (the session windows are data now: `calendar.NamedSession("NewYork")` returns `StartMin` / `EndMin`) |
| `btime.MinutesOfDayUTC(ms)` | `calendar.MinutesIntoSession(ms, 0)` |
| `btime.SessionNewYork`, `SessionLondon`, `SessionAsia`, `SessionUSCash`, `SessionCME`, `SessionUTC0`, `KillzoneAsia`, `KillzoneLondon`, `KillzoneNewYork`, `KillzoneLondonExit` | manual: `calendar.NamedSession("NewYork")` returns `(window, ok)`, or call `calendar.InUTCWindow(ms, startMin, endMin)` with the anchor minutes above |
| `biz.ProcessJobOrders(s)` | `orders.ProcessJobOrders(s)` (`github.com/banbox/banbot/biz/orders`; engine API outside the [stable import set](./strat_custom.md#sdk_imports), so every use is also reported under `outside-stable-set`) |
| `entry.RunCmd()` (`main.go`) | `cli.RunCmd()` (`github.com/banbox/banbot/cli`) |
| `factor.<Name>` / `statistics.<Name>` / `runner.<Name>` of the v0.9 factor engine | `factor.X` becomes `fcore.X` (`factor/core`), `statistics.X` becomes `fstat.X` (`factor/stat`), the pair and basket builders of `runner` (`RegisterPairs`, `PairsSpec`, `Pair`, `PairFilterContext`, `RegisterBaskets`, ...) become `fstatarb.X` (`factor/strategies/statarb`) and their `Register*` calls get `runner.Default()` as the first argument; a symbol that is in none of the new packages is manual |
| `utils.<Name>` for a symbol of the dissolved package `utils` that has one new home | `<pkg>.<Name>` in `colls`, `stats`, `corr`, `fsx`, `textx`, `sysx`, `banio`, `cliui`, `mail`, `sched` (under `pkg/` and `notify/`; same name and signature; these packages are outside the stable import set, so every use is also reported under `outside-stable-set`) |
| `utils.<Name>` for any other symbol | manual: no one-to-one replacement (`ReadXlsx`, the e-mail and net-lock helpers, `Dec*Ratio*` and others were removed or rewritten) |
| `exg.<Name>` (the process-wide exchange `exg.Default`) | manual: use `s.Ins` and `s.Facts().Rules()` for market facts (tick, lot, precision); exchange access is not available to strategies |
| `core.MinStakeAmount` (inside a function that has the job) | `s.Facts().Rules().MinNotional` (the old constant was a fixed 5.5 in every market; the migrator reports a review note); elsewhere manual: the instrument's rule set decides (`MinNotional` / `MinQty` / `Lot`) and a too small order arrives as `EvtOrderRejected` in `OnEvent` |
| `core.OdDirtLong` / `OdDirtShort` / `OdDirtBoth`, `core.OrderTypeEmpty` / `OrderTypeMarket` / `OrderTypeLimit` / `OrderTypeLimitMaker`, `core.IsLimitOrder`, `core.AmtDust`, `core.SplitSymbol` used as plain values | info: unchanged and part of the stable import set (the direction constants equal `strat.Short` / `strat.Both` / `strat.Long`; where a `strat.Side` is expected the rows of 3.6 apply) |
| any other `pkg.Name` outside the stable import set that is left in the migrated file (`btime.UTCStamp`, `btime.ToDateStr`, `core.DefaultDateFmt`, `colls.KeysOfMap`, `corr.CalcCorrMat`, banexg `utils.*`, the engine-side names of `strat`, ...) | manual: reported per occurrence with rule `outside-stable-set`, the import path and, for the common names, the replacement (the bar time `s.Env.TimeStop`, `time.UnixMilli(ms).UTC().Format(layout)`, the layout string, `slices.Collect(maps.Keys(m))`, `gonum.org/v1/gonum/stat.CorrelationMatrix`); the file may compile, but a host that limits imports to the stable set rejects it |
| `*core.ApiClient` (the parameter type of the `OnPostApi` callback) | `*strat.ApiCaller`: `User` and `Roles` only; `client.AccRoles` becomes `client.Roles` (the roles on the accounts of the jobs the callback receives; the migrator reports a review note) |
| `client.Token` / `client.IP` / `client.UserAgent` (the caller record of `OnPostApi`) | manual: removed, a strategy no longer receives the API token or the client address; identify the caller by `client.User` and restrict source addresses with `allow_ips` of `api_server` |
| `core.LiveMode` (inside a function that has the job) | `s.IsLive()` on that job (`s.IsRealLive()` when a real-money account was meant; the migrator reports a review note); elsewhere manual: pass the job or the flag in |
| `core.ExgName` / `core.Market` / `core.IsContract` / `core.ContractType` | manual: `s.Ins` (`Asset`, `Kind`) and `s.Facts().Rules()` |
| `biz.GetWallets(account)` | manual: `s.Wallet()` (`Equity`, `Available`, `Drawdown`, `MarginMode`) |
| `orm.GetExSymbolCur(sym)` (inside a function that has the job) and the type `orm.ExSymbol` | the call becomes an inline lookup through the job's reference resolution (`s.Feeds().Ref(sym, "").Ins`, an error when the symbol has no catalog entry, so `x, err :=` keeps working); the type becomes `orm.Instrument` (the fields `Exchange`, `ExgReal`, `Market` are gone and reported where they are read); the migrator reports a review note |
| `orm.GetExSymbol` / `orm.GetSymbolByID` / `orm.GetExSymbolCur` (outside a function that has the job) | manual: to subscribe another symbol, replace the lookup and the `strat.DataSub{Ins: x, ...}` literal built from it with `s.Feeds().Ref(symbol, tf, warmup)` in `OnDataSubs`; the job's own instrument is `s.Ins`; the runtime catalog (`Catalog.Lookup`, `Catalog.BySID`) is engine-side and not reachable from the stable set; the instrument type is `*orm.Instrument` |
| `strat.DataSub{ExSymbol: x}` (also as an element of <code v-pre>[]*strat.DataSub{{ExSymbol: x}}</code>) | `strat.DataSub{Ins: x}` (`x` is a `*orm.Instrument`) |
| `config.GetStakeAmount` / `config.GetAccLeverage` | manual: size orders with `strat.Cost` / `strat.Notional` / `strat.Risk` and pass `strat.Leverage` to `Enter` |
| `s.GetStakeAmount()` / `s.Strat.GetStakeAmount(s)` | manual unless the run's `stake_amount` is given: `bot tool migrate-strategy --stake-amount N` replaces each call by the constant `N` with a review note (the old method returned the configured stake, a constant of the run); without it: size orders with `strat.Cost` / `strat.Notional` / `strat.Risk` |
| `strat.GetJobs` / `strat.GetInfoJobs` / `strat.GetEnv` | manual: the job registry belongs to the runtime (`strat/engine.State`); use `s.Feeds().Env(symbol, tf)` for another symbol's bars |
| `map[string]*strat.JobEnv` (the `jobs` of `OnBatchInfos`) | `map[int32]*strat.JobEnv` when the body only ranges over the values or takes the length (a review note is reported); manual when it reads a key: the map is keyed by sid, look symbols up through `JobEnv` |
| `env.Data[k]` on a bar environment (`*ta.BarEnv`; `v, ok := env.Data[k]`, `env.Data[k] = v`, `delete(env.Data, k)`, a single-value read) | `env.Data.Load(k)` / `env.Data.Store(k, v)` / `env.Data.Delete(k)` (`Data` is a `sync.Map` now; a single-value read becomes `func() any { v, _ := env.Data.Load(k); return v }()`) |

Optional addition: AI-proposed entries (`StratJob.Propose`, `Handlers.OnProposal`, `StratJob.EnterProposal`), off by default; strategies that do not use them need no change. See [AI advice](./ai_advice.md#propose).

## From v0.9.6 end to end

Apply Steps 1 to 3 in order. The common v0.9.6 forms and their final shape:

| v0.9.6 | Current |
| --- | --- |
| `&strat.TradeStrat{Name: "x", WarmupNum: 100, OnBar: f}` | `&strat.TradeStrat{Spec: strat.Spec{Name: "x", WarmupNum: 100}, Handlers: strat.Handlers{OnBar: f}}` |
| `s.OpenOrder(&strat.EnterReq{Tag: "x", CostRate: 1.5, StopLossVal: d})` | `s.Enter(strat.Long, strat.Tag("x"), strat.Cost(1.5), strat.StopLossDist(d))` (add `strat.Quiet()` to keep the old no-log behavior) |
| `s.OpenOrder(&strat.EnterReq{Tag: "x", Short: true, ...})` | `s.Enter(strat.Short, strat.Tag("x"), ...)` |
| `s.CloseOrders(&strat.ExitReq{Tag: "y", Dirt: core.OdDirtLong})` | `s.Exit(strat.Tag("y"), strat.OnSide(strat.Long))` |
| `s.GetOrders(dirt)` / `s.GetOrderNum(dirt)` | `s.Orders().List(side)` / `s.Orders().Count(side)` with `side` from `strat.Long/Short/Both` |
| `s.PositionAvgPrice(dirt, tag)` / `s.SetAllStopLoss(dirt, args)` / `s.SetAllTakeProfit(dirt, args)` | `s.Orders().AvgPrice(side, tag)` / `SetStopLoss(side, args)` / `SetTakeProfit(side, args)` |
| `s.AccountEquity()` | `s.Wallet().Equity()` |
| `s.RefKlineSub(sym, tf)` | `s.Feeds().Ref(sym, tf)` |
| `s.IsWarmUp` | `s.IsWarmUp()` |
| `OnPairInfos` returning `[]*strat.PairSub` | `OnDataSubs` returning `s.Feeds().Ref(...)` values |
| `OnInfoBar(s, e, pair, tf)` | `OnData` with `ev.Role == strat.DataRoleInfo` |
| `OnWsTrades` / `OnWsDepth` / `OnWsKline` plus `WsSubs` | `OnData` roles `DataRoleTrades/Depth/Live`, subscribed with `s.Feeds().Ws(strat.WsTrade/WsDepth/WsKline, "")` in `OnDataSubs` |
| `BatchInOut: true` / `BatchInfo: true` with `OnBatchJobs` / `OnBatchInfos` | `OnBatchJobs` / `OnBatchInfos` alone |
| `OnShutDown` / `OnStratExit` | `OnShutDown` (once per job) |
| `OnCheckExit` returning `*strat.ExitReq` | `OnCheckExit` returning `[]strat.Opt` |
| `ExgStopLoss = false` / `ExgTakeProfit = false` on the job | `Spec.LocalStopLoss` / `Spec.LocalTakeProfit` |
| `len(s.LongOrders) == 0` | `s.Orders().Count(strat.Long) == 0` |

The remaining v0.9.6 methods (`OpeningRange`, `MinutesSinceOpen`, engine methods, `strat.State`) follow the Step 1 and Step 2 tables.

Exclusion rules of `Enter/Exit` options: at most one size option of `Amount/Cost/Notional/Risk`, one of `StopLoss/StopLossDist` and one of `TakeProfit/TakeProfitDist`; a misplaced option (`Rate` on an entry) or a conflict returns a parameter error before anything is queued.

Concurrency contract: the callbacks of one `StratJob` run serially, jobs of different symbols may run in parallel; the strategy object and its closures are shared by all jobs, so keep per-symbol state in `StratJob.More`.

Complete runnable pattern examples are in `strat/examples`: `ma_cross`, `multi_tf`, `session_breakout`, `rank_pick`, `ws_flow`, `derived_spread`, `quality_stock`; the JS version is `script/stratjs/examples/ma_cross.js`.

Read-only methods added to the `strat` and `orm` SDK surface (nothing removed or renamed): `TradeStrat.CandidateTimeFrames` (the timeframes the strategy may run on, from the strategy or `run_timeframes`), `TradeStrat.SoleTimeFrame` (the only candidate timeframe when there is one and no `PickTimeFrame`), `Instrument.MissingFacts` (which facts an identity-only instrument lacks) and `Instrument.CalendarUnresolved` (the calendar ID is empty or not loaded).

With the dependency at banexg v1.0.3, the banexg types on the SDK surface gain `Asset.UsedFromTotal` (sets `Used` to `Total − Free`); nothing was removed or renamed.

Added for reviews that change paper orders (`ai_advice.review.apply`): `InOutOrder.HoldReviewStop`, `ReleaseReviewStop` and `HeldReviewStop` (the stop a review set, which a looser request does not replace) and `strat.RejectAdviceCooldown`. Nothing was removed or renamed; a strategy does not need to call them.
