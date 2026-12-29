---
title: "策略 API 迁移（v0.9.6 及以后）"
---

配置、数据库与接口载荷的升级步骤见[从 v0.9.x 升级](./upgrade_0_4.md)；本页只列策略代码的改写；按步骤升级整个项目见[实战：升级策略项目](./strat_project_upgrade.md)。

策略 SDK 与引擎拆开：策略作者只面对 `TradeStrat`（`Spec` + `Handlers`）、单一数据入口 `OnData`、选项式 `Enter/Exit` 和 `strat/kit` 会话函数；引擎内部方法与 `State`/注册表/批量池移到 `strat/engine`（`engine.Of(job)`、`engine.State`），逐 bar 少数入口在 `engine.Of(job).Eng()`。旧策略需要按下表修改，行为不变（行内另有说明的除外）。

**应用顺序**：各表串联，v0.9.6 的策略依次应用第 1 步、第 2 步、第 3 步，最终落在最后一张表的 API 上。除非“新写法”列以 `manual:` 开头（需要人工判断，后面写明原因）或以 `info:` 开头（行为说明，无需改写），每一行都是机械改写；`banbot tool migrate-strategy <目录或文件>...` 应用全部机械改写（同时转换旧配置），并列出能检测到的 `manual:` 位置（`文件:行号`、规则与建议的替换），见[升级指南](./upgrade_guide.md)；行内给出改写前后的调用或字段形式，`…` 表示不变的参数。最后一节按常见的 v0.9.6 写法给出端到端对照。

## 第 1 步：SDK 与引擎拆分

| 旧 | 新 |
| --- | --- |
| `&strat.TradeStrat{WarmupNum: 100, OnBar: f}` | `&strat.TradeStrat{Spec: strat.Spec{WarmupNum: 100}, Handlers: strat.Handlers{OnBar: f}}`（Go 1.26 的字面量不能直接写提升字段） |
| `RefineTF: "5m"` / `12` / `"3-6"` | `RefineTF: strat.RefineTo("5m")` / `strat.RefineSplit(12)` / `strat.RefineRange(3, 6)`；`RefineTF: name` 指向包级常量（字符串或整数字面量）时改为 `strat.RefineTo(name)` / `strat.RefineSplit(name)` |
| `WsSubs: map[string]string{core.WsSubTrade: "_cur_"}`（Kind 也可写成字符串 `"trade"`、`"depth"`、`"uohlcv"`） | <code v-pre>WsSubs: []strat.WsSub{{Kind: strat.WsTrade}}</code>（空 `Pairs` 为当前品种，`Kind` 为 `WsTrade/WsDepth/WsKline`） |
| `OnData func(s, data strat.DataEvent)` | `OnData func(s, ev *strat.DataEvent)`；事件由 Job 复用，仅在回调内有效；第一个参数是 `*strat.StratJob`、最后一个参数是 `strat.DataEvent` 的具名辅助函数同样改为指针 |
| `OnInfoBar(s, e, pair, tf)` | manual: `OnData` 里 `ev.Role == strat.DataRoleInfo`：`ev.Env`、`ev.Symbol.Symbol`、`ev.TimeFrame` |
| `OnWsTrades` / `OnWsDepth` / `OnWsKline`（函数字面量） | 函数体并入 `OnData`，按角色守卫 `ev.Role == strat.DataRoleTrades` / `DataRoleDepth` / `DataRoleLive`（已有 `OnData` 函数时守卫插在函数体开头，`strat.RouteData` 时增加 `Trades` / `Depth` / `Live` 项，否则新建 `OnData`）；参数改为 `pair := ev.Symbol.Symbol`、`trades := ev.Trades`、`dep := ev.Depth`、`k := ev.LiveBar()` |
| `OnWsData` | manual: 在 `OnData` 里用角色 `DataRoleLive` 的 `ev.Row`（`*orm.DataSeries`） |
| `OnData` 与 `OnBar` 互斥 | info: 可同时设置：主周期交给 `OnBar`，其余进 `OnData` |
| `s.Orders().Open(&strat.EnterReq{Tag: "x", CostRate: 1.5, StopLoss: p})` | `s.Enter(strat.Long, strat.Tag("x"), strat.Cost(1.5), strat.StopLoss(p))`（`Orders().Open` 在第 3 步删除） |
| `s.Orders().Close(&strat.ExitReq{Tag: "y", Dirt: core.OdDirtLong})` | `s.Exit(strat.Tag("y"), strat.OnSide(strat.Long))` |
| `s.OpeningRange(a, n)`、`OpeningRangeWithOpts`、`SessionRange`、`PrevDayOHLC`、`PrevNDaysStats`、`DualThrustBands`、`RBreakerLevels(By)`；`strat.OpeningRangeOptions` / `OpeningRangeSnapshot` | `kit.OpeningRange(s, a, n)` 等（`github.com/banbox/banbot/strat/kit`）；两个类型变为 `kit.OpeningRangeOptions` / `kit.OpeningRangeSnapshot` |
| `s.MinutesSinceOpen()` / `s.MinutesToClose()` | `kit.MinutesSinceOpen(s)` / `kit.MinutesToClose(s)` |
| `s.SetData`、`s.InitBar`、`s.BeginOrderProcessing` 等引擎方法 | `engine.Of(s).…`（`SetData`、`InitBar` 在内核上：`engine.Of(s).Eng().SetData(evt)`）（只给 biz/runtime/opt；`engine.Of(s).Eng()` 背后的内核只有本模块可达，策略不应调用） |
| `strat.State`、`strat.NewState`、`strat.NewBatchState`、`strat.FinalizePairRotation`、`strat.CheckPolicy`、`strat.DataJobs`、`(*TradeStrat).UpdatePairs` | `engine.State`、`engine.NewState`、`engine.NewBatchState`、`engine.FinalizePairRotation`、`engine.CheckPolicy`、`engine.DataJobs`、`engine.UpdatePairs(stgy, req)`（`github.com/banbox/banbot/strat/engine`） |
| `strat.RebalanceBatchWeights(jobs, targets, opts)` / `strat.InverseVolWeights(...)`（键为品种名的 `map[string]float64`） | 两个辅助函数仍在 `strat`（同名，`strat.BatchRebalanceOpts`、`strat.BatchRebalanceResult`）；权重与信号的键改为 sid（`job.Ins.ID`，`map[int32]float64`），碎单阈值为 `BatchRebalanceOpts.MinCost`。迁移器会改写局部的 `make(map[string]float64)` 映射（用 `m[job.Symbol.Symbol] = w` 填充并传给该调用）的声明类型和键；映射的其他用法为 manual |
| `s.BarHistory()`、`s.Local(key, mk)`、`s.JobKey()`、`s.LastBarEndMS()`、`s.OrderCounts()` | `strat.Bars(s)`、`strat.Local(s, key, mk)`（供 `strat/kit` 等 SDK 扩展包使用）；`engine.Of(s).JobKey()/LastBarEndMS()/OrderCounts()` |
| `onCheckExit := func(...) *strat.ExitReq {...}` 之类未直接声明在 `OnCheckExit` 函数体里的局部函数变量，或结果还在别处使用的包级函数 | manual: 需手工移植（返回用新选项构造的请求，或在回调里调用 `s.Exit(...)`）。直接声明在 `OnCheckExit` 函数体里的闭包，以及处理函数只 `return` 其结果的包级函数，会随处理函数一起转换（见上一行） |
| `strat.OdChgNew` | manual: 引擎从不派发该事件，等待它的回调永远不会运行；改用 `OdChgEnter`（入场单已创建）、`OdChgEnterFill` 或 `OdChgExit` |
| `StopLoss`/`StopLossVal`/`TakeProfit`/`TakeProfitVal` 取自参数或负数字面量 | info: 负阈值现按绝对值生效并报 `NEG_STOP_PARAM`（0 仍表示关闭）；迁移器只对可能为负的取值给出复核提示：`StopLossVal`/`TakeProfitVal` 与策略级比率中的取负表达式或运行参数（含经局部变量、乘除传递的）；入场请求的 `StopLoss`/`TakeProfit` 是触发价，只提示取负值或直接把参数当价格的写法。计算出的止损价与 `math.Abs(...)` 不提示（规则 `stop-from-param`） |
| `strat.ScriptHost`、`strat.NewScriptRegistrySource`、`state.SetScriptSource` | manual: `stratjs.Host`、`stratjs.NewRegistrySource`、`stratjs.SetSource(state, src)`（`github.com/banbox/banbot/script/stratjs`，先调用 `stratjs.Register()`） |
| `strat.ListStrats` / `NewListStratsCommand` | manual: 命令行 `tool list-strats` 在 `cli/tool`；程序内用 `strat.SnapshotStrategyFactories()` |

## 第 2 步：分面 API

`StratJob` 面向作者的方法收敛为四个值视图（零分配、访问器可内联，开销与原直接调用相同）。顶层保留 `Enter/Exit`、`Data(sub)`、`Position`、`IsWarmUp`、`IsLive/IsBacktest/IsRealLive`、`NowMS`。

| 旧 | 新 |
| --- | --- |
| `s.OpenOrder` / `CloseOrders` / `CanOpen` / `GetOrders` / `GetOrderNum` / `PositionAvgPrice` / `GetAvgCostPrice` / `SetAllStopLoss` / `SetAllTakeProfit` / `OrderLists` / `OrdersOn` / `RollEntry` | `s.Orders().Open` / `Close` / `CanOpen` / `List` / `Count` / `AvgPrice` / `AvgCost` / `SetStopLoss` / `SetTakeProfit` / `Lists` / `On` / `RollEntry` |
| `s.RefKlineSub` / `RefEnv` / `DeriveSub` / `Fin` / `RefFinSub` / `GetTmpEnv` | `s.Feeds().Ref` / `Env` / `Derive` / `Fin` / `RefFin` / `TmpEnv` |
| `s.Rules` / `Cal` / `TradingDay` / `IsOpen` / `Exposure` / `Option` / `OptionChain` / `Bond` / `YieldCurve` / `Continuous` / `Mapped` / `RollPolicy` / `ContractSymbols` | `s.Facts().Rules` / `Cal` / ...（同名） |
| `s.AccountEquity` / `AvailableBalance` / `AccountDrawdown` / `MarginMode` | `s.Wallet().Equity` / `Available` / `Drawdown` / `MarginMode` |
| `s.IsWarmUpState()` | `s.IsWarmUp()`（引擎代码用 `engine.Of(s).IsWarmUpState()`） |

## 第 3 步：每件事只有一种写法

`EnterReq`/`ExitReq` 是引擎内部的请求值，不再是作者 API，策略用 `Enter`/`Exit` 选项下单。止损/止盈默认值只在 `Spec` 和单笔订单选项里。`StratJob` 只导出 `Strat`、`Env`、`DataHub`、`Ins`、`TimeFrame`、`Account` 和 `More`。数据订阅只在 `OnDataSubs` 声明。批量模式由批量回调是否存在决定。`OnShutDown` 是唯一的停止钩子。

### 3.1 下单

| 旧 | 新 |
| --- | --- |
| `s.Orders().Open(&strat.EnterReq{K1: v1, K2: v2, ...})`（带字段名的字面量） | `s.Enter(side, opt1, opt2, ...)`：字面量含 `Short: true` 时 `side` 为 `strat.Short`，否则为 `strat.Long`；其余每个字段变成一个选项（见 3.2 表），顺序任意，零值字段省略；字面量没写 `Log: true` 时追加 `strat.Quiet()`（旧字面量请求失败不自动记日志，`Enter` 默认记录）。返回值同为 `*errs.Error` |
| `s.Orders().Close(&strat.ExitReq{K1: v1, ...})`（带字段名的字面量） | `s.Exit(opt1, opt2, ...)`：每个字段变成一个选项（见 3.3 表）；字面量没写 `Log: true` 时追加 `strat.Quiet()` |
| `s.Orders().Open(req)` / `s.Orders().Close(req)`，`req` 是变量、函数返回值或被修改过的结构体 | `req := &strat.EnterReq{...}` 加字段赋值（含 `if` / `else` 内、各分支重复赋值）和 `OpenOrder(req)` 调用，会改成 `enterOpts := []strat.Opt{...}`，每次赋值向它追加选项，最后 `s.Enter(side, enterOpts...)`；非字面量的 `Short` 以及对 `req.Short` / `req.Limit` 等的读取通过局部镜像变量；`ActivationPrice` + `CallbackPct` 变成 `strat.Trail`。请求逃逸、被重新赋值、设置了没有对应选项的字段、同一路径上同一下单量组（`Amount` / `CostRate` / `LegalCost` / `RiskRate`，两个止损或两个止盈字段）的两个字段、或赋值的值读取了请求本身时保持 manual，原因写在位点信息里。由函数返回值或 `ExitReq` 变量构造的请求保持 manual：改成选项列表 |
| `&strat.EnterReq{...}` / `&strat.ExitReq{...}` 被保存、返回或传给除 `Orders().Open/Close` 以外的地方 | manual: 用 `[]strat.Opt` 代替结构体 |
| 引擎侧/测试代码用预先构造的请求调用 `s.Orders().Open(req)` / `s.Orders().Close(req)` | manual: `engine.Of(s).SubmitEnter(req)` / `engine.Of(s).SubmitExit(req)`（引擎入口，策略不应调用） |
| `OnCheckExit: func(s *strat.StratJob, od *ormo.InOutOrder) *strat.ExitReq { ...; return &strat.ExitReq{Tag: t, ...}; ...; return nil }` | `OnCheckExit: func(s *strat.StratJob, od *ormo.InOutOrder) []strat.Opt { ...; return []strat.Opt{strat.Tag(t), ...}; ...; return nil }`；字段按 3.3 表映射；删除 `OrderID` 和 `Dirt`（引擎把两者设为被检查的订单） |

### 3.2 `EnterReq` 字段 → `Enter` 选项

| 旧 | 新 |
| --- | --- |
| `Short: true` / `Short: false` | side 参数 `strat.Short` / `strat.Long` |
| `Short: expr`（不是字面量 bool）的 `EnterReq` 字面量 | 在持有该调用的语句之前插入 `side := strat.Long; if expr { side = strat.Short }`（语句须是直接位于块中的表达式、赋值、声明或 return 语句），再 `s.Enter(side, ...)`；调用位于 `if`/`for`/`switch` 头部时 manual |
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
| `ActivationPrice: a, CallbackPct: c` | `strat.Trail(a, c)`（两个字段合成一个选项；只写其一时另一个参数为 `0`） |
| `TakeProfit: x` | `strat.TakeProfit(x)` |
| `TakeProfitVal: x` | `strat.TakeProfitDist(x)` |
| `TakeProfitLimit: x` | `strat.TakeProfitLimit(x)` |
| `TakeProfitRate: x` | `strat.TakeProfitRate(x)` |
| `TakeProfitTag: x` | `strat.TakeProfitTag(x)` |
| `TakeProfits: []strat.TakeProfitTarget{t1, t2}` | `strat.TakeProfitLadder(t1, t2)` |
| `StopBars: n` | `strat.StopBars(n)` |
| `ClientID: x` | `strat.ClientID(x)` |
| `Infos: map[string]string{k: v, ...}` | 每个键值一个 `strat.Info(k, v)`；`Infos: m` 是 map 变量时，在调用前构造选项列表（`opts := []strat.Opt{...}`、`for k, v := range m { opts = append(opts, strat.Info(k, v)) }`、`s.Enter(side, opts...)`） |
| `OrderType: x` | `strat.OrderType(x)` |
| `CommandID: x` | `strat.CommandID(x)` |
| `Log: true` | 无选项（默认）；`Log: false` 或未写：`strat.Quiet()` |
| `StratName: x` | 删除该字段（引擎按策略名设置） |
| `Rolled`、`SignalSid` | manual: 引擎自有字段（合约换月与连续合约路由），策略用 `s.Orders().RollEntry` 移仓 |

选项互斥规则不变：`Amount/Cost/Notional/Risk` 至多一个，`StopLoss/StopLossDist` 至多一个，`TakeProfit/TakeProfitDist` 至多一个；字面量里同组写了两个（旧结构体按隐含优先级取其一）现在是参数错误：manual: 保留原来生效的那个（`StopLossVal` 优先于 `StopLoss`，`TakeProfitVal` 优先于 `TakeProfit`，`LegalCost` 优先于 `CostRate`）。

### 3.3 `ExitReq` 字段 → `Exit` 选项

| 旧 | 新 |
| --- | --- |
| `Tag: x` | `strat.Tag(x)` |
| `EnterTag: x` | `strat.EnterTag(x)` |
| `Dirt: core.OdDirtLong` / `core.OdDirtShort` / `core.OdDirtBoth`（或 `1` / `-1` / `0`） | `strat.OnSide(strat.Long)` / `strat.OnSide(strat.Short)` / 无选项（默认双向） |
| `Dirt: d`（变量）的 `ExitReq` 字面量 | `strat.OnSide(strat.Side(d))`（确认 `d` 为 `-1`、`0` 或 `1`；`OnCheckExit` 中直接删除） |
| `ExitRate: x` | `strat.Rate(x)` |
| `Amount: x` | `strat.Amount(x)` |
| `Limit: x` | `strat.Limit(x)` |
| `OrderType: x` | `strat.OrderType(x)` |
| `OrderID: x` | `strat.OrderID(x)` |
| `UnFillOnly: true` | `strat.UnfilledOnly()` |
| `FilledOnly: true` | `strat.FilledOnly()` |
| `Force: true` | `strat.Force()` |
| `CommandID: x` | `strat.CommandID(x)` |
| `Log: true` | 无选项（默认）；`Log: false` 或未写：`strat.Quiet()` |
| `StratName: x` | 删除该字段 |
| `GapNextOpen`、`GapRecoverMS`、`SignalSid` | manual: 引擎自有字段（数据缺口退出、连续合约路由），从策略代码中删除 |

### 3.4 `StratJob` 字段

| 旧 | 新 |
| --- | --- |
| `s.IsWarmUp`（字段读取） | `s.IsWarmUp()`（`*strat.DataEvent` 的 `ev.IsWarmUp` 字段不变） |
| `len(s.LongOrders)` / `len(s.ShortOrders)` | `s.Orders().Count(strat.Long)` / `s.Orders().Count(strat.Short)` |
| `s.LongOrders` / `s.ShortOrders`（读取） | `s.Orders().List(strat.Long)` / `s.Orders().List(strat.Short)`；两个列表一起用 `s.Orders().Lists()` |
| `s.OrderNum`（读取） | `s.Orders().Count(strat.Both)`（仅在同一回调内更早排队的入场单上有差异；依赖该差异时 manual） |
| `s.EnteredNum`（读取） | `enteredNum(s)`：在文件里生成包级辅助函数，统计 `s.Orders().List(strat.Both)` 中 `od.Enter != nil && od.Enter.Filled > 0` 的订单；对它赋值是 manual |
| `s.CheckMS`（读取） | `s.NowMS()` |
| `s.LastBarMS`（读取） | `s.Env.TimeStop` |
| `s.Symbol`（字段读取） | `s.Ins`（`*orm.Instrument`，`ID` 与 `Symbol` 名称不变） |
| `s.Symbol.Exchange` / `ExgReal` / `Market` | `ins.Market == "spot"` 改为 `ins.Kind == "spot"`，`e.MarketType == s.Symbol.Market` 改为 `e.MarketType == s.Env.MarketType`；其余 manual: 对应 `Instrument.Scope`（交易所）、`Asset` / `Kind` / `Inverse`（市场）；`Combined` 不变；已改名为 `s.Ins` |
| `s.MaxOpenLong` / `s.MaxOpenShort`（读取） | manual: 用于判断方向是否被禁用时改为 `s.Orders().CanOpen(false)` / `s.Orders().CanOpen(true)`；其他用途 manual |
| `s.MaxOpenLong = n` / `s.MaxOpenShort = n`（写入） | manual: 在策略声明里设置 `Spec.EachMaxLong` / `Spec.EachMaxShort`（`-1` 禁用该方向，`0` 不限） |
| `len(s.Entrys)` / `len(s.Exits)` | `s.Orders().PendingEntries()` / `s.Orders().PendingExits()`（`Enter` / `Exit` 已排队、尚未提交的请求数；只读计数） |
| `s.Entrys` / `s.Exits` / `s.TPMaxs` | manual: 队列归引擎所有：要查看或修改已排队的请求，请自行在 `s.More` 里记录提交过的内容；`s.TPMaxs` 是回撤记录，作者没有对应物 |
| `s.ExgStopLoss = false`（或任务字面量里的 `ExgStopLoss: false`） | 当它是策略字面量某个回调的顶层语句时，删除该语句并在 `Spec` 加 `LocalStopLoss: true`（之后字面量内任何位置再写 `false` 都是多余的，一并删除）；写入是有条件的或在字面量之外的辅助函数里时保持 manual |
| `s.ExgTakeProfit = false`（或 `ExgTakeProfit: false`） | 同上，对应 `Spec.LocalTakeProfit: true` |
| `s.ExgStopLoss = true` / `s.ExgTakeProfit = true` / `s.CloseLong = true` / `s.CloseShort = true`（或 job 字面量里的同名项） | 删除（本来就是默认值） |
| `s.CloseLong = false` / `s.CloseShort = false` | manual: 不能再按 job 关闭平仓，改为在调用 `Exit` 前自行判断 |
| `s.LongSLPrice = p` / `s.ShortSLPrice = p` | manual: 每个 job 的绝对默认止损价没有对应物；用 `Spec.StopLoss`（入场价比例）或给每次 `Enter` 传 `strat.StopLoss(p)` |
| `s.LongTPPrice = p` / `s.ShortTPPrice = p` | manual: 用 `Spec.TakeProfit`（入场价比例）或给每次 `Enter` 传 `strat.TakeProfit(p)` |

### 3.5 Spec 与 Handlers

| 旧 | 新 |
| --- | --- |
| <code v-pre>Spec{BatchInOut: true}</code> | 删除该字段；批量模式由 `Handlers.OnBatchJobs != nil` 决定 |
| 没有 `BatchInOut: true` 却设置了 `OnBatchJobs: f` | 删除该回调（它从未运行） |
| <code v-pre>Spec{BatchInfo: true}</code> | 删除该字段；批量模式由 `Handlers.OnBatchInfos != nil` 决定 |
| 没有 `BatchInfo: true` 却设置了 `OnBatchInfos: f` | 删除该回调（它从未运行） |
| `OnStratExit: f`（没有 `OnShutDown`） | `OnShutDown: func(_ *strat.StratJob) { f() }`；现在按 job 各运行一次而不是每个策略一次：`f` 不幂等时 manual |
| `OnStratExit: f` 与 `OnShutDown: g` 同时存在 | manual: 把两段逻辑合并到一个 `OnShutDown`（先做 job 级工作，再做 `f` 的工作） |
| `OnPairInfos: func(s *strat.StratJob) []*strat.PairSub { return []*strat.PairSub{ {Pair: p, TimeFrame: tf, WarmupNum: w}, ... } }`（没有 `OnDataSubs`） | `OnDataSubs: func(s *strat.StratJob) []*strat.DataSub { return []*strat.DataSub{ s.Feeds().Ref(p, tf, w), ... } }`；省略的 `WarmupNum` 是 `0`，需显式传入（省略 `Ref` 的预热参数会默认取 `Spec.WarmupNum`）；`Market: m` 写成品种名 `m + "@" + p` |
| `OnPairInfos: f` 与 `OnDataSubs: g` 同时存在 | manual: 合成一个 `OnDataSubs`，先返回 `Ref` 订阅，再接 `g` 的结果（`append(refs, g(s)...)`） |
| `OnPairInfos: nil` / `WsSubs: nil` | 删除该字段（本就没有订阅） |
| 在 `OnPairInfos` 之外构造的 `PairSub` | manual: `s.Feeds().Ref(pair, tf, warmup)` |
| <code v-pre>Spec{WsSubs: []strat.WsSub{ {Kind: K, Pairs: []string{p1, p2}} }}</code> | 删除该字段；在 `OnDataSubs` 里返回 `s.Feeds().Ws(K, p1), s.Feeds().Ws(K, p2)`（并入已有的 `OnDataSubs`）；`Pairs` 为空或 `_cur_` 写成 `s.Feeds().Ws(K, "")` |
| `strat.WsSub{...}` 值 | manual: `s.Feeds().Ws(kind, pair)` |

### 3.6 带方向类型的订单查询

`Orders().List/Count/AvgPrice/SetStopLoss/SetTakeProfit` 与 `Position` 的方向参数由浮点数改为 `strat.Side`。

| 旧 | 新 |
| --- | --- |
| `s.Orders().List(d)` / `Count(d)` / `AvgPrice(d, tag)` / `SetStopLoss(d, args)` / `SetTakeProfit(d, args)` / `s.Position(d, tag)`，`d` 为 `1` 或 `core.OdDirtLong` | 同一调用改传 `strat.Long` |
| 同样的调用，`d` 为 `-1` 或 `core.OdDirtShort`（包在数值转换里也一样：`float64(core.OdDirtShort)`） | 改传 `strat.Short` |
| 同样的调用，`d` 为 `0` 或 `core.OdDirtBoth` | 改传 `strat.Both` |
| 同样的调用，`d` 是 `float64` 变量 | manual: 确认取值为 `-1`、`0`、`1` 后在调用处用 `strat.Side(d)` 转换 |

## 第 4 步：包搬迁与已移除的全局量

SDK 拆分过程中搬走或消失的包级标识符。`tool migrate-strategy` 改写机械行，并为每一处 `manual:` 输出 `file:line`、规则 `manual` 和原因（见[升级指南](./upgrade_guide.md)）。

| Old | New |
| --- | --- |
| `strat.StratMake[name] = f` | `strat.RegisterStrategy(name, f)` |
| `strat.StratMake`（读取或其他用法） | manual: 该 map 已移除；`strat.GetStrategyFactory(name)` 返回 `(factory, ok)`，`strat.SnapshotStrategyFactories()` 列出全部 |
| `btime.InUTCWindow`、`btime.SessionDayIndex`、`btime.SessionStartMS`、`btime.MinutesIntoSession`、`btime.IsNearSessionEnd`、`btime.BarInUTCWindow`、`btime.BarTouchesUTCWeekdays`、`btime.NormalizeDayMinutes`、`btime.UTCSessionWindow`、`btime.MinuteMS` / `HourMS` / `DayMS` / `MinutesPerDay` 以及 UTC 日历辅助函数（`DayOfWeekUTC`、`DaysInMonthUTC`、`IsMonthlyExpiryDayUTC` 等） | `calendar` 中的同名项（`github.com/banbox/banbot/market/calendar`），签名不变 |
| `btime.UTC0Minutes`、`AsiaOpenMinutes`、`AsiaCloseMinutes`、`LondonOpenMinutes`、`LondonCashOpenMinutes`、`LondonCloseMinutes`、`NYKillzoneOpenMinutes`、`NewYorkOpenMinutes`、`USCashCloseMinutes`、`NewYorkCloseMinutes`、`CMEOpenMinutes`、`CMECloseMinutes` | 距 00:00 UTC 的分钟数，旧名作为注释保留：依次为 `0`、`0`、`480`、`420`、`480`、`960`、`720`、`810`、`1200`、`1260`、`1380`、`1320`（交易时段窗口现在是数据：`calendar.NamedSession("NewYork")` 返回 `StartMin` / `EndMin`） |
| `btime.MinutesOfDayUTC(ms)` | `calendar.MinutesIntoSession(ms, 0)` |
| `btime.SessionNewYork`、`SessionLondon`、`SessionAsia`、`SessionUSCash`、`SessionCME`、`SessionUTC0`、`KillzoneAsia`、`KillzoneLondon`、`KillzoneNewYork`、`KillzoneLondonExit` | manual: `calendar.NamedSession("NewYork")` 返回 `(window, ok)`，或用上面的锚点分钟调用 `calendar.InUTCWindow(ms, startMin, endMin)` |
| `biz.ProcessJobOrders(s)` | `orders.ProcessJobOrders(s)`（`github.com/banbox/banbot/biz/orders`；属引擎 API，不在[稳定 import 集合](./strat_custom.md#sdk_imports)内，每处使用同时以 `outside-stable-set` 报告） |
| `entry.RunCmd()`（`main.go`） | `cli.RunCmd()`（`github.com/banbox/banbot/cli`） |
| v0.9 因子引擎的 `factor.<Name>` / `statistics.<Name>` / `runner.<Name>` | `factor.X` 变为 `fcore.X`（`factor/core`），`statistics.X` 变为 `fstat.X`（`factor/stat`），`runner` 里的配对与篮子构建器（`RegisterPairs`、`PairsSpec`、`Pair`、`PairFilterContext`、`RegisterBaskets` 等）变为 `fstatarb.X`（`factor/strategies/statarb`），其 `Register*` 调用的第一个参数补 `runner.Default()`；不在新包里的符号为 manual |
| `utils.<Name>`，该符号属于已拆散的 `utils` 包且只有一个新归属 | `colls`、`stats`、`corr`、`fsx`、`textx`、`sysx`、`banio`、`cliui`、`mail`、`sched` 中的 `<pkg>.<Name>`（位于 `pkg/` 与 `notify/` 下；同名同签名；这些包不在稳定 import 集合内，每处使用同时以 `outside-stable-set` 报告） |
| `utils.<Name>`，其他符号 | manual: 没有一一对应的替代（`ReadXlsx`、邮件与网络锁辅助、`Dec*Ratio*` 等已删除或重写） |
| `exg.<Name>`（进程级交易所 `exg.Default`） | manual: 用 `s.Ins` 与 `s.Facts().Rules()` 取市场信息（最小价位、手数、精度）；策略无法访问交易所 |
| `core.MinStakeAmount`（在持有 Job 的函数内） | `s.Facts().Rules().MinNotional`（旧常量在所有市场固定为 5.5；迁移器给出复核提示）；其他位置为 manual: 由品种规则集决定（`MinNotional` / `MinQty` / `Lot`），过小的订单以 `EvtOrderRejected` 在 `OnEvent` 中送达 |
| `core.OdDirtLong` / `OdDirtShort` / `OdDirtBoth`、`core.OrderTypeEmpty` / `OrderTypeMarket` / `OrderTypeLimit` / `OrderTypeLimitMaker`、`core.IsLimitOrder`、`core.AmtDust`、`core.SplitSymbol` 作为普通值使用 | info: 不变，且在稳定 import 集合内（方向常量与 `strat.Short` / `strat.Both` / `strat.Long` 同值；需要 `strat.Side` 的位置按 3.6 的行处理） |
| 迁移后文件里仍留有的、稳定 import 集合之外的其他 `pkg.Name`（`btime.UTCStamp`、`btime.ToDateStr`、`core.DefaultDateFmt`、`colls.KeysOfMap`、`corr.CalcCorrMat`、banexg 的 `utils.*`、`strat` 的引擎侧名字等） | manual: 逐处以规则 `outside-stable-set` 报告，带 import 路径，常见名字给出替代（当前 K 线时间 `s.Env.TimeStop`、`time.UnixMilli(ms).UTC().Format(layout)`、直接写布局字符串、`slices.Collect(maps.Keys(m))`、`gonum.org/v1/gonum/stat.CorrelationMatrix`）；文件可能仍能编译，但只放行稳定集合的宿主会拒绝 |
| `*core.ApiClient`（`OnPostApi` 回调的参数类型） | `*strat.ApiCaller`：只有 `User` 与 `Roles`；`client.AccRoles` 改写为 `client.Roles`（只列回调所收 job 的账户上的角色，迁移器给出复核提示） |
| `client.Token` / `client.IP` / `client.UserAgent`（`OnPostApi` 的调用方记录） | manual: 已移除，策略不再得到 API 令牌与客户端地址；用 `client.User` 识别调用方，来源地址用 `api_server` 的 `allow_ips` 限制 |
| `core.LiveMode`（在持有 Job 的函数内） | 该 Job 的 `s.IsLive()`（指实盘账户时用 `s.IsRealLive()`；迁移器给出复核提示）；其他位置为 manual: 把 Job 或标志传进来 |
| `core.ExgName` / `core.Market` / `core.IsContract` / `core.ContractType` | manual: 用 `s.Ins`（`Asset`、`Kind`）与 `s.Facts().Rules()` |
| `biz.GetWallets(account)` | manual: 用 `s.Wallet()`（`Equity`、`Available`、`Drawdown`、`MarginMode`） |
| `orm.GetExSymbolCur(sym)`（在持有 Job 的函数内）和类型 `orm.ExSymbol` | 调用改为经 Job 的引用解析内联查找（`s.Feeds().Ref(sym, "").Ins`，品种不在目录时返回 error，所以 `x, err :=` 仍可用）；类型改为 `orm.Instrument`（字段 `Exchange`、`ExgReal`、`Market` 已删除，在读取处报告）；迁移器给出复核提示 |
| `orm.GetExSymbol` / `orm.GetSymbolByID` / `orm.GetExSymbolCur`（不在持有 Job 的函数内） | manual: 订阅其他品种时，把查找及由它构造的 `strat.DataSub{Ins: x, ...}` 字面量换成 `OnDataSubs` 里的 `s.Feeds().Ref(symbol, tf, warmup)`；Job 自身的品种是 `s.Ins`；运行时品种目录（`Catalog.Lookup`、`Catalog.BySID`）属引擎侧，从稳定集合取不到；品种类型为 `*orm.Instrument` |
| `strat.DataSub{ExSymbol: x}`（也包括 <code v-pre>[]*strat.DataSub{{ExSymbol: x}}</code> 的元素） | `strat.DataSub{Ins: x}`（`x` 为 `*orm.Instrument`） |
| `config.GetStakeAmount` / `config.GetAccLeverage` | manual: 用 `strat.Cost` / `strat.Notional` / `strat.Risk` 确定下单量，用 `strat.Leverage` 传杠杆 |
| `s.GetStakeAmount()` / `s.Strat.GetStakeAmount(s)` | manual（除非给出本次运行的 `stake_amount`）：`bot tool migrate-strategy --stake-amount N` 把每处调用替换为常量 `N` 并给出复核提示（旧方法返回的是配置里的下单额，是一次运行的常量）；不带该参数时：用 `strat.Cost` / `strat.Notional` / `strat.Risk` 确定下单量 |
| `strat.GetJobs` / `strat.GetInfoJobs` / `strat.GetEnv` | manual: Job 注册表归运行时所有（`strat/engine.State`）；取其他品种的 K 线用 `s.Feeds().Env(symbol, tf)` |
| `map[string]*strat.JobEnv`（`OnBatchInfos` 的 `jobs`） | 函数体只遍历值或取长度时改为 `map[int32]*strat.JobEnv`（给出复核提示）；读取了键时为 manual: 键是 sid，通过 `JobEnv` 取得品种 |
| 行情环境（`*ta.BarEnv`）上的 `env.Data[k]`（`v, ok := env.Data[k]`、`env.Data[k] = v`、`delete(env.Data, k)`、单值读取） | `env.Data.Load(k)` / `env.Data.Store(k, v)` / `env.Data.Delete(k)`（`Data` 现为 `sync.Map`；单值读取变为 `func() any { v, _ := env.Data.Load(k); return v }()`） |

可选新增：AI 提议开仓（`StratJob.Propose`、`Handlers.OnProposal`、`StratJob.EnterProposal`），默认关闭，不写这些代码的策略无需改动，见 [AI 建议](./ai_advice.md#propose)。

## 从 v0.9.6 到现在（端到端）

按第 1 到第 3 步依次应用。常见 v0.9.6 写法及最终形式：

| v0.9.6 | 现在 |
| --- | --- |
| `&strat.TradeStrat{Name: "x", WarmupNum: 100, OnBar: f}` | `&strat.TradeStrat{Spec: strat.Spec{Name: "x", WarmupNum: 100}, Handlers: strat.Handlers{OnBar: f}}` |
| `s.OpenOrder(&strat.EnterReq{Tag: "x", CostRate: 1.5, StopLossVal: d})` | `s.Enter(strat.Long, strat.Tag("x"), strat.Cost(1.5), strat.StopLossDist(d))`（要保留旧的不记日志行为再加 `strat.Quiet()`） |
| `s.OpenOrder(&strat.EnterReq{Tag: "x", Short: true, ...})` | `s.Enter(strat.Short, strat.Tag("x"), ...)` |
| `s.CloseOrders(&strat.ExitReq{Tag: "y", Dirt: core.OdDirtLong})` | `s.Exit(strat.Tag("y"), strat.OnSide(strat.Long))` |
| `s.GetOrders(dirt)` / `s.GetOrderNum(dirt)` | `s.Orders().List(side)` / `s.Orders().Count(side)`，`side` 取 `strat.Long/Short/Both` |
| `s.PositionAvgPrice(dirt, tag)` / `s.SetAllStopLoss(dirt, args)` / `s.SetAllTakeProfit(dirt, args)` | `s.Orders().AvgPrice(side, tag)` / `SetStopLoss(side, args)` / `SetTakeProfit(side, args)` |
| `s.AccountEquity()` | `s.Wallet().Equity()` |
| `s.RefKlineSub(sym, tf)` | `s.Feeds().Ref(sym, tf)` |
| `s.IsWarmUp` | `s.IsWarmUp()` |
| `OnPairInfos` 返回 `[]*strat.PairSub` | `OnDataSubs` 返回 `s.Feeds().Ref(...)` |
| `OnInfoBar(s, e, pair, tf)` | `OnData` 里 `ev.Role == strat.DataRoleInfo` |
| `OnWsTrades` / `OnWsDepth` / `OnWsKline` 加 `WsSubs` | `OnData` 里的 `DataRoleTrades/Depth/Live`，在 `OnDataSubs` 里用 `s.Feeds().Ws(strat.WsTrade/WsDepth/WsKline, "")` 订阅 |
| `BatchInOut: true` / `BatchInfo: true` 加 `OnBatchJobs` / `OnBatchInfos` | 只保留 `OnBatchJobs` / `OnBatchInfos` |
| `OnShutDown` / `OnStratExit` | `OnShutDown`（每个 job 一次） |
| `OnCheckExit` 返回 `*strat.ExitReq` | `OnCheckExit` 返回 `[]strat.Opt` |
| job 上的 `ExgStopLoss = false` / `ExgTakeProfit = false` | `Spec.LocalStopLoss` / `Spec.LocalTakeProfit` |
| `len(s.LongOrders) == 0` | `s.Orders().Count(strat.Long) == 0` |

其余 v0.9.6 方法（`OpeningRange`、`MinutesSinceOpen`、引擎方法、`strat.State`）按第 1、2 步的表处理。

`Enter/Exit` 的选项互斥规则：尺寸选项 `Amount/Cost/Notional/Risk` 至多一个，`StopLoss/StopLossDist` 与 `TakeProfit/TakeProfitDist` 各二选一；放错位置的选项（入场用 `Rate`）或冲突会在入队前返回参数错误。

并发约定：同一个 `StratJob` 的回调串行执行，不同品种的任务可并行；策略对象及其闭包由所有任务共享，逐品种状态放 `StratJob.More`。

完整可运行的模式示例见 `strat/examples`：`ma_cross`、`multi_tf`、`session_breakout`、`rank_pick`、`ws_flow`、`derived_spread`、`quality_stock`，JS 版见 `script/stratjs/examples/ma_cross.js`。

`strat` 与 `orm` 的 SDK 面新增的只读方法（没有移除或改名）：`TradeStrat.CandidateTimeFrames`（策略可运行的周期，来自策略/`run_timeframes`）、`TradeStrat.SoleTimeFrame`（只有一个候选周期且没有 `PickTimeFrame` 时返回它）、`Instrument.MissingFacts`（只有身份的品种缺哪些事实）、`Instrument.CalendarUnresolved`（日历 ID 为空或未装载）。

依赖升级到 banexg v1.0.3 后，SDK 面的 banexg 类型新增 `Asset.UsedFromTotal`（按 `Total − Free` 设置 `Used`），没有移除或改名。

为复核改动模拟盘订单（`ai_advice.review.apply`）新增：`InOutOrder.HoldReviewStop`、`ReleaseReviewStop`、`HeldReviewStop`（复核设定的止损，放宽请求不会替换它）与 `strat.RejectAdviceCooldown`。没有删除或改名，策略无需调用它们。
