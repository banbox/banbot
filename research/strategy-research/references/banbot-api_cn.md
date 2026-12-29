# Banbot 底层 API

以工作区 `go.mod` 解析的 Banbot 版本为准。优先看 `kb/kb_ts_cn.md`、`strat/types.go`、`strat/data_access.go`、`strat/kit/session.go` 和 `doc/project/04_strategy_runtime.md`。指标接口可核对对应依赖版本的 banta `core.go`、指标实现及测试。策略项目的稳定 import 集合以 `banbot tool sdk-imports --json` 为准；`strat/engine` 不在其中，下文凡用 `engine.*` 处只用于研究观察，优先改用 `strat` 与 `strat/kit` 的作者面（`Orders()/Feeds()/Facts()/Wallet()`）。Banstrats 的 `examples/tsfeatures/` 有 ORB、分批止盈、权益定仓及调仓实例。

## 状态和事件

策略配置的 Go 字段是 `pol.RunTimeframes`，YAML 键是 `run_timeframes`。先用 `rg -n 'type RunPolicyConfig struct|RunTimeframes' <banbot 源码>/config` 核对精确拼写。撮合价和触发规则集中在 `execution/sim/ohlc_profile.go`，资金费正负和结算窗口查 `biz/orders/odmgr_ledger.go` 的 `settleFunding` 与 `execution/sim/backtest_rules.go` 的 `RealFundingCost`。策略需要输出可见性轨迹时查 `TradeStrat.WriteOutput` 的签名。

`strat.RegisterStrategy("ComplexResearch", factory)`。工厂接收 `*config.RunPolicyConfig`，返回 `*strat.TradeStrat`。用 `pol.DefInt`、`pol.Def` 声明默认、搜索范围，用 `pol.Require` 拒绝非法组合。每个 job 是策略×品种×周期。把每品种状态放 `OnStartUp` 初始化的 `job.More`，各回测不共用全局策略状态。现代入口是 `OnData: strat.RouteData(strat.DataHandlers{Main: onMain, Info: onInfo, Custom: onCustom, Derived: onDerived})`，旧 `OnBar`/`OnInfoBar` 与它互斥。TA cache 应在相应 bar 持续推进。留意 `WarmupNum`、回放开始时首次状态、换币/重新启动。

- 同一 factory 的闭包可能被多个 job 共用。参数保持只读。指标及 `Cross` 每根 bar 在条件分支外计算。按交叉事件判断时用 `Cross(...) == 1` 或 `== -1`。突破窗口用前一根上的 Highest/Lowest。持久派生序列用 `Series.To`，按锁定依赖的签名传入所需参数键，核对 NaN、历史长度和时间对齐。
- 保持原始信号时序。收盘触发时，在闭合事件用 `Exit`。盘中保护单保留触价语义。移植严格或含等号的价格阈值时，保留原式的求值顺序和比较符，短跑前核对恰好触价和相邻一档的反例。只有信号的原文需要时可补可追溯的执行约定，列入适配。硬编码时间长度从毫秒周期换算。价格距离按原始 tick/pip 与典型价格或波动尺度转换，记录假设。
- 编译修复只动错误涉及的接口。查 `s.Ins.Symbol`、`Env.TimeStart/TimeStop/TFMSecs`、`orm/ormo` 订单类型、`float64` 的方向常量、`Amount/LegalCost/CostRate` 的单位和 `Short` 字段。若运行报错 `series too many`，先核实数学语义。当前值重复填充的表达式可用代数等价形式，依赖真实历史的才改成逐 bar 缓存。

## 跨品种与多周期

```go
OnDataSubs: func(j *strat.StratJob) []*strat.DataSub {
    return []*strat.DataSub{j.Feeds().Ref("ETH/USDT:USDT", "1h", 60)}
},
OnData: strat.RouteData(strat.DataHandlers{
    Main: func(j *strat.StratJob, _ *strat.DataEvent) {
        ref := j.Feeds().Env("ETH/USDT:USDT", "1h")
        if ref == nil || ref.TimeStop > j.Env.TimeStop ||
            ref.Close.Len() < 60 || j.Env.TimeStop-ref.TimeStop >= 3600000 {
            return
        }
        // Read ref.Close.Get(0) only after the freshness/visibility checks.
    },
}),
```

参考行情订阅只读，不创建用于下单的 job。若两腿在同一时间点收盘，用实际回调顺序和检查覆盖两腿对齐，不从当前主回调假定辅助事件已到达。对每腿需要交易时注册各自的交易 job。自定义流先注册 `orm.SeriesInfo`，再由 `strat.NewDataSub(info)` 声明、用 `job.Data(sub)` 取值。保留 `DataSeries.Values` 自定义字段和 NULL。依据真实可用时间过滤，不把发布值配回事件发生前。参考 `examples/fundingrate`、`examples/openinterest`、`examples/longshort`。辅助回调下单需核对 `engine.Of(job).ProcessRuntimeOrders()`（包 `strat/engine`）和主事件消费路径，优先在主回调作统一决策。

## 日内时段

`env.TimeStart` / `env.TimeStop` 为 bar 开闭时间戳。固定 UTC 时段用 `btime`，明确依据开盘还是闭合归日。开盘区间只能在完整区间关闭后使用：

```go
orb := kit.OpeningRange(job, 13*60+30, 30)
if orb.Applicable && orb.InPostRange && orb.BarCount == 6 &&
    job.Env.Close.Get(0) > orb.High {
    // 5m 示例。另用每 job 会话状态限制每日只进场一次。
}
```

`SessionRange`、`PrevDayOHLC`、`PrevNDaysStats` 提供已观察窗口，避免重建包含未来 bar 的日聚合。跨 DST 用 `time.LoadLocation` 及本地日历得到当天起止。固定 UTC 锚点不能代表跨 DST 的纽约自然时钟。可按本地日期建立 `kit.NewOpeningRangeTracker`。只在已覆盖完整 opening window 时开仓，明确节假日、缺 bar、跨夜、同根进出与期末强平。

## 下单、出场与组合

```go
err := job.Enter(strat.Long, strat.Tag("breakout"), strat.StopLoss(stopPrice), strat.Risk(0.005))
// 在相应退出回调或主回调按 tag / OrderID 定向减仓。
exitErr := job.Exit(strat.Tag("fade"), strat.EnterTag("breakout"), strat.Rate(0.5), strat.FilledOnly())
```

`Enter`/`Exit` 成功表示请求入队（下单只有选项式一种写法，如 `job.Enter(strat.Long, strat.Tag("x"), strat.Cost(1.5), strat.StopLoss(p))`；尺寸选项 Amount/Cost/Notional/Risk 至多一个）。使用 `OnOrderChange`、实际订单快照及订单 tag 识别成交/撤单。结合 `OnCheckExit`（返回 `[]strat.Opt` 退出选项，nil 保留订单）做自定义逐仓退出，`Orders().SetStopLoss(strat.Long, trig)` 更新保护。入场 `Stop`、`Limit` 可组成 stop-limit，`OCO` 控制同组挂单互斥，`TakeProfitLadder` 支持分级止盈。按单位区分 `Amount`、`Notional`、`Risk` 与价格距离。止损不保证按触发价成交。用 `Wallet().Equity()` 和 `Wallet().Available()` 做风险限制。仓位对象与撮合状态由运行时管理。

```go
OnBatchJobs: func(jobs []*strat.StratJob) {
    // 确认两腿都存在，当前收盘对齐，且各自行情与风险输入已就绪。
    // 键是 sid（job.Ins.ID），不是品种名。
    weights := map[int32]float64{}
    for _, j := range jobs {
        switch j.Ins.Symbol {
        case "BTC/USDT:USDT":
            weights[j.Ins.ID] = 0.25
        case "ETH/USDT:USDT":
            weights[j.Ins.ID] = -0.25
        }
    }
    result := strat.RebalanceBatchWeights(jobs, weights,
        strat.BatchRebalanceOpts{Tag: "hedge", MaxGrossExposure: 0.5, Leverage: 1})
    _ = result // 记录出错腿，后续按实际成交状态对账。
},
```

正负权重分别为多空名义敞口/权益。先减或平再增仓，可用 `InverseVolWeights` 生成波动率权重。组合候选从生效配置取得，先核对实际注册的交易 job。顶层 `pairs` 生效时，策略级 `pol.Pairs` 可为空。用缺一腿、两腿到齐和零信号短跑，区分同步门控错误与无交易条件。调仓与多腿成交无原子保证。显式处理缺腿、部分成交、敞口超限、限价撤单和失败补偿。动态品种看 `engine.UpdatePairs`（`strat/engine`），纯回测优先用可复现的 PIT universe。

跨截面排名/因子图用 `factor/runner.RegisterDefinition`、`RegisterPortfolioBuilder` 或 `RegisterFactor`。配对与篮子查 `factor/strategies/statarb` 的 `RegisterPairs`、`RegisterRollingPairs`、`RegisterBasketsParams`（首参 `runner.Default()`）和 `banstrats/examples/statarb/`。用 PIT 数据、滚动估计、同步报价与合适的 `weights` / `events` 执行账本。详情见 Banbot `doc/project/07_factor_engine.md` 与 `08_entry_opt_web_rpc.md`。先根据原逻辑选执行路径，再确认相应原始报告能支持审计和 UPI 计算。

研究侧的观察入口见 `opt/backtest_signals.go`、`opt/backtest_lifecycle.go` 和 `doc/project/08_entry_opt_web_rpc.md`。信号准入和模拟成交独立记录，可用订单 ID 关联。`engine.Of(job).LastBarEndMS()` 提供执行状态观察。回调内持续使用自己的 job 数据和时钟，参考环境与决策输入的时间记录见[因果检查](lookahead.md)。

## 按策略核对首笔

- ORB。把开盘区间构建、冻结、允许入场、清仓分成会话状态。开盘前验证上一会话的冻结区间无法触发入场，首个允许进场的 bar 必须对应本会话。试跑检查首笔的突破价、触发时刻和日内次数。源规则要求下一根收盘退出时，在最细候选周期核对关闭信号、实际准入与成交，查最短持仓拒绝。确需强制退出时仅在该已闭合、已到期的路径使用，并用前一根仍不可退出作反例。周期无法分辨开盘区间或清仓时刻时，在实验计划记录该周期限制。
- 均线。先确认交叉事件还是持续关系。用足够预热推进所有均线和过滤指标，再比较前一根与当前闭合值。抽查首笔、反手和反向退出。
- 多信号。列出各输入周期、单位、是否必需、缺数行为及其可见时刻。用对齐后的闭合数据更新缓存，保留原权重和阈值。抽查一笔通过及一笔被过滤的信号，记录各子信号决定。
- 截面。用当时可知的候选集合，在同一闭合时点打分和排序，明确缺币、并列和换仓规则。抽查首轮选择、实际下单腿和总敞口。同批决策记录共用的输入闭合时刻，逐腿证据从实际准入反馈取毫秒键。持有到终点的策略按[因果检查](lookahead.md)核验前缀中的入场和逐日权益。
- 同一收盘键出现第二笔准入时，短跑用订单 ID 关联各笔准入和成交。引擎准入时钟可能推进 1 ms。可见性记录保留原决策的输入闭合时点，同时以每笔实际准入毫秒关联信号，按实际成交时点复核价域。保留同批第二笔的独立对照。
- 数量与保护价。`Amount` 选项的显式数量可能原样进入时间序列撮合。提交前按本 run 冻结市场快照的步长向下取整，校验最小量、最小名义额和含费用及价格缓冲的可用保证金。 先按当前快照的实际结构验证标的与市场字段。显式运行时从冻结市场数据取精度，避免依赖全局交易所。首次实际入场短跑复算数量与报价档。短跑核对实际订单的入场、保护价、部分退出及残量。按比例退仓若集合求和导致前缀数量不稳定，用确定顺序按合约档计算显式数量，再核对目标减仓比例和残仓。
- 订单元数据。明确 `Info` 选项的字段类型和单位。若为保留价格或整数时钟精度而写入字符串，用对应字符串读取及显式解码，检查缺值、转换错误和非有限价格。以短跑把元数据、订单 ID 及保护生效价连起来，检查异常字段不会变成零价委托。
- 固定保护触价。先按原规则计算止盈止损，再冻结适配市场报价档的取整方向，记录理论价、提交价和实际生效价。按订单 ID、物理撮合 bar 与极值保留恰触成交及未触一档的成对证据，核对成交或仍存续及相应滑点。浮点网格测试可补充说明取整，实际账本未覆盖成对条件时须标注证据缺口。
- 定时退出。在允许紧邻截止入场的周期或参数组中，按订单 ID 连起实际进场成交、门槛毫秒、到期前仍持仓、到期请求准入及实际退出成交，验明请求时的真实持有时长低于引擎门槛。若冻结的到期规则要求绕过过滤，仅对同刻细周期保护撮合后的到期存续订单使用 `Force()`。实际入场时钟无法抵达该边界时，给出时钟下界。实际账本缺证据时，汇报覆盖缺口。
- 批量回调承担定时退出时，确认策略工厂绑定 `OnBatchJobs`（设置即启用主周期批量）。在最终编译产物的短跑中连起实际回调效果、到期请求与成交，核对由期末强平异常接管的仓位。改绑后复验有保护和无保护的同收盘键路径。
- 分批建仓与止盈。定仓所需的市场规则从本 run 冻结快照取得，短跑核对首单后剩余可用保证金和下一批准入。`TakeProfits` 各档 `ExitRate` 以原始仓位为分母，目标全退的两档各退一半时填写 `0.5` 和 `0.5`。比例会产生非整档数量时，按冻结的数量步长以整数档分配早期减仓，按源码规则处理不足一档并为末档保留合法余量。逐档核对实际成交、剩余仓位和计划全退时的数量守恒。
- 同品种双向清仓。在最后细周期撮合后读取仍存续的订单，用 `Exit` 逐单指定 `OrderID(id)` 和对应 `OnSide(side)`。短跑分别验证多空都存续及一腿已被旧保护平仓，按 ID 对齐退出请求与成交。
- 粗周期更新保护。短跑先[核对同刻撮合顺序](lookahead.md#同刻保护单)，用 `verify_fills.py RUN_DIR --primary PROBE_ID --fill-tf 1m` 抽查实际成交时刻的物理 1m 价域。若只有粗周期撮合支持该成交，查细粒度覆盖，启用适用的 `refine_tf: 1m` 后用相同冻结输入重跑 probe，保留前后成交对照。
- 保护首次激活或收紧时，短跑加入收盘已越过新价的一笔。按冻结源码的订单类型和语义处理：已满足收盘退出条件的，从当前闭合事件提交市价退出。需要保留固定限价的，核对原冻结价、挂单接受和挂单后首个可成交事件。保护可见性以实际生效时点为准。源规则按真实入场价计算保护距离时，逐单关联入场成交和保护生效价。
- 挂单到期。按实际订单类型核对短跑中的超时路径。时间序列回放的纯 stop 入场需单独验证 `StopBars`。发现自动到期未生效时，按源时钟在当根撮合后定向撤销尚未成交的订单，再按规则刷新。保留按订单 ID 对齐的准入、到期撤销、同根已成交对照和后续不再成交的证据。
- 保护状态。`Orders().List` 返回观测快照。更新保护走运行时支持的委托接口，或在引擎提供真实订单的回调中处理。短跑对照变更后的实际生效价，分批退出后仍须能关联原入场及其已冻结的风险尺度。
