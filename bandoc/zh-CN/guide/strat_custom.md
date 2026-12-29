---
title: "自定义策略"
---

您可通过我们的[示例策略项目](https://github.com/banbox/banstrats)快速熟悉和使用，当然您可能有自己的交易策略需要测试，此页面帮助您理解如何实现自定义策略。

## 概述
要开始一个新策略，只需两步。

首先实现一个`func Demo1(pol *config.RunPolicyConfig) *strat.TradeStrat`的策略函数。

其次，您只需在当前go package的`init`函数中注册此策略即可。

下面我们看看在策略函数中应该如何实现我们的自定义逻辑。

:::tip[用你的 AI 客户端开发]
Claude Code、Codex、Cursor 等 AI 客户端可以直接在你的项目上编写和验证策略。在策略项目目录执行 `./bot mcp install --client claude-code --datadir /path/to/research-data --skills --apply --lang cn`（Codex 用 `--client codex`）：它通过 MCP 把客户端接到 banbot 的研究工具，并安装随 banbot 发布的工作流 skills。客户端可调用 `get_strategy_research_guide` 获取研究步骤。见 [MCP 服务](../advanced/mcp.md)。

也可以使用我们的[在线 AI 助手](https://www.banbot.site/zh-CN/backtest/new){target="_self"}。

AI 依然会犯错，您必须检查并理解它写出的策略代码，否则后续回测和实盘没有意义。
:::

:::tip[统计套利与截面策略]
时序策略也可复用引擎无关的原语：`github.com/banbox/banbot/factor/stat` 中的 `NewRollingSpread`/`NewBandTrader`（配对价差 z-score 与入场/离场/止损滞回）。全市场截面和配对策略的最短入口见[多因子与截面策略](./factor.md)。
:::

## 稳定的 import 集合 {#sdk_imports}

策略项目只应依赖下面这些包；它们的导出名称由 `internal/archtest` 的 `TestSDKImportSetSurface` 固定（快照 `internal/sdkset/sdk_import_set.txt`），变更必须是有意的，并同步更新[策略 API 迁移](./strat_api_migration.md)。

要自动同步白名单，请读取机器可读导出而不是手抄此表：`banbot tool sdk-imports --json` 输出 `{"version":1,"data":{"schema_version":1,"module":"github.com/banbox/banbot","packages":[...]}}`（`--json` 为标准信封；不带时每个包打印一行）。每个包有 `import_path` 与 `mode`：`package`（整个导出面稳定，`symbols` 列出 `{kind, name}`，kind 为 `func`、`type`、`const`、`var` 或 `method`，method 的名字为 `Type.Method`）、`symbols`（只有 `names` 里的顶层名及所列类型的方法稳定，如 `factor/portfolio`：`PortfolioSpec`、`TargetPortfolio` 等；`symbols` 给出完整列表）、或 `module`（由 `go.mod` 固定的其他模块）。数据模型包（`orm`、`orm/ormo`、`orm/fin`、`orm/catalog`）同样是 `symbols` 模式：只列出策略会用到的类型、常量与少数函数，存储、目录、会话类型不在其中。导出与守卫使用同一份定义，不会漂移；只有形状变化时 `schema_version` 才会变。

| 包 | 用途 |
| --- | --- |
| `github.com/banbox/banbot/strat` | 时序策略：`TradeStrat`、`Spec`、`Handlers`、`StratJob`、`DataEvent`、下单选项、`AddStratGroup`、批量目标权重调仓 `RebalanceBatchWeights` / `InverseVolWeights` |
| `github.com/banbox/banbot/strat/kit` | 时序策略的任务与会话辅助 |
| `github.com/banbox/banbot/config` | 仅 `RunPolicyConfig`（策略函数的参数） |
| `github.com/banbox/banbot/core` | 按符号限定：超参分布 `PNorm`、`PNormF`、`PUniform`（`pol.Def/DefInt` 的第三个参数）及其类型 `Param`；下单词汇常量 `OdDirtShort/OdDirtBoth/OdDirtLong`（`ExitReq.Dirt` 等 int 方向，与 `strat.Short/Both/Long` 同值）、`OrderTypeEmpty/Market/Limit/LimitMaker`（`strat.OrderType(t)` 的参数）与 `IsLimitOrder`、`AmtDust`；纯函数 `SplitSymbol`。`core` 的进程状态与其余名字不在其中 |
| `github.com/banbox/banbot/market/calendar` | 时段与日历辅助：`NamedSession`、`InUTCWindow`、`IsNearSessionEnd` 等，及 `Calendar`（`s.Facts().Cal()` 的返回类型） |
| `github.com/banbox/banbot/cli` | 仅 `RunCmd`（`main.go` 入口） |
| `github.com/banbox/banbot/factor/core` | 因子图与会话（别名 `fcore`） |
| `github.com/banbox/banbot/factor/runner` | 因子定义与运行 API（按符号限定）：`Default()`、`Registry`、`Params`、`Config`、`Run`/`RunMany`、`WriteRunArtifact`、注册函数与结果类型；实盘装配（`NewLive`、纸面/账户 sink、`NewOrmFin`/`NewStorageFin`、`LoadStorageMembership`）不在其中。`Config.Files` 只能由宿主设置；`Run`/`RunMany`/`WriteRunArtifact` 的文件路径限定在数据目录内 |
| `github.com/banbox/banbot/factor/stat` | 价差、滞回带等引擎无关的统计原语 |
| `github.com/banbox/banbot/factor/research` | 仅 `ComboSpec`、`Equal`（自定义因子定义的返回值）与 `PortfolioDefinition`（自定义组合构造器 `runner.PortfolioBuilder` 的入参）；研究流水线的其余类型不在其中 |
| `github.com/banbox/banbot/factor/portfolio` | 仅自定义组合构造器的契约：`PortfolioSpec`、`FrozenBudget`、`PortfolioMode`（`Full`/`Patch`）、`Diagnostic`、`TargetPortfolio`、`NewTargetPortfolio`；组合策略引擎（`PortfolioPolicy`、分配器、止损、`SelectPortfolio` 等）不在其中 |
| `github.com/banbox/banbot/factor/strategies/statarb` | 配对、篮子、残差统计套利的注册函数（别名 `fstatarb`），首参传 `runner.Default()` |
| `github.com/banbox/banta`、`github.com/banbox/banta/tav` | 技术指标库（独立模块，版本随 `go.mod` 锁定） |
| `gonum.org/v1/gonum/floats`、`gonum.org/v1/gonum/floats/scalar`、`gonum.org/v1/gonum/mat`、`gonum.org/v1/gonum/mathext`、`gonum.org/v1/gonum/stat`、`gonum.org/v1/gonum/stat/distuv` | 数值计算库 gonum 的这几个纯计算子包（`module` 模式，版本随 `go.mod` 锁定）；两半可达性守卫都遍历它们，未发现可达的禁止项。gonum 的其他子包（`graph`、`lapack`、`blas`、`spatial`、`unit` 等）不在稳定集合，宿主按白名单拒绝 |
| `gonum.org/v1/gonum/optimize` | 按符号限定：优化器、线搜索、收敛判据及其类型与常量（`Minimize`、`Problem`、`Settings`、`Result`、`NelderMead`、`BFGS`、`LBFGS`、`CmaEsChol`、`Recorder` ……）；`Printer` / `NewPrinter` 不在其中（其 `Writer` 字段持有进程标准输出的写句柄），需要过程记录时自行实现 `optimize.Recorder` |
| `github.com/banbox/banexg/log`、`go.uber.org/zap` | 按符号限定的日志：`log.Debug/Info/Warn/Error(msg, zap.String(...)…)`、`log.With/Ctx`，与引擎同一套输出和级别；`zap` 只放行字段构造函数与 `Field`；`log.Setup`/`ReplaceGlobals`/`SetLevel`/`NewOutCapture`、`zap.Config`/`zap.Open`/`zap.ReplaceGlobals` 不在其中（独立模块，版本随 `go.mod` 锁定） |
| `github.com/banbox/banexg` | 按符号限定：行情与订单词汇的数据类型（`Kline`、`PairTFKline`、`Trade`、`Ticker`、`OrderBook`、`Order`、`Position`、`Market`、`Fee`、`Balances` ……）、`NewOrderBook`/`NewQuoteBook` 和常量族（`OdType*`、`OdSide*`、`OdStatus*`、`PosSide*`、`PosMode*`、`Margin*`、`Market*`、`TimeInForce*`、`PrecMode*`）；交易所句柄与构造函数（`Venue`、`Exchange`、`bex.New`、`exchanges/*`）、网络与 I/O 以及可变包级映射（`DefReqHeaders` 等）不在其中 |
| `github.com/banbox/banexg/errs` | 按符号限定：`*errs.Error`（`Enter/Exit` 的返回值）、`New*`、`CallStack` 与 `Code*` 常量；可变的 `PrintErr`、`UpdateErrNames` 不在其中 |
| `github.com/banbox/banbot/orm` | 按符号限定的数据模型：`Instrument`（`s.Ins`）、`DataSeries`、`SeriesInfo`、`NewSeriesInfo`、`RegisterAggRule` 及常量族（`SeriesSource*`、`Field*`、`Kind*` 等） |
| `github.com/banbox/banbot/orm/ormo` | 按符号限定：`InOutOrder`（订单回调参数）、`ExitTrigger`、`InOutStatus*`、`OdInfo*` 等；`OrderState`、`Queries` 等存储类型不在其中 |
| `github.com/banbox/banbot/orm/fin` | 按符号限定：`FinView` 等财报行视图与 `Fin*` 常量；存储类型不在其中 |
| `github.com/banbox/banbot/orm/catalog` | 仅 `OptionChainQuery`、`OptionContract`；`Catalog` 及其存储不在其中，跨品种引用用 `s.Feeds().Ref` |

`factor/research.PortfolioDefinition` 只含值类型（组合策略配置树、`json.RawMessage`），守卫未发现可达的禁止项，因此与 `factor/portfolio` 的构造器契约一同放行；组合策略引擎（`factor/portfolio` 的其余部分）与研究流水线是引擎内部实现。

其余包（`biz`、`execution`、`runtime`、`opt`、`strat/engine` ……）是引擎内部实现，没有兼容承诺；用到它们的策略在升级时需要自行适配。`strat/engine` 是运行策略的引擎（`State`、`engine.Of(job)`），不是作者接口；作者可用的调仓辅助 `RebalanceBatchWeights` / `InverseVolWeights` 在 `strat` 里。

策略之外的扩展点同样落在稳定集合之外：[自定义命令](../advanced/custom_cmd.md)（`cli.NewApp`、Cobra）、[自定义数据源与时序写入](./custom_data.md)（`data/source`、`orm/series`、`orm/catalog.Catalog`）、[品种池产出器](./universe.md)（`goods`）和[规则 profile 叠加](./trading_rules.md)（`market/rule/profile`）。它们用于自己编译和运行的项目，没有兼容承诺；按白名单检查导入的宿主会拒绝它们。

### 信任边界与宿主检查 {#sdk_trust}

编译进引擎的 Go 策略与引擎**同进程运行**，没有沙箱。稳定集合划定的边界是：只允许稳定集合的包和符号时，策略代码通过这些符号**能取得什么值**。这一点由 `internal/archtest` 的可达性守卫（`TestSDKReachabilityDenyList`、`TestSDKStableSurfaceDoesNotTouchDeniedPackages`）强制：它用 go/types 从稳定集合的每个符号出发，沿结果类型、导出字段、导出方法与回调参数求不动点，一旦触到按类型身份列出的禁止项就失败。禁止项包括交易所句柄与凭据（`banexg.Venue`/`Exchange`/`Account`/`Credential`）、完整配置（`config.Config` 及账户、数据库、邮件、LLM 等配置块）、存储与数据库句柄（`orm/storage`、`qdbx`、`sqlitex`、pgx、`sql.DB`）、执行中心/账本/账户写入者（`execution/*`、`rtenv`）、进程根与终止开关、`os.Root`/`os.File`，以及引擎专用能力令牌 `strathooks.Token`；有理由的例外写在 `sdk_reach_allowlist.txt`。

引擎入口和注册表管理不在稳定集合：`strat.Kernel`/`JobEngine`、`UnregisterStrategy`、`ReplaceStrategy`、`RegisterStrategyResolver`/`StrategyResolver`，以及 `NewJob`、`NewPlanJob`、`NewDataHub`、`InvokeFactory`、`LookupFactory`、`PrepareStratPolicy`、`CloneTradeStrat`、`SnapshotStrategyFactories`、`CheckCustomExits`、`CheckJobInOutNum`、`GetJobInOutNum`、`Collect*Subs`（`internal/sdkset.EngineOnly`）。`strat` 因此以 `symbols` 模式导出（名单见 `tool sdk-imports --json`）。其中改动注册表的三个入口还需要只有本模块能铸造的令牌：令牌类型在 `internal/` 包中，带不可导出字段，零值与 `struct{}{}` 都会被拒绝（panic，与策略自己的 panic 走同一条隔离路径：工厂里是该策略的参数错误，运行中是该运行的 goroutine 故障）。`strat.RegisterStrategy`（在 `init` 中注册）是作者接口，但重名（内置策略、分组成员或其他策略）会直接 panic，不会覆盖；替换只有引擎（`engine.ReplaceStrategy`）能做。`TradeStrat` 不再导出运行配置；策略读取资金用 `GetStakeAmount`、`Wallet()`，读取策略参数用 `Params`。因子 `Run`/`RunMany`/`WriteRunArtifact` 的归档与产物路径由宿主给定的数据目录根限定：所有文件操作都经 `os.Root` 句柄完成（拒绝 `..`、目录外绝对路径和指向目录外的符号链接，检查之后目录被换成链接也会失败），不是先解析再打开。

边界**不是**沙箱，只在宿主同时做下列检查时成立。判定规则是白名单：**稳定集合（`tool sdk-imports --json`）之外的一切导入都禁止**，下面的清单只是示例，不是穷举：

- 导入检查：策略源码只能导入标准库中宿主认可的部分、稳定集合、`banta`、`tool sdk-imports` 列出的 `banexg`/`log`/`zap` 符号和作者自己的包。标准库中必须禁止的包括：`unsafe`、`reflect`、`os`（文件与环境）、`os/exec`、`os/signal`、`os/user`、`syscall`、`plugin`、`net` 及其所有子包（`net/http`、`net/rpc`、`net/smtp`……）、`runtime`（`Goexit` 等）、`runtime/debug`、`runtime/pprof`、`runtime/cgo`、`debug/*`、`database/sql`、`io/ioutil`、`path/filepath`（`Walk` 读文件系统）、`expvar`、`flag`、`log/slog` 与标准库 `log`（可替换全局输出）、`go/*`、`testing`；第三方模块一律禁止，除非在稳定集合中；
- 按符号放行：`symbols` 模式的包（含 `strat`、`orm`、`orm/ormo`、`orm/fin`、`orm/catalog`、`factor/runner`、`banexg`、`banexg/errs`、`banexg/log`、`go.uber.org/zap` 等）只放行 `names` 里的符号，不要放行整个包；
- 编译指令与语言逃逸：禁止 `import "C"`（cgo）、`//go:linkname`、除 `//go:embed` 外的编译指令、汇编文件（`.s`）与构建期外部代码生成；`unsafe` 与 `reflect` 同样适用于包装它们的第三方包；
- 在独立进程、容器或用户隔离中运行不受信任的策略：令牌与类型约束挡不住有意绕过的同进程代码，内存、CPU、文件与网络配额也只能由操作系统施加。

`banexg` 现在按符号限定：作者拿不到交易所构造函数、网络客户端和可变包级映射。仍然成立的是，策略代码与引擎同进程，宿主必须靠上面的导入检查而不是类型来拦住 `net`、`os` 与 `reflect`。

## 策略命名
推荐的命名格式是`文件夹:策略名称`。您可能会有很多不同类别的交易策略，为方便长期维护，建议您将类似的策略放在同一个文件夹中。深度不限。

比如：
```text
root
 |-org
 |  |-ma
 |  |  |-demo.go
 |  |  |-trend.go
 | grid
 |  |-inv.go
 |-main.go
```
上面有`ma`和`grid`两个有效的策略组，您也可以在`ma`中继续创建子文件夹管理策略。然后您可在`ma`的任意go文件中注册策略：
```go
func init() {
	// 注册策略到banbot中，后续在配置文件中使用ma:demo即可引用此策略
	// `init`函数是go中的特殊函数，会在当前包被导入时立刻执行
	strat.AddStratGroup("ma", map[string]strat.FuncMakeStrat{
		"demo": Demo,
	})
}
```
注意，所有策略组都需要在根目录的`main.go`中注册：
```go
import (
	"github.com/banbox/banbot/cli"
	_ "github.com/banbox/banstrats/org/ma"
	_ "github.com/banbox/banstrats/grid"
)
```

## RunPolicyConfig参数 

策略函数的参数`pol`是yaml配置文件中`run_policy`列表中的一项。  
您可通过`atrLen := pol.Param("atrLen", 9)`获取从配置文件传入的参数，以便针对不同品种使用不同的参数。  
您也可使用`atrLen := pol.Def("atrLen", 9, core.PNorm(7, 20))`定义一个超参数，回测时和`pol.Param`作用完全一样，但当切换到超参数调优模式时，`atrLen`的值将使用默认值为均值，上下限为`(7, 20)`的正太分布随机生成。  
您也可以将`core.PNorm`替换为`core.PNormF`，指定另外的均值和倍率。
同样，您也可以使用`core.PUniform`指定一个均匀线性分布的超参数。  

下面是几种完整的代码示例：
```go
func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    atrLen := pol.Param("atrLen", 9)
    atrLen1 := pol.Def("atrLen1", 9, core.PNorm(3, 20))
    atrLen2 := pol.Def("atrLen2", 9, core.PNormF(3, 20, 12, 1))
    atrLen3 := pol.Def("atrLen3", 9, core.PUniform(3, 20))
    return &strat.TradeStrat{
        Spec: strat.Spec{
            WarmupNum: max(int(atrLen), int(atrLen1), int(atrLen2), int(atrLen3)),
        },
    }
}
```
您可在yml中设置对应的策略参数，会覆盖上面的默认值：
```yaml
run_policy:
  - name: demo:demo
    params:
      atrLen: 9
      atrLen1: 10
      atrLen2: 11
      atrLen3: 12
    other1: value1
    other2: 123
    other3: 1.23
```

:::caution[提示]
yaml配置`run_policy`中的每一项对应一次对策略函数的调用，生成一个特定参数的策略。  
同一个策略可以在多个`run_policy`项中出现，即同一个策略函数可能会执行多次。
策略函数返回的`*strat.TradeStrat`会应用到多个品种上，对应多个`*strat.StratJob`。
所以任何单个品种相关的变量都不要保存在策略函数内，而应当通过`*strat.StratJob.More`保存。  
`TradeStrat`及其闭包由该策略的所有品种、账户共享，在闭包中保存的计数、标志位会被不同品种互相覆盖。  
策略函数中的变量应保持不被修改。否则会导致意外的状态。
:::

### 参数校验 {#require}

构造函数中可用`pol.Require(cond, msg)`或`pol.Requiref(cond, format, args...)`校验参数。条件不满足时该策略构造失败，并作为配置错误（BadConfig）报告，而不是被当作运行时崩溃；真正的运行时错误（如空指针）不会被改写为配置错误。
```go
func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    fast := pol.DefInt("fast", 10, core.PNorm(5, 30))
    slow := pol.DefInt("slow", 30, core.PNorm(20, 100))
    pol.Require(fast < slow, "require fast < slow")
    return &strat.TradeStrat{
    	Spec: strat.Spec{
    		WarmupNum: slow * 3,
    	},
    }
}
```

## strat.TradeStrat 策略对象

`TradeStrat`由声明式的`Spec`（配置，可序列化）和`Handlers`（回调）两部分组成。`OnData`是单一数据入口，接收主/辅周期K线、自定义与派生序列、逐笔、盘口和实时K线；`OnBar`是主周期K线的语法糖，两者可同时设置（主周期事件交给`OnBar`，其余进`OnData`）。

下面是 `TradeStrat` 常用的公开字段（省略其他配置字段）：
```go
type TradeStrat struct {
	Spec     // 声明式配置：可序列化、无函数、无 interface{}
	Handlers // 回调
	Policy *config.RunPolicyConfig // 运行时配置
}

type Spec struct {
	Name          string // 策略名称，无需设置，会自动设置为注册时的名称
	Version       int    // 策略版本号
	WarmupNum     int    // K线预热的长度
	OdBarMax      int    // 回测查找未完成持仓最多向前模拟的bar数，默认500；run_policy.order_bar_max优先
	MinTfScore    float64 // 最小时间周期质量，默认0.75
	DrawDownExit  bool    // 是否启用回撤止损（即跟踪止损）
	HedgeOff      bool    // 关闭合约双向持仓
	StakeRate     float64 // 相对基础金额开单倍率
	SignalMaxDelaySecs int32 // 信号推送：此策略信号的最大跟单延迟（秒），0 用 signal_push.max_delay_secs；单个订单可用 strat.Info("max_delay_secs", …) 覆盖
	StopLoss      float64 // 此策略所有订单的默认止损，相对入场价的比率（不带杠杆）；单笔选项优先
	TakeProfit    float64 // 默认止盈，相对入场价的比率；单笔选项优先
	LocalStopLoss bool    // 止损改为本地监控，不预挂交易所条件单
	LocalTakeProfit bool  // 止盈同理
	StopEnterBars int     // 限价单如果超过给定K线仍未入场则取消
	OrderOnRotation string // 品种被轮换移出后的旧任务：open表示有订单时仍允许继续开单；平仓与否见pairmgr.pos_on_rotation
	EachMaxLong   int      // 单个品种最大同时开多数量，默认0不限制
	EachMaxShort  int      // 单个品种最大同时开空数量，默认0不限制
	TimeFrames    string   // 逗号分隔的运行周期，RunTimeFrames 为空时使用
	RunTimeFrames []Timeframe // 允许运行的时间周期，不提供时使用当前 Runtime 配置快照中的默认周期
	RefineTF      Refine   // 策略默认的订单撮合周期：strat.RefineTo("5m")、RefineSplit(12)、RefineRange(3, 6)；run_policy.refine_tf显式配置时优先
	Outputs       []string // 策略输出的文本文件内容，每个字符串是一行
}

type Handlers struct {
	OnDataSubs          func(s *StratJob) []*DataSub // 订阅：其他周期/品种 s.Feeds().Ref(sym, tf, warmup...)、websocket 推送 s.Feeds().Ws(strat.WsTrade|WsDepth|WsKline, pair)、自定义/派生序列
	OnData              func(s *StratJob, ev *DataEvent) // 单一数据入口：主/辅周期K线、自定义/派生序列、逐笔、盘口、实时K线，ev.Role区分
	OnBar               func(s *StratJob)                // 主周期K线的语法糖；设置后主周期事件交给它，其余事件仍进OnData
	OnSymbols           func(items []string) []string
	OnPostApi           FnOnPostApi // func(caller *ApiCaller, msg, jobs) error：caller 只有 User 与 Roles，不含 API 令牌
	OnStartUp           func(s *StratJob)            // 启动时回调。初次执行前调用
	OnBatchJobs         func(jobs []*StratJob)                              // 当前时间所有标的job，用于批量开单/平仓
	OnBatchInfos        func(tf string, jobs map[int32]*JobEnv)             // 当前时间所有info标的job，用于批量处理（其中的开平仓不会自动提交）
	OnCheckExit         func(s *StratJob, od *ormo.InOutOrder) []Opt        // 自定义订单退出逻辑
	OnOrderChange       func(s *StratJob, od *ormo.InOutOrder, chgType int) // 订单更新回调
	OnEvent             func(s *StratJob, evt *Event)                       // 交易日/时段/除权/换月/停复牌/拒单事件
	GetDrawDownExitRate CalcDDExitRate                                      // 计算跟踪止盈回撤退出的比率
	PickTimeFrame       PickTimeFrameFunc                                   // 为指定币选择适合的交易周期
	OnShutDown          func(s *StratJob)                                   // 每个策略任务停止时回调
}
```

:::tip[并发约定]
同一个`StratJob`的所有回调在同一goroutine内串行执行；不同品种的任务可并行（`ParallelOnBar`）。`TradeStrat`及其闭包由所有任务共享，只读；逐品种状态放在`StratJob.More`。`OnData`收到的K线类`*DataEvent`归任务所有并被复用，仅在回调内有效。实盘WS推送（逐笔/盘口/实时K线）在数据goroutine上投递，与该任务的bar回调并发，推送与bar回调共同访问的状态须自行加锁（见`examples/ws_flow.go`）。策略自己起的 goroutine 要自行 `recover`：引擎捕获不到其中的 panic，会使整个进程退出；开发端默认在服务进程内回测，若要让这类错误只失败当前回测，启动前设置环境变量 `BANBOT_BACKTEST_EXECUTOR=subprocess`（每个回测多约零点几秒启动时间）。
:::

:::tip[tip]
`MinTfScore`是针对每个品种在指定周期k线通过价格变动、bar实体占比等计算的分数，用于淘汰变动太小，波动不足的交易对；或计算交易对的最佳周期。阈值默认取0.75，小于此阈值的品种将会被过滤，如需禁用，可设为非零较小值0.0001
:::

## 简单策略示例

新策略使用统一回调，下面是可直接注册为 `data:demo` 的完整示例。`OnData` 与 `OnBar` 可同时设置：主周期事件交给 `OnBar`，其余事件进入 `OnData`。辅助或自定义事件请用 RouteData 分流。

```go
package dataexample

import (
    "github.com/banbox/banbot/config"
    "github.com/banbox/banbot/strat"
    ta "github.com/banbox/banta"
)

func init() { strat.RegisterStrategy("data:demo", Demo) }

func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    return &strat.TradeStrat{
        Spec: strat.Spec{
            WarmupNum: 100,
        },
        Handlers: strat.Handlers{
            OnData: strat.RouteData(strat.DataHandlers{
                Main: func(s *strat.StratJob, data *strat.DataEvent) {
                    fast, slow := ta.SMA(s.Env.Close, 5), ta.SMA(s.Env.Close, 20)
                    cross := ta.Cross(fast, slow)
                    if s.IsWarmUp() { return }
                    if cross == 1 {
                        _ = s.Enter(strat.Long, strat.Tag("cross_up"))
                    } else if cross == -1 {
                        _ = s.Exit(strat.Tag("cross_down"))
                    }
                },
            }),
        },
    }
}
```


```go
package ma

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

func init() {
	// 注册策略到banbot中，后续在配置文件中使用ma:demo即可引用此策略
	// `init`函数是go中的特殊函数，会在当前包被导入时立刻执行
	strat.AddStratGroup("ma", map[string]strat.FuncMakeStrat{
		"demo": Demo,
	})
}

func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
	smlLen := int(pol.Def("smlLen", 5, core.PNorm(3, 10)))
	bigLen := int(pol.Def("bigLen", 20, core.PNorm(10, 40)))
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 100,
		},
		Handlers: strat.Handlers{
			OnBar: func(s *strat.StratJob) {
				e := s.Env
				ma5 := ta.SMA(e.Close, smlLen)
				ma20 := ta.SMA(e.Close, bigLen)
				maCrx := ta.Cross(ma5, ma20)

				if maCrx == 1 {
					s.Enter(strat.Long, strat.Tag("open"))
				} else if maCrx == -1 {
					s.Exit(strat.Tag("exit"))
				}
			},
		},
	}
}
```
> 您可在任意回调函数中使用指标，但注意，**所有指标都必须先在主周期 `OnData` 处理器中无条件调用一遍**；否则指标计算会出现错误。

## 技术指标库banta
banbot使用高性能指标库[banta](https://github.com/banbox/banta)，它会对每个bar的指标计算状态进行缓存，这是banbot高性能的关键，指标与调用签名请查阅 [banta 上游仓库](https://github.com/banbox/banta)及 [Go API](https://pkg.go.dev/github.com/banbox/banta)。

`banta.BarEnv` 和 `banta.Series`是banta中的两个关键结构体。

`banta.BarEnv`是某个技术指标的运行环境，其中存储了品种、时间周期等信息。
一个策略任务至少会需要一个`banta.BarEnv`，如果通过`OnDataSubs`订阅了其他品种或时间周期，则需要多个运行环境。
在同一个 Runtime 中，相同品种（sid）和周期可共享 BarEnv；不同 Runtime 的环境相互独立。

`banta.BarEnv`中内置了几个原始的`Series`，即：`Open`,`High`,`Low`,`Close`,`Volume`，分别保存了开盘价、最高价、最低价、收盘价、成交量的序列信息。

`Series`是`banta`中用于存储序列化数据的特殊结构体。`banta`中的所有技术指标函数，都是接收一个或多个`Series`，经过运算后，返回一个`Series`。

当前可用指标还包括：`VWMA/VWAP`、`DEMA/T3/TEMA/MAMA/SSF/SWMA/TRIMA/VIDYA/ZLMA`、`DMI/ADX/AROONOSC/DX/SAR/PSAR/Ichimoku/KST`、`StochF/STOCHF/ULTOSC/Fisher/ROCR/TRIX/TSI/DPO/MOM/WilliamsPercent`、`Squeeze/NATR/Supertrend/Donchian/KeltnerChannel/PMAX`、`CMF/ADL/ADOSC/EFI/OBV/VPCI/MFI`、`LinReg/Slope/Correlation/LINEARREG_ANGLE`、`PivotHigh/PivotLow` 和 `CDL*` K线形态。多返回值函数按当前依赖版本的 Go API 顺序接收。

您可通过`Series.Get(0)`获取某个序列的最新值，比如`e.Close.Get(0)`获取最新收盘价；
也可通过`Series.Range(0,5)`获取某个序列最近的5个值，返回至多 5 个值的 `[]float64` 切片；历史不足时更短。

当在同一个bar时间执行多次重复的计算时（如实盘多个账号运行同一批策略），`Series`会自动使用缓存的结果，避免重复计算。

对于布林带指标`banta.BBANDS`这样返回`upper/mid/lower`三个部分的指标，您需要通过以下方式提取为3个序列对象：
```go
    upper, mid, lower := ta.BBANDS(e.Close, 10, 2, 2)
```
然后您可对`upper/mid/lower`分别执行`Get(i)`来获取值。

:::tip[指标运行提示]
`banta`是事件驱动的技术指标库。`OnBar`函数会对每一个K线执行一次，也就是说每次调用技术指标只会更新一个最新的值到`Series`中。
而非`ta-lib`那样向量化计算，一次性计算历史所有序列。

`Series`保存了每次指标计算的最新状态，收到新的K线时，会从上次计算状态快速计算，无需重复计算序列的所有数据。

比如`banta.EMA`计算时需要上一个均线值，`ta-lib`向量指标库需要给定整列的历史数据从头计算，而`banta`会从上次缓存的值只计算一次即可。
:::
## 自定义指标

您可以简单快速地实现您的自定义指标逻辑，以`Highest`为例：
```go showLineNumbers {1}
func Highest(obj *ta.Series, period int) *ta.Series {
	res := obj.To("_hh", period)
	if res.Cached() {
		return res
	}
	if obj.Len() < period {
		return res.Append(math.NaN())
	}
	resVal := slices.Max(obj.Range(0, period))
	return res.Append(resVal)
}
```
如上是一个简单的指定周期内最高值的技术指标，所有技术指标的前4行几乎都类似，从`obj`派生得到一个`Series`对象用于保存结果。
其中的`_hh`和`period`参数这里是用作哈希。

实际上`Series`有一个成员属性：
```go
Subs  map[string]map[int]*ta.Series
```
它保存了从该`Series`派生的所有`Series`，本质上策略中所有的`Series`都是由最初的`Open/High/Low/Close/Volume`派生出来的。

由于指标函数每次调用只更新一个值，所以在6-8行长度不足时，直接返回nan。第9行是此指标的关键，计算最近n个序列的最大值返回。

## 更复杂的自定义指标

您的自定义指标可能有时候需要缓存更多的中间状态信息，这时候您可以自定义结构体，然后将其保存在`Series.More`中。
```go showLineNumbers {1}
type sumState struct {
	sumVal float64
	addLen int
}

func Sum(obj *ta.Series, period int) *ta.Series {
	res := obj.To("_sum", period)
	if res.Cached() {
		return res
	}
	sta, _ := res.More.(*sumState)
	if sta == nil {
		sta = &sumState{}
		res.More = sta
	}
	curVal := obj.Get(0)
	if math.IsNaN(curVal) {
		// 输入值无效，重置，重新开始累计
		curVal = 0
		sta.sumVal = 0
		sta.addLen = 0
	} else {
		if sta.addLen < period {
			sta.sumVal += curVal
			sta.addLen += 1
		} else {
			oldVal := obj.Get(period)
			if math.IsNaN(oldVal) {
				sta.sumVal = 0
				sta.addLen = 0
			} else {
				sta.sumVal += curVal - oldVal
			}
		}
	}
	if sta.addLen < period {
		return res.Append(math.NaN())
	}
	return res.Append(sta.sumVal)
}
```
上面是一个计算最近n个周期的序列和的指标。其中的11~39行其实可以用下面的一行替换，但上面缓存上一次计算结果的做法，比下面的两次循环效率明显更高。
```go
    // gonum.org/v1/gonum/floats
    return res.Append(floats.Sum(obj.Range(0, period)))
```
## 策略预热  

大多数指标都有一个不稳定的启动期，在此期间它们要么不可用（NaN），要么计算不正确。这可能会导致不一致，因为 banbot 不知道这个不稳定期应该有多长。
为了解决这个问题，可以为策略设置`WarmupNum`属性。这应该设置为策略计算稳定指标所需的最大K线数量。

对于额外订阅的其他品种或周期，在`OnDataSubs`的返回值中用`s.Feeds().Ref`声明：
```go
    OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
        return []*strat.DataSub{
            s.Feeds().Ref("_cur_", "1h", 30),
        }
    },
```
上面即额外订阅了当前品种的`1h`周期的K线，预热数量是30.

## 使用其他周期/品种K线 {#info_bar}

您的策略可能不仅仅需要单个品种单个周期，有时候可能需要其他周期K线，或其他品种的K线，您可通过`OnDataSubs`订阅，在`OnData`中以`ev.Role == strat.DataRoleInfo`接收。
```go
package ma

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

type Demo2Sta struct {
	bigDirt int
}

func Demo2(pol *config.RunPolicyConfig) *strat.TradeStrat {
	smlLen := int(pol.Def("smlLen", 5, core.PNorm(3, 10)))
	bigLen := int(pol.Def("bigLen", 20, core.PNorm(10, 40)))
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 100,
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{
					s.Feeds().Ref("_cur_", "1h", 30),
				}
			},
			OnStartUp: func(s *strat.StratJob) {
				s.More = &Demo2Sta{}
			},
			OnData: func(s *strat.StratJob, ev *strat.DataEvent) {
				if ev.Role != strat.DataRoleInfo {
					return
				}
				e := ev.Env
				m, _ := s.More.(*Demo2Sta)
				ma5 := ta.SMA(e.Close, smlLen)
				ma20 := ta.SMA(e.Close, bigLen)
				m.bigDirt = ta.Cross(ma5, ma20)
			},
			OnBar: func(s *strat.StratJob) {
				e := s.Env
				m, _ := s.More.(*Demo2Sta)
				ma5 := ta.SMA(e.Close, smlLen)
				ma20 := ta.SMA(e.Close, bigLen)
				maCrx := ta.Cross(ma5, ma20)

				if maCrx == 1 && m.bigDirt > 0 {
					s.Enter(strat.Long, strat.Tag("open"))
				} else if maCrx == -1 {
					s.Exit(strat.Tag("exit"))
				}
			},
		},
	}
}
```
如上是一个大小周期结合的均线交叉策略，当大周期短均线位于长均线上方，且小周期短均线上穿长均线时，才入场。

此策略可在yml配置中指定运行在`5m`小周期，同时策略内部指定了订阅`1h`大周期的数据。`Ref`中`_cur_`（或空字符串）表示当前品种，如需要其他品种，可硬编码替换此处的值。品种可写成 `label@symbol` 指定市场；不指定时先在当前品种所属市场中解析，再在运行实例的其他市场中查找（同名歧义会报错并要求写标签）。找不到的品种，该订阅会被静默跳过。

:::tip[注意]
辅助K线事件仅用于消费额外K线，请勿在`DataRoleInfo`分支中执行开平仓或更新止损等逻辑。
:::

## 参考行情：其他品种或周期 {#ref_kline}

使用`OnData`的策略可通过`Feeds().Ref`声明只读的K线参考订阅，不会为该品种创建交易任务。

| 方法 | 说明 |
| --- | --- |
| `s.Feeds().Ref(symbol, timeframe string, warmupNum ...int) *DataSub` | `symbol`为空或`_cur_`表示当前品种的其他周期；也可写`BTC`或`BTC/USDT:USDT`，按当前品种所属市场优先、再到运行实例的其他市场解析；`label@symbol`（如`us_stock@AAPL`）指定市场，同名歧义时需写标签。省略`warmupNum`时取`TradeStrat.WarmupNum` |
| `s.Feeds().Env(symbol, timeframe string) *ta.BarEnv` | 返回该订阅同步更新的K线环境；首根K线到达前为`nil`，非`nil`后`Open/High/Low/Close/Volume/Quote/BuyVolume/TradeNum`均可用 |
| `s.Data(sub *DataSub) *DataFields` | 返回订阅对应的数据视图；`sub.Ins`为空时取当前品种 |

参考行情的每根K线以辅助事件（`Info`）送达，指标应在对应事件中计算，主回调只读取结果：

```go
type refState struct{ btcUp bool }

func RefDemo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    return &strat.TradeStrat{
        Spec: strat.Spec{
            WarmupNum: 100,
        },
        Handlers: strat.Handlers{
            OnStartUp: func(s *strat.StratJob) { s.More = &refState{} },
            OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
                return []*strat.DataSub{s.Feeds().Ref("BTC/USDT:USDT", "1h", 100)}
            },
            OnData: strat.RouteData(strat.DataHandlers{
                Info: func(s *strat.StratJob, d *strat.DataEvent) {
                    env := s.Feeds().Env("BTC/USDT:USDT", "1h")
                    if env == nil { return }
                    s.More.(*refState).btcUp = env.Close.Get(0) > ta.SMA(env.Close, 20).Get(0)
                },
                Main: func(s *strat.StratJob, d *strat.DataEvent) {
                    if s.IsWarmUp() || !s.More.(*refState).btcUp { return }
                    _ = s.Enter(strat.Long, strat.Tag("btc_trend"))
                },
            }),
        },
    }
}
```
K线订阅的`DataFields.BarEnv()`返回完整的`*ta.BarEnv`（同样仅在首根K线到达后非`nil`；非K线数据源始终为`nil`），因此`ta.MFI(env, 14)`、`ta.WillR(env, 14)`、`ta.HeikinAshi(env)`这类需要完整OHLCV的指标可直接用于参考行情。

### 内置衍生品数据

资金费率、持仓量、标记/指数/溢价K线等内置数据源通过`OnDataSubs`按名称订阅，以`Custom`事件送达，需先下载数据：
```go
OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
    return []*strat.DataSub{
        {Source: orm.SeriesSourceFundingRate, TimeFrame: "8h", WarmupNum: 3},
        {Source: orm.SeriesSourcePremiumKline, TimeFrame: "1h", WarmupNum: 3},
    }
},
OnData: strat.RouteData(strat.DataHandlers{
    Custom: func(s *strat.StratJob, d *strat.DataEvent) {
        if d.Source == orm.SeriesSourceFundingRate { s.More.(*derivState).funding = d.Float64("rate") }
    },
    Main: func(s *strat.StratJob, d *strat.DataEvent) { /* ... */ },
}),
```
各数据源的字段、默认周期、下载与回测语义见[自定义时序数据](./custom_data)，完整策略见 [banstrats/examples/tsfeatures](https://github.com/banbox/banstrats/tree/main/examples/tsfeatures) 的`derivatives.go`。

## 日内时段工具 {#intraday}

`strat/kit`包提供一组无未来函数的日内/时段统计纯函数（`kit.OpeningRange(s, ...)`，首参为`*strat.StratJob`），状态按任务（品种）独立保存，引擎为每个任务记录每根K线，所以第一次调用时会从记录重建。锚点参数均为UTC当日分钟数（`0`~`1439`，自动取模），`calendar.NamedSession(name)`提供命名时段窗口（`StartMin/EndMin`，UTC分钟数），如`NewYork`（13:30-21:00）、`London`（07:00-16:00）、`Asia`（00:00-08:00），可取其`StartMin`作锚点。

| 方法 | 说明 |
| --- | --- |
| `kit.OpeningRange(s *strat.StratJob, anchorMinutesUTC, rangeMinutes int) OpeningRangeSnapshot` | 开盘区间：`[锚点, 锚点+rangeMinutes)`内的`Open/High/Low/Close/Mid/Width/Volume` |
| `kit.OpeningRangeWithOpts(s *strat.StratJob, anchorMinutesUTC, rangeMinutes int, opts OpeningRangeOptions) OpeningRangeSnapshot` | 同上；`AllowSingleBarFallback`允许周期粗于区间时退化为单根K线（`DegradedSingleBar=true`） |
| `kit.SessionRange(s *strat.StratJob, startMinUTC, endMinUTC int) SessionRangeSnapshot` | 循环时段区间（可跨午夜，如22:00-02:00），字段含`Completed/JustCompleted/InSession/InPostSession` |
| `kit.PrevDayOHLC(s *strat.StratJob, anchorMinutesUTC int) (PrevOHLC, bool)` | 前一个完整交易日的`Open/High/Low/Close/Pivot/Range/Volume` |
| `kit.PrevNDaysStats(s *strat.StratJob, anchorMinutesUTC, nDays int) (PrevNDaysSummary, bool)` | 最近`nDays`（1~366）个完整交易日的`HH/HC/LC/LL/AvgRange/DualThrustRange/History`等统计 |
| `kit.DualThrustBands(s *strat.StratJob, anchorMinutesUTC, nDays int, k1, k2 float64) (upper, lower, dayOpen float64, ok bool)` | Dual Thrust上下轨：`dayOpen ± k × Range` |
| `kit.RBreakerLevels(s *strat.StratJob, anchorMinutesUTC int) (RBreakerSnap, bool)` / `kit.RBreakerLevelsBy(s, anchorMinutesUTC int, f1, f2, f3 float64)` | R-Breaker六个价位及当日已出现的开盘/最高/最低价 |

使用要点：
- 区间快照在`Ready`（`SessionRange`为`Completed`）之前，`High/Low`等值为0，不会提前泄露未完成区间；`Applicable=false`表示当前周期不适用（周期为1d及以上、区间与周期未对齐，或周期粗于区间且未开启单根退化），此时不会有结果。
- `kit.PrevDayOHLC`等函数在锚点不是0点时，开头不完整的交易日不会被当作前一日；预热长度应覆盖至少一个完整交易日，且`ok`为`false`时不要交易。
- 不必每根K线都调用：首次调用时按已记录的K线重建；对同一根K线重复调用结果一致。
- 无环境（`s.Env==nil`）时返回零值和`false`。

```go
Main: func(s *strat.StratJob, _ *strat.DataEvent) {
    orb := kit.OpeningRange(s, 13*60+30, 30) // 每根K线都调用
    if !orb.Ready || !orb.InPostRange || s.Orders().Count(strat.Both) > 0 { return }
    if c := s.Env.Close.Get(0); c > orb.High {
        // 止损放在区间中点，按风险比例定仓
        _ = s.Enter(strat.Long, strat.Tag("orb_long"), strat.StopLoss(orb.Mid), strat.TakeProfitDist(orb.Width * 2), strat.Risk(0.005))
    }
},
```
运行周期须不大于区间长度（如`run_timeframes: [15m]`配30分钟区间）。完整示例见 [banstrats/examples/tsfeatures](https://github.com/banbox/banstrats/tree/main/examples/tsfeatures) 的`orb.go`。

## 跨市场通用策略 {#multi_market}

同一份策略代码可以在加密货币、美股、A股、期货等市场运行，市场由配置选择（`markets`、`run_policy[].markets`、`base_currency`、`fx_rates`），策略里不写市场分支。约定如下：

- **品种**：`s.Ins`（`*orm.Instrument`）是当前品种，`s.Ins.ID` 是 sid；同一代码出现在两个市场是两个品种、两个任务。配置里用 `label@symbol`（如 `us_stock@AAPL`）指定市场；策略代码里用 `Catalog.Lookup(symbol, market...)` 查找，同名品种存在于多个市场且未给市场标签时返回"ambiguous"错误。
- **金额是基础货币**：`strat.Notional/Cost/Risk` 与 `stake_amount` 都是账户 `base_currency` 的金额，不论品种用什么货币计价；框架按汇率、乘数、保证金和手数换算数量。最小下单量由品种规则集决定（A股100股一手，加密货币看步长与最小名义金额），不足时订单被拒（`below_lot` 等），没有全局最小金额。`Amount` 直接给数量，仍须落在手数/步长上。`Leverage` 只对可调杠杆的品种（`s.Facts().Rules().AdjustableLeverage`）有效。
- **规则**：`s.Facts().Rules()` 给出 `ShortAllowed`、`SellLockDays`、`Lot`、`MinNotional` 等；只在 `s.Facts().Rules().ShortAllowed` 为真时开空。
- **日历与时段**：`s.Facts().Cal()`、`s.Facts().TradingDay()`、`s.Facts().IsOpen()`、`kit.MinutesSinceOpen(s)`、`kit.MinutesToClose(s)`（全天候市场 `ok=false`），例如开盘后30分钟内不入场、收盘前10分钟了结：
  ```go
  if m, ok := kit.MinutesSinceOpen(s); ok && m < 30 { return }
  if m, ok := kit.MinutesToClose(s); ok && m <= 10 { /* 平仓 */ }
  ```
- **持仓**：`s.Facts().Exposure()` 读账户账本的多空数量、`Sellable`（T+1 锁定与挂单占用已扣除）、今仓/昨仓、均价、浮盈（结算币与基础货币）；`Orders().List` 是策略订单视角。
- **事件**：设置 `TradeStrat.OnEvent`，一个回调接收所有非行情事件：`EvtSessionOpen/SessionClose/DayRoll/CorpAction/ContractRoll/Suspend/Resume/OrderRejected/RollClose`。拒单（`evt.Reject.Reason`，如 `below_lot`、`no_short`、`not_sellable`、`insufficient_funds`；完整原因码见[报告 · 拒单统计](./reports.md#rejects)）不让 `Enter`/`Exit` 返回错误，而是以 `EvtOrderRejected` 投递并计入报告的 `rejectCounts`。预热期不投递事件。字段与顺序见 strat API。
- **基本面**：`OnDataSubs` 中 `strat.FinSub(fin.FinValuation, "", "roe", "pe_ttm")`，回调里 `s.Feeds().Fin(sub).Float("roe")` 读取"该 bar 结束时已公开"的最新报告，不会前视。

内置示例（`strat/examples`，策略名 `examples:ma_cross`、`examples:quality_stock`）。`ma_cross` 只用上述通用 API：

```go
func MACross(pol *config.RunPolicyConfig) *strat.TradeStrat {
    fast := pol.DefInt("fast", 5, core.PNorm(3, 10))
    slow := pol.DefInt("slow", 20, core.PNorm(15, 60))
    stake := pol.Def("stake", 0, nil) // 基础货币金额，0 = 配置的 stake_amount
    return &strat.TradeStrat{
        Spec: strat.Spec{
            WarmupNum: slow + 2,
            EachMaxLong: 1,
            EachMaxShort: 1,
        },
        Handlers: strat.Handlers{
            OnBar: func(s *strat.StratJob) {
                fastMA, slowMA := ta.SMA(s.Env.Close, fast), ta.SMA(s.Env.Close, slow)
                // 状态式退出：被拒的平仓（如 A 股 T+1）下一根 bar 自动重试
                if fastMA.Get(0) < slowMA.Get(0) && s.Orders().Count(strat.Long) > 0 {
                    _ = s.Exit(strat.Tag("ma_down"), strat.OnSide(strat.Long))
                }
                switch ta.Cross(fastMA, slowMA) {
                case 1:
                    if s.Orders().Count(strat.Long) == 0 { _ = s.Enter(strat.Long, strat.Tag("ma_up"), strat.Notional(stake)) }
                case -1:
                    if s.Facts().Rules().ShortAllowed && s.Orders().Count(strat.Short) == 0 {
                        _ = s.Enter(strat.Short, strat.Tag("ma_down"), strat.Notional(stake))
                    }
                }
            },
            OnEvent: func(s *strat.StratJob, evt *strat.Event) {
                if evt.Kind == strat.EvtOrderRejected { log.Warn("order rejected", zap.String("reason", evt.Reject.Reason)) }
            },
        },
    }
}
```

`quality_stock` 是股票示例：基本面（`roe >= min_roe`、`0 < pe_ttm <= max_pe`）达标才入场，开盘后 `skip_open` 分钟内与收盘前 `exit_before_close` 分钟内不入场，收盘前只卖出 `Exposure().Long.Sellable`（T+1 锁定部分顺延到次日），基本面转差时离场，`EvtDayRoll` 重置每日一次入场，`EvtCorpAction`/`EvtOrderRejected` 被记录。三个市场同时运行的完整配置见 `doc/config.yml` 示例 5。

## 连续合约与自动移仓 {#continuous}

策略在连续合约上运行：K 线、指标与信号是按换月表拼接并复权的序列，订单、持仓和成交落在真实合约上，使用原始价。`job.Facts().Mapped()` 返回当前生效的真实合约，`run_policy[].roll`（`auto` / `close_only` / `manual`）决定换月时的持仓处理，策略通过 `EvtContractRoll` 与 `EvtOrderRejected` 获知换月与新腿被拒。品种选择、换月表配置、移仓策略、到期保护、策略接口与示例见[连续合约与自动移仓](./continuous_futures.md)。
