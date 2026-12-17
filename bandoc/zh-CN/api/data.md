---
title: "data 包"
---

`data` 负责历史回放、实时采集、订阅需求与数据源生命周期，按职责拆成子包：`data/source`（`DataSource`、目录与内置源，自定义数据的扩展点）、根包 `data`（`RuntimeDeps`、feeder 核心 `SeriesFeeder`/`DBSeriesFeeder`/`TfSeriesLoader`/`FeederSet`、`BarWindowCache`、`QuerySeries`）、`data/replay`（`HistProvider`、`HistSeriesFeeder`、逐笔回放）、`data/live`（`LiveProvider`、`SeriesWatcher`、订阅安装）、`data/spider`（`LiveSpider`、`SeriesMsg`/`NotifySeries`）、`data/fundamentals`（基本面同步）、`data/pipeline`（bar 装配）。下文类型名不带包前缀。Provider、Feeder 和 Watcher 统一传递 `orm.DataSeries`；默认 K 线和扩展字段都在 `Values map[string]any` 中。`FnDataSeries` 与 `FuncEnvEnd` 均为 `func(*orm.DataSeries)`。

本页属于宿主/引擎 API，不在[策略稳定 import 集合](../guide/strat_custom.md#sdk_imports)内，签名可能随版本调整；策略代码只依赖稳定集合。

## 通用时序数据

### DataSource 与 DataSink

```go
type DataSink interface {
    Emit(sub *orm.Subscription, rows []*orm.DataRecord) error
}
type DataSource interface {
    Info() *orm.SeriesInfo
    FetchHistory(ctx context.Context, sub *orm.Subscription, startMS, endMS int64) ([]*orm.DataRecord, error)
    SubscribeLive(ctx context.Context, subs []*orm.Subscription, sink DataSink) error
}
```

`strat.DataSub` 是 `orm.Subscription` 的别名，函数式 source 可使用它。`FetchHistory` 按 `[startMS,endMS)` 返回有真实时间区间的记录；不应伪造数据来覆盖未查询的区间。实时推送用 `sink.Emit`，省略实时函数不会自动轮询。

抓取失败必须返回 error；返回空结果和 nil 表示确实查询过且无数据，可能被记录为覆盖区间。两者不能混用，否则后续不会再回填该缺口。`Info` 定义与基础周期应在注册后保持稳定。

### PagedHistorySource

```go
type PagedHistorySource interface {
    FetchHistoryPage(ctx context.Context, sub *orm.Subscription,
        startMS, endMS int64, limit int) ([]*orm.DataRecord, error)
}
```

每页时间戳必须严格递增、位于 `[startMS,endMS)` 且不超过 limit；空页表示该范围结束。`ReadSourceHistory` 校验后逐页传给消费函数。启用 PageBytes 时，未实现分页的源会在整段抓取前失败；未启用时可以退回整段 `FetchHistory`。源适配器仍需自行限制网络响应和解码缓冲，不应将页预算视为进程内存上限。

### DataSourceCatalog

`NewDataSourceCatalog()` 创建独立注册表。catalog 方法 `RegisterDataSource` 注册实例；`RegisterDataSourceFactory(name, factory)` 注册创建独立实例的工厂；`RegisterFuncDataSource(info, fetch, subscribe)` 自动注册函数式工厂。每个 catalog 的 source 名称唯一。

包级 `RegisterDataSourceFactory` / `RegisterFuncDataSource` 只写入进程级的静态定义表（重名返回错误）；每个 Runtime 用 `RuntimeCatalogFromRegisteredSources()` 从这些定义创建自己的 catalog、source 实例和状态。复杂源应注册工厂，每次返回独立 source，避免关闭一个任务时影响另一个任务。

`GetDataSource`、`ListDataSources`、`ListDataSourceStatus` 是 catalog 方法，只反映所属任务的 source；按需补齐使用 `(*DataSourceCatalog).EnsureSeriesRange(ctx, repo, src, sub, startMS, endMS)`。

### 内置数据源

`funding_rate`、`open_interest`、`mark_kline`、`index_kline`、`premium_kline`，以及日频参考序列 `yield_curve`、`swap_rate`、`fx_rate`，由 data 包在进程初始化时通过 `RegisterDataSourceFactory` 注册，自定义源不能使用这些名称。构造函数为 `NewFundingRateDataSource(env Env) *FundingRateDataSource`、`NewOpenInterestDataSource(env) *OpenInterestDataSource`，以及返回 `*PriceKlineDataSource` 的 `NewMarkKlineDataSource`、`NewIndexKlineDataSource`、`NewPremiumKlineDataSource`；参考序列的类型为 `*RefSeriesSource`，只经注册表创建。`env`（`data.RuntimeDeps` 实现该接口）提供网络开关、市场与存储；实现 `EnvBinder` 的源由 `(*DataSourceCatalog).BindEnv(env)` 绑定到所属任务。字段、周期和市场范围见[自定义时序数据](../guide/custom_data.md#内置数据源)。

### SeriesRuntime / SeriesPlan

传统 TS 任务使用 `NewSeriesRuntime(env, sink)`、`Plan/Ensure/Apply/ActivateNew`，从 job 收集非主 K 线订阅，补齐覆盖范围并激活新增 source。`HistSeriesFeeder` 将独立历史序列与 K 线按可见时间一起回放。`ThirdPartySeriesBootstrap` 是 `SeriesPlan` 的兼容 alias。

### SubscriptionPlan

双引擎通过 `DataSourceCatalog.CompileSubscriptionPlan(ctx, requests, options)` 合并 `(source,sid,timeframe)` 需求，保留 consumer 的 required、新鲜度与 warmup，合并字段投影并取最大预热量。

```go
type SubscriptionPlanOptions struct {
    Namespace string
    AnchorMS, EndMS int64
    PageRows, PrefetchRows int
    PageBytes int64
    RequireManagedLive bool
}
```

`Streams/Subscriptions/SourceMetadata/BudgetReport` 返回计划视图；`Bootstrap(ctx, repo)` 补齐历史。PageBytes 限制解码输入页，不是进程堆内存上限。事件流声明使用 `FrequencyEvent`、`TimeFrame: "event"`；计数预热需要 source 实现 `ObservationWarmupSource.WarmupStart`，不能将条数乘一个虚构周期。

### 实盘安装

`live.PrepareLivePlan(ctx, catalog, plan, sink)` 准备独立订阅、预热和启动缓冲，返回 `*SubscriptionInstallation`；其方法 `Activate() error` 激活，`CommitPrepared(commit func() error) error` 提供提交回调边界；`live.InstallLivePlan(ctx, catalog, plan, sink)` 是准备并激活的入口。需要受管理的实盘源必须实现 `ManagedLiveSource.SubscribeManaged`，返回具有 `Stop()` 和 `Join() error` 的独立句柄；可用 `LiveSourceErrors` 报告异步失败。

启动缓冲保留 Values 的字段、类型和 NULL/缺键区别；不要在交给 sink 后并发改写输入。必需源失败、预算不足或取消会导致安装失败；可选源失败可表现为降级，应检查安装状态。停止受管理订阅时先 `Stop`，再 `Join` 等待生产者和已接纳回调退出，不能在回调内等待自身退出。具体句柄签名为 `Stop()` / `Join() error`，与 `LiveProvider.Stop() *errs.Error` / `Join()` 不同。

## Provider 和 Feeder

| 当前类型 | 职责 |
| --- | --- |
| `Feeder` / `SeriesFeeder` | 一个标的的多周期输入、预热、聚合与回调 |
| `DBSeriesFeeder` | 数据库历史批次回放；`GetBatch/RunBatch/CallNext` 推进 |
| `TfSeriesLoader` | 单标的单周期数据读取与 seek |
| `HistSeriesFeeder` | 独立 source 的历史回放 |
| `HistProvider` | 管理历史 feeder，按结束时间推进 |
| `LiveProvider` | 管理实时 feeder 与 `SeriesWatcher` |

接口为 `IDataFeeder`、`IHistFeeder` 和 `IHistDataFeeder`。主要构造器：

```go
NewSeriesFeeder(deps *RuntimeDeps, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*SeriesFeeder, *errs.Error)
NewDBSeriesFeeder(deps *RuntimeDeps, exs *orm.Instrument, callBack FnDataSeries, showLog bool) (*DBSeriesFeeder, *errs.Error)
NewHistProvider(deps *RuntimeDeps, callBack FnDataSeries, envEnd FuncEnvEnd,
    getEnd FnGetInt64, showLog bool, pBar *cliui.StagedPrg) (*HistProvider, *errs.Error)
NewLiveProvider(deps *RuntimeDeps, callBack FnDataSeries, envEnd FuncEnvEnd) (*LiveProvider, *errs.Error)
```

Provider、Feeder 和 Watcher 的构造器只接收 `*data.RuntimeDeps`，返回的初始化错误必须处理。Provider 的订阅以 sid 为键：`SubWarmPairs(items map[int32]map[string]int, delOther bool)`（sid → 周期 → 预热条数）、`UnSubPairs(sids ...int32)`，另有 `LoopMain`；实盘资源支持 `Stop/Join`。公开回调 `Feeder.CallBack`、`Feeder.OnEnvEnd` 的输入均是 DataSeries，待处理值保存在 `pipeline.BarAssembler.WaitBar`（`*orm.DataSeries`，经 `Feeder.States` 访问）字段中。

`RuntimeDeps` 内嵌任务共享的 `*rtenv.Env`（`Core`、`Clock`、`Config`、`Symbols`、`Storage`、`Markets`），再持有 `Market`、`Strategies`、`Catalog` 等；Runtime 用 `data.NewRuntimeDeps(env, ...)` 构造。数据按品种从其所在市场的行情场所读取：`deps.For(ins)`、`deps.ForSymbol(symbol)`、`deps.ForMarket(market)` 返回限定到该市场的依赖视图（`Exchange` 为该市场的行情场所），并共享同一任务的其余服务。`deps.IsReference(ins)` 表示品种不属于任务的任何市场：它只作参考数据读取，不驱动回测时钟，也不能交易。

策略作者通常只需声明 `OnDataSubs` 和 `OnData`，无需手动创建 Provider。`DataHub` 位于 `strat` 包，由 job 持有，`data` 包没有 `DataHub` 类型。

内置 K 线读取最小物理周期，再聚合派生周期；投影合并后扩展列经相同 Values 传递，存储补充只补缺键，显式 NULL 不被覆盖。聚合按字段规则执行；复权只修改框架支持的字段，自定义字段不被丢弃。分别需要不同起止范围时，可单独创建 Provider 或使用 `orm/series` 的 `Store.GetSeriesFields` 等存取接口。

## Spider 与 Watcher

`LiveSpider` 为每个（行情场所，场所市场类型）管理一个 `Miner`，负责采集、存储与广播。当前消息为 `NotifySeries{TFSecs, Interval, Rows []*orm.DataSeries}`；`SeriesMsg` 嵌入它并增加 `Sid/Market/Stream`：`Sid` 是该品种的 sid（消费者据此解析品种），`Market` 是品种所属市场的标签（不属于任何市场时为空），`Stream` 是消息来源的 spider 流（`"ohlcv"` 为 spider 自身周期的已收盘源 K 线，由实时接入转成 feeder 的 bar；其他或为空按原样投递）。存储任务是 `SaveSeries`。

`NewSeriesWatcher(deps, addr)` 创建所属任务的 TCP 客户端，`OnDataMsg func(*SeriesMsg)` 接收序列。`WatchJobs(exgName, marketType, jobType string, jobs ...WatchJob)` 订阅，`WatchJob{Ins, Symbol, TimeFrame, Since}` 以 `Ins` 指明品种：每个 job 按其品种所在市场的行情场所和场所市场类型订阅，一个任务可同时订阅多个市场；`exgName`/`marketType` 留空即按 job 确定，给出时与之不符的 job 被拒绝。`UnWatchJobs(exgName, marketType, jobType string, sids []int32)` 取消。Spider/Watcher 通过 BanIO 发送完整 Rows；网络 payload 使用 JSON，不能据此保证 map 内整数宽度或自定义 Go 类型自动往返，严格类型源必须有 schema 和解码校验。

## 日历、基本面与参考数据

- `data.EnsureCalendars(deps, instruments) *errs.Error` 把任务所需的交易日历载入 `deps.Symbols.Calendars()`。回测要求配置的时间范围被日历覆盖，否则返回错误；实盘加载当前时间前后一段，可周期性再次调用以延长。全天候交易的品种不需要日历。
- `fundamentals.EnsureFundamentals(ctx, deps, instruments, statements, nowMS) int` 经各品种所在市场的行情场所同步到期的基本面，返回新增数据的品种数。它尽力而为，不会使任务失败；`FundamentalsDownloadAllowed(deps)` 为 false 时不下载。`fundamentals.DownFundamentals(ctx, deps, instruments, FinDownOptions) (*FinDownReport, *errs.Error)` 是显式下载形式（`bot series fin-down`），网络禁用时返回错误。实盘任务首次加载基本面时启动 `FinScheduler`：每个市场每天在最后一个交易时段收盘后 `FinSyncDelayMS`（30 分钟）同步一次。
- `source.SyncReferenceData(ctx, storage, catalog, markets, RefSyncOptions) (*RefSyncReport, *errs.Error)` 从各市场的行情场所同步参考数据：分组成员（`Groups`、`GroupKinds`）、收益率曲线（`Curves []RefCurve`）、汇率（`FXPairs []RefFXPair`）、隔夜利率（`SwapRates`）和债券条款（`Bonds`，写入 `bond_info`）。单项失败不影响其余项，`report.Failed()` 返回失败项。对应命令为 `bot series ref-sync`。

## 数据工具

`fsx.FindPathNames`、`fsx.ReadZipCSVs` 处理文件；离线工具在 `cli/tool/offline` 包：`offline.RunFormatTick/Build1mWithTicks` 处理逐笔数据，`offline.CalcFilePerfs` 分析文件。普通数据读取与数据源注册见[自定义时序数据](../guide/custom_data.md)，多因子原生图和回测/实盘组合见[因子 API](factor.md)。

`bot series list` 查看已注册定义，`bot series down --tables funding_rate --pairs BTC --timerange 20240101-20250101` 主动回填。这里的 `--tables` 是 source 名，CLI 不支持 event 周期；K 线和范围修复命令见[序列工具](../advanced/kline_tools.md)。
