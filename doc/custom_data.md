# banbot 自定义时序数据接入方案（当前实现）

## 1. 文档目的

本文描述 **当前代码已经落地的自定义时序数据架构**，用于说明：

- 框架内部统一数据模型是什么
- 自定义数据如何注册、落库、回放、进入策略
- 旧版 Kline 策略接口还保留到什么边界
- TimescaleDB / QuestDB / 回测链路当前如何验证

本文按当前源码说明；API 以源码为准。

---

## 2. 快速接入入口

第一次使用建议先读 [时序数据使用指南](series_usage.md)：从一份数据定义开始，完成写入、读取、订阅和跨源取值。本文继续保留底层架构和兼容性说明。

banbot 推荐两种接入方式：

- 数据天然和 K 线一一对齐：使用 `series.KLineSeriesStore` 写入品种所在行情表族 `bar_<family>_<timeframe>` 表的扩展列。
- 数据有自己的发布频率或字段结构：使用 `series.SeriesStore` 创建独立时序表，并注册为 `source.DataSource`。

### 2.1 写入已有 kline 表扩展列

适用场景：

- 每条记录对应某个已存在的 K 线时间戳。
- 不希望新增一张表，只想把字段挂在 `bar_crypto_1h` / `bar_stock_1d` 等行情表上。
- 数据用于研究、图表或策略计算，并希望和对应 K 线在同一个 `DataSeries` 事件中消费。

外部示例见 `../banstrats/openinterest/store.go`：`Info` 使用 `series.NewKLineSeriesInfo(...)`，写入和读取通过 `series.NewKLineSeriesStoreWithStorage(Info, storage).Write/Read(...)` 完成。

`KLineSeriesStore` 会做这些事：

- `Ensure` / `Write` 时自动给目标表增加扩展列。
- TimescaleDB 的 kline 表使用 `time`，QuestDB 的 kline 表使用 `ts`，`NewKLineSeriesInfo` 会按后端选择。
- 按 `(sid, time)` 更新已有行；如果目标行不存在，会返回错误，避免静默插入一条不完整 OHLCV。
- QuestDB 写入后会等待目标行可见，避免 WAL read-after-write 立即读取为空。

注意：

- 扩展列名不能与所在表族的内置列及 `sid`、`time`、`ts`、`end_ms` 冲突；非默认表族（stock/future/fx）的表上也不能使用默认族的 `quote`、`buy_volume`、`trade_num` 作列名。表族列见 [project/02_data_storage.md](project/02_data_storage.md)「行情表族」。
- 未指定字段的旧 `GetOHLCV` / K 线订阅仍只读取默认字段，保持兼容。
- 策略可在 `OnDataSubs` 的 `DataSub.Fields` 中声明扩展列；运行时会把相同 `(source, sid, timeframe)` 的字段合并后一次查询，完整结果通过 `OnData` 和 `DataHub` 提供。
- `OnBar` 只消费框架支持的 OHLCV 字段，扩展字段不会改变指标环境的结构。

### 2.2 独立时序表 + 函数式数据源

适用场景：

- 数据频率独立，例如每 8 小时一条。
- 字段不属于 OHLCV 本体。
- 希望回测和实盘启动时由 banbot 自动补齐、缓存，并通过 `OnData` / `DataHub` 进入策略。

简单数据源示例见 `../banstrats/fundingrate/source.go`：定义 `orm.SeriesInfo`，再用 `source.RegisterFuncDataSource(...)` 注册 `FetchHistory`；此入口会注册用于 Runtime 隔离的实例工厂。

复杂数据源示例见 `../banstrats/longshort/source.go`：把分页、限流、解析校验和可选 live 订阅封装在 `Source` 中，通过 `source.RegisterDataSourceFactory(name, factory)` 注册独立实例工厂。只用包级 RegisterDataSource 注册共享实例而没有工厂，会被显式 Runtime catalog 拒绝。

#### 2.2.1 手动写入和读取

不需要接入策略运行时、只想自己存取时，直接使用 `series.NewSeriesStore(series.NewSeriesRepo(storage)).Write/Read(...)`（`series` 为 `orm/series`，`storage` 为运行时的 `*storage.Storage`）。如果写入的是抽象标的，而不是交易所真实交易对，先用品种目录的 `(*catalog.Catalog).Register(...)` 登记或复用 sid（见 3.3）。

#### 2.2.2 策略中订阅

策略订阅示例见 `../banstrats/fundingrate/strategy.go`：在 `OnDataSubs` 返回 `strat.DataSub`（契约类型定义在 `series` 包：`series.DataSub = orm.Subscription`，`strat.DataSub` 是同一类型的策略侧别名，二者可互换），在 `OnData` 中接收嵌入了 `strat.DataFields` 的 `strat.DataEvent`，跨数据源读取使用 `job.DataHub.Get(...)`。

回测和实盘启动时，banbot 会从 `OnDataSubs` 收集订阅，按 `(source, sid, timeframe)` 去重，取最大的 `WarmupNum` 并合并 `Fields` 字段并集，再调用已注册的 `DataSource.FetchHistory` 补齐缺口。

`Fields` 控制数据源读取投影；为空时，kline 读取所在表族的全部列，独立数据源使用其 `SeriesInfo.Binding.Fields`。`SeriesFields` 控制哪些字段维护为 `banta.Series`；未配置时默认选择 schema 中的 `float*` 字段，运行时无 schema 的数据按 `float32/float64` 值识别。显式 `SeriesFields` 会自动并入 `Fields`。

读取 kline 扩展列时仍使用同一个订阅入口，例如 `DataSub{Source: "kline", SeriesFields: []string{"open_interest"}, ...}`。主 kline 的默认字段会和显式字段合并，因此 `OnData` 可通过 `data.Series("open_interest")` 或 `data.Float64("open_interest")` 读取；未实现 `OnData` 的旧策略仍可通过 `OnBar` 消费 OHLCV。

### 2.3 WebUI / DashboardUI 管理与查看

已注册的任意独立时序数据都可以在两个 UI 中查看：

- 开发端：`数据`页面的 `Series Ranges` 和 `Data Sources` 表都提供 `View` 入口。
- Dashboard：侧栏 `数据`入口提供相同的序列查看器，读取当前连接的 bot API。
- 查看器按 `source + sid + timeframe` 查询，可限定起止时间、最大行数和字段子集；未填写时间时默认读取最近 30 天，最大单次返回 1000 行。
- 返回值保留 `DataSeries` 的时间区间、闭合状态和 `Values`，所以 `float`、`int`、`string`、`bool`、`json` 字段均可直接检查。字段筛选只接受注册 `SeriesInfo.Binding.Fields` 中定义的列。

底层接口为只读 `GET /api/kline/series`：

```text
source=<source>&sid=<sid>&timeframe=<tf>&start=<ms>&end=<ms>&limit=<n>&fields=a,b
```

其中 `source` 为已注册数据源名，`sid` 为 `Instrument.ID`。内置 `kline` 也可通过该接口读取默认 OHLCV 字段，或在 `fields` 中声明数值型扩展列。写入、补齐与删除仍应通过 `SeriesStore` / 数据源运行时完成；查看器不执行任何修改。

---

## 3. 当前实现结论

### 3.1 统一运行时事件：`DataSeries`

banbot 内部主链路已经统一改为 `orm.DataSeries`：

- `data.Feeder` / `data.Provider` 回调统一为 `FnDataSeries`
- `biz.Trader` 主入口为 `FeedDataSeries`
- `live.LiveShell`、`opt.BackTestLite`、`opt.BackTest` 统一消费 `DataSeries`
- `strat.DataHub` 将 `DataSeries` 处理为按订阅隔离的 `DataFields`

### 3.2 统一仓储名称：`SeriesRepo`

仓储接口规范名称已切换为 `SeriesRepo`：

```go
type SeriesRepo interface {
    EnsureSeriesTable(ctx context.Context, info *SeriesInfo) *errs.Error
    InsertSeriesBatch(ctx context.Context, info *SeriesInfo, rows []*DataRecord) *errs.Error
    QuerySeriesRange(ctx context.Context, info *SeriesInfo, sid int32, startMS, endMS int64, limit int) ([]*DataRecord, *errs.Error)
    DeleteSeriesRange(ctx context.Context, info *SeriesInfo, sid int32, startMS, endMS int64) *errs.Error
    UpdateSeriesRange(ctx context.Context, info *SeriesInfo, sid int32, startMS, endMS int64) *errs.Error
    UpdateSeriesCoverage(ctx context.Context, info *SeriesInfo, sid int32, startMS, endMS int64, rows []*DataRecord) *errs.Error
    GetSeriesRange(ctx context.Context, info *SeriesInfo, sid int32) (int64, int64, *errs.Error)
}
```

业务代码优先使用更高层的 `series.SeriesStore`：

```go
store := series.NewSeriesStore(series.NewSeriesRepo(storage)) // orm/series
// target 是带 sid 的 *orm.Instrument：交易所品种取自品种目录（如 catalog.Resolve("BTC/USDT:USDT")），
// 自定义品种用 catalog.Register 登记（见 3.3）
info := orm.NewSeriesInfo("funding_rate", "1h", []orm.SeriesField{
    {Name: "rate", Type: "float", Role: "value"},
})

_ = store.Write(ctx, info, target, &orm.DataRecord{
    TimeMS: ts,
    EndMS:  ts + 3600_000,
    Values: map[string]any{"rate": 0.0001},
})
_ = store.WriteSeries(ctx, info, target, &orm.DataSeries{
    Source:    info.Name,
    TimeMS:    ts,
    EndMS:     ts + 3600_000,
    TimeFrame: info.TimeFrame,
    Values:    map[string]any{"rate": 0.0001},
})
rows, _ := store.Read(ctx, info, target, startMS, endMS, 500)
missing, _ := store.Missing(ctx, info, target, startMS, endMS)
_ = store.Delete(ctx, info, target, startMS, endMS)
```

`SeriesStore` 统一处理：

- 单条写入：`Write`
- 批量写入：`WriteBatch`
- 运行时事件写入：`WriteSeries` / `WriteSeriesBatch`
- 读取并转成运行时事件：`Read`
- 删除：`Delete`
- 缺口查询：`Missing`
- 缺口补齐：`FillMissing`
- 覆盖范围查询：`Coverage`
- `Sid=0` 行自动补成目标 `Instrument.ID`
- 写入后通过 `SeriesRepo.UpdateSeriesCoverage(...)` 更新覆盖范围

### 3.3 品种身份：`orm.Instrument` 由 `scope + symbol` 确定

所有序列都挂在一个 sid 上，sid 属于证券主表里的一个品种 `orm.Instrument`。品种的身份是 `(Scope, Symbol)`：

- `Scope`：上市品种为上市交易所的 ISO 10383 MIC；没有上市交易所的品种（加密、场外）为场所 ID（如 `binance`）；没有任何场所列出的自定义/抽象品种为 `orm.ScopeCustom`（`custom`）
- `Symbol`：品种符号

资产类别与合约形态是字段 `Asset`（banexg `Asset*`）、`Kind`（`orm.KindSpot/KindPerp/KindFuture/KindOption`）与 `Inverse`，币种是字段 `Base/Quote/Settle`，都不参与身份，也不从符号字符串解析。各场所/数据商自己的代码写法记录在别名 `orm.SymbolAlias`（`Source` + `RawID`）里，同样不是身份维度。source 则由数据源 catalog 中的名称区分。

品种目录是各 Runtime 自己的 `*catalog.Catalog`（没有进程级目录）：

- Runtime 内：`runtime.Runtime.Symbols`；自定义数据源实现 `source.EnvBinder`（`BindEnv(env source.Env)`）后取得运行时窗口（`*data.RuntimeDeps` 实现 `Env`，其 `Symbols` 即品种目录）；策略运行时持有同一实例（`strat.Runtime.Symbols`，策略代码不直接访问）
- 独立工具：`catalog.NewCatalogWithStorage(storage, nil, venue)`（`catalog` 为 `orm/catalog`；`NewCatalog()` 只建不绑定存储的内存目录）

自定义/抽象标的通过 `Catalog.Register` 显式登记，返回带 sid 的品种：

```go
items, err := catalog.Register(ctx, &orm.Instrument{
    Scope:  orm.ScopeCustom,   // 留空时同样取 orm.ScopeCustom
    Symbol: "CPI_US",
    Asset:  banexg.AssetIndex, // 留空按 crypto；Kind 留空按 spot，应按数据的实际类别设置
})
if err != nil {
    return err
}
macroTarget := items[0] // macroTarget.ID 即 sid
```

- 同一 `(Scope, Symbol)` 重复登记是幂等的，返回同一个 sid；登记的事实与库内不同时写入一个新版本（主表按版本追加，sid 不变）
- 登记后可用 `catalog.Get(orm.ScopeCustom, "CPI_US")` 或 `catalog.BySID(sid)` 取回
- QuestDB 下登记会等待新行可见后才返回；超时返回错误，已写入的行与恢复标记保留，重试即可

它和交易所品种共用同一张证券主表与 sid 空间，因此资金费率、持仓、宏观指标、用户自定义指标都可以挂到统一 sid 上。交易所品种由 `Catalog.SyncVenue` / 运行时的品种登记写入，不需要手工 `Register`。

### 3.4 `SeriesBinding.SIDColumn` 可留空，默认 `sid`

`SeriesBinding` 支持省略 `SIDColumn`，`orm.NormalizedSeriesBinding` 归一化时默认补成 `sid`：

```go
func NormalizedSeriesBinding(binding SeriesBinding) SeriesBinding {
    if binding.SIDColumn == "" {
        binding.SIDColumn = "sid"
    }
    return binding
}
```

因此自定义数据只要表结构遵循默认 sid 列，即可不显式填写 `SIDColumn`。

### 3.5 Kline 已降级为内置适配能力，不再是内核唯一数据本体

框架内部不再要求所有事件都必须先变成 `InfoKline` 才能流转。

当前做法是：

- 主事件是 `DataSeries`
- OHLCV 数据通过 `NewDataSeriesFromKline(...)` 进入统一总线
- 只有在兼容旧策略 / 旧订单处理时，才通过 `AsKline(...)` 临时投影成 `InfoKline`

也就是说：

> `Kline` 现在是内置 OHLCV 适配层，而不是统一数据抽象。

### 3.6 策略入口：`OnData` 是唯一的数据入口

策略层只有一个数据入口 `OnData(job, *DataEvent)`：

- 主周期与辅助周期 K 线、自定义与派生序列、逐笔、盘口、实时 K 线都经它投递，`ev.Role` 区分（`DataRoleMain/Info/Custom/Derived/Trades/Depth/Live`）。
- `OnBar` 是主周期 K 线的语法糖：设置后主周期事件交给它，其余事件仍进 `OnData`。
- `OnDataSubs` 是唯一的订阅入口（其他周期/品种用 `s.Feeds().Ref`，推送流用 `s.Feeds().Ws`），`DataHub` 是任务内的数据视图。
- 旧接口 `OnInfoBar`、`OnWsTrades`、`OnWsDepth`、`OnWsKline`、`OnWsData` 已删除，迁移见 bandoc 升级说明。

内部主链路统一围绕 `DataSeries`。

---

## 4. 当前核心数据模型

### 4.1 描述数据表结构：`SeriesInfo` / `SeriesBinding`

```go
type SeriesField struct {
    Name string
    Type string
    Role string
}

type SeriesBinding struct {
    Table      string
    TimeColumn string
    EndColumn  string
    SIDColumn  string
    Fields     []SeriesField
}

type SeriesInfo struct {
    Name      string
    TimeFrame string
    Binding   SeriesBinding
}
```

说明：

- `Name`：数据源名称
- `TimeFrame`：该 source 的基础周期
- `Binding`：表名、时间列、sid 列、字段列定义
- `Fields`：声明列名、类型、语义角色
- `orm.NewSeriesInfo(name, timeframe, fields)` 会按 `name + "_" + timeframe` 生成默认表名，例如 `funding_rate_1h`，并默认使用 `ts` / `end_ms` / `sid`

当前支持的字段类型：

- `float`
- `int`
- `string`
- `bool`
- `json`

### 4.2 列级聚合规则：`Instrument.AggRules`

`Instrument` 带有 `agg_rules` 文本列（字段 `AggRules`），两套后端均支持：

- TimescaleDB / PostgreSQL：`instrument.agg_rules`
- QuestDB：`instrument_q.agg_rules`

字段内容是 JSON 对象，key 为列名，value 为聚合规则：

```json
{"open":"first","high":"max","low":"min","close":"last","volume":"sum","rate":"avg"}
```

支持规则：`min`、`max`、`last`、`first`、`sum`、`avg`、`mid`，也可以通过 `orm.RegisterAggRule(name, fn)` 注册自定义聚合方法后在 JSON 中使用。未配置、未注册或非法值默认按 `last` 处理。

复权类别同样是按列的数据：表族内置列由 `orm.BarField.Adj` 定义（价格类 `AdjScalePrice`、数量类 `AdjScaleVolume`、其余不调整），扩展列默认不调整，需要随价格或数量换算时用 `orm.RegisterFieldAdjRule(name, scale)` 注册；feeder 复权后 `Values["factor"]` 为已应用的价格比，`DataSeries.RawFloat(key)` 可还原原始值。

K 线没有特殊 `info` 字段。内置 OHLCV 字段仍按固定 K 线语义聚合；自定义扩展列按 `AggRule(field)` 读取列级规则。

### 4.3 存储行：`DataRecord`

```go
type DataRecord struct {
    Sid    int32
    TimeMS int64
    EndMS  int64
    Closed bool
    Values map[string]any
}
```

说明：

- `Sid` 是最终存储主键的一部分
- `TimeMS` / `EndMS` 表示该记录覆盖区间
- `Values map[string]any` 按 `SeriesBinding.Fields` 写入固定列；运行时保留具体类型、NULL 和缺键
- 数据库规范化 float/int，并编码 JSON；未声明字段不会自动建列，固定列往返不能恢复写入前的缺键状态或所有 Go 类型

`EnsureSeriesRange(...)` 会自动把 `Sid=0` 的记录补成目标 `sub.Ins.ID`，但最终入库前 sid 必须确定。

### 4.4 运行时事件：`DataSeries`

```go
type DataSeries struct {
    Source    string
    Sid       int32
    TimeMS    int64
    EndMS     int64
    TimeFrame string
    Closed    bool
    IsWarmUp  bool
    Values    map[string]any
    Ins       *Instrument
    Adj       *AdjInfo
}
```

说明：

- `Source` 统一用来区分 `kline` / `macro_xxx` / `open_interest` 等来源
- `Sid` 是运行时检索与分发的主键
- `Ins` 在 kline/交易路径下可直接带上标的信息
- `Adj` 仅对内置 OHLCV 适配链路有意义

### 4.5 OHLCV 兼容适配：`AsKline`

当 `Values` 至少包含以下字段时，可被兼容投影成 `InfoKline`：

- `open`
- `high`
- `low`
- `close`
- `volume`

可选字段：

- `quote`
- `buy_volume`
- `trade_num`

这使得一条 `DataSeries` 既能作为通用数据进入 `OnData`，也能在需要时落到 `OnBar` / 订单撮合逻辑。

---

## 5. 自定义数据源与存储

### 5.1 数据源接口

```go
type DataSource interface {
    Info() *orm.SeriesInfo
    FetchHistory(ctx context.Context, sub *series.DataSub, startMS, endMS int64) ([]*orm.DataRecord, error)
    SubscribeLive(ctx context.Context, subs []*series.DataSub, sink DataSink) error
}
```

进程级注册入口只保存定义（复杂源应提供工厂，每个 Runtime 实例化自己的源）；运行时使用所属 `DataSourceCatalog`：

```go
func RegisterDataSourceFactory(name string, factory DataSourceFactory) error
func RegisterFuncDataSource(info *orm.SeriesInfo, fetch FetchHistoryFunc, subscribe SubscribeLiveFunc) error
func (c *DataSourceCatalog) RegisterDataSource(src DataSource) error
```

注册时会校验：

- `SeriesInfo` 合法
- `Name` 非空
- source 名称不能重复

### 5.2 数据订阅模型：`DataSub`

```go
type DataSub struct {
    Source    string
    Ins       *orm.Instrument
    TimeFrame string
    WarmupNum    int
    Fields       []string
    SeriesFields []string
    Frequency    orm.FrequencyKind
    Projection   orm.FieldProjection
}
```

说明：

- `Source`：数据源名；空值会归一化为 `kline`
- `Ins`：所有订阅最终都必须挂到一个 sid 上
- `TimeFrame`：订阅周期
- `WarmupNum`：规则周期为预热条数；event 流为观测条数，source 需实现 ObservationWarmupSource 解析真实起点
- `Frequency`：bar/event；event 使用 TimeFrame="event"，合法声明仍需要 reader 支持
- `Projection`：default/all/selected，Fields 读取原始字段、SeriesFields 维护派生数值视图

### 5.3 历史补齐：`EnsureSeriesRange`

统一补齐流程：

1. 读取 `src.Info()`
2. 校验 `sub.Source` / `sub.TimeFrame` 与 source 定义一致
3. 通过 `SeriesStore.Missing(...)` / `SeriesRangeRepo.MissingSeriesRanges(...)` 计算缺口
4. 调 `FetchHistory(...)`
5. 归一化 `DataRecord`
6. 通过 `SeriesStore.WriteBatch(...)` 入库
7. 通过 `SeriesStore.UpdateCoverage(...)` 记录空洞或覆盖范围

`DataSourceCatalog.EnsureRuntimeSeriesRange(...)` / `EnsureSeriesSubsRange(...)` 是运行时补齐入口。

也可以在回测或参数优化前显式补齐已注册的数据源：

```bash
./bot series list
./bot series down --pairs BTC/USDT,ETH/USDT --tables funding_rate \
  --timestart 2025-01-01 --timeend 2026-01-01
```

`series list` 输出包含 source 名称、周期、物理表和字段定义的 JSON。`series down` 中的 `--tables`
按 source 名称筛选；不传时补齐全部已注册 source。下载结束时间会按各 source 的周期截断到最后一个
已闭合区间，QuestDB 下还会等待 `sranges_q` 覆盖范围可见后再退出。

### 5.4 `sranges` 仍然复用 `(sid, table, timeframe)`

当前实现没有为 custom data 另建覆盖范围系统，而是继续复用现有 `sranges` 机制：

- `sid`
- `binding.Table`
- `info.TimeFrame`

这意味着自定义时序和内置 OHLCV 走同一套覆盖范围管理。

覆盖范围更新已经归入 `SeriesStore` / `SeriesRepo`，调用者不再需要在写入后直接拼装 `sranges` 更新逻辑。

### 5.5 运行时管理：`SeriesRuntime` / `SeriesPlan`

回测和实盘启动时不再各自拼装自定义数据补齐逻辑，而是统一由 `source.SeriesRuntime` 管理：

- `newSeriesPlan(...)` 从已加载的 `StratJob` 收集非 `kline` 的 `DataSub`
- 按 `(source, sid, timeframe)` 去重
- 重复订阅保留最大的 `WarmupNum`
- 根据最大预热需求计算统一 `StartMS`
- 回测调用 `SeriesRuntime.Ensure(...)`，只补齐历史
- 实盘调用 `SeriesRuntime.SyncLive(...)`，先补历史，再通过 `ActivateDataSources(...)` 激活实时源

实盘定时刷新交易对后会重新生成计划并补齐新增订阅；`SeriesRuntime` 会记住已激活的 `(source, sid, timeframe)`，避免重复订阅。

### 5.6 TimescaleDB / QuestDB 的字段映射

当前 `SeriesRepo` 两端统一支持：

| 逻辑类型 | TimescaleDB | QuestDB |
|---|---|---|
| `float` | `DOUBLE PRECISION` | `DOUBLE` |
| `int` | `BIGINT` | `LONG` |
| `string` | `TEXT` | `STRING` |
| `bool` | `BOOLEAN` | `BOOLEAN` |
| `json` | `JSONB` | `STRING` |

说明：

- TimescaleDB 中 `json` 会落 `JSONB`
- QuestDB 中 `json` 按字符串保存
- QuestDB 建表使用 `timestamp(...) ... WAL DEDUP UPSERT KEYS(sid, time)`；分区粒度按 timeframe 选择（如 `1m` 用 `WEEK`，`1h` / `1d` 用 `YEAR`，其他默认 `MONTH`）
- PostgreSQL/TimescaleDB 使用 `(sid, time)` 主键 upsert

### 5.7 QuestDB 删除语义：先 `sranges`，超过阈值再物理整理

QuestDB 自定义时序删除不是“永远逻辑删除”，也不是每次删除都立即重写表。

当前规则必须保持为混合删除：

1. 删除请求先写入 `sranges`，把目标 `(sid, table, timeframe, start, stop)` 范围标记为 `has_data=false`。
2. 读取路径必须按 `sranges` 覆盖范围过滤，因此旧 WAL 行即使还留在物理表里，也不会再作为有效数据返回。
3. 当本次删除命中的物理行数占该 sid 在该表总物理行数的比例达到阈值时，才触发物理整理。
4. 物理整理通过创建新表并复制仍然有效的数据来回收空间；新表行数验证通过后，才进行表替换。

当前阈值是 `50%`（`seriesQuestRewriteDeleteRatio = 0.5`）。

重点约束：

- 不要把 QuestDB 自定义时序删除改成始终只依赖 `sranges` 的逻辑删除。
- 不要在低删除比例时频繁创建新表、复制数据、替换表。
- 不要在新表未验证之前删除或替换旧表。
- `sranges` 是删除语义的第一来源；物理整理只是达到阈值后的空间回收手段。

---

## 6. 运行时主链路

### 6.1 Built-in OHLCV 也先转成 `DataSeries`

交易所 Kline 当前仍然是系统内置 source，但进入主链路时已经先转换成 `DataSeries`：

- `orm.NewDataSeriesFromKline(...)`
- `orm.NewDataSeriesFromInfoKline(...)`
- `orm.KlineToDataSeries(...)`

因此无论来源是内置 kline 还是第三方数据，进入 `Trader` 之后都先按统一 `DataSeries` 处理。

### 6.2 `Trader` 的分发规则

`biz.Trader.FeedDataSeries(...)` 当前逻辑：

1. 按所属 Runtime 的品种目录（`catalog.Catalog`）解析并验证标的
2. 非 kline source，或不具备 OHLCV 的事件走 `feedDataOnlySeries(...)`
3. 只有 source=kline 且具备 OHLCV 的事件走 `feedClosedSeries(...)`

不能仅根据字段恰好包含 open/high/low/close 就把自定义 source 当成交易 K 线。

因此：

- **纯通用数据**：进入 `OnData` + `DataHub`
- **内置 kline 且有 OHLCV**：进入主/辅助 K 线角色，主周期交给 `OnBar`（若设置）或 `OnData`，辅助周期交给 `OnData`；自定义源即使有 OHLCV 形态仍走 Custom

### 6.3 新旧策略回调优先级

当前实现遵循：

#### 闭合主序列 / 闭合 side-input

- 主周期事件：设置了 `OnBar` 时只调用 `OnBar`，否则调用 `OnData(Role=Main)`；同一事件不会调用两个回调
- 辅助周期、自定义与派生事件：只调用 `OnData`，自定义订阅必须配置 `OnData`

#### websocket 数据

- 在 `OnDataSubs` 中用 `s.Feeds().Ws(strat.WsTrade|WsDepth|WsKline, pair)` 声明订阅（`pair` 为 `""` 或 `_cur_` 表示任务自身品种）；逐笔、盘口、实时 K 线分别以 `DataRoleTrades/DataRoleDepth/DataRoleLive` 进入 `OnData`（`ev.Trades`、`ev.Depth`、`ev.Row`）
- 没有 `OnData` 的策略不会注册 ws 订阅

### 6.4 `DataHub` 作为统一运行时缓存

`StratJob.DataHub` 统一缓存按 `(timeframe, source, sid)` 索引的处理后字段：

```go
type DataHub struct {
    // 内部按 timeframe -> source -> sid 保存 *DataFields
}

func (d *DataHub) Get(tf, source string, sid int32) *DataFields
func (d *DataHub) AllReady() bool

type DataFields struct {
    DoneMS    int64
    TimeMS    int64
    Source    string
    Sid       int32
    TimeFrame string
    Closed    bool
    IsWarmUp  bool
}

func (d *DataFields) Series(name string) *banta.Series
func (d *DataFields) Float64(name string) float64
func (d *DataFields) Int64(name string) int64
func (d *DataFields) Raw(name string) any
func (d *DataFields) RawValue(name string) (any, bool)
func (d *DataFields) Has(name string) bool
```

`RawValue` 的存在标记保留显式 nil 与缺键，数值历史是派生视图，NULL/缺失点为 NaN。job.Data(sub) 从本 job 的 DataHub 取视图，不查询数据库。

`AllReady()` 使用当前 Hub 已处理事件的最大 `EndMS` 作为事件时间，只检查在该时间点应当闭合的周期。例如 16:05 会要求 1m 和 5m 的全部订阅 `DoneMS >= 16:05`，不会要求尚未闭合的 15m。订阅会在首个事件前预注册，因此尚未收到过的数据源不会被误判为已就绪。AllReady 是周期闭合检查，不能作为 event/稀疏数据的新鲜度或严格 PIT 屏障。

---

## 7. 策略层使用规范

### 7.1 新策略应优先使用的新接口

推荐使用：

- `OnData`
- `OnDataSubs`
- `job.DataHub`

示例：

```go
func init() {
	strat.RegisterStrategy("macro_demo", func(_ *config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "macro_demo",
			},
			Handlers: strat.Handlers{
				OnDataSubs: func(job *strat.StratJob) []*strat.DataSub {
					return []*strat.DataSub{
						{
							Source:       "macro_cpi",
							Ins:          job.Ins,
							TimeFrame:    "1d",
							WarmupNum:    30,
							Fields:       []string{"value", "revision"},
							SeriesFields: []string{"value"},
						},
					}
				},
				OnData: strat.RouteData(strat.DataHandlers{
					Custom: func(job *strat.StratJob, data *strat.DataEvent) {
						if data.Source != "macro_cpi" {
							return
						}
						value := data.Series("value")
						revision := data.Int64("revision")
						if !job.DataHub.AllReady() {
							return
						}
						latest := job.DataHub.Get("1d", "macro_cpi", data.Sid)
						_, _, _ = value, revision, latest
					},
				}),
			},
		}
	})
}
```

`DataEvent` 嵌入了 `*DataFields`，因此字段读取方式不变；同时提供 `Role`、`Symbol`、`Env`、`IsMain()` 和 `IsKline()`；事件由任务复用，仅在回调内有效。没有辅助或自定义订阅的策略可直接赋值 `OnData`，无需包装。需要过滤或分别处理主周期、辅助 K 线和自定义数据时，使用：

```go
OnData: strat.RouteData(strat.DataHandlers{
    Main: func(job *strat.StratJob, data *strat.DataEvent) {
        // 主周期逻辑（也可直接写 OnBar）
    },
    Info: func(job *strat.StratJob, data *strat.DataEvent) {
        // 辅助周期逻辑：data.Env 是该品种/周期的 BarEnv
    },
    Custom: func(job *strat.StratJob, data *strat.DataEvent) {
        // 自定义时序逻辑
    },
})
```

### 7.2 已删除的旧接口

- `OnInfoBar`、`OnWsTrades`、`OnWsDepth`、`OnWsKline`、`OnWsData` 已删除；改用 `OnData` 的 `Info` 角色与 `s.Feeds().Ws`。
- `OnPairInfos`/`PairSub`/`Spec.WsSubs` 已删除；辅助 K 线用 `s.Feeds().Ref` 在 `OnDataSubs` 声明（`DataSub{Source: "kline", ...}`），以 `DataRoleInfo` 进入 `OnData`。
- `OnBar` 保留为主周期语法糖，同一事件不会同时调用 `OnBar` 与 `OnData`。

### 7.3 新代码不要再把 Kline 当作通用自定义数据契约

当前规范是：

- 通用数据 -> `DataSeries`
- OHLCV 兼容 -> `AsKline`
- 旧 Kline 接口已删除

不要再新增以固定 `kline` 字段命名的通用数据接口、存储契约或回调。

---

## 8. 回测与实盘说明

### 8.1 回测链路

`BackTestLite` / `BackTest` 已统一改为消费 `DataSeries`：

- `FeedDataSeries(evt *orm.DataSeries)` 成为回测主入口
- 仅内置 source=kline 且具备 OHLCV 的事件进入 K 线撮合、账户和报表逻辑；自定义 OHLCV 形态不会改变角色
- 对纯通用数据，直接进入 `Trader` 的 `OnData` 分发链路
- 独立时序表通过通用历史 feeder 读取，并和 kline feeder 一起按事件结束时间排序回放

### 8.2 实盘链路

`LiveShell` 已统一改为消费 `DataSeries`：

- 闭合 kline 仍通过内置 OHLCV 适配器进入 `FeedDataSeries`
- 有 kline 扩展字段订阅时，缺字段的闭合行按并集回读并合并到 DataSeries.Values；已有键（包括显式 NULL）不覆盖
- websocket 闭合/未闭合行以 `DataRoleLive` 进入 `OnData`

### 8.3 策略编译与回测验证位置

策略编译和回测仍应在 `../banstrats` 侧完成，以确保：

- 策略代码和 banbot 接口同步编译
- `OnBar` / `OnDataSubs` 的 `Ref` 与 `OnData` 的各角色同时得到验证
- 回测报表对比基于真实策略项目，而不是只跑 banbot 单仓库单元测试

---

## 9. 最终规范

1. **统一数据模型使用 `DataSeries`，不是 `Kline` / `InfoKline`。**
2. **统一仓储名称使用 `SeriesRepo`。**
3. **品种（`orm.Instrument`）身份只认 `scope + symbol`；source 由数据源 catalog 中的名称区分。**
4. **资产类别、合约形态、币种是品种的字段，场所/数据商代码是别名，都不参与 sid 身份判定；自定义品种用 `Catalog.Register` 显式登记。**
5. **`SeriesBinding.SIDColumn` 可为空，默认 `sid`。**
6. **内部通用数据链路一律使用 `DataSeries` / `DataRecord` / `SeriesInfo` / `SeriesBinding`。**
7. **新功能使用通用 DataSeries；旧 Kline 策略接口和默认 OHLCV 查询只用于兼容视图。**
8. **Spider/BanIO 的 JSON payload 需要类型恢复校验，不能宣称 map 的 Go 类型自动无损往返。**
9. **QuestDB 写后读等待目标可见，替换前验证快照，超时保留恢复标记。**
10. **所有新接入的第三方时序数据都应先注册 source，再通过 `DataSub + Instrument.ID（sid）` 接入统一主链路。**
11. **管理端和 Dashboard 的明细查看统一使用 `/api/kline/series`；该接口只读，不替代数据源的写入与补齐流程。**
12. **性能优化不得回退 v0.4.3 的任意时序数据和 K 线自定义列能力；`DataSeries.Values` 是必须保留的通用兼容边界。**
