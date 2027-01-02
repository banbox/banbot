# 自定义时序数据：架构与实现

本文描述任意时序数据的内部架构：统一数据模型、存储与数据源接口、运行时主链路和两种后端（TimescaleDB 与 QuestDB，同等重要，行为一并保证）的差异。怎样定义、读写、订阅数据见 [时序数据使用指南](series_usage.md)；面向用户的完整说明（内置数据源、回测资金费结算、注册示例）见 [bandoc 自定义时序数据](../bandoc/zh-CN/guide/custom_data.md)。API 以源码为准。

## 1. 接入方式与查看

- 数据与 K 线一一对齐：`series.KLineSeriesStore` 写入品种所在行情表族 `bar_<family>_<timeframe>` 的扩展列。
- 数据有独立周期或字段：`series.SeriesStore` 写独立时序表，并注册为 `source.DataSource`。

`KLineSeriesStore` 的写入只 UPDATE 已有 `(sid, time)` 行，目标行不存在返回错误，不会插入不完整的 OHLCV；`Ensure/Write` 自动为表增加扩展列（TimescaleDB 的 K 线表时间列为 `time`，QuestDB 为 `ts`，`NewKLineSeriesInfo` 按后端解析）；QuestDB 写入后等待目标行可见。扩展列名不能与所在表族的内置列及 `sid`、`time`、`ts`、`end_ms` 冲突；非默认表族（stock/future/fx）的表上也不能使用默认族的 `quote`、`buy_volume`、`trade_num` 作列名（表族列见 [project/02_data_storage.md](project/02_data_storage.md)「行情表族」）。

运行时把相同 `(source, sid, timeframe)` 的订阅合并（`WarmupNum` 取最大、`Fields` 取并集）后一次查询。`OnBar` 只消费 OHLCV，扩展字段经 `OnData`/`DataHub` 提供。

### 1.1 WebUI / Dashboard 查看

已注册的任意时序数据可在开发端“数据”页（序列覆盖与数据源列表的 View 入口，页面 `web/ui/src/routes/(dev)/data/series`）和 Dashboard 的“数据”页（`routes/dash/series`）查看。底层是只读接口（开发端 `GET /api/kline/series`，机器人端 `GET /api/bot/kline/series`；`web/base/ops_kline.go` 的 `get_series`）：

```text
source=<source>&sid=<sid>&timeframe=<tf>&start=<ms>&end=<ms>&limit=<n>&fields=a,b
```

`source` 为已注册数据源名（内置 `kline` 同样可读），`sid` 为 `Instrument.ID`，`fields` 只接受 `SeriesInfo.Binding.Fields` 中的列。未填起止时间时读最近 30 天；每页默认 100 行、最多 1000 行。返回保留 `DataSeries` 的时间区间、闭合状态和 `Values`（`float/int/string/bool/json` 都可直接检查）。查看器不执行写入、补齐或删除。

## 2. 统一数据模型

### 2.1 运行时事件 `DataSeries`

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
    // 另有未导出字段
}
```

- `Source` 区分 `kline` / `funding_rate` / 自定义来源；`Sid` 是检索与分发的主键；`Ins` 在 K 线与交易路径上带标的；`Adj` 只对内置 OHLCV 链路有意义。
- `Values` 是任意字段读写和跨数据源传递的核心兼容能力，不引入 typed OHLCV 快速路径：默认 K 线字段和扩展列都经它传递，聚合、复权、序列化、DataHub、feeder、回测和实盘回调都保留自定义字段及其类型/NULL 语义。
- `data.Feeder` / `data.Provider` 回调是 `data.FnDataSeries`；`biz/trader.Trader.FeedDataSeries` 是交易主入口；`runtime.LiveShell`、`opt.BackTestLite`、`opt.BackTest` 统一消费 `DataSeries`；`strat.DataHub` 把它处理为按订阅隔离的 `DataFields`。

内置 OHLCV 经 `orm.NewDataSeriesFromKline` / `NewDataSeriesFromInfoKline` 进入同一总线；只有兼容订单/指标路径时才用 `orm.AsKline` 临时投影成 `InfoKline`。当 `Values` 至少含 `open/high/low/close/volume`（可选 `quote/buy_volume/trade_num`）时可投影。K 线是内置适配层，不是统一数据抽象。

### 2.2 存储行与表结构

```go
type DataRecord struct {
    Sid    int32
    TimeMS int64
    EndMS  int64
    Closed bool
    Values map[string]any
}

type SeriesField struct{ Name, Type, Role string }

type SeriesBinding struct {
    Table      string
    PerFamily  bool   // K 线扩展：按目标品种的表族解析 bar_<family>_<tf>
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

- `orm.NewSeriesInfo(name, tf, fields)` 按 `name_tf` 生成表名（`funding_rate_1h`），时间/结束/sid 列默认 `ts` / `end_ms` / `sid`；`orm.NormalizedSeriesBinding` 把空 `SIDColumn` 补成 `sid`。
- 字段类型 `float/int/string/bool/json`。`Values` 按 `Binding.Fields` 写入固定列：数据库规范化 float/int、编码 JSON，未声明字段不会自动建列，固定列往返不能恢复写入前的缺键状态或所有 Go 类型；运行时保留具体类型、NULL 与缺键。
- 写入前 sid 必须确定；`Sid=0` 的行由 `SeriesStore` / `EnsureSeriesRange` 补成目标 `Instrument.ID`。

| 逻辑类型 | TimescaleDB | QuestDB |
|---|---|---|
| `float` | `DOUBLE PRECISION` | `DOUBLE` |
| `int` | `BIGINT` | `LONG` |
| `string` | `TEXT` | `STRING` |
| `bool` | `BOOLEAN` | `BOOLEAN` |
| `json` | `JSONB` | `STRING` |

TimescaleDB 以 `(sid, ts)` 为主键 upsert；QuestDB 建表为 `timestamp(ts) PARTITION BY <粒度> WAL DEDUP UPSERT KEYS(sid, ts)`，分区粒度按 timeframe：`1m` 用 `WEEK`，`1h`/`1d` 用 `YEAR`，其余 `MONTH`。

### 2.3 列级聚合与复权

`Instrument.AggRules` 是 JSON 文本列（TimescaleDB 表 `instrument`，QuestDB 表 `instrument_q`，列均为 `agg_rules`），key 为列名、value 为规则：

```json
{"open":"first","high":"max","low":"min","close":"last","volume":"sum","rate":"avg"}
```

规则 `min max last first sum avg mid`，可用 `orm.RegisterAggRule(name, fn)` 注册自定义规则；未配置、未注册或非法值按 `last`。内置 OHLCV 字段按固定 K 线语义聚合，扩展列按 `Instrument.AggRule(field)` 读取。

复权类别同样按列：表族内置列由 `orm.BarField.Adj` 定义（价格类 `AdjScalePrice`、数量类 `AdjScaleVolume`、其余不调整），扩展列默认不调整，需要随价格或数量换算时用 `orm.RegisterFieldAdjRule(name, scale)`；feeder 复权后 `Values["factor"]` 为已应用的价格比，`DataSeries.RawFloat(key)` 还原原始值。

### 2.4 品种身份

所有序列挂在一个 sid 上，sid 属于证券主表里的 `orm.Instrument`，身份是 `(Scope, Symbol)`：`Scope` 对上市品种为 ISO 10383 MIC，对加密/场外为场所 ID（如 `binance`），没有任何场所列出的自定义/抽象品种为 `orm.ScopeCustom`（`custom`）。资产类别 `Asset`、形态 `Kind`（`KindSpot/KindPerp/KindFuture/KindOption`）、`Inverse`、`Base/Quote/Settle` 是普通字段，不参与身份也不从符号解析；各场所/数据商的写法记在别名 `orm.SymbolAlias`（`Source` + `RawID`）。source 由数据源 catalog 中的名称区分。

品种目录是各 Runtime 自己的 `*catalog.Catalog`（`orm/catalog`，没有进程级目录）：Runtime 内为 `runtime.Runtime.Symbols`；数据源实现 `source.EnvBinder`（`BindEnv(env source.Env)`）取得运行时窗口；独立工具用 `catalog.NewCatalogWithStorage(storage, nil, venue)`。自定义标的用 `Catalog.Register(ctx, &orm.Instrument{...})` 登记（示例见 bandoc「注册数据源」）：同一 `(Scope, Symbol)` 重复登记幂等并返回同一 sid，事实不同时追加新版本；QuestDB 下等待新行可见后才返回，超时返回错误并保留恢复标记，重试即可。登记后用 `Catalog.Get(scope, symbol)` / `BySID(sid)` 取回。交易所品种由 `Catalog.SyncVenue` / 运行时的品种登记写入。

## 3. 仓储与数据源

### 3.1 `SeriesRepo` 与 `SeriesStore`

```go
type SeriesRepo interface {
    EnsureSeriesTable(ctx context.Context, info *orm.SeriesInfo) *errs.Error
    InsertSeriesBatch(ctx context.Context, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error
    QuerySeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, limit int) ([]*orm.DataRecord, *errs.Error)
    DeleteSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error
    UpdateSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error
    UpdateSeriesCoverage(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, rows []*orm.DataRecord) *errs.Error
    GetSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32) (int64, int64, *errs.Error)
}
```

业务代码用更高层的 `series.SeriesStore`（`series.NewSeriesStore(series.NewSeriesRepo(storage))`，或 `series.SeriesStoreOf(catalog)`）：`Ensure`、`Write/WriteBatch`（`DataRecord`）、`WriteSeries/WriteSeriesBatch`（运行时事件）、`Read`（返回 `[]*orm.DataSeries`）、`Delete`、`Missing`、`FillMissing`、`Coverage`、`UpdateCoverage`、`Bind`（返回 `BoundSeriesStore`）。写入后通过 `SeriesRepo.UpdateSeriesCoverage` 更新覆盖范围，调用者不必自己拼 `sranges`。

### 3.2 数据源接口

```go
type DataSource interface {
    Info() *orm.SeriesInfo
    FetchHistory(ctx context.Context, sub *orm.Subscription, startMS, endMS int64) ([]*orm.DataRecord, error)
    SubscribeLive(ctx context.Context, subs []*orm.Subscription, sink DataSink) error
}
```

`series.DataSub`、`strat.DataSub` 都是 `orm.Subscription` 的别名。可选能力接口：`source.PagedHistorySource`（`FetchHistoryPage`，限制单次抓取量）、`source.ObservationWarmupSource`（`WarmupStart`，event 流按真实观测解析预热起点）、`data/live.ManagedLiveSource`（`SubscribeManaged`，返回独立的 Stop/Join 句柄）。

进程级注册入口只保存定义；复杂源应提供工厂，每个 Runtime 实例化自己的源（只注册共享实例会被显式 Runtime catalog 拒绝）。运行时用所属 `DataSourceCatalog`：

```go
func RegisterDataSourceFactory(name string, factory DataSourceFactory) error
func RegisterFuncDataSource(info *orm.SeriesInfo, fetch FetchHistoryFunc, subscribe SubscribeLiveFunc) error // 同时注册实例工厂
func (c *DataSourceCatalog) RegisterDataSource(src DataSource) error
```

注册校验 `SeriesInfo` 合法、`Name` 非空、source 名不重复（内置源的名字同样不可用）。

### 3.3 订阅 `orm.Subscription`

```go
type Subscription struct {
    Source       string
    Ins          *Instrument
    TimeFrame    string
    WarmupNum    int
    Fields       []string
    SeriesFields []string
    Frequency    FrequencyKind
    Projection   FieldProjection
    // Derived、Hidden 为派生订阅内部使用
}
```

- `Source` 空值归一为 `kline`；`Ins` 必须带 sid；`Frequency` 为 `bar`/`event`，event 使用 `TimeFrame="event"`，kline 源只能是 bar；`Projection` 为 `default/all/selected`。
- `WarmupNum`：规则周期为预热条数；event 流为观测条数，由 `ObservationWarmupSource` 解析真实起点，缺少该能力即失败。
- `Fields` 读取原始字段，`SeriesFields` 维护派生数值视图（并自动并入读取投影）。

### 3.4 历史补齐

`DataSourceCatalog.EnsureSeriesRange` 的流程：读取 `src.Info()` → 校验 `sub.Source/TimeFrame` 与定义一致 → `SeriesStore.Missing`（`SeriesRangeRepo.MissingSeriesRanges`）求缺口 → `FetchHistory` → 归一化 `DataRecord` → `SeriesStore.WriteBatch` → `UpdateCoverage` 记录空洞或覆盖。`EnsureRuntimeSeriesRange` / `EnsureSeriesSubsRange` 是运行时入口；命令行 `series list/down/fin-down/ref-sync` 见 bandoc 的“手动回填与检查”。

覆盖范围沿用 `sranges` 机制，键为 `(sid, binding.Table, info.TimeFrame)`，自定义时序与内置 OHLCV 共用。

### 3.5 回测与实盘的接入

- 回测：`opt.BackTest` 经 `source.SeriesRuntime`（`NewSeriesRuntimeWithCatalog`）规划并 `Ensure` 补齐历史：从已加载的 `StratJob` 收集非 `kline` 订阅，按 `(source, sid, timeframe)` 去重（重复订阅保留最大 `WarmupNum`），按最大预热需求计算统一起点；基本面时点视图在 `Ensure` 里同步加载，不占数据源。独立时序表由通用历史 feeder 读取，与 K 线 feeder 按事件结束时间排序回放。
- 实盘与回放：`DataSourceCatalog.CompileSubscriptionPlan` 把各消费者的订阅编译成不可变的 `SubscriptionPlan`（先做观测预热预检），`data/live.LiveProvider.PrepareSubscriptionPlan` → `Activate` 安装并管理 live 订阅的 Stop/Join；交易对刷新后重新编译计划并补齐新增订阅。可选数据源失败后退避重订阅，缺失行不补发。计划与安装状态机见 [project/02_data_storage.md](project/02_data_storage.md)。

### 3.6 QuestDB 删除语义

QuestDB 自定义时序删除是混合方案，必须保持：

1. 删除请求先写入 `sranges`，把目标 `(sid, table, timeframe, start, stop)` 标记为 `has_data=false`。
2. 读取路径按 `sranges` 覆盖范围过滤，旧 WAL 行即使留在物理表也不会作为有效数据返回。
3. 当本次删除命中的物理行数占该 sid 在该表总物理行数的比例达到阈值（`seriesQuestRewriteDeleteRatio = 0.5`）时才触发物理整理。
4. 物理整理创建新表并复制仍有效的数据，新表行数验证通过后才替换。

不要改成永远只靠 `sranges` 的逻辑删除，不要在低删除比例时频繁重建表，不要在新表验证前删除或替换旧表。写后读与表替换的一般规则见 [project/02_data_storage.md](project/02_data_storage.md) 的“QuestDB WAL 规则”与 §9。

## 4. 运行时主链路

### 4.1 `Trader` 分发

`biz/trader.Trader.FeedDataSeries` 按所属 Runtime 的品种目录解析并验证标的，然后：

- source 为 `kline` 且具备 OHLCV 的事件走 `feedClosedSeries`，成为主/辅助 K 线角色（不属于任何已配置市场的品种只作为参考 K 线）；
- 其余事件（包括字段恰好含 open/high/low/close 的自定义 source）走 `feedDataOnlySeries`，以 Custom 角色进入 `OnData` + `DataHub`。

### 4.2 策略回调

`OnData(job, *DataEvent)` 是唯一的数据入口，`ev.Role` 为 `DataRoleMain/Info/Custom/Derived/Trades/Depth/Live`；`OnBar` 是主周期 K 线的语法糖，设置后主周期事件只交给它，其余事件仍进 `OnData`，同一事件不会调用两个回调。`OnDataSubs` 是唯一的订阅入口（其他周期/品种用 `s.Feeds().Ref`，推送流用 `s.Feeds().Ws(WsTrade|WsDepth|WsKline, pair)`，`pair` 为 `""` 或 `_cur_` 表示任务自身品种；推送以 `DataRoleTrades/Depth/Live` 进入 `OnData`，没有 `OnData` 的策略不注册 ws 订阅）。自定义订阅必须配置 `OnData`。旧接口的迁移见 [bandoc 策略 API 迁移](../bandoc/zh-CN/guide/strat_api_migration.md)。

### 4.3 `DataHub`

`StratJob.DataHub` 缓存按 `(timeframe, source, sid)` 索引的处理后字段：

```go
func (d *DataHub) Get(tf, source string, sid int32) *DataFields
func (d *DataHub) AllReady() bool

type DataFields struct {
    DoneMS, TimeMS int64
    Source         string
    Sid            int32
    Symbol         string
    TimeFrame      string
    Closed, IsWarmUp bool
    // 未导出的字段值与数值历史
}

func (d *DataFields) Series(name string) *ta.Series // banta
func (d *DataFields) Float64(name string) float64
func (d *DataFields) Int64(name string) int64
func (d *DataFields) String(name string) string
func (d *DataFields) Raw(name string) any
func (d *DataFields) RawValue(name string) (any, bool)
func (d *DataFields) RawValues() map[string]any
func (d *DataFields) Has(name string) bool
```

`RawValue` 的存在标记区分显式 nil 与缺键；数值历史是派生视图，NULL/缺失点为 NaN。`job.Data(sub)` 从本 job 的 DataHub 取视图，不查询数据库。`DataEvent` 嵌入 `*DataFields`，另带 `Role`、`Symbol`、`Env`、`Trades`、`Depth`、`Row`、`View`，事件由任务复用，仅在回调内有效。

`AllReady()` 以 Hub 已处理事件的最大 `EndMS` 为事件时间，只检查在该时刻应当闭合的周期（16:05 要求 1m 与 5m 的订阅 `DoneMS >= 16:05`，不要求未闭合的 15m）；订阅在首个事件前预注册，未收到过数据的源不会被误判为就绪。它是周期闭合检查，不是 event/稀疏数据的新鲜度或严格 PIT 屏障。

### 4.4 回测与实盘入口

- 回测：`FeedDataSeries(evt *orm.DataSeries)` 是主入口；只有 source=`kline` 且具备 OHLCV 的事件进入撮合、账户和报表，自定义 OHLCV 形态不改变角色。
- 实盘：闭合 K 线经内置 OHLCV 适配器进入 `FeedDataSeries`；有 K 线扩展字段订阅时，缺字段的闭合行按并集回读并合并到 `Values`，已有键（包括显式 NULL）不覆盖；websocket 闭合/未闭合行以 `DataRoleLive` 进入 `OnData`。

## 5. 规范

1. 统一数据模型是 `DataSeries`（运行时）与 `DataRecord`/`SeriesInfo`/`SeriesBinding`（存储），仓储名称 `SeriesRepo`；不再新增以固定 `kline` 字段命名的通用接口、存储契约或回调。
2. 品种身份只认 `scope + symbol`；资产类别、合约形态、币种是字段，场所/数据商代码是别名。
3. 新接入的第三方时序数据先注册 source，再经 `DataSub + Instrument.ID` 接入主链路；旧 Kline 接口与默认 OHLCV 查询只用于兼容视图。
4. Spider/BanIO 的行情流对 `Values` 做带类型标记的二进制编码（见 [banio.md](banio.md)），只有 JSON 兜底类型的数字变为 float64；不要宣称任意 Go 类型的无损往返。
5. QuestDB 写后读等待目标可见，替换前验证快照，超时保留恢复标记。
6. 性能优化不得退回固定 K 线字段模型；`DataSeries.Values` 是必须保留的通用兼容边界。
