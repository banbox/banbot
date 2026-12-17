---
title: "orm 包"
---

orm 包提供了数据库访问和数据模型定义的功能。

**包结构**：`orm` 根包只含运行时模型与纯逻辑（`DataSeries`、`DataRecord`、`SeriesInfo`、`Instrument`、`Subscription`、`BarFamily`、`FactorLine` 等），实现位于子包：`orm/storage`（`Storage`、`Queries`、`Backend`）、`orm/catalog`（`Catalog`、`SIDAllocator`、品种同步）、`orm/series`（`SeriesStore`/`SeriesRepo`、K 线读写、sranges）、`orm/adjust`（因子线与公司行为存储）、`orm/download`（历史下载、补数与自动补数读取、公司行为同步）、`orm/refdata`（成员、参考序列、汇率）、`orm/fin`（基本面）、`orm/calendarstore`（日历存储）、`orm/roll`（换月规则）、`orm/archive`（导入导出）、`orm/readmodel`（只读目录与覆盖契约）、`orm/sqlitex`（本地 SQLite 辅助库）。下文签名里的 `(q *Queries)` 方法都挂在对应子包的 `Store` 视图上：`series.On(q).Read(...)`、`catalog.On(q).AddInstruments(...)`、`adjust.On(q).GetFactorLine(...)`、`download.On(q).AutoFetchSeries(...)`，`On(q)` 只是对 `*storage.Queries` 的零开销包装。

## Runtime 存储与品种目录

显式运行器将 `storage.Storage` 和 `catalog.Catalog` 注入 Runtime。Storage 是连接与后端能力的显式依赖，Catalog 保存任务自己的品种目录（证券主表的内存视图）、订阅和恢复目录；创建共享外部资源的入口负责关闭它们。orm 没有进程级默认存储、连接池或 SeriesStore：需要存储的入口都显式接收 `*storage.Storage`（或绑定了存储的 `Catalog`）。

## 重要结构体

### AdjFactor
品种复权线上的一个存储点（表 `adj_factors`，QuestDB 为 `adj_factors_q`），表示从 `StartMs` 到下一个点之间的状态。

字段：
- `Sid int32` - 品种 sid
- `SubID int32` - 连续合约从 `StartMs` 起交易的合约 sid，普通品种为 0
- `StartMs int64` - 除权时间或换月时间（UTC 毫秒）
- `Factor float64` - 累计后复权价格因子
- `Share float64` - 累计股本因子，未知时为 1

### 交易日历
`(s *Instrument) Calendar() *calendar.Calendar` 返回品种的交易日历；nil 品种、全天交易的品种以及未经品种目录发布的品种返回 `calendar.FullDay`。`(s *Catalog) Calendar(ins *Instrument)` 对不是由该目录发布的品种同样有效。

### Instrument
证券主表中一个品种的一个版本。身份为 `(Scope, Symbol)`：上市品种的 `Scope` 是上市交易所的 ISO 10383 MIC，其余（加密、场外）是场所 ID（如 `binance`），自定义/抽象品种为 `ScopeCustom`（`custom`）。同一上市品种经多个场所访问仍是同一个 `Instrument`、同一个 `ID`。

字段：
- `ID int32` - sid，每个 `(Scope, Symbol)` 只分配一次
- `Ver int64` - 版本生效时间（UTC 微秒），0 表示尚未落库
- `Symbol string`、`Scope string` - 身份
- `Asset string` - 资产类别（banexg `Asset*`：crypto/stock/etf/index/future/forex/cfd/bond），空按 crypto
- `Kind string` - 合约形态：`KindSpot`/`KindPerp`/`KindFuture`/`KindOption`，空按 spot
- `Inverse bool` - 是否反向（币本位）合约
- `Product string` - 衍生品的品种根
- `Base`、`Quote`、`Settle string` - 基础、计价、结算币种（字段，不从符号解析）
- `Multiplier`、`Tick`、`TickLadder`、`Lot`、`MinQty`、`Fractional`、`MarginRate`、`MaxLeverage`、`Maker`、`Taker` - 交易规则事实
- `ListMs`、`DelistMs`、`Expiry int64`，`Strike float64`，`OptType string`，`UnderlyingSid int32` - 上市、退市、到期与期权信息
- `CalendarID`、`TZ string` - 交易日历与时区
- `Status string` - 特殊状态，空为正常
- `RuleOverrides string` - 品种自身的规则覆盖（JSON）
- `Combined bool` - 是否为组合品种
- `AggRules string` - 自定义字段聚合规则 JSON
- `Rules InsRules`、`Fees InsFees`、`Margin rule.SpecMargin` - 其余规则、费用、保证金事实（JSON 列）

方法：`Key()` 返回 `scope:symbol`；`IsContract()` 判断是否为合约（perp/future/option）；`Spec()` 还原 `rule.Spec`；`ToShort()` 返回展示名；`BarFamily()`、`BarTable(timeFrame)` 返回所属行情表族与物理表；`Calendar()` 返回交易日历；`VerTime()` 返回版本时间；`Clone()`、`SameFacts(o)`；需要市场类型字符串时只在 banexg 边界用 `market.MarketTypeOf(kind, inverse)`；其余使用 `Asset`、`Kind`、`Inverse` 与市场标签（`Catalog.MarketLabel(ins)`）。

主表按版本追加：只有落库事实变化时才写入新版本，sid 不变。`NewInstrument(venueID string, info *banexg.ExgInfo, market *banexg.Market) (*Instrument, error)` 由交易所市场构建品种（`ID`、`Ver` 未设置）。

### SymbolAlias
某个来源对品种的写法到 sid 的映射。

字段：
- `Sid int32` - 品种ID
- `Source string` - 来源；场所别名为场所 ID
- `RawID string` - 来源自己的代码；场所别名为该场所的符号
- `StartMs`、`EndMs int64` - 生效区间 `[StartMs, EndMs)`，`EndMs` 为 0 表示未结束

### 行情表族（BarFamily）
K 线按资产形态存入不同的表族，物理表名为 `bar_<family>_<tf>`（`BarTable(family, timeFrame)`），存储周期为 `1m`、`5m`、`15m`、`1h`、`1d`（`StoredKlineTimeframes()`）。每个表族在 `open/high/low/close/volume` 之外有自己的列：

| 表族 | 品种 | 额外列 |
| --- | --- | --- |
| `crypto`（`BarFamilyCrypto`） | 加密资产，以及未设置 `Asset` 的品种 | `quote`、`buy_volume`、`trade_num` |
| `stock`（`BarFamilyStock`） | 股票、ETF、指数 | `amount`、`pre_close`、`limit_up`、`limit_down` |
| `future`（`BarFamilyFuture`） | 期货，以及股票/ETF/指数期权 | `amount`、`oi`、`settle`、`pre_settle` |
| `bond`（`BarFamilyBond`） | 债券 | `amount`、`pre_close`、`limit_up`、`limit_down`、`yield`、`accrued` |
| `fx`（`BarFamilyFX`） | 外汇、CFD | 无 |

`BarFamilyFor(asset, kind string) *BarFamily` 与 `Instrument.BarFamily()` 返回品种所属表族，`Instrument.BarTable(timeFrame)` 返回其物理表；`BarFamilies()`、`BarFamilyByName(name)`、`ParseBarTable(table)`、`IsBarTable(table)`、`BarTables(timeFrame)`、`StoredBarTables()` 用于枚举与解析。`BarFamily.Fields` 中的每个 `BarField` 给出列名、类型（`float`/`int`）、聚合规则 `Agg`（first/max/min/last/sum）与复权缩放类别 `Adj`（`AdjScalePrice`/`AdjScaleVolume`/`AdjScaleNone`）。`oi` 与 `settle` 只写在当日的日线上；`pre_close`、`limit_up`、`limit_down`、`settle`、`pre_settle`、`oi` 来自场所的涨跌停与结算能力（`EnrichBars`），不来自 K 线本身。列名常量：`FieldAmount`、`FieldPreClose`、`FieldLimitUp`、`FieldLimitDown`、`FieldSettle`、`FieldPreSettle`、`FieldYield`、`FieldAccrued`、`FieldOpenInterest`。

### InsKline
K线插入任务结构体，用于管理K线数据的插入操作。

字段：
- `Sid int32` - 品种 sid
- `Timeframe string` - 时间周期
- `Ts time.Time` - 任务创建时间
- `StartMs int64` - 开始时间戳（毫秒）
- `StopMs int64` - 结束时间戳（毫秒）

### SRange
时序数据覆盖范围结构体，用于记录 K 线和自定义序列的已覆盖或确认无数据区间。

字段：
- `Sid int32` - 品种 sid
- `Table string` - 物理时序表名
- `Timeframe string` - 时间周期
- `StartMs int64` - 开始时间戳（毫秒）
- `StopMs int64` - 结束时间戳（毫秒）
- `HasData bool` - 此区间是否包含有效数据

### KlineUn
未完成 K 线数据结构体，包含尚未闭合的原始数据。

字段：
- `Sid int32` - 品种 sid
- `StartMs int64` - 开始时间戳（毫秒）
- `StopMs int64` - 结束时间戳（毫秒）
- `ExpireMs int64` - 未完成 K 线过期时间戳（毫秒）
- `Timeframe string` - 时间周期
- `Open float64` - 开盘价
- `High float64` - 最高价
- `Low float64` - 最低价
- `Close float64` - 收盘价
- `Volume float64` - 成交量
- `Quote float64` - 成交额
- `BuyVolume float64` - 主动买入成交量
- `TradeNum int64` - 成交笔数

### InfoKline
带有附加信息的K线数据结构体。

字段：
- `PairTFKline *banexg.PairTFKline` - 基础K线数据
- `Sid int32` - 品种 sid
- `Adj *AdjInfo` - 价格调整信息
- `IsWarmUp bool` - 是否为预热数据

### 连续合约换月表
`Instrument.Combined` 的品种按 `adj_factors` 里的换月表（`sub_id` = 该段合约 sid，`factor` 累计后复权因子）逐段读取各自合约的 K 线，行的 `Adj.Instrument` 为所属合约。换月表由本地已存的各合约日线派生（`(q *Queries) SyncRollTable(ctx, cont *Instrument, rule RollRule) (*RollSyncResult, *errs.Error)`，只追加、不改写已存点，冲突在 `RollSyncResult.Conflicts` 中上报）或由场所派生（`SyncRollTableFromVenue(ctx, cont, fetcher banexg.ContractChainFetcher, params)`，按场所给出的当前主力合约追加）。`RollRule{Kind, Rank, LeadDays, ExpiryDays}` 的 `Kind` 为 `RollKindLead`（`lead`，默认）、`RollKindCalendar`（`calendar`）或 `RollKindVenue`（`venue`）。`Catalog.ContractsOf(cont)` 返回连续合约对应的各到期合约，`Catalog.RollRuleOf(ins)` 返回其规则，`(q *Queries) MappedContract(ctx, cont, atMS)` 返回某时刻生效的合约。价格比例沿用复权因子机制：`factor_new = factor_old × 旧收盘/新收盘`，随 `markets.<label>.adjust` 生效，不支持加法/panama。配置与策略侧行为见[连续合约](../guide/strat_custom.md#continuous)。

### AdjInfo
价格调整信息结构体，包含复权相关的详细信息。

字段：
- `*Instrument` - 品种信息（嵌入）
- `Factor float64` - 该段的累计后复权因子
- `Share float64` - 该段的累计股本因子
- `CumFactor float64` - 已应用到行上的价格比
- `VolFactor float64` - 已应用到行上的数量比
- `StartMS int64` - 开始时间戳（毫秒）
- `StopMS int64` - 结束时间戳（毫秒）

### KlineAgg
K线数据聚合配置结构体，用于管理不同时间周期的K线聚合。

字段：
- `TimeFrame string` - 时间周期
- `MSecs int64` - 周期毫秒数
- `AggFrom string` - 聚合来源
- `AggStart string` - 聚合开始时间
- `AggEnd string` - 聚合结束时间
- `AggEvery string` - 聚合间隔
- `CpsBefore string` - 补全截止时间
- `Retention string` - 数据保留时间

### SeriesInfo、DataRecord 与 DataSeries

`SeriesInfo{Name, TimeFrame, Binding}` 描述 source、周期和物理表；`SeriesBinding` 包含 `Table/TimeColumn/EndColumn/SIDColumn/Fields`，省略 SIDColumn 时为 `sid`。`NewSeriesInfo` 默认使用 `ts/end_ms/sid`，表名为 `<name>_<timeframe>`（周期为空时即 `name`）；字段逻辑类型为 `float/int/string/bool/json`。

```go
type DataRecord struct {
    Sid int32
    TimeMS, EndMS int64
    Closed bool
    Values map[string]any
}
type DataSeries struct {
    Source string
    Sid int32
    TimeMS, EndMS int64
    TimeFrame string
    Closed, IsWarmUp bool
    Values map[string]any
    Ins *Instrument
    Adj *AdjInfo
}
```

DataRecord 是持久行，DataSeries 是回测/实盘事件。时间单位为毫秒，区间为 `[TimeMS,EndMS)`。Values 保留 Go 具体类型和显式 nil；直接 map 查找可区分 NULL 与缺键。存储只写 schema 声明列：`int` 规范化为 int64，`float` 为 float64，JSON 经数据库编码；固定列往返不能恢复原始缺键或所有 Go 类型。

读取数据库 NULL 时对应键仍存在，值为 nil。K 线整行写入仅对表族中声明零填充的列在缺键时写零（crypto 表族的 `quote`/`buy_volume` 为 0.0、`trade_num` 为 0）；其他缺键写 NULL，显式 nil 不触发这些缺键默认值。通用序列的未声明字段不写入数据库。

### Subscription

`orm.Subscription` 是引擎无关的数据依赖，`strat.DataSub` 为其别名。Source、Ins、TimeFrame 指定数据流，WarmupNum 指定预热观测量，Fields 控制原始字段投影，SeriesFields 选择派生数值历史。

- Frequency 默认 `FrequencyBar`；不规则数据使用 `FrequencyEvent` 和 `TimeFrame: "event"`，K 线不能使用 event。
- Projection 默认 `ProjectionDefault`；给出 Fields 时自动为 `ProjectionSelected`；`ProjectionAll` 请求全部字段。default/all 不能同时携带 Fields，selected 必须有字段。
- `NormalizeSubscription` 校验声明，要求有效 Ins/SID；event 仍需 reader 支持，计数预热需数据源实现 `ObservationWarmupSource`。

`StreamKey{Source,SID,TimeFrame}` 标识流，不含 consumer 或账户。策略侧省略 Ins 的订阅模板由 job 补齐后再规范化。

### SeriesStore 与 BoundSeriesStore

```go
store := series.NewSeriesStore(series.NewSeriesRepo(storage))
rates := store.Bind(info, target)
if err := rates.WriteBatch(ctx, rows); err != nil { // []*orm.DataRecord
    return err
}
events, err := rates.Read(ctx, startMS, endMS, limit) // []*orm.DataSeries
if err != nil {
    return err
}
_ = events
```

示例假定已初始化 Storage、schema、target、ctx 和时间范围。`Bind` 保留定义和标的引用，不执行 I/O。下列方法可在 SeriesStore 上传入 info/target，或在绑定后的 store 上省略它们：

| 方法 | 用途 |
| --- | --- |
| `Ensure` | 确保 schema |
| `Write/WriteBatch` | 写单条/批量持久行 |
| `WriteSeries/WriteSeriesBatch` | 写运行时事件 |
| `Read` | 读取 DataSeries |
| `Missing/FillMissing` | 查缺口并抓取补齐 |
| `Coverage/UpdateCoverage` | 覆盖范围与确认无数据区间 |
| `Delete` | 删除指定时间范围 |

`NormalizeDataRecords` 跳过 nil 行、补齐 Sid=0、拒绝不同 sid 或无效区间并排序。`RecordToSeries` 规范化 source，借用 Values；`RecordsToSeries` 会跳过 nil 行。`SeriesToRecord` 和 `CloneWithExSymbol` 不提供递归所有权复制，异步排队需自行隔离可变输入。`WithSeriesReadByteLimit` 限制解码页预算，不能作为进程 RSS 上限。

### KLineSeriesStore 与 K 线字段读取

独立 SeriesStore 写完整记录。`NewKLineSeriesInfo` / `NewKLineSeriesStoreWithStorage(info, storage)` 定义并写既有 K 线的扩展列，`Write(ctx,target,rows)` 更新目标品种所属表族表中已有的 `(sid,time)` 行，缺少目标 K 线时失败；`Read(ctx,target,startMS,endMS,limit)` 读取，`EnsureFor(ctx,target)` 为该品种的表族补齐扩展列。不要把扩展标签 Name 当成独立 source，策略订阅仍使用 `Source: "kline"`。

`GetSeries/AutoFetchSeries` 返回 `([]*AdjInfo, []*DataSeries, *errs.Error)`，前者为复权信息，后者为未复权的原始价格序列；显式 Queries 提供 `GetSeriesFields`、`Read` 和批量字段投影接口。未指定字段时读取默认 K 线字段；指定时按投影读取，后续 feeder/回调保留 Values。下文 GetOHLCV/AutoFetchOHLCV 是默认 K 线兼容视图，不应通过这些固定字段 API 传递任意自定义列。

常用字段读取签名如下（`q` 为所属 Storage 的 Queries，并通过 `WithKlineRuntimeOptions` 绑定任务选项；`limit=0` 不限制行数，应自行按窗口分页）：

```go
func (q Store) Read(ctx context.Context, req ReadRequest) ([]*DataSeries, *errs.Error)
// Store 来自 series.On(q)；ReadRequest{Ins, TimeFrame, Fields, StartMS, EndMS, Limit, WithUnfinished, Raw, Order}
func (q Store) GetSeriesFields(ctx context.Context, exs *Instrument, timeframe string, fields []string,
    startMS, endMS int64, limit int, withUnFinish bool) ([]*AdjInfo, []*DataSeries, *errs.Error)
```

写入使用 `series.On(q).Insert(ctx, InsertRequest{TimeFrame, Ins, Rows, AggBig})`：带 `Ins` 时登记写入区间，仅给 `Sid` 时只写行。

传入所需字段列表以读取扩展列。DataSeries 查询返回原始价格并附带 Adj；不会自动应用复权。需要完整自定义字段时，不要转换为 `banexg.Kline` 再转回。

### 内置序列定义与常量

内置数据源的 source 名称、默认周期和字段均有导出常量与构造函数，可用于订阅和直接读写：

| 名称 | 说明 |
| --- | --- |
| `SeriesSourceKline`、`SeriesSourceMarkKline`、`SeriesSourceIndexKline`、`SeriesSourcePremiumKline`、`SeriesSourceFundingRate`、`SeriesSourceOpenInterest` | source 名称：`kline`、`mark_kline`、`index_kline`、`premium_kline`、`funding_rate`、`open_interest` |
| `DefaultPriceKlineTF`、`DefaultFundingRateTF`、`DefaultOpenInterestTF` | 默认周期 `1m`、`8h`、`5m` |
| `SeriesSourceBondInfo`、`SeriesSourceFXRate`、`SeriesSourceYieldCurve`、`SeriesSourceSwapRate` | 参考序列 source：`bond_info`、`fx_rate`、`yield_curve`、`swap_rate` |
| `SeriesSourceFinIncome`、`SeriesSourceFinBalance`、`SeriesSourceFinCashflow`、`SeriesSourceFinValuation` | 基本面 source：`fin_income`、`fin_balance`、`fin_cashflow`、`fin_valuation` |
| `FieldOpenInterest`、`FieldOpenInterestValue`、`FieldTopLSPosRatio`、`FieldTopLSAccRatio`、`FieldGlobalLSRatio`、`FieldTakerLSVolRatio` | `open_interest` 字段名 `oi`、`oi_value`、`top_ls_pos_ratio`、`top_ls_acc_ratio`、`global_ls_ratio`、`taker_ls_vol_ratio` |

```go
NewSeriesInfo(name, timeFrame string, fields []SeriesField) *SeriesInfo
series.NewKLineSeriesInfo(name, timeFrame string, fields []SeriesField) *SeriesInfo
NewFundingRateSeriesInfo(timeFrame string) *SeriesInfo
NewOpenInterestSeriesInfo(timeFrame string) *SeriesInfo
NewPriceKlineSeriesInfo(source, timeFrame string) *SeriesInfo
NewIndexKlineSeriesInfo(timeFrame string) *SeriesInfo
NewPremiumKlineSeriesInfo(timeFrame string) *SeriesInfo
refdata.NewBondInfoSeriesInfo() *SeriesInfo
refdata.NewFXRateSeriesInfo() *SeriesInfo
refdata.NewYieldCurveSeriesInfo() *SeriesInfo
refdata.NewSwapRateSeriesInfo() *SeriesInfo
```

带周期参数的 `New*SeriesInfo` 传空周期时使用该源的默认周期。周期与字段辅助函数：`OpenInterestTimeFrames()`、`IsOpenInterestTimeFrame(tf)`、`PriceKlineTimeFrames()`、`IsPriceKlineTimeFrame(tf)`、`IsPriceKlineSource(source)`，以及返回默认字段名的 `DefaultOpenInterestFields()` 和返回字段定义的 `OpenInterestSeriesFields()`、`PriceKlineSeriesFields()`。

`RegisterFieldAggRule(field, rule string) bool` 为字段注册默认聚合规则名（`Instrument.AggRules` 未覆盖时生效）；`RegisterAggRule(name string, fn AggRuleFunc) bool` 注册自定义规则。规则不存在或参数为空时返回 false。

### 聚合与复权

`ResampleSeriesRecords`、`ResampleDataSeries` 按字段聚合；`Instrument.AggRules` 存储 JSON 列规则，`RegisterAggRule` 注册自定义规则。支持 first/last/min/max/sum/avg/mid；未配置的扩展字段使用 last。first/last 保留选中原始值，数值规则进行类型转换，并有各自 NULL/缺字段校验；聚合结果不等于完整复制输入。

`SeriesOHLCV`、`DataSeries.OHLCV` 与 `AsKline` 是局部兼容视图，不能替代 Values。feeder 复权在 bar 进入时执行（`markets.<label>.adjust`：none/pre/post，默认 pre 动态前复权，最新 bar 为原始价）：被调整的行是拷贝，价格类字段乘价格比、数量类字段按股本因子换算、金额类与其余字段保持原值，字段类别来自表族列定义与 `orm.RegisterFieldAdjRule`，`Values["factor"]` 为已应用的价格比（缺省即 1）；扩展列未注册规则时保留原值。

### QuestDB WAL

INSERT/CTAS 完成后数据仍可能不可读。依赖新数据的流程必须等待目标行、时间戳、范围或记录数可见；超时保留恢复标记。表替换前先核实替换表快照，不能据单次空查询 DROP 旧表。同进程元数据写后读优先使用定向可见性等待或所属缓存/锁。

详见[自定义时序数据](../guide/custom_data.md)与[数据库](../guide/database.md)。

## 数据库连接相关

### OpenStorage
`storage.OpenStorage` 按数据库配置打开一个由调用方持有的连接池（`*Storage`），不修改包级全局状态。QuestDB 本机不可达时只会启动已安装的版本，未安装返回 `core.ErrStorageBackendMissing`（`storage_backend_missing`）；安装只经 `storage.InstallQuestDB`（`bot tool install-questdb`）。

参数：
- `ctx context.Context` - 上下文对象
- `dbCfg *config.DatabaseConfig` - 数据库配置
- `dataDir string` - 数据目录，用于计算存储标识
- `opts ...StorageOption` - 可选的存储选项，如 `storage.ReadOnly()` 以只读方式打开

返回：
- `*Storage` - 存储对象，使用完毕后调用 `Close`
- `*errs.Error` - 错误信息

### Storage.EnsureSchema
`(s *Storage) EnsureSchema(ctx, dbCfg, steps []RefSchemaStep)`：当 `dbCfg.AutoCreate` 为 true 时，按后端执行 QuestDB 或 TimescaleDB 的 schema 初始化/迁移，并在迁移与行情表之后执行参考表建表步骤 `steps`（运行时入口传 `schemas.RefSteps()`；`orm/fin`、`orm/refdata` 各提供 `SchemaStep()`）；同一进程内每个存储标识只成功执行一次，失败可重试。`OpenStorage` 不会自动建表，命令行运行时入口会在打开存储后调用它。

参数：
- `ctx context.Context` - 上下文对象
- `dbCfg *config.DatabaseConfig` - 数据库配置
- `steps []RefSchemaStep` - 参考表建表步骤，运行时传 `schemas.RefSteps()`

返回：
- `*errs.Error` - 迁移错误信息

### Storage.Conn
`(s *Storage) Conn(ctx context.Context) (*Queries, *pgxpool.Conn, *errs.Error)` 从该存储获取数据库连接和查询对象；`(s *Catalog) Conn(ctx)` 同样返回绑定了该品种目录的查询句柄。

参数：
- `ctx context.Context` - 上下文对象，用于控制请求的生命周期

返回：
- `*Queries` - 数据库查询对象（`orm/storage`）
- `*pgxpool.Conn` - 数据库连接对象
- `*errs.Error` - 错误信息

### sqlitex.Registry.Open
`orm/sqlitex` 的 `(r *Registry) Open(ctx, src *Source, path string, write bool, timeoutMs int64) (*TrackedDB, *errs.Error)` 打开 banbot 本地 SQLite 辅助数据库（`Source{Name, Schema, Probe, Reapply}` 描述库的建表语句）。它只用于本地辅助状态；行情和通用时序数据使用配置的 QuestDB 或 TimescaleDB（`OpenStorage`）。

参数：
- `src *Source` - 数据库种类（名称与建表）
- `path string` - 数据库文件路径
- `write bool` - 是否可写
- `timeoutMs int64` - SQLite busy 超时，也是连接持有超时（毫秒），超时仍未 `Close()` 时记录错误日志

返回：
- `*TrackedDB` - 内嵌 `*sql.DB` 的带跟踪连接句柄，使用完毕应调用 `Close()`（不会关闭底层共享连接池，连接池归 `Registry`，由 `Registry.Close()` 释放）
- `*errs.Error` - 错误信息

### NewDbErr
`storage.NewDbErr` 创建数据库错误对象。

参数：
- `code int` - 错误码
- `err_ error` - 原始错误

返回：
- `*errs.Error` - 格式化的错误信息

## 交易所相关

### LoadMarkets
`catalog.LoadMarkets(state *Catalog, exchange banexg.Venue, reload bool, load MarketLoad)` 加载交易所市场数据：场所配置了市场快照时读取快照，否则从交易所加载；合约场所返回空时按目录已知品种重新加载。`state` 可为 nil（不涉及品种目录）。`MarketLoad{Config, DataDir, Core}` 由 `catalog.MarketLoadOf(snapshot, runtimeCore)` 构建。

参数：
- `state *Catalog` - 品种目录，可为 nil
- `exchange banexg.Venue` - 交易所接口
- `reload bool` - 是否强制重新加载
- `load MarketLoad` - 配置快照、数据目录与核心状态

返回：
- `banexg.MarketMap` - 市场数据映射
- `*errs.Error` - 错误信息

## 交易对相关

品种目录只存在于任务的 `*Catalog` 上（`Runtime.Symbols`，策略和数据依赖中为 `deps.Symbols`），orm 没有包级品种目录或包级品种查询函数。`Catalog` 是证券主表的内存视图，可同时容纳任意多个 scope 与场所的品种，不按交易所或市场拒绝品种；可选的默认场所（`NewCatalogForVenue(venue)`、`NewCatalogWithStorage(storage, allocator, venue)`）只用于 `Resolve(symbol)`。`ListVenue`、`BySID` 等返回的共享快照不要修改。未绑定品种目录的查询句柄在需要解析品种时返回错误，可用 `catalog.On(q).WithCatalog(catalog)` 绑定。`download.EnsureCurSymbolsWithRuntimeConfig` 只接受当前交易所市场表中的品种；自定义抽象标的用 `Catalog.Register` 登记。

### Catalog.BySID
`(s *Catalog) BySID(id int32) *Instrument` 通过 sid 获取品种的当前版本，不存在返回 nil。

### Catalog.Get
`(s *Catalog) Get(scope, symbol string) *Instrument` 按身份 `(scope, symbol)` 直接查缓存，不存在返回 nil。

### Catalog.Lookup
`(s *Catalog) Lookup(symbol string, market ...string) (*Instrument, *errs.Error)` 在运行时绑定的市场（`BindMarkets`）中按符号找品种；`market` 可选地给出市场标签，符号也可以直接写成 `label@symbol`。同一符号被多个市场列出（两个 sid）而没有给标签时返回 `symbol X is ambiguous: markets a, b; pass the market label`；未绑定市场的目录在默认场所上查找。

### Catalog.Resolve
`(s *Catalog) Resolve(symbol string) (*Instrument, *errs.Error)` 等同于不带市场标签的 `Lookup`。

### 配置里的品种名
`(s *Catalog) FindMarkets(name string, labels []string, prefer ...string) ([]MarketSymbolRef, *errs.Error)` 在 `labels` 列出的市场（空 = 全部）中，按市场标签顺序解析配置里的名字（完整符号、按 quote 优先级展开的简写、或 `label@name`），同一符号在两个市场各得一个引用；`ResolveNames(names, labels, prefer...)` 返回对应的 `[]*Instrument`（保持名字顺序、去重 sid）。`SplitPairName(name) (label, symbol)` / `JoinPairName(label, symbol)` 拆分与拼写 `label@symbol`；`PairName(ins)` 是品种的配置写法（仅当多个市场列出该符号时带标签）；`MarketOf(ins)` / `MarketOfSID(sid)` 返回列出该品种的市场（`*market.MarketCtx`，`.Label` 是市场标签）。

### Catalog.ResolveVenue
`(s *Catalog) ResolveVenue(venue, symbol string) *Instrument` 返回某场所以该符号交易或报价的品种：先查该场所的别名，再查 scope 为该场所的品种；不存在返回 nil。

### Catalog.ResolveExchange
`(s *Catalog) ResolveExchange(exchange banexg.Venue, symbol string) (*Instrument, *errs.Error)` 以 `exchange.Info().ID` 为场所解析符号。

### Catalog.ByAlias
`(s *Catalog) ByAlias(source, rawID string) *Instrument` 按来源自己的代码查找品种；`ByAliasAt(source, rawID string, atMS int64)` 返回该代码在指定时刻指向的品种（代码会改名或复用）。`Aliases(sid int32) []*SymbolAlias` 返回某个品种（`sid` 为 0 时为全部）的别名。

### Catalog.ListVenue
`(s *Catalog) ListVenue(venue string) map[int32]*Instrument` 获取某场所列出的全部品种（scope 为该场所或带有该场所别名），以 sid 为键；`venue` 为空表示全部品种。按配置市场取品种用 `ListMarket(market)`；持有 banexg 会话的调用方用 `ListSession(venue, marketType)`；导出工具的选择器用 `SelectVenue(venue, selector)`（市场标签或 `spot/perp/future/option`）。

参数：
- `venue string` - 场所 ID

返回：
- `map[int32]*Instrument` - sid 到品种的映射

### Catalog.VenueSymbols
`(s *Catalog) VenueSymbols(venue string) map[string]*Instrument` 与 `ListVenue` 相同，但以符号为键。`MarketCount(venue string) int` 返回数量，`SymbolCount() int` 返回目录中的品种总数。

### Catalog.VenueOf
`(s *Catalog) VenueOf(ins *Instrument) string` 返回访问该品种的场所；`OnVenue(ins *Instrument, venue string) bool` 判断某场所是否列出该品种。上市品种的 `Scope` 是 MIC 而不是场所，需要判断场所时使用这两个方法。

### Catalog.Register
`(s *Catalog) Register(ctx context.Context, items ...*Instrument) ([]*Instrument, *errs.Error)` 登记没有场所上市的自定义或抽象品种（宏观序列、合成篮子、用户数据），返回带 sid 的品种。`Scope` 为空时取 `ScopeCustom`；`Asset` 默认为 crypto、`Kind` 默认为 spot，应按数据的实际类别设置。同一身份重复登记是幂等的；事实不同时写入新版本。

```go
items, err := catalog.Register(ctx, &orm.Instrument{
    Scope:  orm.ScopeCustom,   // 留空时同样取 orm.ScopeCustom
    Symbol: "CPI_US",
    Asset:  banexg.AssetIndex, // 指数；留空按 crypto
})
if err != nil {
    return err
}
target := items[0] // target.ID 即 sid
```

### Catalog.SyncVenue
`(s *Catalog) SyncVenue(ctx context.Context, venue banexg.Venue, opts SyncOptions) (*SyncReport, *errs.Error)` 按场所的市场表增量更新证券主表：主表未知的市场新增为品种；已知品种只在落库事实变化时写入新版本；场所不再列出的品种标记退市，重新可交易时清除过期的退市时间；并为每个品种写入该场所的别名。

`SyncOptions` 字段：
- `Markets banexg.MarketMap` - 要同步的市场，nil 为该场所已加载的全部市场
- `Covers func(*Instrument) bool` - `Markets` 对哪些品种有权威（其中不在 `Markets` 里的会被标记退市），nil 为该场所的全部品种；`Markets` 只是场所的一个子集时必须设置
- `KeepFacts bool` - 不改写主表已知品种的事实，该场所只贡献新品种、别名与上下架状态
- `Account string` - 非空时同时加载该账户的杠杆档位
- `KeepCalendar bool` - 合并该场所其余事实时，保留主表已有的日历 ID 与时区
- `NowMS int64` - 退市时间，0 为当前时间

`SyncReport` 给出 `Added`、`Updated`、`Delisted`、`Relisted`、`Aliased`、`Linked`（已解析并保存标的 sid 的期权数）计数。

### Catalog.RuleSet
`(s *Catalog) RuleSet(sid int32) (*rule.RuleSet, error)` 返回品种解析后的交易规则，按品种版本缓存。`SetRuleProfiles(resolver *rule.Resolver, profileOf func(*Instrument) string)` 设置规则 profile 的解析方式；`CalendarOf(sid int32) (id, tz string, ok bool)` 返回品种的日历 ID 与时区。

### CatalogQueries.LoadVenue
`(q *CatalogQueries) LoadVenue(ctx context.Context, venue string) *errs.Error` 从数据库把某场所的品种（scope 为该场所的品种、该场所的别名及其指向的品种）加载到所绑定的品种目录；`LoadAll(ctx)` 加载全部品种与别名。句柄由 `catalog.On(q).WithCatalog(catalog)` 取得。

### 按时点读取
（`catalog.On(q)`）`ListInstruments(ctx, scope string) ([]*Instrument, error)` 返回某 scope（空为全部）下所有品种的当前版本。`ListInstrumentsAt(ctx, scope string, atMS int64)` 与 `GetInstrumentAt(ctx, sid int32, atMS int64)` 返回指定时刻生效的版本：不晚于该时刻的最后一个版本；首个版本晚于该时刻的品种返回其首个版本；该时刻已删除的品种不返回。`ListInstrumentVersions(ctx, sid int32)` 返回一个品种的全部版本。`ListInstrumentsByIDs(ctx, sids []int32) ([]*Instrument, error)` 按 sid 键读取给定品种的当前版本，开销只随 sid 数量增长，与主表大小无关。

### EnsureCurSymbolsWithRuntimeConfig
`download.EnsureCurSymbolsWithRuntimeConfig(ctx context.Context, state *Catalog, exchange banexg.Venue, symbols []string, cfg *config.Config, dataDir string, runtimeCore *core.State) *errs.Error` 按任务配置确保当前交易所的指定交易对已登记到该品种目录。

参数：
- `ctx context.Context` - 上下文对象
- `state *Catalog` - 所属任务的品种目录
- `exchange banexg.Venue` - 交易所接口
- `symbols []string` - 交易对名称列表
- `cfg *config.Config`、`dataDir string`、`runtimeCore *core.State` - 任务配置、数据目录与核心状态

返回：
- `*errs.Error` - 错误信息

### Catalog.EnsureInstruments
`(s *Catalog) EnsureInstruments(ctx context.Context, symbols []*Instrument, exchanges ...string) *errs.Error` 确保给定品种已加载并持久化（每个品种需要 `Scope` 与 `Symbol`）；未知的身份新增并分配 sid。

参数：
- `symbols []*Instrument` - 品种列表
- `exchanges ...string` - 需要一并加载的 scope/场所列表

返回：
- `*errs.Error` - 错误信息

### InitListDatesWithExchange
`download.InitListDatesWithExchange(ctx context.Context, state *Catalog, exchange banexg.Venue) *errs.Error` 初始化该品种目录中交易对的上市日期信息。

### EnsureListDates
`download.EnsureListDates` 确保交易对的上市日期信息已加载。

参数：
- `ctx context.Context` - 上下文对象
- `q *catalog.CatalogQueries` - 绑定了品种目录的查询对象
- `exchange banexg.Venue` - 交易所接口
- `exsMap map[int32]*Instrument` - 交易对映射
- `exsList []*Instrument` - 交易对列表

返回：
- `*errs.Error` - 错误信息

### Catalog.ParseShort
`(state *Catalog) ParseShort(ctx context.Context, exgName, short string) (*Instrument, *errs.Error)` 用该品种目录解析用户输入：场所的符号，或品种的展示名（`ToShort()`）。

参数：
- `exgName string` - 交易所名称
- `short string` - 简短格式的交易对名称

返回：
- `*Instrument` - 交易对信息
- `*errs.Error` - 错误信息

### MapExSymbolsWithSymbolState
`download.MapExSymbolsWithSymbolState(state *Catalog, exchange banexg.Venue, symbols []string) (map[int32]*Instrument, *errs.Error)` 将交易对名称列表映射为交易对信息映射；`state` 为 nil 时不解析任何品种。

参数：
- `state *Catalog` - 所属任务的品种目录
- `exchange banexg.Venue` - 交易所接口
- `symbols []string` - 交易对名称列表

返回：
- `map[int32]*Instrument` - sid 到品种的映射
- `*errs.Error` - 错误信息

## K线数据相关

### AutoFetchSeries

以下 OHLCV 接口是固定字段兼容视图；任意扩展字段与通用序列使用上文 DataSeries/字段查询接口。自动获取（含数据补全和未完成 K 线）使用 `download.On(q).AutoFetchSeries(exchange, exs, timeFrame, startMS, endMS, limit, withUnFinish, pBar)`，返回 `([]*AdjInfo, []*DataSeries, *errs.Error)`；`AutoFetchSeriesWithOptions` 额外接收 `storage.KlineRuntimeOptions`。

### GetOHLCV
`download.On(q).GetOHLCV` 获取K线数据（已弃用，新代码用 `series.On(q).GetSeries`）。

参数：
- `exs *Instrument` - 交易对信息
- `timeFrame string` - 时间周期
- `startMS int64` - 开始时间(毫秒)
- `endMS int64` - 结束时间(毫秒)
- `limit int` - 限制数量
- `withUnFinish bool` - 是否包含未完成K线

返回：
- `[]*AdjInfo` - 价格调整信息
- `[]*banexg.Kline` - K线数据
- `*errs.Error` - 错误信息

### BulkDownOHLCVWithOptions
`download.BulkDownOHLCVWithOptions` 批量下载K线数据，下载策略与存储由 `options` 提供。

参数：
- `exchange banexg.Venue` - 交易所接口
- `exsList map[int32]*Instrument` - 交易对列表
- `timeFrame string` - 时间周期
- `startMS int64` - 开始时间(毫秒)
- `endMS int64` - 结束时间(毫秒)
- `limit int` - 限制数量
- `prg cliui.PrgCB` - 进度回调
- `options storage.KlineRuntimeOptions` - 任务的K线运行选项

返回：
- `*errs.Error` - 错误信息

### FetchApiOHLCVWithOptions
`download.FetchApiOHLCVWithOptions` 从交易所API获取K线数据。

参数：
- `ctx context.Context` - 上下文对象
- `exchange banexg.Venue` - 交易所接口
- `pair string` - 交易对名称
- `timeFrame string` - 时间周期
- `startMS int64` - 开始时间(毫秒)
- `endMS int64` - 结束时间(毫秒)
- `out chan []*banexg.Kline` - K线数据输出通道
- `options storage.KlineRuntimeOptions` - 任务的K线运行选项

返回：
- `*errs.Error` - 错误信息

### ApplyAdj
`download.ApplyAdj` 应用价格调整因子到K线数据。

参数：
- `adjs []*AdjInfo` - 价格调整信息
- `klines []*banexg.Kline` - K线数据
- `adj int` - 调整类型
- `cutEnd int64` - 截止时间
- `limit int` - 限制数量

返回：
- `[]*banexg.Kline` - 调整后的K线数据

### FastBulkOHLCVWithSymbolStateAndOptions
`download.FastBulkOHLCVWithSymbolStateAndOptions(state, exchange, symbols, timeFrame, startMS, endMS, limit, handler, options)` 快速批量获取K线数据。品种解析使用任务的品种目录 `state *Catalog`，下载策略与查询重试使用 `options storage.KlineRuntimeOptions`。

参数：
- `state *Catalog` - 所属任务的品种目录
- `exchange banexg.Venue` - 交易所接口
- `symbols []string` - 交易对名称列表
- `timeFrame string` - 时间周期
- `startMS int64` - 开始时间(毫秒)
- `endMS int64` - 结束时间(毫秒)
- `limit int` - 限制数量
- `handler func(string, string, []*banexg.Kline, []*AdjInfo)` - 数据处理回调函数
- `options storage.KlineRuntimeOptions` - 任务的K线运行选项

返回：
- `*errs.Error` - 错误信息

### NewKlineAgg
创建新的K线聚合配置。

参数：
- `TimeFrame string` - 时间周期
- `AggFrom string` - 聚合来源
- `AggStart string` - 聚合开始时间
- `AggEnd string` - 聚合结束时间
- `AggEvery string` - 聚合间隔
- `CpsBefore string` - 补全截止时间
- `Retention string` - 数据保留时间

返回：
- `*KlineAgg` - K线聚合配置

### SyncKlineTFsWithDeps
`series.SyncKlineTFsWithDeps(opts KlineSyncOptions, deps KlineSyncDeps, pb *cliui.StagedPrg) *errs.Error` 同步不同时间周期的K线数据，只使用 `deps` 提供的查询句柄、品种和交易所工厂。

参数：
- `opts` - 选项（`KlineSyncOptions{Pairs, Force}` / `AdjFactorOptions{OutPath}`）
- `deps KlineSyncDeps` - `Context`、`Queries`、`Symbols []*Instrument`、`ExchangeFactory`、`ConfirmAll`、`Logger`、`Scoped`（`Symbols` 是单个选定市场的品种，空列表为空操作）
- `pb *cliui.StagedPrg` - 进度条

返回：
- `*errs.Error` - 错误信息

### CalcAdjFactorsWithExchange
`series.CalcAdjFactorsWithExchange(opts AdjFactorOptions, exchange banexg.Venue, calculators ...AdjFactorCalculator) *errs.Error` 用指定交易所计算价格调整因子。

参数：
- `opts` - 选项（`KlineSyncOptions{Pairs, Force}` / `AdjFactorOptions{OutPath}`）
- `exchange banexg.Venue` - 交易所接口
- `calculators ...AdjFactorCalculator` - 可选复权因子计算器

返回：
- `*errs.Error` - 错误信息

## 数据导入导出

`orm/archive` 的 `KDataTransferDeps` 传入所属的 `Context`、`Storage`、`Symbols`、`Logger`、`KlineOptions` 和 `OnImportStage`。

### ExportKDataWithDeps
`archive.ExportKDataWithDeps(configFile string, outputDir string, numWorkers int, deps KDataTransferDeps, pb *cliui.StagedPrg) *errs.Error` 导出物理 K 线表的全部列（含 `KLineSeriesStore` 写入的扩展列）及其类型、NULL、时间间隙和品种 `Combined`/`AggRules` 到 protobuf；独立时序表不在范围内。旧版固定字段归档仍可导入。

参数：
- `configFile string` - 配置文件路径
- `outputDir string` - 输出目录
- `numWorkers int` - 工作线程数
- `deps KDataTransferDeps` - 存储与品种目录
- `pb *cliui.StagedPrg` - 进度条

返回：
- `*errs.Error` - 错误信息

### ImportDataWithDeps
`archive.ImportDataWithDeps(dataDir string, numWorkers int, deps KDataTransferDeps, pb *cliui.StagedPrg) *errs.Error` 导入 protobuf K 线，将导出标的 ID 映射到目标库 ID。

参数：
- `dataDir string` - 数据目录
- `numWorkers int` - 工作线程数
- `deps KDataTransferDeps` - 存储与品种目录
- `pb *cliui.StagedPrg` - 进度条

返回：
- `*errs.Error` - 错误信息

## 工具函数

### GetDownTF
`series.GetDownTF` 选择请求周期所对应的物理下载/存储周期。

参数：
- `timeFrame string` - 时间周期

返回：
- `string` - 物理下载/存储周期
- `*errs.Error` - 错误信息

`series.GetDownTFFor(exs *Instrument, timeFrame string)` 是按品种选择的形式。

### GetKlineAggs
`series.GetKlineAggs` 获取所有K线聚合配置。

返回：
- `[]*KlineAgg` - K线聚合配置列表

## 复权与公司行动

类型在 `orm` 根包；`(q *Queries)` 读写方法在 `adjust.On(q)`，`Sync*` 函数在 `orm/download`。

- `CorpAction{Sid, ExMS, Type, Ratio, Cash, Currency, PayMS}` 是在除权时间 `ExMS` 生效的一条公司行动，`Type` 为 `CorpDividend`（现金分红，`Cash` 为每股金额）、`CorpSplit`（拆股、并股、送股，`Ratio` 为每旧股对应的新股数）或 `CorpRights`（配股，每旧股 `Ratio` 新股、价格 `Cash`）。读写：`(q *Queries) SaveCorpActions(ctx, items)`、`ListCorpActions(ctx, sid, startMS, endMS)`、`DelCorpActions(ctx, sid, keys...)`。
- `SyncCorpActions(ctx, q, exchange, ins, sinceMS, untilMS)` 从具备 `banexg.CorpActionFetcher` 的场所下载公司行动并 upsert，场所不具备该能力时返回 `errs.CodeNotSupport`；`SyncAdjFactors(ctx, q, exchange, ins, untilMS)` 用场所发布的因子延长普通品种的复权线，场所不发布时由已存公司行动推导；`SyncAdjustments(ctx, q, exchange, ins, untilMS)` 依次执行两者。
- `FactorLine{Sid, Points []AdjPoint}` 是一个品种的复权历史，`AdjPoint{StartMS, Factor, Share, SubID, Ins}` 按 `StartMS` 升序，首个点之前因子为 1。`(q *Queries) GetFactorLine(ctx, sid)` 返回共享、只读的复权线（没有点时为 nil）；`Adjust(rows, mode, anchorMS)` 返回复权后的行且不修改输入，`Segments(mode, anchorMS, endMS)` 返回 `[]*AdjInfo`，`Events(ins, afterMS, untilMS)` 返回 `[]*AdjEvent`。`(q *Queries) AppendAdjFactors(ctx, sid, points)` 追加点，`GetAdjFactors(ctx, sid)` 读取存储点。
- `AdjEvent` 表示复权在 `TimeMS` 发生变化：`Kind` 为 `AdjEventCorpAction` 或 `AdjEventRoll`，`PriceRatio` 是此前价格的换算比，`ShareRatio` 是每股对应的新持股数，`LevelRatio` 是止损、止盈等价位应乘的比例，`Actions` 为当日公司行动，`PrevSubID`/`SubID` 为换月前后的合约。
- `ParseAdjMode(name string) (int, error)` 把 `none`/`pre`/`post`（`AdjModeNone`/`AdjModePre`/`AdjModePost`）映射为 `core.AdjNone`/`AdjFront`/`AdjBehind`，空字符串为 pre；`AdjModeName(mode)` 是其逆。`RegisterFieldAdjRule(field string, scale int) bool` 声明扩展字段的复权缩放类别。

## 成分与分组

本节在 `orm/refdata`，`(q *Queries)` 方法在 `refdata.On(q)`。

- `Membership{Group, Sid, StartMS, EndMS, Weight}` 是品种在某个分组内的一段区间：`EndMS` 不含，0 表示仍在组内；`Weight` 为小数权重，来源没有时为 0。分组名由 `IndexGroup(symbol)`（`index:000300.SH`）、`SectorGroup(scheme, code)`（`sector:SW2021:801010.SI`）、`FlagGroup(flag)`（`flag:risk_warning`）生成，`GroupRiskWarning`、`GroupSuspended` 是内置的标记分组。
- 读写：`(q *Queries) SaveMemberships(ctx, rows)`、`ListMemberships(ctx, group, sids)`、`MembersAt(ctx, group, tMS)`（时点成分 sid，升序）、`ListMembershipGroups(ctx, prefix)`。
- `SyncMembership(ctx, q, exchange, catalog, group, nowMS) (*MembershipSyncResult, *errs.Error)` 从具备 `banexg.ConstituentFetcher` 的场所增量下载分组成分；品种目录中不存在的符号不落库，列在 `Unknown` 中。
- `LoadMembershipIndex(ctx, q, groups...)`（以 `:` 结尾的参数是前缀，无参数加载全部分组）与 `NewMembershipIndex(rows)` 构建不可变的内存索引：`Contains(group, sid, tMS)`、`MembersAt(group, tMS)`、`Weight(group, sid, tMS)`、`GroupsOf(prefix, sid, tMS)`、`GroupCode(prefix, sid, tMS)`。

## 基本面数据

本节在 `orm/fin`，`(q *Queries)` 方法在 `fin.On(q)`。

- 报表类型为 `FinIncome`、`FinBalance`、`FinCashflow`、`FinValuation`，表名由 `FinTable(statement)` 给出（`fin_income`、`fin_balance`、`fin_cashflow`、`fin_valuation`）。存储的期间类型（`FinPeriods(statement)`）：利润表与现金流量表为 `quarter`/`annual`/`ttm`，资产负债表为 `quarter`/`annual`，估值为 `daily`；读取视图另有 `report`（最新发布的报告期）。`FinSource(statement, period)` 是订阅用的 source 名：默认视图为表名，其余为 `<表名>.<period>`（如 `fin_income.ttm`）。
- `FinRow{Sid, PubMS, PeriodEnd, Period, Currency, Items map[string]float64}` 是一个报告期的一个已发布版本，`PubMS` 之前不可见。读写：`(q *Queries) SaveFinReports(ctx, statement, sid, rows, nowMS)`、`ListFinRows(ctx, statement, FinListOptions)`、`ReadFinSeries(ctx, statement, ins, startMS, endMS, limit)`（按发布时间返回 `[]*DataSeries`）。这些表不经通用 `SeriesStore` 读写。
- `SyncFinReports(ctx, q, exchange, ins, FinSyncOptions) (*FinSyncResult, *errs.Error)` 增量下载；没有发布时间的报告只有在设置 `AssumePubLagMS` 时才落库。
- 时点读取：`(q *Queries) LoadFinTimelines(ctx, FinLoadOptions) (map[int32]*FinTimeline, *errs.Error)` 构建各品种的时间线，`FinTimeline.At(tMS)` 返回该时刻的游标；`(q *Queries) FinAsOf(ctx, FinAsOfQuery{Statement, Period, Sids, Fields, Times, MaxAgeMS, Mode}) (*FinMatrix, *errs.Error)` 批量返回「时间 × 品种」矩阵，`Fields` 写作 `<field>` 或 `<field>@prev|yoy|growth|yoy_growth`，没有可见报告、报告不含该字段或超过 `MaxAgeMS` 的单元为 NaN。

## 汇率与参考序列

本节在 `orm/refdata`。

- `fx_rate`（`NewFXRateSeriesInfo()`，字段 `rate`）由自定义品种 `FXInstrument(base, quote)`（scope 为 `ScopeCustom`，符号 `BASE/QUOTE`）承载，`SyncFXRates(ctx, store, exchange, symbol, ins, startMS, endMS)` 下载。
- `NewFXRates(ctx, FXOptions{Base, Pivots, MaxStaleMS, Aliases, Loader}) *FXRates` 是并发安全的内存汇率源：`Rate(from, to, tsMS) (float64, bool)`、`Convert(amount, from, to, tsMS)`、`Set`/`Put`、`Refresh(ctx)`。`NewFXStoreLoader(store, catalog, FXStoreOptions{Bars})` 从存储读取：先用 `fx_rate`，该货币对完全没有行时才用 `Bars`。
- `yield_curve`（`NewYieldCurveSeriesInfo()`）由 `YieldCurveInstrument(source, curve, currency)`（符号 `YC:<source>:<curve>`）承载，`SyncYieldCurve(ctx, store, exchange, ins, startMS, endMS)` 下载；`swap_rate`（`NewSwapRateSeriesInfo()`，字段 `long`/`short`）由 `SyncSwapRates(ctx, store, exchange, instruments, nowMS)` 写入。
- 自定义品种用 `Catalog.Register` 登记后取得 sid。

## 期权与债券数据

- `Catalog.UnderlyingOf(ins)`：期权的标的（`UnderlyingSid`，或由场所的标的原始 id 解析）。`Catalog.OptionChain(OptionChainQuery{UnderlyingSid, AtMS, ExpiryFromMS/ExpiryToMS, StrikeLow/StrikeHigh, MoneynessLow/MoneynessHigh, UnderlyingPrice, Right})`：时点一致的期权链（只含 `AtMS` 时已上市、未退市、未到期的合约）。
- `NewBondInfoSeriesInfo()`、`SyncBondInfo(ctx, store, exchange, symbol, ins)`、`LoadBondFacts(ctx, store, ins) (facts, ok, err)`：债券条款序列 `bond_info`（`BondFacts`：面值、票息、频率、发行/到期、日算法、`QtyUnit`、`QuoteMode`）。
- `LoadYieldCurve(ctx, store, ins, atMS) (curve *pricing.Curve, asOfMS int64, err *errs.Error)`：`atMS` 时已发布的最新收益率曲线（在已发布期限之间线性插值），`asOfMS` 为该行的起始时间。
- 债券的行情表族为 `bond`（`bar_bond_<tf>`，在股票族列之外有可选列 `yield`、`accrued`）。

## 只读模型（orm/readmodel） {#readmodel}

`readmodel` 是数据库的只读目录与覆盖契约，供 `tool symbols|markets|calendar|ranges|sid` 等只查看数据库的工具使用，不需要 Runtime、Catalog 或场所会话。载荷版本 `readmodel.SchemaVersion`（现为 1）：已有 JSON 字段只增不改，排序是契约的一部分，不输出数据库 URL、凭据或文件路径。

- `readmodel.Connect(ctx, ConnectOptions{URL, DBType, DataDir}) (*Reader, func(), error)` 以只读 Storage 打开数据库并返回关闭函数；失败为 `*ConnectError`（`Code` 为 `invalid_config` 或 `database_unavailable`）。`readmodel.On(q *storage.Queries) *Reader` 包装已有查询句柄。
- `Reader` 方法：`Backend()`（`questdb`/`timescale`）、`SearchInstruments(ctx, InstrumentQuery{Scopes, Venues, Assets, Kinds, Market, Keyword, Cursor, Limit}) (*InstrumentPage, error)`（`Scopes` 匹配品种的 scope，`Venues` 匹配承载该品种的场所：scope 等于它或它有别名；`Market` 取 `NewMarketFilter(label, cfg)` 的结果；`Limit` 默认 100、上限 500，下一页传上一页的 `Next`）、`InMarket(ctx, filter, sids...)`（品种是否属于配置的市场，与 `Market` 过滤同一判断）、`GetInstrument(ctx, sid)`、`ListScopes(ctx)`、`SummarizeMarkets(ctx, markets)`、`ListCoverage(ctx, RangeQuery)`、`ListSegments(ctx, sid, table, timeframe)`、`ListCalendars(ctx)`、`GetCalendar(ctx, id)`、`CalendarDays(ctx, id, from, to)`、`ExportSIDs(ctx, scope)`、`VerifySIDs(ctx, want []SIDEntry)`、`ReadCloses(ctx, CloseQuery{Sid, Timeframe, FromMs, ToMs, EndExclusive, Fields, Limit})`（存储周期表的原始行，闭区间 `[FromMs, ToMs]`，`EndExclusive` 时为 `[FromMs, ToMs)`，`ToMs` 为 0 不设上界；含未对齐行，不要求 bar 已完成、不复权；行为 `orm.DataSeries`，`Values` 默认只有 `close`，`Fields` 可指定存储表的其他列；`Limit` 默认 `DefaultCloseLimit`（100000），窗口内行数超过时返回参数错误）、`BarStats(ctx, BarStatQuery{Sid, Timeframe, FromMs, ToMs, GapBars})`（库内统计 `[FromMs, ToMs)` 窗口内对齐/未对齐行数、首末对齐标签与缺口列表，相邻行相隔超过 `GapBars` 个周期记为缺口）、`MarketSnapshot(ctx, venue, marketType)`（由品种主表生成市场快照文件内容与 sha256）、`SchemaStatus(ctx)`；`CompareSIDs` 比较两份 sid 映射，`ExportRegistrySIDs(ctx, registryURL)` 导出 SID 注册库的映射。参数错误包装 `readmodel.ErrArgument`。`readmodel.Tables()` 返回两个后端共有的逻辑表与列契约。`SchemaStatus` 返回库内迁移版本与本构建期望的版本（`current_version`、`target_version`、`pending_versions`、`up_to_date`）；`Instrument.Venues` 是别名来源（行情场所原名）；`Reader.WithClock` 供测试注入时钟。
- 规则与能力：`ProfileOf(name) (*ProfileView, error)` 描述内嵌规则 profile 的默认层（`name description timezone sessions[]{kind mode} capabilities`，未知名为 nil），`ListProfiles()` 列出全部内嵌 profile；`capabilities` 是 profile 的静态声明 `{adj_factors continuous options fundamentals maturity evidence{e2e rules paper}}`，`maturity`（`verified`/`rules_verified`/`declared`）由证据测试名推出。`MarketSummary.Rules` 是所属 profile 的 `ProfileView`。`ParseSchedule(template) (*Schedule, error)` 解码日历模板（`CalendarInfo.Schedule`，数据商日历为 nil）；profile 只给时段模式，时钟时间来自日历，break 是时段之间的空档（`CalendarDay.Breaks`、`Schedule.Breaks`）。
- 参考数据覆盖（`refcoverage.go`，聚合均在数据库内完成）：`FinCoverage(ctx)` 每个基本面报表一行（`instruments rows first_period_end_ms last_period_end_ms last_published_ms`）；`FinInstrumentCoverage(ctx, InstrumentCoverageQuery{Statement, Cursor, Limit})` 与 `FXCoverage(ctx, InstrumentCoverageQuery)` 按 sid 键翻页给出每个品种/货币对的行数与区间；`MembershipCoverage(ctx, cursor, limit)` 每个成分组的区间数、仍有效数、起止与同步水位；`ReferenceCoverage(ctx, ReferenceCoverageQuery)` 合并上述摘要。表不存在按空处理。
- K 线读取（`bars.go`）：`ReadBars(ctx, BarQuery{Sid, Timeframe, StartMs, EndMs, Fields, Limit, Cursor, Order, Adjust, AnchorMs}) (*BarPage, error)` 读已收盘 K 线，窗口半开 `[StartMs, EndMs)`（`EndMs` 为 0 取当前），`Limit` 默认 1000、上限 5000，游标 `v1.<毫秒>` 以时间为键，不受空洞影响；`Order` 为 `asc`/`desc`。行是 `orm.DataSeries`，`Values map[string]any` 保留自定义列与 NULL；`Fields` 为空取该行情表族的列，`*` 取存储表的全部列（只限已存储的周期）；非存储周期与引擎一样由小周期聚合。
  - 复权：`Adjust` 为 `none`（默认，与引擎默认的前复权不同）/`pre`/`post`，复用引擎的 `FactorLine.Adjust`（`AnchorMs` 是前复权的价格锚，默认最新因子点），连续合约序列不支持复权；`AdjustFactors(ctx, sid)` 返回因子点。
  - 未完成与缺口：`UnfinishedBar(ctx, sid, tf)` 读未完成 K 线缓存行（`kline_un`/`kline_un_q`：`Bar`、`StopMs`、`ExpireMs`、`Fresh`），不重新计算也不写入，没有时为 nil。`BarCoverage(ctx, BarCoverageQuery{Sid, Timeframe, StartMs, EndMs})` 返回窗口内已覆盖（`covered`）、已检查为空（`empty`）与从未取得（`gaps`）的区间，非存储周期取其存储子周期的覆盖。缺口回填是写操作，不在读模型内：用 `kline down` 补下载，用 `kline repair-ranges` 重建覆盖元数据（见[K线工具](../advanced/kline_tools.md)）。
  - 键查询：`catalog.On(q).ListInstrumentsByIDs`、品种搜索与 `ListScopes` 由数据库按键或条件读取（QuestDB 的 `LATEST BY` 内带 `sid IN (...)`），读取行数与表大小无关。

- 参考数据行（`refrows.go`、`fx.go`）：按品种、成分组或曲线键读取，在数据库内分页，下一页传上一页的 `Next`；`Limit` 默认 100、上限 500，汇率读取默认 1000、上限 5000。表不存在按空处理。
  - `FinRows(ctx, FinRowsQuery{Statement, Sid, Period, Fields, AsOfMS, PubFromMS, PubToMS, EndFromMS, EndToMS, Cursor, Limit}) (*FinRowsPage, error)` 读一个品种某张报表的已发布版本，按 `(published_ms, period_end_ms, period)` 排序。`AsOfMS` 只返回当时已发布的行（`published_ms <= AsOfMS`），重述是同一报告期更晚的一行，因此按历史回放的读取方不会看到未来；它不能与发布时间窗口 `PubFromMS`/`PubToMS`（`[from, to)`）同用。`EndFromMS`/`EndToMS` 限定报告期末，`Period` 只能是存储的期间类型（`annual`、`quarter`、`ttm`、`daily`，空为全部）。行为 `FinRowItem{PeriodEndMS, Period, Currency, PublishedMS, Values map[string]float64}`，未披露的字段缺席而不是 0。
  - `Constituents(ctx, ConstituentsQuery{Group, AtMS, Cursor, Limit}) (*ConstituentsPage, error)` 读一个成分组（规范 id `<kind>:<id>`，如 `index:000300.SH`）的区间，按 `(sid, start_ms)` 翻页。`AtMS > 0` 只返回该时刻的成分（区间为 `[start, end)`），0 返回全部区间；没有任何区间的组返回 nil，与空组不同。行为 `Constituent{Sid, Symbol, StartMS, EndMS, Weight *float64}`，来源没有权重时 `Weight` 为 nil。
  - `YieldCurve(ctx, YieldCurveQuery{Sid, StartMS, EndMS, Cursor, Limit}) (*YieldCurvePage, error)` 读一条曲线品种（符号 `YC:<source>:<curve>`）在 `[StartMS, EndMS)` 内的日曲线，`EndMS` 为 0 取已存的全部。行为 `YieldCurvePoint{TimeMS, AvailableMS, Tenors map[string]float64}`：收益率为小数，`AvailableMS`（当日结束）之前不可使用。
  - `ReadFXRates(ctx, FXRatesQuery{Base, Quote, StartMs, EndMs, Limit, Cursor}) (*FXRatesPage, error)` 按存储方向读一个货币对 `[StartMs, EndMs)` 的日汇率，行为 `FXRateRow{TimeMs, KnownMs, Rate, Usable}`；货币对未存储时返回空页（`Stored` 为 false，`InverseStored` 表示反向货币对已存）。`ReadFXQuotes(ctx, FXQuotesQuery{From, To, AtMs, StartMs, EndMs, StepMs, Limit, Cursor, Base, Fixed}) (*FXQuotesPage, error)` 返回引擎在各时刻实际采用的换算率（时刻取 `AtMs` 列表，或 `StartMs` 起步长 `StepMs` 的网格，步长为 0 取一天）：先查固定汇率 `Fixed`（配置的 `fx_rates`），再用该时刻前已结束交易日的最新存储汇率，依次尝试正向、反向、经 `Base` 三角换算。行为 `FXQuote{AtMs, OK, Rate, Source, Legs}`，`Source` 为 `FXSourceIdentity`、`FXSourceFixed`、`FXSourceStored` 或 `FXSourceUnavailable`。

## 日历存储与换月推导

- `calendarstore.NewCalendarStore(storage)` 或 `calendarstore.On(q)` 提供 `LoadCalendar`、`SaveCalendar`、`GetCalendarDays`、`GetCalendarCoverage`、`ListCalendarCoverage`；写入后等待可见再推进覆盖范围。
- `roll.DeriveRolls(cal *calendar.Calendar, contracts []RollContract, rule orm.RollRule) ([]RollSwitch, error)` 由各合约日线推导换月点，`roll.RollPoints(switches, prev)` 转为复权点；`SyncRollTable` 在此之上落库。
- `catalog.Catalog.SyncMarkets(ctx, markets *market.Markets, MarketSyncOptions{Config, DataDir, Core, NowMS}) ([]*MarketSyncReport, *errs.Error)` 按各市场的行情场所同步证券主表（`Runtime.SyncMarkets` 的实现）；按市场解析用 `ResolveIn(market, symbol)`、`FindMarket`、`MarketFor(ins)`、`InMarket(ins, market)`、`MarketSymbols(market)`、`ResolveMarketSymbols`、`DataExchange(ins)`、`TradeExchange(ins)`、`PaperExchange(ins)`。
- `archive.ParseVerifyArgsWithSymbolState(VerifyOptions{Pairs, Tables, BatchSize}, symbols, exchange, market)` 与 `archive.VerifyDataRangesWithQueries(ctx, q, symbols, args) ([]*VerifyTFResult, *errs.Error)` 校验已存数据与覆盖范围的一致性。

## 订单模型（orm/ormo） {#ormo}

策略回调收到的订单是 `*ormo.InOutOrder`：一次入场加出场的完整记录。本节的类型和常量在稳定 import 集合内；`OrderState`、`Queries` 等存储类型是引擎 API。

- `InOutOrder` 内嵌 `*IOrder`，另有 `Enter`、`Exit *ExOrder`（入场与出场的交易所订单，`Exit` 在请求退出前为 nil）、`Info map[string]interface{}` 与 `OCOGroup`。`IOrder` 的字段：`ID`、`TaskID`、`Symbol`、`Sid`、`Timeframe`、`Short`、`Status`、`EnterTag`、`ExitTag`、`Stop`、`InitPrice`、`QuoteCost`、`Leverage`、`EnterAt`、`ExitAt`、`Strategy`、`StgVer`、`MaxPftRate`、`MaxDrawDown`、`ProfitRate`、`Profit`、`Info`。`ExOrder` 的字段：`ID`、`TaskID`、`InoutID`、`Symbol`、`Enter`、`OrderType`、`OrderID`、`Side`、`CreateAt`、`UpdateAt`、`Price`、`Average`、`Amount`、`Filled`、`Status`、`Fee`、`FeeQuote`、`FeeType`。
- 状态：`IOrder.Status` 取 `InOutStatusInit`、`InOutStatusPartEnter`、`InOutStatusFullEnter`、`InOutStatusPartExit`、`InOutStatusFullExit`、`InOutStatusDelete`（`InOutStatusMap` 给出名称）；`ExOrder.Status` 取 `OdStatusInit`、`OdStatusPartOK`、`OdStatusClosed`。
- 读取：`Key()`、`HoldAmount()`、`HoldCost()`、`EnterCost()`、`CalcProfit(price float64) float64`、`CanClose()`、`Currency()`、`RealEnterMS()`、`RealExitMS()`、`SignalSid()`、`SignalSymbol()`、`Reject()`（账本拒绝码，未被拒为空）、`Ledger() *OrderLedger`、`GetStopLoss()` / `GetTakeProfit() *TriggerState`、`GetTakeProfits() *TPLadderState`、`IsLocalStopLoss()`、`IsLocalTakeProfit()`、`GetInfoFloat64` / `GetInfoInt64` / `GetInfoString(key string)`、`Clone()`。
- 修改：策略用 `job.Orders().SetStopLoss` / `SetTakeProfit` 与 `Exit` 选项调整订单，用 `SetInfo(key string, val interface{})` 写入附加信息；订单上的 `SetStopLoss(args *ExitTrigger)`、`SetTakeProfit`、`SetTrailingStop(callbackPct, activationPrice float64)`、`SetExit`、`LocalExit`、`Save` 等由引擎调用。
- `ExitTrigger{Price, Limit, Rate, Tag}`：触发价、触发后的限价（0 为市价）、平仓比例 `(0,1]`（0 为全部）与退出原因。`TriggerState` 内嵌 `*ExitTrigger`，另有 `Range`、`Hit`、`OrderId`、`ClientId`、`Old`。`TPLadderState{Rungs, RemainingShare, Resolved}` 是阶梯止盈的状态，`TPLadderRung` 的字段与 `strat.TakeProfitTarget` 相同并多一个 `Done`。
- `OrderLedger{Currency, Multiplier, Inverse, Funding, Income, EnterFees, ExitFees, Legs}` 是账本对订单的估值与记账：`Currency` 是 `Profit` 与费用的结算币，`Funding`（资金费与隔夜利息，正为收入）和 `Income`（分红、票息）已计入 `Profit`。`FeeItems{Currency, Commission, Tax, Transfer, Exchange, Other}` 是一条腿的费用明细，提供 `Total()`、`Add`、`Scale`；`LedgerLeg{Enter, Offset, Qty, Price, AtMS, Fee}` 是一笔成交及其开平标志。
- `Info` 的键：`OdInfoLegalCost`、`OdInfoStopAfter`、`OdInfoStopBars`、`OdInfoStopLoss`、`OdInfoTakeProfit`、`OdInfoTakeProfits`、`OdInfoCallbackPct`、`OdInfoActivePrice`、`OdInfoTrailingBest`、`OdInfoTrailingID`、`OdInfoLocalTrailing`、`OdInfoLocalStopLoss`、`OdInfoLocalTakeProfit`、`OdInfoOCOGroup`、`OdInfoSignalSid`、`OdInfoSignalSymbol`、`OdInfoClientID`、`OdInfoRetry`、`OdInfoSLTP`、`OdInfoLedger`、`OdInfoReject`、`OdInfoArchiveKey`，以及 `KeyStatusMsg`。订单动作名：`OdActionEnter`、`OdActionExit`、`OdActionLimitEnter`、`OdActionLimitExit`、`OdActionStopLoss`、`OdActionTakeProfit`、`OdActionTrailing`。

## 错误分类 {#errors}

数据库错误是 `*orm.DBError{Kind, Code, Op, Retry, Err}`，其 `Kind`（`orm.ErrKind`）同时是 `errors.Is` 的哨兵：`ErrBackend`、`ErrNotFound`、`ErrConflict`、`ErrNotVisible`（写后读在期限内未变为可见；写入仍可能落地，调用方保留恢复标记，不据此做破坏性操作）、`ErrSchema`（缺表、缺列或不匹配）、`ErrCanceled`、`ErrReadOnly`（经只读 Storage 写入、改 schema 或迁移）。引擎侧另有 `ErrMigrationRequired`（schema 初始化需要执行破坏性迁移步骤而未设置 `database.migrate: true`）与取出类别的 `orm.KindOf(err) ErrKind`。驱动错误到类别的映射由 `orm/storage` 的后端实现完成。

## 其余稳定常量与类型 {#stable-rest}

- 字段名 `KlineClose`（`close`）、`KlineVolume`（`volume`）、`KlineBuyVolume`（`buy_volume`）、`FieldFactor`（`factor`，运行时已应用的价格比）；`DayMS` 是一天的毫秒数；`SeriesSourceDerived`（`derived`）是派生表达式序列的 source。
- `BarField.AggRuleOf` 的代码 `BarAggFirst`、`BarAggLast`、`BarAggSum`、`BarAggMax`、`BarAggMin`（对应 `Agg` 的规则名）；`BarField.Feed` 的取值 `BarFeedLimitUpper`、`BarFeedLimitLower`、`BarFeedLimitRef`、`BarFeedSettle`、`BarFeedSettleOI`、`BarFeedPrevSettle`，指明该列由场所涨跌停或结算记录的哪一项填充。
- `FrequencyKind` 取 `FrequencyBar`（`bar`）或 `FrequencyEvent`（`event`）。换月原因 `RollReasonInitial`、`RollReasonLead`、`RollReasonExpiry`、`RollReasonExpired`。
- `orm/fin`：期间常量 `FinPeriodAnnual`、`FinPeriodQuarter`、`FinPeriodTTM`、`FinPeriodDaily`、`FinPeriodReport`，`FinTimeFrame`（`event`），元字段列名 `FinColPeriodEnd`、`FinColPeriod`、`FinColCurrency`、`FinColExtra`、`FinColPubMS`。读取视图 `fin.FinView` 取 `FinViewCur`、`FinViewPrev`、`FinViewYoY`、`FinViewGrowth`、`FinViewYoYGrowth`；`FinFieldRef{Name, View, Index}` 的文本形式为 `<field>` 或 `<field>@<view>`。`FinCursor` 是 `FinTimeline` 上的读取位置（`Advance(tMS)`、`OK()`、`Get(ref)`、按列索引的 `Float` / `Prev` / `Growth`、`PeriodEnd()`、`PubMS()`、`Currency()`），`fin.FinKey{PeriodEnd, Period}` 标识一个报告期，`FinCoverage{FromMS, ThroughMS, HasData}` 是同步水位。
- `orm/catalog`：`OptionContract{Instrument, Strike, Right, ExpiryMS, Moneyness}` 是期权链的一项，`Moneyness` 为行权价除以标的价，查询未给标的价时为 0。

## 因子引擎集成

DataSeries.Values 保留任意类型/NULL/缺失；RecordToSeries 转换不代替异步深复制；QuestDB 写后读等待和替换前验证保留。

[因子 API](factor.md) / [指南](../guide/factor.md)
