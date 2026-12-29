---
title: "自定义时序数据"
---

banbot 不只支持 K 线。资金费率、持仓量、链上指标、宏观数据或您的计算指标，都可以按时间序列存储，并在回测和实盘中由策略统一消费。

## 两种接入方式

| 场景 | 推荐方式 |
| --- | --- |
| 数据与已有 K 线一一对应，例如每根 K 线的持仓量 | 使用 `KLineSeriesStore` 为品种所在行情表族的 `bar_<family>_<timeframe>` 表增加扩展列 |
| 数据有独立周期或独立字段，例如每 8 小时的资金费率 | 创建独立 `SeriesInfo`，注册 `DataSource` |

两种方式都使用 `DataSeries` 在运行时传递。新策略应使用 `OnDataSubs` 声明需求，并在 `OnData` 中消费；`OnBar` 仍用于兼容传统 OHLCV K 线策略。

## 数据模型

每个独立序列由 `orm.SeriesInfo` 描述。`name + timeframe` 默认生成表名，例如 `my_metric_8h`；每条数据都关联一个品种（`orm.Instrument`）的 `sid`，并有开始、结束时间和字段值。

```go
info := orm.NewSeriesInfo("my_metric", "8h", []orm.SeriesField{
    {Name: "value", Type: "float", Role: "value"},
    {Name: "extra", Type: "float", Role: "value"},
})
```

字段类型支持 `float`、`int`、`string`、`bool` 和 `json`。TimescaleDB 将 `json` 保存为 `JSONB`；QuestDB 将其保存为字符串。请为同一个 source 保持固定的字段和周期，且 source 名称必须唯一。

运行时事件的核心字段为：

- `Source`：数据源名称，例如 `my_metric`
- `Sid` / `Ins`：数据绑定的标的
- `TimeMS`、`EndMS`、`TimeFrame`：数据覆盖的时间区间和基础周期
- `Values map[string]any`：按字段名保存的原始值；整数、字符串、布尔、JSON、显式 nil 与缺键都可进入运行时，不限于 OHLCV

原始字段用 `DataFields.RawValue(name)` 的值和存在标记读取；数值历史 `Series(name)` 是派生视图，NULL/缺失点为 NaN。显式把大整数选入 Series 会转成 float64，可能丢精度。数据库只存已声明字段，缺键写入固定列后可能成为 NULL；JSON 网络传输也不能自动保持 Go 整数宽度，不能把这些边界当成原始 map 的无损复制。

```go
value, exists := fields.RawValue("value") // fields: *strat.DataFields
if !exists {
    // 字段未出现在当前事件中。
} else if value == nil {
    // 字段存在，但值为 NULL。
}
```

数据库读出的 NULL 会保留为存在的键和值 nil；不要用数值转换把它当作零。K 线整行写入中，缺少 `quote`/`buy_volume` 时默认 0.0，缺少 `trade_num` 时默认 0，其他缺少字段写 NULL；显式 nil 不等同于省略这些默认字段。

## 内置数据源

以下 8 个数据源随 banbot 提供，无需注册，策略直接按名称订阅即可。`bot series list` 会列出它们；自定义数据源不能使用这些名称，否则注册会报 `already registered`。

| source | 默认周期 | 可订阅周期 | 字段（均为 float） | 适用市场 |
| --- | --- | --- | --- | --- |
| `funding_rate` | `8h` | 仅 `8h` | `rate` | 永续合约；不含现货、交割合约、期权 |
| `open_interest` | `5m` | `5m` `15m` `30m` `1h` `2h` `4h` `6h` `12h` `1d` | `oi`、`oi_value`、`top_ls_pos_ratio`、`top_ls_acc_ratio`、`global_ls_ratio`、`taker_ls_vol_ratio` | 同 `funding_rate` |
| `mark_kline` | `1m` | `1m` `3m` `5m` `15m` `30m` `1h` `2h` `4h` `6h` `8h` `12h` `1d` `3d` `1w` `1M` | `open`、`high`、`low`、`close` | 合约（含交割、期权）；不含现货 |
| `index_kline` | `1m` | 同 `mark_kline` | 同 `mark_kline` | 永续与交割合约；不含现货、期权 |
| `premium_kline` | `1m` | 同 `mark_kline` | 同 `mark_kline`（基差可为负） | 永续合约；不含现货、交割合约、期权 |
| `yield_curve` | `1d` | 仅 `1d` | `y1m`、`y3m`、`y6m`、`y1y`、`y2y`、`y3y`、`y5y`、`y7y`、`y10y`、`y20y`、`y30y`（float）、`tenors`（json） | 参考数据：目标为 `refdata.YieldCurveInstrument` 品种 |
| `swap_rate` | `1d` | 仅 `1d` | `long`、`short`（float） | 参考数据：目标为场所品种；只发布当前值，历史靠累积 |
| `fx_rate` | `1d` | 仅 `1d` | `rate`（float） | 参考数据：目标为 `BASE/QUOTE` 汇率品种 |

- 订阅时 `TimeFrame` 必须是该源支持的周期，否则启动失败。对不适用市场的标的，这些源不返回数据。
- 每条记录按闭合时刻对策略可见：资金费率在结算时刻可见；`open_interest` 缺失的指标以 NULL 保存，`Series()` 中为 NaN。
- 实盘先补齐历史，再按固定间隔轮询交易所：`funding_rate` 和 `open_interest` 每 5 分钟，三个价格 K 线源每 1 分钟。
- 历史数据优先使用交易所归档，近期部分走 REST；开启 `--net-off` 或 `bt_no_kline_download` 后不会发起远程下载，只读本地数据。

订阅示例，更完整的可运行策略见 [banstrats/examples/tsfeatures](https://github.com/banbox/banstrats/tree/main/examples/tsfeatures)（`derivatives.go`）：

```go
OnDataSubs: func(job *strat.StratJob) []*strat.DataSub {
    // Ins 省略时使用当前 job 的标的
    return []*strat.DataSub{
        {Source: orm.SeriesSourceFundingRate, TimeFrame: "8h", WarmupNum: 3},
        {Source: orm.SeriesSourceOpenInterest, TimeFrame: "1h", WarmupNum: 25,
            SeriesFields: []string{orm.FieldOpenInterest}},
    }
},
OnData: strat.RouteData(strat.DataHandlers{
    Custom: func(job *strat.StratJob, d *strat.DataEvent) {
        switch d.Source {
        case orm.SeriesSourceFundingRate:
            rate := d.Float64("rate")
            _ = rate
        case orm.SeriesSourceOpenInterest:
            if oi := d.Series(orm.FieldOpenInterest); oi != nil {
                _ = oi.Get(0) // 最新持仓量，缺失为 NaN
            }
        }
    },
    Main: func(job *strat.StratJob, _ *strat.DataEvent) { /* 主 K 线逻辑 */ },
}),
```

回测会按缺口自动回填已订阅的数据并写入数据库。也可提前下载：

```shell
bot series down --tables funding_rate,open_interest --pairs BTC --timerange 20240101-20250101
```

`series down` 默认只下载每个源的默认周期（`funding_rate` 8h、`open_interest` 5m、价格 K 线 1m、参考序列 1d），其他周期用 `--timeframes 15m,1h,1d` 指定；省略 `--tables` 会处理所有已注册源，包括全部内置源。其他周期在策略订阅时回填。

### 回测资金费结算

回测平仓时，若数据库中有该标的的 `funding_rate` 记录（或回放中已收到该源事件），按持仓名义价值与持仓期间每个结算点的真实费率双向结算：正费率多头支付、空头收取，负费率相反；该结算不要求策略订阅 `funding_rate`，但数据需已入库（先执行上面的 `series down`）。没有任何费率记录时，回退到配置项 `bt_funding_apr` 的年化近似；反向合约在有真实记录时跳过结算，无记录时同样使用近似值。参见[回测指南](./backtest.md)和[配置指南](./configuration.md)。

## 注册数据源

:::tip[不在稳定 import 集合内]
本页注册数据源、写入序列和 K 线扩展列的示例导入引擎包 `data/source`、`orm/series`、`orm/storage`、`orm/catalog`（`Catalog` 部分），它们不在[稳定的 import 集合](./strat_custom.md#sdk_imports)内：没有兼容承诺，按白名单检查导入的宿主会拒绝它们。
:::

最简单的方式是使用函数式数据源。历史抓取函数负责返回指定时间范围的数据；实时订阅函数可选，未提供时该数据源仍可用于回测和启动时回填。

下面假定您已实现供应商适配器 `fetchMetricRecords(ctx, sub, startMS, endMS)`，返回 `([]*orm.DataRecord, error)`。示例只注册历史读取，不会生成实时数据：

```go
func init() {
    info := orm.NewSeriesInfo("my_metric", "8h", []orm.SeriesField{
        {Name: "value", Type: "float", Role: "value"},
    })
    err := source.RegisterFuncDataSource(info,
        func(ctx context.Context, sub *strat.DataSub, startMS, endMS int64) ([]*orm.DataRecord, error) {
            return fetchMetricRecords(ctx, sub, startMS, endMS)
        },
        nil,
    )
    if err != nil {
        panic(err)
    }
}
```

适配器必须查询 `[startMS,endMS)`，使用毫秒时间戳并返回真实区间、`Closed` 和 `Values`；Sid 为 0 时由框架补上。供应商失败应返回 error；只有确实查询过且无观测时才返回空结果和 nil，否则可能将失败区间记为已确认无数据，阻止再次回填。大范围历史可实现 `PagedHistorySource`，限制单次抓取量。

`RegisterFuncDataSource` 自动注册工厂。复杂源使用 `source.RegisterDataSourceFactory(name, factory)`，每次返回独立实例；仅注册共享实例不能用于独立 Runtime。实时源需要提供真实的订阅函数、响应 ctx 取消，并发送 `sink.Emit(sub, rows)`；省略函数不会自动轮询供应商，也不能用于要求受管理实盘句柄的安装。

历史数据会由 banbot 自动按缺口补齐并写入数据库。实时数据源必须对收到的每条订阅调用 `sink.Emit(sub, rows)`；不要绕过该入口直接向策略发送数据。注册发生在策略包初始化期间，因此运行机器人前，包含注册代码的策略包必须已被编译进可执行文件。

定义和标的可通过 `store.Bind(info, target)` 绑定一次，再调用 `Write/Read/Missing/FillMissing/Coverage`。该方法不执行 I/O，不复制 schema、标的或 Values；初始化后不要并发修改这些定义。`strat.NewDataSub(info)` 可从独立序列创建订阅模板，再通过 `job.Data(sub)` 读取当前 job 的 DataHub；它不发起数据库查询或等待数据。省略模板的 Ins 时使用 job 的标的。

若只需要手动存取，不需要自动回填或实时订阅，可通过 `series.SeriesStoreOf(symbols)`（`symbols` 为已绑定存储的 `*catalog.Catalog`）取得 `*series.SeriesStore`，直接使用其 `Write`、`WriteBatch`、`Read`、`Missing` 和 `Delete`。抽象指标也必须先绑定一个品种（`*orm.Instrument`）：没有交易所上市的自定义/抽象标的通过品种目录显式登记，返回带 `sid` 的品种。品种身份为 `(Scope, Symbol)`，自定义标的的 `Scope` 为 `orm.ScopeCustom`；同一身份重复登记返回同一个 `sid`。

```go
items, err := catalog.Register(ctx, &orm.Instrument{
    Scope:  orm.ScopeCustom,   // 留空时同样取 orm.ScopeCustom
    Symbol: "CPI_US",
    Asset:  banexg.AssetIndex, // 指数；留空按 crypto
})
if err != nil {
    return err
}
target := items[0] // target.ID 即 sid；之后 store.Write(ctx, info, target, row)
```

`catalog` 是所属任务的 `*catalog.Catalog`：任务内为 `Runtime.Symbols`，数据源可实现 `source.EnvBinder`，通过 `BindEnv(env)` 取得运行时环境（如 `env.Store()`）；独立工具用 `catalog.NewCatalogWithStorage(storage, nil, venue)` 创建绑定存储的目录。

## 在策略中订阅和消费

在 `OnDataSubs` 返回订阅，在 `OnData` 接收处理后的字段：

```go
func init() {
	strat.RegisterStrategy("metric_demo", func(_ *config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "metric_demo",
			},
			Handlers: strat.Handlers{
				OnDataSubs: func(job *strat.StratJob) []*strat.DataSub {
					return []*strat.DataSub{{
						Source:       "my_metric",
						Ins:          job.Ins,
						TimeFrame:    "8h",
						WarmupNum:    30,
						Fields:       []string{"value"},
						SeriesFields: []string{"value"},
					}}
				},
				OnData: strat.RouteData(strat.DataHandlers{
					Custom: func(job *strat.StratJob, data *strat.DataEvent) {
						if data.Source != "my_metric" {
							return
						}
						value := data.Float64("value")
						if !job.DataHub.AllReady() {
							return
						}
						latest := job.DataHub.Get(data.TimeFrame, data.Source, data.Sid)
						_, _ = value, latest
					},
				}),
			},
		}
	})
}
```

`DataEvent` 嵌入了 `*DataFields`，所以可直接使用 `Series`、`Float64` 等原有字段方法。没有辅助或自定义订阅时可直接赋值 `OnData`；需要过滤或分别处理主周期、辅助 K 线和自定义时序时，使用 `RouteData(DataHandlers{Main: ..., Info: ..., Custom: ...})`。`OnData` 可与 `OnBar` 同时配置：主周期 K 线事件交给 `OnBar`，其余事件交给 `OnData`，主 K 线逻辑不会被执行两次。逐笔、盘口和实时 K 线推送以 `DataRoleTrades/DataRoleDepth/DataRoleLive` 进入 `OnData`。

`TimeFrame` 必须与数据源的 `SeriesInfo` 一致。规则周期使用 FrequencyBar；不规则流可声明 `TimeFrame: "event"`、`Frequency: orm.FrequencyEvent`，但仍需可用 reader。event 的 WarmupNum 表示观测条数，source 必须实现 `ObservationWarmupSource.WarmupStart` 解析真实历史起点；缺少此能力会失败，不能用虚构的事件周期补齐。启动时 banbot 会按 `(source, sid, timeframe)` 合并重复订阅，合并字段列表，并采用最大的 `WarmupNum`。回测会先回填再按时间顺序将数据与 K 线一起回放；实盘会先补齐历史，再激活实时订阅。未注册 source、周期不一致或声明订阅却未提供 `OnData`/兼容回调都会导致启动失败。

`Fields` 控制读取投影；`SeriesFields` 控制维护为 `banta.Series` 的字段，并会自动加入读取投影。未配置 `SeriesFields` 时默认将 `float*` 字段转换为 Series，其他字段保留为最新值。

`job.DataHub.Get(timeframe, source, sid)` 获取对应的 `DataFields`。`job.DataHub.AllReady()` 只检查当前事件时间上应当闭合的周期，可用于等待同一时刻的多个数据源全部更新后再执行策略逻辑。

## K 线扩展字段

若数据严格与 K 线时间戳对齐，可使用 `series.NewKLineSeriesInfo(...)` 和 `series.NewKLineSeriesStoreWithStorage(info, storage)` 写入扩展列，并通过同一订阅入口读取。

先下载或写入目标 K 线；扩展写入只 UPDATE 已有 `(sid,time)` 行，缺少目标行会报错，不会新建 K 线。使用 `NewKLineSeriesInfo`，不要用独立序列的 `NewSeriesInfo("kline", ...)` 绑定物理 K 线表：

```go
info := series.NewKLineSeriesInfo("oi_ext", "1h", []orm.SeriesField{
    {Name: "oi_ext", Type: "float"},
})
store := series.NewKLineSeriesStoreWithStorage(info, storage)
if err := store.Write(ctx, target, []*orm.DataRecord{{
    TimeMS: barStartMS,
    Values: map[string]any{"oi_ext": 12345.0},
}}); err != nil {
    return err
}
```

示例假定 `storage`、`target`、`ctx` 和 K 线起始毫秒时间 `barStartMS` 已准备好。订阅的 source 始终为 `kline`，不是扩展定义的 Name：

```go
&strat.DataSub{
    Source: "kline", Ins: job.Ins, TimeFrame: "1h",
    SeriesFields: []string{"oi_ext"},
}
```

K 线默认 OHLCV 字段会保留，扩展字段可从 `data.Series("oi_ext")` 或 `data.Float64("oi_ext")` 读取。扩展列不能使用 `sid`、`time`、`ts`、`open`、`high`、`low`、`close`、`volume`、`quote`、`buy_volume` 或 `trade_num` 等内置字段名。

## 手动回填与检查

```shell
bot series list
bot series down --tables funding_rate,open_interest --pairs BTC --timerange 20240101-20250101
```

先确认 `list` 的 JSON 中包含 source 定义；它只列出编译进可执行文件的源，不扫描数据库。`down --tables` 按 source 名（逗号分隔）筛选，不是 `funding_rate_8h` 物理表名；省略时处理所有已注册源，包括内置的 `funding_rate`、`open_interest`、`mark_kline`、`index_kline`、`premium_kline`、`yield_curve`、`swap_rate`、`fx_rate`，需要限定范围时请指定 `--tables`。未用 `--timeframes` 指定时每个源只下载其默认周期。当前 CLI 仅支持规则周期，会将结束时间裁到不晚于当前时间的已闭合边界；`event` 需使用具备相应能力的数据源/运行时接口。

## 查看数据

已注册的自定义数据可在 WebUI/Dashboard 的“数据”页面查看。查看器只读，支持按 source、sid、timeframe、时间范围和字段筛选，未指定起始时间时读取最近 30 天，单次默认返回 100 行、最多 1000 行；写入、补齐和删除应继续使用 `SeriesStore` 或数据源运行时。

## 聚合、复权和生命周期

自定义列随 Values 经过 feeder 和序列化，不应先缩成 K 线再恢复。`Instrument.AggRules` 配置列级 first/last/min/max/sum/avg/mid，扩展列默认 last；可用 `orm.RegisterAggRule` 注册规则。first/last 保留选中的原始值，数值规则有转换与 NULL 校验，业务应按字段语义选择。复权在 bar 进入 feeder 时执行（`markets.<label>.adjust`，默认 pre 动态前复权）：价格类字段乘价格比、数量类字段按股本因子换算，自定义字段默认保留原值；需要随价格或数量换算的扩展列用 `orm.RegisterFieldAdjRule(name, orm.AdjScalePrice|orm.AdjScaleVolume)` 注册。`Values["factor"]` 为已应用的价格比。

实盘源必须为自己的订阅管理资源；要求受管理生命周期时实现 `ManagedLiveSource`，返回独立的 `Stop()`/`Join() error` 句柄。取消订阅时停止生产并等待退出，不能让一个实例的 Stop 关闭其他任务。预热或实时启动失败会阻止新订阅生效。

QuestDB WAL 写入异步可见：写后需要读取时等待目标行/范围可见，表替换先验证新表快照，超时保留恢复标记。数据库部署和配置请参阅[数据库](./database.md)。

## 派生序列

在策略的 `OnDataSubs` 返回 `s.Feeds().Derive("1h", "BTC-ETH")`，即可在 `OnData` 的 `DataRoleDerived` 分支读取 `d.Float64("value")` 或 `d.Series("value")`。框架自动订阅并对齐已闭合的 K 线。相同表达式在一个运行时内共享计算。表达式语法与因子表达式相同（`+ - * / ^`、比较、`&& || !`、`name(args)`、`BTC.volume` 或 `"ETH/USDT".close` 引用腿字段），窗口参数必须是常量整数；两者重叠的函数在有限数据上结果一致，派生序列对 NaN 严格传播。

`strat.NewDeriveSub(&derive.Spec{...})` 支持多个命名输出、滚动函数和合成 OHLC。启用 OHLC 后可用 `d.BarEnv()` 计算指标，合成 high/low 为近似值。缺腿默认以前值填充，`d.Int64("stale")` 为填充腿数。配置 `derive.FillSkip` 可跳过缺腿时刻。发单时沿用辅助回调的显式处理调用 `orders.ProcessJobOrders(s)`。

## 基本面：财务报表与估值

财务报表（利润表 `income`、资产负债表 `balance`、现金流量表 `cashflow`）和估值快照（`valuation`）按发布时间存储，策略用 `strat.FinSub` 订阅、通过 `s.Feeds().Fin(sub)` 读取时点视图，回测不会用到未来数据，实盘走同一套逻辑。它不需要注册数据源。数据表与字段、时点语义、下载同步、`FinView` 方法（含 `Growth` / `YoYGrowth` 的 `(当前 - 基期) / abs(基期)`）、在选品与因子表达式中的用法见[时点基本面数据](./fundamentals.md)。

## 多因子与截面引擎

自定义列可经 DataHub 进入时序，也可经 factor.expr bindings/field 进入因子图。源/schema/source version、事件与可见/接收时间必须一致，K线时间戳本身不能证明 PIT。跨引擎保留具体类型、NULL 和缺失键；不要把字符串/NULL 隐式当作零。

参见[多因子与截面指南](./factor.md)和因子 API。
