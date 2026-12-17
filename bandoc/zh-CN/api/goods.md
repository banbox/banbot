---
title: "goods 包"
---

goods 包为每个（策略, 市场）选出交易品种：品种池（universe）、产出器与过滤器。

本页属于宿主/引擎 API，不在[策略稳定 import 集合](../guide/strat_custom.md#sdk_imports)内，签名可能随版本调整；策略代码只依赖稳定集合。

## Runtime 过滤与品种池

`FilterContext` 把选品绑定到一个运行实例：内嵌任务共享的 `*rtenv.Env`（`Core`、`Clock`、`Config`、`Symbols *catalog.Catalog`、`Storage`、`Markets *market.Markets`；数据目录取自 `Config`）与 `ShowLog`，以及可选的 `Refs *RefData`（成员关系与基本面的按时点缓存）、`FX refdata.FXRateFunc`（计价币到基准货币的汇率，nil 使用存储中的汇率）、`LoadBars BarLoader`（替换成交额排名的 bar 读取）。选品按市场进行：每个市场从自己的行情场所产出并过滤品种，结果按市场标签顺序合并；遍历市场时包内把 `Market *market.MarketCtx` 与 `Exchange` 设为当前市场及其行情场所，调用方只在直接针对单个场所工作时自行设置 `Exchange`。goods 没有包级过滤器或品种状态，缺少依赖时返回错误。

`RefreshSelection(deps *FilterContext, timeMS int64) (*Selection, *errs.Error)` 是选品入口，按（策略, 市场）返回 `Selection`。过滤器只有一个入口 `Filter.Apply(ctx *FilterContext, pairs, timeMS)`，`ctx` 携带任务状态（配置、品种、历史数据、场所元数据）；产出器实现 `Producer.Produce(deps, timeMS)`（deps 已限定到一个市场，`timeMS` 是刷新时刻，回测中为模拟时钟，产出器必须给出该时刻成立的结果）。

`Selection{AsOfMS, Entries, Skipped}` 的取法：`Instruments() []*orm.Instrument` 是全部条目的并集（同一 sid 只出现一次），`Pairs() []string` 是它们的代码（两个市场都有的同名代码只出现一次，区分时用 `Instruments`），`ForPolicy(policyID)`、`ForMarket(label)` 按策略或市场。每个 `SelectionEntry{Policy, Market, Source, Instruments, Contracts}` 是一个策略在一个市场上的品种，`Source` 为 `SourcePairs` / `SourceUniverse` / `SourcePairlists`。每个（策略, 市场）的来源优先级为策略 `pairs` > 策略 `universe` > 根 `pairs` > 市场 `universe` > 默认 `pairlists`；都没有时刷新报错 `market X has no pairs or universe`。期货 producer 另给展期元数据 `Production.Contracts` / `Selection.Contracts()`（`ContractSet`：产品、模式、主力与合约链），`DiffContracts(prev, cur)` 给出两次刷新之间主力合约的变化 `[]RollChange`；goods 只提供这些数据，不自动换月。

## 品种池

`NewUniverse(cfg *config.UniverseConfig, rt *config.Config) (*Universe, *errs.Error)` 编译一个 `universe` 配置：一个产出器、可选的排名和其后的过滤器；`(*Universe).Select(deps, timeMS) (*Production, *errs.Error)` 给出限定市场在该时刻的品种。产出器按 `UniverseConfig` 选择，至多一个：

| 配置 | 产出 |
| --- | --- |
| `symbols` | 显式品种列表 |
| `index` | 指数在刷新时刻的成分；`IndexGroup(index)` 返回其成员组 id（`000300.SH` 或 `index:000300.SH`） |
| `future` | 期货品种的合约：`mode: main` 主力合约（市场有连续合约时产出连续合约），`mode: chain` 合约链 |
| `producer` + `args` | 用 `RegisterProducer` 注册的产出器，或可以产出的过滤器；内置 `option_chain`（`OptionChainName`）产出某标的在刷新时刻已上市且未到期的期权 |
| 都不写 | 市场在行情场所上市的全部品种 |

`top_by`（`amount` / `quote` / `volume`）按 `back_period` 内的平均成交额或成交量排名，`max` 取前 N，`min_value` 以账户基准货币计（`volume` 时为数量）；`filters` 在产出与排名之后依次应用。

```go
goods.MustRegisterProducer("TopGainers", func(args map[string]any) (goods.Producer, *errs.Error) {
    return &topGainers{}, nil
})
```

`RegisterProducer(name string, factory ProducerFactory) error` 中 `ProducerFactory` 为 `func(args map[string]any) (Producer, *errs.Error)`；空名、nil 工厂或重名返回错误，`MustRegisterProducer` 在错误时 panic（用于 `init`），`UnregisterProducer(name)` 注销，`GetProducerFactory(name)` 按名查询。

## 重要结构体

### Filter

过滤器接口：GetName() string、IsDisable() bool、Apply(ctx *FilterContext, pairs []string, timeMS int64) ([]string, *errs.Error)。行情与配置通过 `ctx`（`FilterContext`）取得；只变换候选列表的过滤器忽略它。实现了 `ConfigValidator`（`Validate() *errs.Error`）的过滤器在 `CreateFilter` 解码配置后被校验。

### IProducer

继承 Filter 与 Producer：`Produce(deps *FilterContext, timeMS int64) (*Production, *errs.Error)`，`Production{Symbols, Contracts}`。它是可以作为 `pairlists` 第一项的过滤器（`VolumePairList`、`MembershipFilter`）。

### BaseFilter

公共字段为 Name string、Disable bool、AllowEmpty bool。`Disable`对应yaml键`disable`，停用该条目；`AllowEmpty`不来自yaml，未配置`pairmgr.cron`时为true（允许数据为空的品种保留）。

### VolumePairFilter

注册名为 `VolumePairList`。字段为 BaseFilter、Limit int、LimitRate float64、MinValue float64、CacheSecs int、BackPeriod string、TopBy string。BackPeriod 是时间周期字符串，按市场交易时间计（`20d` 为 20 个交易日）。TopBy 选择排名值：空为每根 bar 的 close*volume，`amount` / `quote` 为 bar 中保存的成交额（没有时退回 close*volume），`volume` 为成交量；MinValue 以账户基准货币计（`volume` 时为数量）。

### PriceFilter
价格过滤器配置结构体。
- `MaxUnitValue float64` - 最小买入单位（买入步长/每手股数，否则数量精度步长）乘价格的最大值（计价币）
- `Precision float64` - 最大 tick/price 比率，0 禁用
- `Min float64` - 最低价格
- `Max float64` - 最高价格

### RateOfChangeFilter

字段为 BaseFilter、BackDays int、Min/Max float64、CacheSecs int。

### SpreadFilter
占位过滤器，当前原样返回输入；MaxRatio 不产生过滤效果。
- `MaxRatio float32` - 买卖价差占价格的最大比率，公式：1-bid/ask

### CorrelationFilter
相关性过滤器。
- `Min float64` - 最小相关性
- `Max float64` - 最大相关性
- `Timeframe string` - 时间周期
- `BackNum int` - 回溯数量
- `TopN int` - 取前N个
- `TopRate float64` - 最大返回数量占全部品种的比例（yaml `top_rate`）
- `Sort string` - 排序方式

仅当设置了`Timeframe`、非零`BackNum`，且`Max`、`TopN`、`TopRate`至少一个非零时才过滤；`BackNum`小于10报错。

### VolatilityFilter
波动率过滤器，使用 StdDev(ln(close / prev_close)) * sqrt(num) 计算，`num`为日线收益率个数（BackDays-1，历史不足时更少）。
- `BackDays int` - 回顾的K线天数
- `Max float64` - 波动分数最大值
- `Min float64` - 波动分数最小值

### BlockFilter
品种黑名单过滤器，用于过滤指定品种。
- `Pairs []string` - 需要过滤的品种

### AgeFilter
上市时间过滤器。
- `Min int` - 最小上市天数
- `Max int` - 最大上市天数，0不限制；上市天数超过Max的品种被移除

### OffsetFilter
偏移过滤器。
- `Reverse bool` - 是否反转
- `Offset int` - 偏移量
- `Limit int` - 限制数量
- `Rate float64` - 比率

### ShuffleFilter
随机打乱过滤器。
- `Seed int` - 随机种子

### FundamentalFilter
基本面过滤器：保留基本面数值在区间内的品种，可按该数值排序。数值按时点读取，刷新时刻 T 只能看到 T 及之前发布的报告。
- `Statement string` - 报表：income / balance / cashflow / valuation
- `Period string` - 读取视图，空为最新已发布报告（估值为每日快照）
- `Field string` - 字段，`<field>` 或 `<field>@prev|yoy|growth|yoy_growth`
- `Min *float64`、`Max *float64` - 写出的边界都生效（含 0），不写则不限
- `MaxAge string` - 发布时间早于此的数值视为缺失
- `Missing string` - 没有可用数值的品种：`drop`（默认）/ `keep`
- `Sort string`、`Limit int` - `asc` / `desc` 排序后取前 N

### MembershipFilter
成员关系过滤器：按品种在刷新时刻所属的组（指数成分、行业分类、标记）选择。组写作 id（`index:000300.SH`、`sector:SW2021:801010.SI`、`flag:risk_warning`）或以 `:` 结尾的前缀。作为 `pairlists` 第一项时是产出器。
- `Include []string` - 保留属于任一组的品种
- `Exclude []string` - 再去掉属于任一组的品种
- `UnknownGroup string` - 配置的组没有任何已保存成员关系时：`error`（默认）/ `ignore`

### TradedFilter
保留在刷新时刻之前最近一个完整交易时段有成交的品种：共用同一交易日历的品种相互比较，没有 bar、bar 更早或成交量为零的品种被移除。非回测时还应用品种主表的当前状态（停牌品种被移除）。
- `Timeframe string` - 每个有成交品种每个时段都有一根 bar 的周期，默认 `1d`

### ScriptFilter
对候选品种运行过滤槽脚本；宿主属于各 Runtime 的品种目录：入口层经 `runtime.Process.SetScriptFilterHost` 交给 Process，Runtime 创建时由 `goods.AttachScriptFilterHost(catalog, host)` 挂到其 `Catalog`，随目录释放；没有宿主的目录上候选品种原样通过。
- `Script string` - 脚本名
- `Params map[string]any` - 脚本参数
- `TopN int` - 取前 N 个
- `OnError string` - 脚本失败时：`passthrough`（默认，原样返回候选）/ `empty`

### GetPairFiltersWithConfig
`GetPairFiltersWithConfig(items []*config.CommonPairFilter, withInvalid bool, cfg *config.Config) ([]Filter, *errs.Error)` 根据任务配置创建交易对过滤器列表。

参数：
- `items []*config.CommonPairFilter` - 过滤器配置列表
- `withInvalid bool` - 是否包含 disable=true 的过滤器
- `cfg *config.Config` - 任务配置

返回：
- `[]Filter` - 过滤器接口列表
- `*errs.Error` - 创建过程中的错误信息

### RefreshPairList

`RefreshPairList(deps *FilterContext, timeMS int64) ([]*orm.Instrument, *errs.Error)`
刷新所属任务的品种：`RefreshSelection` 为每个（策略, 市场）选出品种，它们的并集成为该运行实例的品种，并只更新传入的 `deps.Core`。

返回：
- `[]*orm.Instrument` - 选出的品种
- `*errs.Error` - 刷新过程中的错误信息

### FilterPairs

`FilterPairs(filters []Filter, deps *FilterContext, pairs []string, timeMS int64) ([]string, *errs.Error)` 对给定品种依次应用已构造的过滤器；`deps` 或其 Symbols/Config/Core 缺失时返回错误。`deps` 未限定到一个市场时，每个市场用自己的行情场所过滤属于它的品种。

### GetSymbolVols

`GetSymbolVols(deps *FilterContext, symbols []string, tf string, num int, endMS int64, withEmpty bool) ([]*SymbolVol, *errs.Error)` 读取品种的平均成交额并排序；`SymbolVol{Symbol, Vol, Price, Rate}` 中 `Rate` 是计价币到账户基准货币的换算率（0 表示 1）。

## 注册与显式调用

以下完整示例注册一个按符号列表过滤的过滤器；在策略项目中导入此包后，用 pairlists 的 name: KeepBTC 引用。第一个过滤器仍必须是 producer。

```go
package filters

import (
    "strings"
    "github.com/banbox/banbot/goods"
    "github.com/banbox/banexg/errs"
)

type KeepBTC struct { goods.BaseFilter }

func (f *KeepBTC) Apply(_ *goods.FilterContext, pairs []string, timeMS int64) ([]string, *errs.Error) {
    result := make([]string, 0, len(pairs))
    for _, pair := range pairs {
        if strings.HasPrefix(pair, "BTC/") { result = append(result, pair) }
    }
    return result, nil
}

func init() {
    goods.MustRegisterFilter("KeepBTC", func(base goods.BaseFilter) goods.Filter {
        return &KeepBTC{BaseFilter: base}
    })
}
```

`RegisterFilter(name, factory) error` 在空名、nil 工厂或重名时返回错误，`MustRegisterFilter` 在错误时 panic（用于 `init`），`UnregisterFilter(name)` 注销；`GetFilterFactory(name string) (FilterFactory, bool)` 按名查询已注册的工厂；`CreateFilter(cfg, allowEmpty)` 返回 `(Filter, *errs.Error)` 并将配置解码到实例。`GetPairFiltersWithConfig(items []*config.CommonPairFilter, withInvalid bool, cfg *config.Config) ([]Filter, *errs.Error)` 按给定配置构造过滤器。withInvalid 表示包含已禁用过滤器，不是容忍未知名称。

过滤器统一为 `Apply`；产出器统一为 `Produce`。

`FilterContext`另有`AllowRetiredPairs bool`和`SkippedPairs []download.SkippedPair`：仅因子权重（Weights）回测使用，前者允许已退市但回测区间内有数据的固定品种留在池中，后者由`RefreshPairList`填充，记录回测区间内没有数据而被排除的固定品种。

嵌入程序用 `RefreshPairList(deps *FilterContext, timeMS int64)`，返回 `([]*orm.Instrument, *errs.Error)`。必须提供同一任务的 Core/Clock/Config/Symbols/Storage/Markets 等依赖。自定义过滤器实现 `Apply(ctx *FilterContext, pairs []string, timeMS int64) ([]string, *errs.Error)`。

VolumePairFilter 与 RateOfChangeFilter 的 CacheSecs 当前不控制缓存。Sort 仅识别 asc/desc，CorrelationFilter 少于四个可用序列时跳过过滤。PriceFilter 固定使用最近1根1h K线收盘价；RateOfChangeFilter 与 VolatilityFilter 使用 1d K线（BackDays根）。详见[筛选指南](../guide/pair_filters.md)。
