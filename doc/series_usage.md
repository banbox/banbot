# 时序数据：定义一次，存取和订阅复用

所有运行时数据都使用 `orm.DataSeries.Values map[string]any`。K 线的 `close`、资金费率的 `rate`、宏观数据的 `revision` 都是字段；数值历史是这些字段的派生视图。

## 1. 定义数据

```go
var funding = orm.NewSeriesInfo("funding_rate", "8h", []orm.SeriesField{
    {Name: "rate", Type: "float"},
    {Name: "revision", Type: "int"},
    {Name: "announced", Type: "bool"},
    {Name: "note", Type: "string"},
})
```

定义描述源名、基础周期和字段类型，默认对应 `funding_rate_8h` 表。标的独立于数据定义：一个定义可以服务很多交易对，也可以服务自定义宏观标的。类型可选 `float/int/string/bool/json`，字段值可为 `nil`。

## 2. 绑定标的后读写

下面代码假定已有数据库会话 `ctx`、正确初始化的 `SeriesStore` 和已注册标的 `target`。

```go
rates := store.Bind(funding, target)
if err := rates.Ensure(ctx); err != nil {
    return err
}
if err := rates.WriteBatch(ctx, []*orm.DataRecord{
    {
        TimeMS: ts, EndMS: ts + 8*3600_000, Closed: true,
        Values: map[string]any{
            "rate": 0.0001, "revision": int64(9007199254740993),
            "announced": true, "note": nil,
        },
    },
}); err != nil {
    return err
}
rows, err := rates.Read(ctx, startMS, endMS, 500)
if err != nil {
    return err
}
for _, row := range rows {
    rate, err := row.FloatValue("rate")
    if err != nil {
        return err
    }
    note, present := row.Values["note"]
    _, _, _ = rate, note, present
}
```

`Bind` 只保留定义和标的引用，没有数据库操作，也不复制每行的 Values。`Write/WriteBatch` 接受持久行；已有运行时事件可直接使用 `WriteSeries/WriteSeriesBatch`。`Missing/FillMissing/Coverage/UpdateCoverage/Delete` 沿用原 SeriesStore 语义。读写时的参数校验、覆盖范围处理和 QuestDB 可见性机制均委托原实现。

高吞吐导入优先批量写入。`TimeMS/EndMS` 单位为毫秒，表示 `[TimeMS, EndMS)`，必须满足 `EndMS > TimeMS`；不要用当前时间替代原始数据时间。绑定后不要并发修改 schema 或标的对象，Values 的所有权规则也与原接口相同。

数据库按 schema 存储字段：没有声明的字段不会因出现在 map 中而自动新增数据库列；未提供的 schema 字段可能存为 NULL。运行时 map 的“缺失”与“显式 nil”可区分，但固定列数据库往返不能恢复写入前的缺失状态。

## 3. 同一订阅用于声明和读取

```go
// 构建策略时创建，之后作为只读模板供各 job 使用。
ratesSub := strat.NewDataSub(funding)
ratesSub.WarmupNum = 30
ratesSub.Fields = []string{"rate", "revision", "note"}
ratesSub.SeriesFields = []string{"rate"}

strategy := &strat.TradeStrat{
    Handlers: strat.Handlers{
        OnDataSubs: func(job *strat.StratJob) []*strat.DataSub {
            return []*strat.DataSub{ratesSub}
        },
        OnData: func(job *strat.StratJob, event *strat.DataEvent) {
            if !event.IsMain() {
                return
            }
            latest := job.Data(ratesSub)
            if latest == nil || latest.DoneMS == 0 {
                return // 订阅可能已配置，但第一条记录尚未到达。
            }
            rateHistory := latest.Series("rate")
            revision, present := latest.RawValue("revision")
            _, _, _ = rateHistory, revision, present
        },
    },
}
_ = strategy
```

省略 `Ins` 表示当前 job 的标的；跨标的时在订阅上显式设置 `Ins`（`*orm.Instrument`）。同一个订阅用于 `OnDataSubs` 和 `job.Data(sub)`，无需再次填写周期、source 和 sid。读取的是当前 job 的 DataHub，不会重新查询数据库。这个方法不启动订阅，也不会等待数据；在配置之后收到事件时视图才会更新。

需要每次数据更新立即计算时，直接在 `OnData` 中处理对应 source 的事件，或使用已有 `RouteData`。上面的例子选择在主 K 线回调中消费最近已到达的资金费率。业务若要求同一时刻所有闭合周期到齐，可以检查 `job.DataHub.AllReady()`；稀疏发布的数据应按自己的新鲜度规则判断，不能把 `AllReady` 当作任意数据的通用等待器。

| 入口 | 含义 |
|---|---|
| `Fields` | 从源中读取的字段投影；空值采用源默认字段 |
| `SeriesFields` | 维护数值历史、供 banta 指标使用的字段；会自动并入读取投影 |
| `Series("rate")` | 派生的数值历史，未建立时返回 nil；NULL/缺失历史点用 NaN 表示 |
| `RawValue("revision")` | 最新原始值和存在标记；保留 int64 精度、bool、string、JSON 和显式 nil |
| `Float64/Int64/String` | 便捷转换；需要严格校验或区分 NULL 时使用 RawValue |

未指定 `SeriesFields` 时默认给浮点字段维护数值历史。大整数计数、修订号等保留在原始值中；显式将其选为数值历史会转成 float64，可能失去精度。不要仅凭 `Float64(...) == 0` 判断数据已存在。

## 4. 自动补齐和实盘推送

已有 `source.RegisterFuncDataSource(funding, FetchHistory, SubscribeLive)` 适合简单源；复杂分页、限流和订阅生命周期可实现 `source.DataSource`。注册时需要历史抓取函数；实时订阅函数可省略，但省略并不意味着框架会自动轮询该源。

`FetchHistory` 接收订阅和 `[startMS,endMS)`，返回 `[]*orm.DataRecord`。框架负责查询缺口、写入、覆盖范围更新及回测回放。实时函数通过 `sink.Emit(sub, rows)` 发送数据；可保留批量形式，避免每条消息重复建立上下文。

手动存取不要求注册数据源；接入策略的自动补齐和回放需要注册。显式运行时使用其 `DataSourceCatalog`（`(*DataSourceCatalog).RegisterFuncDataSource`）和 `series.NewSeriesStore(series.NewSeriesRepo(storage))`（`orm/series`，`storage` 为运行时的 `*storage.Storage`）；包级 `source.RegisterFuncDataSource` 在初始化期静态注册，对此后创建的每个 Runtime 生效。不要在运行中的多个会话之间共享可变源实例。

## 5. K 线扩展字段

数据与已有 K 线逐行对齐时，沿用 `series.NewKLineSeriesInfo` 和 `series.KLineSeriesStore`（`series.NewKLineSeriesStoreWithStorage(info, storage)`）。这类写入更新已有 K 线行，独立 `SeriesStore` 则写入完整独立记录，两者的写入语义不同。

```go
oi := &strat.DataSub{
    Source: "kline", TimeFrame: "1h",
    SeriesFields: []string{"open_interest"},
}
// 在 OnDataSubs 返回 oi；在回调中使用 job.Data(oi)。
```

K 线扩展定义的 Name 可以是业务标签，不是独立 source 名；订阅必须使用 `Source: "kline"`。不要直接把带其他 Name 的 `NewKLineSeriesInfo` 传给 `NewDataSub`。主 K 线默认字段会与扩展字段合并，原始扩展值继续通过同一个 Values/DataHub 传递。

## 6. 灵活性的实际边界

“任意时序”同时保留任意已声明字段和引擎各自的时间合同。Subscription 支持 FrequencyBar 与 FrequencyEvent；event 使用 TimeFrame="event"，计数预热需要 ObservationWarmupSource 按真实观测查找起点，合法声明不代表所有历史 reader 都支持它。SeriesInfo 与订阅周期仍需一致，主交易角色仍以 kline source 为准。

因子 VersionRecord/VersionStore/Snapshot 提供事件、可见、接收时间和修订版本的 PIT 流程；普通最新值 SeriesStore 不能据 K 线时间推导这些证据。使用数据库最新值进行因子回测必须明确 static-approximation；需要严格 PIT 时提供有版本和可见性证据的历史输入。TS DataHub 是事件驱动的最近值/数值历史视图，不是任意源的 as-of join。基本面是例外的专用路径：它按发布时间存储，策略通过时点视图读取（见 §9），不经过数据源与 feeder。

实时逐笔成交、盘口和 WebSocket K 线经 `OnDataSubs` 中的 `s.Feeds().Ws` 订阅后，以 `DataRoleTrades/DataRoleDepth/DataRoleLive` 进入同一个 `OnData`；它们不是自定义时序数据源的通用回退。

需要这些能力时，应先明确事件时间、可用时间、修订版本和聚合语义，再扩展现有链路。自定义聚合使用 `orm.RegisterAggRule` 与 `Instrument.AggRules`，未配置扩展列默认 last；first/last 保留所选原始值，数值规则有转换/NULL 校验。feeder 复权在 bar 进入时执行（`markets.<label>.adjust`：none/pre/post，默认 pre 动态前复权，最新 bar 为原始价）：被调整的行是拷贝，价格类字段乘价格比、数量类字段按股本因子换算、金额类与其余字段保持原值，字段类别来自表族列定义与 `orm.RegisterFieldAdjRule`，`Values["factor"]` 为已应用的价格比（缺省即 1）。不要丢弃非 OHLCV 字段或把 map 收窄为固定 K 线模型。

## 7. 序列化和写后读

Spider（`data/spider`）的 `NotifySeries`/`SeriesMsg` 直接携带 `DataSeries.Rows`。BanIO 内部消息外壳使用 gob；Spider 行情流的 payload 是带类型标记的二进制帧（int64/uint64/float64/string/bool/bytes/NULL/嵌套 list、map，其余类型 JSON 兜底），Values 的整数、浮点与 NULL 精确往返，仅 JSON 兜底类型的数字变为 float64，因子 JSON archive 导入使用 schema。进程内 startup 缓冲采用递归复制，不经过 JSON，可保留具体类型、typed nil、NULL 与缺键。

QuestDB INSERT/CTAS 成功后不保证立即可读。依赖后续读取时等待目标行、时间戳、范围或记录数可见，替换前验证新表预期快照；超时保留恢复标记。不要依据一次空读清理恢复状态或删除旧表。同进程元数据优先用定向可见性等待或所属缓存/锁。

## 8. 派生序列（表达式）

在 `OnDataSubs` 中返回 `s.Feeds().Derive("1h", "(BTC+ETH)/2-(SOL+BNB)/2")`，默认输出名为 `value`。可通过 `strat.Legs{"a": "BTC", "b": "ETH"}` 给表达式 `a-b` 声明别名。需要多个输出、OHLC、填充策略或等待时长时，使用 `strat.NewDeriveSub(&derive.Spec{...})`。

```go
sub := strat.NewDeriveSub(&derive.Spec{
    TimeFrame: "1h",
    Outputs: []derive.Output{
        {Name: "spread", Expr: "log(BTC) - beta(log(BTC), log(ETH), 120)*log(ETH)"},
        {Name: "z", Expr: "zscore(spread, 60)"},
    },
})
sub.WarmupNum = 200

strategy := &strat.TradeStrat{
    Handlers: strat.Handlers{
        OnDataSubs: func(s *strat.StratJob) []*strat.DataSub { return []*strat.DataSub{sub} },
        OnData: strat.RouteData(strat.DataHandlers{
            Derived: func(s *strat.StratJob, d *strat.DataEvent) {
                z := d.Float64("z")
                history := s.Data(sub).Series("spread")
                _, _ = z, history
            },
        }),
    },
}
```

- 表达式与因子表达式共用同一个解析前端（`pkg/exprlang`）：数字、括号、`+ - * / ^`（`^` 右结合且高于一元号）、比较 `> >= < <= == !=`、逻辑 `&& || !`（结果为 1/0）、一元 `+ -`、`name(args)` 调用；腿写作别名或品种名、`name.field`（如 `BTC.volume`），含 `/` 等字符的品种用 `"ETH/USDT".close`。滚动窗口（`lag delta ret ma ema std zscore highest lowest tsum corr beta` 的最后一个实参）必须是整数字面量（可带一元 `+`/`-`，范围 1..100000）；函数名不带 `ts.` 前缀，`pow(a,b)` 等价 `a^b`，`sum_n` 等价 `tsum`。与因子语言重叠的函数在有限数据上数值一致（属性测试 `factor/expr/derive_overlap_test.go` 逐点对拍）；NaN 语义不同：派生序列严格传播 NaN，滚动窗口须整窗有效，`std` 为总体标准差，`ema` 遇 NaN 重新播种。
- 每条腿订阅相同周期的 K 线，按 `TimeMS` 对齐，仅使用已闭合 bar。同一 Runtime 内，等价的已解析规格在所有订阅任务和账户间共享计算状态和行。名称用于显示，虚拟 SID 为负数，派生行在内存中生成。
- 同一时刻的腿到齐时立即推送；回测在该可见时间的 feeder 全部完成后处理缺腿，实盘和 dry_run 在 bar 结束后等待 `MaxWaitMS`（默认 3000 毫秒，并有约 100 毫秒轮询粒度）。收到更新时刻的腿也会结束上一待处理时刻。迟到的旧 bar 被忽略。
- 默认 `derive.FillFFill` 使用缺腿最后一根闭合 bar 的字段，`stale` 是填充腿数。缺腿从未到达时跳过该行。`derive.FillSkip` 跳过任何缺腿时刻。所有腿都没有 bar 时不会生成一行。滚动窗口消费已生成的行。
- 任意使用的腿（包含填充腿）处于预热时，派生行的 `IsWarmUp` 为 true。每条腿追加表达式最长依赖路径上的滚动窗口长度及两根余量。预热未满、字段缺失或为 NULL 时，相关计算返回 NaN。
- `OHLC: true` 将第一条表达式的腿替换为各自的 open、high、low、close 来计算四次，最大值和最小值分别作为合成 high、low，volume 为 0。此 high/low 是近似值，价差的真实区间需要更细粒度数据。首个表达式只允许逐点运算和隐式腿字段。其余输出在 close 计算之后推进，可使用滚动函数。`d.BarEnv()` 可用于 banta 指标。
- `DataRoleDerived` 由 `RouteData` 路由到 `Derived`。设置 `OnBatchInfos` 时，其派生任务可从 `JobEnv.Data` 读取字段。派生回调与辅助数据回调一样，发单须在回调内显式调用 `biz.ProcessJobOrders(s)`。

表达式支持数字、括号、`+ - * / ^`、一元 `-`、`> >= < <= == != && || !`。比较和逻辑运算返回 0 或 1。可引用较早输出名、裸符号（如 `BTC`）、引号内完整符号（如 `"USDC/USDT".close`）及 `a.volume` 等字段。隐式字段默认为 close，可用 `Leg.Field` 覆盖。保留函数名优先解析为函数。

逐点函数为 `abs`、`log`、`exp`、`sqrt`、`pow`、`min`、`max`、`mean`、`sum`、`sign`、`clip(x,lo,hi)`、`if(cond,a,b)` 和 `nz(x,default)`。滚动函数为 `lag`、`delta`、`ret`、`ma`、`ema`、`std`、`zscore`、`highest`、`lowest`、`tsum`（别名 `sum_n`）、`corr(x,y,n)` 和 `beta(y,x,n)`。窗口是 1 到 100000 的整数字面量。`std` 使用总体标准差，`ret` 为 `x/lag(x,n)-1`，`beta` 是带截距的 OLS 斜率，EMA 以窗口均值初始化。

## 9. 基本面时点视图

财务报表与估值（表 `fin_income`、`fin_balance`、`fin_cashflow`、`fin_valuation`）按发布时间存储。策略用 `strat.FinSub` 声明视图，用 `job.Feeds().Fin(sub)` 读取：每个事件处理前，视图被推进到该事件的结束时间，只包含此前（含该时刻）已发布的报告。回测与实盘是同一段代码；不需要注册数据源、不占预热、不逐 bar 查库。

```go
var (
	income    = strat.FinSub(fin.FinIncome, "", "net_income", "revenue") // 最新已发布报告
	valuation = strat.FinSub(fin.FinValuation, "", "pe")                 // 日度估值快照
)

func GrowthValue(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 30,
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{income, valuation}
			},
			OnBar: func(s *strat.StratJob) {
				fin, val := s.Feeds().Fin(income), s.Feeds().Fin(valuation)
				// 净利润同比增长超过 20%，市盈率低于 15，且估值快照不超过 10 天
				growth, pe := fin.YoYGrowth("net_income"), val.Float("pe")
				if growth > 0.2 && pe > 0 && pe < 15 && val.Fresh(10*86400000) && s.Orders().Count(strat.Long) == 0 {
					s.Enter(strat.Long, strat.Tag("growth_value"))
				}
			},
		},
	}
}
```

- `FinSub(statement, period, fields...)`：`period` 为空是默认视图（财报为最新已发布的季报/年报，估值为日度快照），`fin.FinPeriodTTM`、`FinPeriodAnnual`、`FinPeriodQuarter` 选择其它视图。`fields` 可以是标准字段，也可以是数据来源的任意字段；不写则为该报表的标准字段。读其它品种用 `s.Feeds().RefFin(symbol, statement, period, fields...)`。
- `FinView`：`Float(name)` 当前报告，`Prev`/`YoY` 上一期与去年同期，`Growth`/`YoYGrowth` 环比与同比变化率，`Lag(k, name)` 往前第 k 期，`PeriodEnd()`、`PubMS()`、`Fresh(maxAgeMS)`。无可用值时返回 NaN（与任何数比较都为 false）。热路径先 `idx := fin.Field("net_income")`，再用 `fin.At(idx)`、`fin.YoYGrowthAt(idx)`。
- 重述：当前报告期的重述自其发布时刻起替换当前值；旧报告期的重述不改变当前报告，只从其发布时刻起改变 `Prev`/`YoY`。
- `job.Data(sub)` 返回同一份当前报告的 `DataFields`（字段加 `period_end`、`period`、`currency`、`pub_ms`），各字段的 `Series` 是历次当前报告的序列。
- 数据：运行开始时会对声明了视图的品种按需同步（数据 venue 支持基本面且未禁用下载时），实盘在各市场收盘后每日同步并刷新；也可用 `banbot series fin-down --pairs ... [--statements income,valuation] [--since 20200101] [--force]` 预先下载。没有任何报告的品种得到空视图（`OK()==false`）。
