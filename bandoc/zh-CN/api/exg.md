---
title: "exg 包族"
---

`exg` 目录本身没有 Go 文件，由四个子包组成：在任务构造边界创建 banexg 场所会话并组织为市场，提供能力查询，以及把 banexg 的日历和品种事实转成 `calendar` / `rule` 的中立输入。场所差异归 banexg，不在 banbot 根据场所名称实现专属业务。

本页属于宿主/引擎 API，不在[策略稳定 import 集合](../guide/strat_custom.md#sdk_imports)内，签名可能随版本调整；策略代码只依赖稳定集合。

| 包 | 导入路径 | 职责 |
| --- | --- | --- |
| `venue` | `github.com/banbox/banbot/exg/venue` | 能力访问（`Capability[T]`）、精度/符号/订单标识/归档等可选能力的包级入口 |
| `market` | `github.com/banbox/banbot/exg/market` | `Markets` / `MarketCtx` / `Venue`：按配置 `markets` 创建并持有场所会话 |
| `calendarsync` | `github.com/banbox/banbot/exg/calendarsync` | 场所交易日历的取得、持久化接口与按需补取 |
| `rulemap` | `github.com/banbox/banbot/exg/rulemap` | banexg 品种事实到 `rule.Spec` 的转换 |

依赖方向为 `venue <- market`；`calendarsync`、`rulemap` 分别面向 `calendar`、`rule`。

## market：市场与场所会话

一个运行实例的市场来自根配置 `markets`。`NewMarkets(cfg *config.Config, opts MarketOptions) (*Markets, *errs.Error)` 读取已归一化的配置（`config.Config.NormalizeMarkets`），为每个市场创建 `MarketCtx`，并按（场所 id、参数、环境）复用会话；返回的 `*Markets` 拥有这些会话，`Close()` 释放它们。包内没有默认会话或包级会话池。

| 类型 | 说明 |
| --- | --- |
| `MarketOptions` | `Env`（`core.RunEnv*`，选择凭据与测试网络）、`RealAccounts`（true 时每个可交易账户以自己的名字绑定；否则一个场所的账户合并为名为 `config.DefAcc` 的模拟账户）、`NetDisable`、`TradeOnly`（只打开下单场所并同时用作行情场所，没有 broker 的市场报错）、`New`（会话工厂，nil 使用 `bex.New`） |
| `Markets` | 按标签排序的市场集合。`Get(label)`、`List()`、`Labels()`、`Len()`、`First()`、`Select(labels...)`、`Sole(operation)`（只有一个市场时返回它，否则报错）、`Pick(operation, label, selector)`（label 为空时同 `Sole`）、`OnVenue(id)`、`TradeMarkets(id)`、`AccountMarkets(account)`、`AccountExchange(account)`、`Venues()` / `DataVenues()` / `TradeVenues()`、`Refs() []core.MarketRef`、`AddMarket`、`Rebind(old, exchange)`（返回把会话换成包装后的副本，副本不拥有会话）、`Close()` |
| `MarketCtx` | 一个市场：`Label`、`Profile`（规则 profile）、`Type`（场所市场类型，空为场所默认）、`Assets`/`Kinds`/`Quotes`/`Settles`（品种过滤，空为不限制）、`Data *Venue`（行情与参考数据）、`Trade *Venue`（订单与账户，nil 表示没有 broker）、`Accounts`（交易该市场的账户名） |
| `Venue` | 一个适配器会话：`ID`（banexg 场所 id）、`Key`（会话标识）、`Type`（会话的市场类型），`Exchange()` 返回 `banexg.Venue`（核心接口：身份、市场/币种目录、精度与手续费、录制回放、关闭）。读取行情的市场与在其上下单的市场共享同一个 `*Venue` |

`MarketCtx` 的方法：`DataExchange()` 返回行情场所；`TradeExchange()` 返回下单场所，没有 broker 时返回不支持错误；`PaperExchange()` 返回模拟成交使用其品种规则的场所（有 broker 用 broker，否则行情场所）；`CanTrade()`、`TradedBy(account)`、`DataVenueID()` / `TradeVenueID()`；`Accepts(asset, kind, quote, settle)` 应用品种过滤；`Params(params)` 返回带有市场类型的请求参数副本；`Calendars()` / `AddCalendar(id)` 读写该市场用到的日历 id；`SetRulePatches(class, symbols)` / `RulePatches(symbol)` 读写该市场自己的规则补丁。

`Markets.AccountExchange(account)` 返回账户的下单场所；交易多个场所或不交易任何场所的账户没有唯一场所，返回错误。从品种到市场经过品种目录：sid -> `orm.Instrument` -> `Catalog.MarketOf(ins)`。

```go
markets, err := market.NewMarkets(cfg, market.MarketOptions{Env: cfg.Env})
if err != nil { return err }
defer markets.Close()
mk := markets.Get("crypto")
exchange := mk.DataExchange()
```

同一场所的多个市场类型（如永续与现货）各写一个市场。场所代理读取 `venues.<场所 id>.proxy`（或市场的 `options.proxy`），配置键见[配置指南](../guide/configuration.md)。

`MarketsOf(exchanges ...banexg.Venue) *Markets` 用调用方已有的会话构建市场集合（每个会话一个市场，标签为 `<场所 id>_<市场类型>`），供单场所工具与测试使用；关闭该集合不会关闭会话。`MarketTypeOf(kind string, inverse bool) string` 把品种的合约形态映射为 banexg 市场类型（spot / linear / inverse / option），仅用于与 banexg 会话或市场比较的边界。

## venue：能力查询与可选能力

会话持有的是 `banexg.Venue` 核心接口；下单、查询、订阅等都是适配器可选实现的小接口（`OHLCVFetcher`、`OrderTrader`、`BalanceFetcher`、`PositionFetcher`、`FundingFetcher`、`OrderBookWatcher` ...），按需断言，不存在全能接口，也没有转发包装。穿透包装（实现 `UnderlyingVenue() banexg.Venue` 的发送围栏等）判断能力使用：

- `Capability[T any](exchange) (T, bool)`：解析包装背后适配器的能力
- `Require[T any](exchange) (T, *errs.Error)`：同上，缺失时返回不支持错误
- `Supports[T any](exchange) bool`
- `Underlying(exchange any) any`：返回包装背后的适配器
- `NotSupported(exchange, what) *errs.Error` / `IsNotSupported(err) bool`
- `VenueID(exchange) string`：会话背后的场所 id；`InitLeverageBrackets` 安装适配器的默认杠杆档位。市场与币种目录直接来自 `Venue.AllMarkets()` 与 `Venue.CurrencyByCode(code)`；最近价用 `FetchLastPrices(exchange, symbols, params) ([]*banexg.LastPrice, *errs.Error)`（适配器的 `LastPriceFetcher`，没有则回退 tickers；经包装解析能力，对未包装的会话等价于 `banexg.LastPrices`）

不要绕过策略订单管理器直接下单，否则策略状态和真实账户可能不一致。

**精度、符号与订单标识**：价格与数量精度使用会话自身的 `PrecPrice` / `PrecAmount`，只做舍入，不保证余额、最小下单额或成交。`OrderFee(exchange, symbol, orderType, side, filled, price)` 通过统一接口计算已成交订单的手续费。`ResolveRuntimePriceSymbol(exchange, pair)` 返回 `([4]string, *errs.Error)`（base/quote/settle/identifier），优先使用适配器的 `PriceSymbolCapability`，没有时使用通用分隔符解析。`BuildClientOrderID(exchange, exchangeName, namespace, orderID, clientID, randomize)` 优先使用适配器的 `ClientOrderCapability`，不可用时使用通用的 `namespace_orderID_clientID` 布局。能力本身可由 `GetPriceSymbolCapability(exchange)`、`GetClientOrderCapability(exchange)`、`GetAccountDownloadCapability(exchange)`、`GetArchiveURLCapability(exchange)` 取得；`NewPriceSymbolParserWithError(exgName, exchange)` 返回带错误的符号解析函数，`ValidatePriceSymbolParser(parser, pairs...)` 校验它。

**账户导出与归档**：`StartAccountDownload` / `GetAccountDownload` 与 `BuildArchiveURLForExchange(exchange, market, dataType, rawSymbol, date)` 在适配器没有对应能力时返回不支持错误。`FetchAccountAccess(exchange, params)` 报告凭据的权限。`banexg.AccountDownloadCapability`、`banexg.ArchiveURLCapability` 与 `banexg.MarketHistoryProvider`（`FetchMarketHistory`，返回按 `FromMS` 升序的 `banexg.MarketVersion`）是 banexg 定义的适配器可选能力。

**归档与衍生品数据**：适配器可选实现下列能力，包级函数以 `ctx, exchange` 为首参数（`FetchOHLCVArchive` 没有包级函数，由调用方直接断言 `banexg.OHLCVArchiveFetcher` 后调用）。第二个返回值 `bool` 表示适配器是否支持：`false` 且错误为 nil 表示不支持，调用方应回退到普通 REST 拉取。

- `FetchOHLCVArchive(ctx, symbol, timeframe, startMS, endMS) ([]*banexg.Kline, bool, *errs.Error)`
- `FetchPriceOHLCVArchive(ctx, exchange, priceType, symbol, timeframe, startMS, endMS)`：`priceType` 为 `mark`/`index`/`premiumIndex`
- `FetchFundingRateArchive(ctx, exchange, symbol, startMS, endMS)`
- `FetchDerivativesMetrics(ctx, exchange, symbol, timeframe, startMS, endMS, limit, params)`

```go
kl, ok, err := venue.FetchPriceOHLCVArchive(ctx, exchange, "mark", "BTC/USDT:USDT", "1h", startMS, endMS)
if err != nil { return err }
if !ok { /* 适配器不支持，回退到普通拉取 */ }
```

## calendarsync：交易日历同步

bar 对齐由品种的交易日历给出：`orm.Instrument.Calendar().Bind(tfMS)` 的 `Align` / `BarEnd` / `Next`（见 `calendar` 包）。本包负责从场所取得并保存日历：

- `CalendarRefOf(info *banexg.ExgInfo, market *banexg.Market) (CalendarRef, error)`：市场使用哪个日历（`ID`、`TZ`、`Sessions`、`Template`、`Exchange` 等）；始终开市的市场为 `calendar.FullDayID`。`CalendarID(info, market)` 只返回 id
- `CalendarStore`：日历持久化接口（`GetCalendarCoverage`、`ListCalendarCoverage`、`GetCalendarDays`、`SaveCalendar`），数据库实现为 `orm/calendarstore.CalendarStore`
- `CalendarCoverage{ID, TZ, From, To, Source, Template, UpdatedMS}`：已保存日历完整覆盖的日期区间（YYYYMMDD，含两端）；`Source` 为 `CalendarSourceProvider`（场所 `banexg.CalendarProvider` 给出的带节假日的日期）或 `CalendarSourceTemplate`（由交易时段模板按工作日展开，节假日未知）
- `CalendarSyncer{Store, MaxClosedDays}`：`Sync(ctx, venue, markets, from, to)` 只补取已保存覆盖范围缺少的日期，返回按日历 id 索引的 `*calendar.Calendar`
- `NewCalendarLoader(store, registry) *CalendarLoader`：每个运行实例一个；`Ensure(ctx, venue, markets, startMS, endMS)` 让注册表持有覆盖 `[startMS, endMS)` 的日历并返回每个品种的日历 id，覆盖范围按整年扩展（`CalendarYears`）
- 辅助：`LoadCalendar`、`BuildCalendar`、`MergeCalendarCoverage`、`WidenCalendar`、`CalendarDays`、`CalendarTemplates`、`CalendarTemplateJSON`、`CalendarTemplateSpec`、`EncodeCalendarSessions` / `DecodeCalendarSessions`

## rulemap：规则适配

`RuleSpec(venueID string, market *banexg.Market) (rule.Spec, error)` 把 banexg 报告的品种事实（资产类别、合约形态、乘数、tick、数量步长、每手数量、T+N、涨跌停、费率与保证金等）转成 `rule` 包解析规则集所用的中立输入；banexg 没有报告的事实保持零值，由规则 profile 补足。`RuleScope(venueID, market) string` 返回品种身份与规则的作用域：上市交易所的 ISO 10383 MIC，没有上市交易所的品种（场外、加密货币）为场所 id。

见 [Runtime API](runtime.md)、[实时交易](../guide/live_trading.md)及[因子 API](factor.md)。
