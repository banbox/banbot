# 交易所封装（exg）、品种筛选（goods）与国内市场（cn_markets）

> banexg 依赖由 `go.mod` 指定版本（接口森林：`bex.New` 返回 `banexg.Venue`，能力靠类型断言），交易所侧能力以该依赖源码核实。

## 定位与职责

- **exg/**：banbot 与 banexg 之间的薄适配层，按职责拆成四个子包（根目录 `exg/` 无 Go 代码）：
  - `exg/venue`（能力访问）：诚实的能力检查 `Capability[T]`/`Supports[T]`/`Require[T]` 询问包装层之下的适配器，缺失时给出 `errs.CodeNotSupport` 类型错误（`NotSupported`、`IsNotSupported`）；`PositionModeCaps(exchange)` 读取场所声明的持仓模式能力（`banexg.PositionModeCaps`：是否支持双向、切换是否要求无持仓/无挂单），持仓模式的读取与切换是 banexg 的 `PositionModeFetcher`/`PositionModeSetter` 可选能力（Binance、Aster、OKX、BingX 实现），banbot 不为场所写特例；会话只持有 `banexg.Venue` 核心接口，其余能力（下单、查询、订阅、资金费率 ...）都是 banexg 的可选小接口，调用点按需 `Require[T]`；通过**可选能力接口**获取交易所专有语义（符号解析、client order id、订单事件、归档 URL、账户导出、K 线日对齐），未实现时给出确定的降级或错误；价格与数量精度换算由调用方直接用 banexg `Venue` 的 `Prec*` 系列；
  - `exg/market`（装配）：为每个 Runtime 按配置 `markets` 创建 `MarketCtx` 与场所会话（`NewMarkets`，无进程级默认交易所与实例缓存），把 `venues.<id>` 参数、市场类型、账户凭证翻译为 banexg options，并携带账户到场所的映射与 `markets.<label>.rules` 规则补丁；
  - `exg/calendarsync`：banexg 日历到 `calendar.Calendar` 的转换（`calendar_id` 推导）、持久化接口与同步/装载；
  - `exg/rulemap`：`banexg.Market` 到 `rule.Spec` 的映射。
- 分工原则（AGENTS.md 开发规约：banbot 中不针对不同交易所写独有处理逻辑，`exg/`、`goods/`、`market/calendar`、`market/pricing` 的非测试代码中没有场所名或市场名字面量，场所差异只来自 banexg 能力接口与中性事实）：banexg 以中性事实（`Market` 的 Limits/Precision/Rules/FeeSpec/MarginSpec/Sessions/Calendar/ExgReal）与可选能力接口提供交易所差异；banbot 只做通用映射（`rulemap`、`calendarsync`），其余由 `market/rule/profile` 的数据兜底。数据场所与交易场所分离：同一品种的行情与下单可落在不同场所，二者共用一个 `sid`。
- **goods/**：品种（交易对）筛选流水线。第一个过滤器必须是 `IProducer`，负责生成候选标的；其余过滤器按 config 顺序逐个过滤；最后应用 pairmgr 的 offset / limit，写入该 Runtime 的 `core.State`。所有入口都要求 `goods.FilterContext`。
- **doc/cn_markets/**：纯文档，无对应 Go 包。内容为国内期货/股票的数据源、柜台接入（CTP、XTP 等）、期货交易规则（主力连续、复权、合约编码）。仓库代码没有针对国内市场的分支：国内场所（如 banexg 的 `tushare`、`china`、`tqsdk`）与其他场所一样经 `markets` 配置接入，规则来自内置 profile（`cn_stock`、`cn_future`，见 [10](10_rule.md)）。

## 目录/文件地图

### exg/venue/

能力访问层（包名 `venue`，依赖 banexg（含 `bex`、`errs`）、`core` 与 `internal/registry`，不依赖其他 `exg` 子包）：按能力接口取 banexg 场所的行为（穿透实现 `UnderlyingVenue()` 的包装）。

| 文件 | 作用 |
|------|------|
| `capability.go` | `getExchangeCapability[T]` 泛型解包（按最内层适配器判定，返回带有该能力的最外层对象，使拦截能力的包装层留在调用路径上；包装层只需实现 `UnderlyingVenue() banexg.Venue`）及其导出形式 `Capability[T]`/`Supports[T]`/`Require[T]`、`Underlying`、`NotSupported`/`IsNotSupported`、`VenueID`、`FetchPriceOHLCVArchive`、`FetchFundingRateArchive`、`FetchDerivativesMetrics`（无能力时返回 `(nil, false, nil)`，调用方回退 REST）、`InitLeverageBrackets`（无默认档位的适配器为空操作）、`FetchAccountAccess`（无该能力时只按余额原始信息填充）、`FetchLastPrices`（经包装层解析适配器的 `LastPriceFetcher`，没有则回退 tickers；`banexg.LastPrices` 直接断言传入对象，包装层不可用）。市场与币种目录由 `Venue.AllMarkets()`/`Venue.CurrencyByCode()` 直接给出 |
| `ticker.go` | 读价格的唯一入口：`FetchTicker`/`FetchTickers`（`FetchLastPrices` 同）都要求声明最大时效 `maxAge`（0 = 当前），小于 `TickerDiskCacheTTL`（30 分钟）时带 `ParamNoCache`。banexg 的磁盘缓存（币安 24h ticker）只适合读 24 小时滚动统计与断网时回放已录响应；它不暴露缓存年龄，不能用于读价格。断网运行时这类请求直接报错，不回退到过期缓存 |
| `symbol.go` | 适配器拥有的符号校验：`PriceSymbolCapability`、`ResolveRuntimePriceSymbol`、`NewPriceSymbolParserWithError`、`ValidatePriceSymbolParser`（运行时构造边界用它确认配置的符号被适配器接受；币种不从结果读取，币种是 `orm.Instrument` 字段） |
| `client_order.go` | client order id：`BuildClientOrderID`（优先 adapter 能力，无能力或失败时回落本地通用格式 `namespace_orderID[_rand]_clientID`）；banexg 的 `ClientOrderTraits`（重复 id 行为 `Reuse`/`Scope`、按 client id 查单 `Lookup`/`LookupWindow`，各带证据等级与来源；`LookupWindow`=0 是文档未写保留期，不是无限期）由 banexg 声明，banbot 不读取、不按场所名分支 |
| `fee.go` | `OrderFee`：经规范化 SDK 接口（`Venue.CalculateFee`）计算已成交订单手续费（先把普通限价类型改写为 maker/taker 形式）；调用方是 `orm/ormo/order_lifecycle.go` 的 `InOutOrder.UpdateFee`（模拟盘经它计费） |
| `account_download.go` | 账户导出（`StartAccountDownload` / `GetAccountDownload`）与归档 URL（`BuildArchiveURLForExchange`）的包级入口，能力接口 `banexg.AccountDownloadCapability`/`banexg.ArchiveURLCapability` 由 banexg 定义；适配器未实现时返回 `CodeNotSupport` |

### exg/market/

市场与场所会话装配（包名 `market`，依赖 `exg/venue`、`config`、`core`、`market/rule` 与 `market/rule/profile`、`pkg/textx`、banexg）。

| 文件 | 作用 |
|------|------|
| `market.go` | `Venue`、`MarketCtx`、`Markets`、`MarketOptions`、`NewMarkets`、`MarketsOf`、`AddMarket`、`venueOptions`（config→banexg options）、`venueKey`（会话指纹）、`marketAccounts` |
| `market_type.go` | `MarketTypeOf(kind, inverse)`：品种合约形态到 banexg 市场类型字符串的推导（只用于与 banexg 会话/市场表比较的边界）；`AccountMarketTypes(id)`：场所适配器单独读取账户状态的市场类型（`bex.Describe(id).AccountMarkets`），供 `tool check-account --type all` 使用 |

### exg/calendarsync/

banexg 日历到 `calendar.Calendar` 的转换、持久化接口与同步/装载（只依赖 `calendar`、`core` 与 banexg）。

| 文件 | 作用 |
|------|------|
| `calendar.go` | banexg → `calendar` 的转换与 `calendar_id` 推导：`CalendarTemplates`、`CalendarTemplateJSON`、`CalendarRefOf`/`CalendarID`、`CalendarTemplateSpec`、`CalendarDays` |
| `calendar_store.go` | 日历持久化的接口与中立类型：`CalendarStore`、`CalendarCoverage`、`CalendarUpdate`、`MergeCalendarCoverage`、`BuildCalendar`、`LoadCalendar`、`WidenCalendar`、`CalendarYears`、时段 JSON 编解码（`EncodeCalendarSessions`/`DecodeCalendarSessions`；数据库实现在 `orm/calendarstore/calendar_store.go`） |
| `calendar_sync.go` | `CalendarSyncer.Sync`（按缺失覆盖从 `CalendarProvider` 或时段模板取数并落库）与 `CalendarLoader`（runtime 级的 `calendar.Registry` 装载器） |
| `calendar_date.go` | `YYYYMMDD` 与 epoch 日/本地零点的换算 |

### exg/rulemap/

`banexg.Market` 到 `rule.Spec` 的字段映射（只依赖 `rule` 与 banexg）。

| 文件 | 作用 |
|------|------|
| `rulespec.go` | `RuleSpec`/`RuleScope`：由 `banexg.Market` 构建 `rule.Spec`；`UnitMultiplier`/`BaseUnitContract`：数量单位到价值的换算 |

**合约数量单位**（全仓唯一换算点）：名义价值 = 数量 × 乘数 × 价格（反向合约为 数量 × 乘数 / 价格）。线性加密合约（`BaseUnitContract`：合约、非反向、非期权、`Asset` 为空或 `crypto`）的 banexg 数量已是标的币，适配器在下单与解析时按 `ContractSize` 换算张数，所以乘数为 1，`Market.ContractSize` 只说明场所一张是多少。反向合约（数量是张数，乘数为面值）、手/股计价品种（乘数为每手单位数）与期权沿用 `Market.ContractSize`。账本描述符、品种主表、策略 `Facts().Rules().Multiplier` 与 Dashboard 平仓影响都取这一值；持有 `*banexg.Market` 的嵌入方用 `rulemap.UnitMultiplier(market)`（同一规则）；`execution/venue/banexg_contract_units_test.go` 用录制的公开市场元数据守卫 banexg 的单位。

各子包的 `*_test.go` 为行为佐证（venue：symbol、order_events、account_download、capability、last_prices；market：market、market_creds、biz_runtime；calendarsync：calendar、calendar_sync；rulemap：rulespec）。

**分层与依赖方向**：`exg/*` 位于 L1（`internal/archtest/layers_test.go` 的 `layerOf`，`TestLayerRules` 守卫，不得 import 更高层）；`exg` 内部的方向由同文件的 `exgMayImport` 与 `TestExgLayering` 守卫：`exg/market` 可 import `exg/venue`，`exg/venue`、`exg/calendarsync`、`exg/rulemap` 不 import 任何 `exg` 子包；新增 `exg` 子包必须登记进 `exgMayImport`，否则测试失败。`calendarsync` 与 `rulemap` 分别只依赖 `market/calendar`、`market/rule`（及 `core`、banexg），与 `venue`、`market` 互不依赖；根目录 `exg/` 没有 Go 文件。`goods` 位于 L5。

### goods/

| 文件 | 作用 |
|------|------|
| `biz.go` | `GetPairFiltersWithConfig`、`RefreshPairList`（刷新入口：`RefreshSelection` 的并集写入 `core.State`）、`FilterPairs`、静态池辅助函数 |
| `select.go` | `RefreshSelection`：按（策略, 市场）选品，结果 `Selection`/`SelectionEntry`；`selectExplicit`（显式品种的登记与最小下单额检查）、pairmgr 截断 |
| `universe.go` | `Universe`：`config.UniverseConfig`（或 `pairlists`）编译后的 producer + 排名 + 过滤器；`lookback`/`priceTimeframe`/`fxRate`/`toBaseCurrency` 等按市场的辅助 |
| `producers.go` | `Producer`/`IProducer`/`Production`、`RegisterProducer`/`MustRegisterProducer`/`UnregisterProducer`（`internal/registry`，重名报错）、内置 producer（symbols、index、future、listed）、合约链元数据 `ContractSet` 与 `DiffContracts` |
| `markets.go` | 按市场选品的辅助：`forMarket`（把依赖限定到一个市场，`Exchange` = 其行情场所）、`marketList`、`splitByMarket`（按品种所属市场分组，供 `FilterPairs`/`GetSymbolVols` 在未限定作用域时逐市场执行）、`eachMarket` |
| `types.go` | `Filter` 接口（单一 `Apply`）、`FilterContext`、`BaseFilter`、各过滤器配置结构体、注册表（`RegisterFilter` 返回错误 / `MustRegisterFilter` / `UnregisterFilter` / `CreateFilter`）、`init()` 注册内置过滤器 |
| `filter_volume.go` | `VolumePairFilter`（producer + 排名）、`GetSymbolVols`/`symbolVols`（历史量计算）、`filterByMinCostWithRuntime`（最小下单额过滤） |
| `filter_price.go` | `PriceFilter`（价格精度、单位价值、区间）、`RateOfChangeFilter` |
| `filter_stat.go` | `CorrelationFilter`（聚类排序）、`VolatilityFilter` |
| `filter_list.go` | 只依赖候选列表的过滤器：`AgeFilter`、`SpreadFilter`、`BlockFilter`、`OffsetFilter`、`ShuffleFilter` |
| `bars.go` | 过滤器共享的 K 线读取辅助：`FilterContext.querySeries`/`loadBars`/`lookback`、`filterByOHLCV`、`barValue`、`runtimeFilterNow` |
| `fin_refdata.go` | `RefData`：一个 Runtime 的参考数据缓存（成分/标记关系索引、基本面时间线）及其装载；`FilterContext` 的时点辅助（`evalTime`、`pairSids`、`withQueries`） |
| `fin_filter.go` | `FundamentalFilter`：按基本面字段做区间过滤与排名（时点语义） |
| `producers_option.go` | `option_chain` producer：标的的时点期权链（到期区间、行权价、moneyness 窗口、call/put；标的价取刷新时点前最后一根已收盘 K 线），见 [04](04_strategy_runtime.md) §6c |
| `membership_filter.go` | `MembershipFilter`：按指数成分/行业/标记分组过滤，也可作 producer |
| `membership_traded.go` | `TradedFilter`：上一交易时段是否成交 |
| `script_filter.go` | 固定名过滤器 `ScriptFilter`：把候选品种交给 filter 槽脚本，宿主属于各 Runtime 的品种目录：`runtime.Process.SetScriptFilterHost` 交给 Process，Runtime 创建时 `AttachScriptFilterHost(catalog, host)` 挂到其 `Catalog`（`Attachment`），无宿主时候选品种原样通过 |
| `biz_test.go` | 刷新与过滤流程测试 |

### doc/cn_markets/

| 文件 | 内容 |
|------|------|
| `readme.md` | 数据源（tushare、akshare/aktools、天勤 TqSdk、立得）、股票/期货实盘通道分类（柜台 API、文件单、量化终端、破解接口）、AKShare 本地启动方式 |
| `future.md` | 期货基础规则（结算价、涨跌停、交易日、自然人最后交易日、主力/指数合约编码、前复权算法、合约代码规则、手续费）及回测主力切换方案对比 |
| `ctp.md` | CTP 柜台架构、tick 与 bar 合成的局限、各软件 K 线边界差异、CTP 登录参数、OpenCTP 仿真 |

## 核心类型与接口

### exg

- **会话（`exg/market/market.go`）**：`NewMarkets` 用 `bex.New` 得到 `banexg.Venue` 后原样放入 `*Venue`，不包装；缺失的能力在调用点经 `Capability`/`Require` 暴露为 `CodeNotSupport`。
- **可选能力接口**（adapter 实现即生效，未实现则走降级）：

| 接口 | 定义位置 | 作用 |
|------|----------|------|
| `PriceSymbolCapability` | exg/venue/symbol.go（同名接口亦在 banexg/intf.go） | 解析交易所专有符号 |
| `ClientOrderCapability` | banexg/client_order.go，exg/venue/client_order.go 别名 | 生成 client order id |
| `OHLCVArchiveFetcher` / `PriceOHLCVArchiveFetcher` / `FundingRateArchiveFetcher` | banexg/intf.go | 按归档读取 K 线、合约 `mark`/`index`/`premiumIndex` 价格 K 线、永续历史资金费率；`venue.FetchPriceOHLCVArchive`/`FetchFundingRateArchive` 无能力时返回 `(nil, false, nil)`，调用方回退 REST |
| `DerivativesMetricsFetcher` | banexg/intf.go | 合约持仓量与多空比历史快照（归档与近端 REST 衔接由适配器完成）；`venue.FetchDerivativesMetrics` 使用 |
| `ContractChainFetcher` | banexg/asset_futures.go | `FetchContracts`（某品种当前上市合约，按到期升序）与 `FetchMainContract`（主力合约）；`goods` 的 `future` producer 与 `data` 的实盘换月同步（`orm.SyncRollTableFromVenue`）经 `venue.Require` 使用 |
| `AccountDownloadCapability` / `ArchiveURLCapability` | banexg/intf.go | 异步账户导出 / 构造归档下载 URL |
| `MarketHistoryProvider` | banexg/intf.go | `FetchMarketHistory(symbols, sinceMS, params)` 返回各品种按生效时间排序的历史 `banexg.Market` 版本（`banexg.MarketVersion{FromMS, Market}`）；`banbot instrument import-rules --from-venue` 与 `catalog.RuleVersionSpecsFromMarkets` 使用，转换为历史规则版本见 02 §10 |
| `MarketSetter` | banexg/intf.go | `SetMarkets(markets)` 替换场所已加载的市场表并重建索引；回测历史市场快照（`catalog.mergeHistoricalMarketSnapshot`）经它安装 |

哪个适配器实现了哪些能力由 banexg 持有（`bex.Describe(id)` 列出场所的能力与所需凭据字段，`bex.Find[T]()`/`bex.Supports[T](id)` 按能力查询注册表），本文不重复实现矩阵。


### goods

- **`Filter`**（types.go）：`GetName()`、`IsDisable()`、`Apply(ctx *FilterContext, pairs, timeMS)`。只有这一个入口：`FilterPairs` 总是传入限定到一个市场的 `FilterContext`；只变换候选列表的过滤器忽略它，需要品种、历史数据或交易所元数据的过滤器在 `ctx` 为 nil 时返回 `requires runtime dependencies` 错误（没有另一套无依赖入口）。
- **`Producer`**（producers.go）：`GetName()`、`Produce(deps, timeMS) (*Production, *errs.Error)`。`deps` 已限定到一个市场（`deps.Market`，`deps.Exchange` = 该市场的行情场所），`timeMS` 是刷新时刻；producer 必须按 `timeMS` 作答（回测是模拟时钟，指数成分、合约链读取当时的事实而非当前的）。`Production{Symbols, Contracts}`：候选品种（所限定市场行情场所的规范代码）及期货合约链元数据。
- **`IProducer`**：`Filter` + `Producer`，可作 `pairlists` 首项（`VolumePairFilter`、`MembershipFilter`）。
- **可选接口**：`ConfigValidator`（`Validate()`）：`CreateFilter` 解码后调用，配置错误在构造过滤器时即报 `ErrBadConfig`。
- **`FilterContext`**（types.go）：内嵌与 `data.RuntimeDeps` 同一份共享的 `*rtenv.Env`（`rtenv/env.go`：`Core`、`Clock`、`Config` 快照、`Symbols`、`Storage`、`Markets`、`Kill`；配置对象用 `ConfigView()`，数据目录用 `DataDir()`），加 `Market`、`Exchange`、`ShowLog`、`AllowRetiredPairs`、`Refs`、`FX`、`LoadBars`、`SkippedPairs`。`FX`（`refdata.FXRateFunc`）把品种计价币换成账户基准币，为 nil 时用 `Storage` 中的 `fx_rate` 序列；`LoadBars`（`BarLoader`）替换榜单读取存量 K 线的实现（研究与测试），为 nil 时读库（允许时先下载）。`Refs`（`*RefData`）是时点过滤器跨刷新复用的参考数据缓存，为 nil 时用挂在该 Runtime `Symbols` 目录上的同一份缓存（无目录时每次调用各自读取，结果相同，只是不复用）。`Env.Markets` 是 Runtime 的市场集合，选品逐市场进行并按标签顺序拼接；`Market`/`Exchange` 是“一个市场”的作用域（其行情场所），由本包在遍历市场时设置，调用方只在直接针对单个场所工作时设置 `Exchange`。goods 只用这些字段，不读包级状态；`RefreshPairList` / `FilterPairs` 在 `deps` 或其 `Symbols`/`Config`/`Core` 为空时返回错误，未限定作用域且没有市场时返回 `runtime markets are required for pair selection`。
- **`BaseFilter`**：`Name`、`Disable`、`AllowEmpty`。`AllowEmpty` 由 `GetPairFiltersWithConfig` 按 `PairMgr.Cron == ""` 计算后经 `CreateFilter` 传入（`goods/biz.go` 的 `GetPairFiltersWithConfig`）。
- **注册表**：`RegisterFilter(name, factory)` / `GetFilterFactory` / `CreateFilter`（types.go）。`RegisterFilter` 对重名、空名、nil 工厂返回错误（`MustRegisterFilter` 供 init 使用，失败即 panic；`UnregisterFilter` 供测试与重载），注册表为 `internal/registry` 值。
- **内置过滤器**（types.go `init()` 注册，实现见 filter_*.go）：

| 名称 | 结构体 | 主要语义 | 实现要点 |
|------|--------|----------|----------|
| `VolumePairList` | `VolumePairFilter` | producer；按近 `back_period` 的均值倒序取前 `limit`/`limit_rate`。`top_by` 空 = mean(close*volume)；`amount`/`quote` = 柱自带的成交额（crypto 族 `quote` 列、stock/future 族 `amount` 列，读作 `Kline.Quote`，为 0 时退回 close*volume）；`volume` = 成交量 | `min_value`：成交额类按账户基准币（品种计价币经 `deps.FX` 换算，缺汇率在 `top_by` 非空时报 `fx_unavailable`，`top_by` 空时不换算并告警），`volume` 为数量；AllowEmpty=false 时默认 `core.AmtDust`；随后按最小下单额过滤（最小额换成基准币）。`back_period` 按所属市场的交易时间计：`20d` = 最近 20 个交易日（20 根日线），不足一天 = 该数量的小时/分钟柱；有交易日历的市场上 `w`/`M` 含义不明，报错要求写天数，24x7 市场按 7/30 天 |
| `PriceFilter` | `PriceFilter` | 价格精度（一个 tick 占比）、单位价值（`buyUnit`×价格：买入步长 `Rules.BuyQtyStep`，否则每手股数 `BoardLot()`，否则数量精度步长）、min/max | 取 1h 最后收盘价（AdjFront） |
| `RateOfChangeFilter` | `RateOfChangeFilter` | 近 N 日 (high-low)/low | 1d K 线 |
| `VolatilityFilter` | `VolatilityFilter` | 近 N 日收益率标准差 | 1d K 线 |
| `CorrelationFilter` | `CorrelationFilter` | 与全市场的平均相关性；可按 asc/desc 贪心排序，取 top_n / top_rate | 依赖 `corr.CalcCorrMat`，少于 4 个标的时直接放行 |
| `AgeFilter` | `AgeFilter` | 上市天数区间 | 需 `ListMs`；AllowEmpty 时不删除而是 `SetPairBanUntil` |
| `SpreadFilter` | `SpreadFilter` | 买卖价差（配置项 `max_ratio`） | **未实现**，`Apply` 直接返回输入（filter_list.go） |
| `BlockFilter` | `BlockFilter` | 黑名单 | pairs 在 `GetPairFiltersWithConfig` 中解析 |
| `OffsetFilter` | `OffsetFilter` | reverse / offset / rate / limit | `Offset >= len` 返回空；不修改入参（复制后处理） |
| `ShuffleFilter` | `ShuffleFilter` | 按 seed 洗牌 | 复制后洗牌，不修改入参 |

- **时点（PIT）过滤器**（各自文件的 `init()` 注册；语义见「9a. 参考数据过滤器」）：

| 名称 | 结构体 | 配置键 | 语义 |
|------|--------|--------|------|
| `MembershipFilter` | `MembershipFilter` | `include`、`exclude`（分组 id 或以 `:` 结尾的前缀）、`unknown_group`（`error` 默认 / `ignore`） | 保留求值时刻属于任一 `include` 分组的品种，再剔除属于任一 `exclude` 分组的品种；排在首位时为 producer |
| `FundamentalFilter` | `FundamentalFilter` | `statement`、`period`、`field`（`<字段>[@prev\|yoy\|growth\|yoy_growth]`）、`min`、`max`、`max_age`、`missing`（`drop` 默认 / `keep`）、`sort`（`asc`/`desc`）、`limit` | 求值时刻可见的最新报告的字段值落在区间内才保留；可按该值排序取前 N |
| `TradedFilter` | `TradedFilter` | `timeframe`（默认 `1d`） | 保留上一已完成交易时段有成交的品种 |

- **`ScriptFilter`**（script_filter.go，名称 `ScriptFilter`）：yaml 项只写 `script`（脚本名）、`params`（覆盖 `meta.params`）、`top_n`、`on_error`。实现 `Filter`（另有 `FilterWithSymbolState(state, exchange, …)` 便捷方法）。每次过滤都经 `ScriptFilterHost.Program(name)` 取当前生效版本（激活/回滚无需重建过滤器），入口 `filter(ctx)`，输入 `ctx.pairs`/`ctx.symbols`（候选）、`ctx.asof`（=`timeMS`），仅授予 `data.read`，`Seed=timeMS`，`Backtest` 跟随 `deps.Core.BackTestMode`。输出 `string[]` 或 `[{symbol,score}]`：只保留候选内品种并去重；有分数时按 score 降序、symbol 升序排序，再取 `top_n`；同一 `(脚本哈希, timeMS, 候选, params)` 命中单项缓存，输出确定。脚本失败、未激活或未注入宿主时默认透传候选列表并记录 `LastError()`，只有 `on_error: empty` 且 `AllowEmpty` 为真才返回空，绝不因脚本故障清空实盘品种。`goods` 不能引用 `script/hosts`（其依赖 `goods`），宿主（含 `data.read` Providers）由入口层注入。回测超参的品种挑选可用 `opt.RegisterScriptPairPicker(name, src, params)`（`opt/pairpicker_script.go`）注册为 `opt.RegisterPairPicker("script:<name>")`，脚本失败时挑选为空而非全选。
- **`SymbolVol`**（filter_volume.go）：`Symbol`、`Vol`（近 N 根的 mean(close*volume)）、`Price`（最新收盘价）。

## 关键流程

### 1. 市场与场所会话（`exg/market/market.go`）

一个 Runtime 持有一组市场，没有“当前交易所”。`entry/runtime_entry.go` 用 `market.NewMarkets(cfg, MarketOptions{Env, RealAccounts, NetDisable, TradeOnly, New})`（`TradeOnly`：Hub 账户宿主只打开 broker 会话，不要求 K 线数据场所，没有 broker 的市场报 `CodeNotSupport`） 按规范化后的配置（`config.NormalizeMarkets`）创建，结果经 `runtime.Options.Markets` 传入并出现在各 `RuntimeDeps.Markets`；会话不缓存、不登记到任何包级变量，由创建它的入口用 `Markets.Close()` 关闭。

- **`Venue{ID, Key, Type}`**：一个适配器会话，`Exchange()` 返回 `banexg.Venue` 核心接口（身份、市场/币种目录、精度与手续费、录制回放、关闭）。同一（场所 id、环境、参数含市场类型与合约类型）只创建一次（`venueKey` 指纹），由用到它的市场共享：一个市场从它读行情、另一个市场在它上面下单时持有同一个 `*Venue`。
- **`MarketCtx`**：`Label`、`Profile`、`Type`、`Assets/Kinds/Quotes/Settles`（品种过滤；`Quotes` 同时是简写品种名展开的计价币优先顺序）、`Data *Venue`、`Trade *Venue`（nil = 无 broker）、`Accounts`（交易该市场的账户名，已排序）。方法：`DataExchange()`、`DataVenueID()`、`TradeVenueID()`、`CanTrade()`、`TradeExchange()`（无 broker 时返回 `CodeNotSupport` 类型错误）、`PaperExchange()`（模拟成交使用其品种规则的场所：有 broker 取 broker，否则行情场所）、`Params(p)`（附带市场类型的请求参数副本）、`Accepts(asset, kind, inverse, quote, settle)`（只按品种身份字段过滤，`Type` 为 linear/inverse 时只接受对应本位的合约（两者共用场所与契约形态），`settle` 为空的品种不受 `Settles` 限制；`Kinds` 为空时由 `Type` 给出可列出的契约形态：spot/margin→spot，linear/inverse→perp+future，option→option，无 `Type` 不限）、`TradedBy(account)`、`AddCalendar/Calendars()`。
- **`Markets`**：按标签字典序的市场集合。`List()`、`Len()`、`Get(label)`、`Labels()`、`Select(labels...)`（未知标签报错）、`Venues()`/`DataVenues()`/`TradeVenues()`、`OnVenue(id)`、`TradeMarkets(id)`（以该场所为 broker 的市场）、`AccountMarkets(account)`（该账户交易的市场）、`AccountExchange(account)`（账户所交易市场的 broker；交易多个场所或没有场所时返回 `CodeNotSupport` 类型错误）、`Rebind(old, new)`（把某会话替换为包装后的会话，返回不拥有会话的副本）、`Refs()`（`[]core.MarketRef`）、`Close()`。`Pick(op, label, selector)`（给标签取该市场，未知标签 `CodeParamInvalid`；不给标签时取唯一市场，多市场报 `CodeNotSupport` 并列出标签与选择方式 `selector`，如 `--market <label>`）是需要一个市场的工具的入口；`First()` 与 `Sole(op)`（多市场时报错）只供“针对某一个场所”的工具与接口使用；手头有品种的代码一律用品种自己的市场（`catalog.Catalog.MarketOf`）。
- 代码中直接组装：`market.MarketsOf(exchange...)`（每个已有会话一个市场，标签 `<场所 id>_<市场类型>`，场所不报市场类型时只用场所 id；行情与下单同一会话，绑定纸面账户 `default`，关闭集合不关闭会话；供单场所工具与使用假适配器的测试）与 `(&market.Markets{}).AddMarket(ctx, data, trade)`（`trade` 可为 nil；未设 `Profile` 且标签恰为内置 profile 名时取标签作 profile，与配置的省略规则一致）。

`NewMarkets` 在创建后再次按能力校验：行情场所没有 `banexg.OHLCVFetcher`、下单场所没有 `banexg.OrderTrader` 时返回 `CodeNotSupport` 错误并关闭已创建的会话。

### 2. 账户与选项装配

`venueOptions`（exg/market/market.go）为每个会话组装 banexg options：

- 基础参数：`cfg.VenueOptions(id, market)`（`venues.<id>` 叠加 `markets.<label>.options`），key 经 `SnakeToCamel` 转换；`fees` 用 mapstructure 解为 `map[string]map[string]float64`。
- 市场的 `type` 写入 `OptMarketType`；`kind` 恰为单个 `perp`/`future` 时写入 `OptContractType`（swap/future）；`env == test` 时写 `OptEnv`；参数中没有 `proxy` 时写入 `config.ExchangeProxyOption` 的结果。
- 凭据只装配给下单场所（某个市场的 broker）：`no_trade` 账户以 `OptNoTrade` 凭据加入；可交易账户在实盘（`RealAccounts`）下只取 `AccountConfig.TradesSession(场所, 市场 type)` 为真的账户（同一场所的现货与合约会话各自只持有自己账户的凭据，`marketAccounts` 同理）并以各自名字登记，非实盘下所有可交易账户折叠为一个纸面账户 `default`（名为 `default` 的账户优先，否则取排序后的第一个，没有账户时注入空凭据）。凭据按环境经 `AccountConfig.Secret(venue, env)` 取，每个账户的凭据表由 `ApiSecretConfig.Options()` 生成（`APIKey`/`APISecret`/`Password`，以及非空的 `UID`/`Token` 和 `extra` 中的场所专有账户选项）。
- `MarketCtx.Accounts`：实盘为绑定到该市场 broker 的可交易账户；非实盘为 `["default"]`，纸面账户交易所有市场；实盘下无 broker 的市场没有账户。

### 2a. 场所目录（`cli/tool/venues.go`、`tool venues --json`）

场所级事实只读 banexg：`bex.Find[banexg.Venue]` 给名称，`bex.Describe` 给资产类别（注册表）、能力接口名、必填凭据字段、默认市场（`CareMarkets`）、命名主机变体、构造器是否接受 `env: test`（`Description.TestEnv`，由 `bex.Describe` 实际构造一次得出）与验证记录（`Description.Verification`/`VerificationScope`，表在 banexg `bex/verification.go`，由 banexg 的 `TestVerificationMatchesSupportDoc` 与其 `docs/support.md` 对齐）。banbot 只做派生：`role`（`OrderTrader` → `tradable`）、`modes`（`dry_run` = `OHLCVFetcher`，`prod` = 可交易，`testnet` = 可交易且接受 test 环境）和凭据键名（`config.RequiredCredentialKeys`，字段名转 YAML 键）。输出带 `schema_version`，形状由 `cli/tool/testdata/venues_payload.golden.json`（假注册表）固定，`TestDocsVenueTableMatchesRegistry` 保证 bandoc「多市场」两种语言的场所目录表与真实注册表一致。banbot 内不含任何按场所名分支的逻辑。

### 4. 精度换算

价格与数量精度没有 `exg` 包装，调用方直接用 `banexg.Venue` 的 `PrecPrice`/`PrecAmount`（`execution/sim/ohlc_profile.go` 的 `OHLCEntryPrice`/`OHLCEntryAmount`）。数量单位就是 banexg 的数量单位（见下文 `rulemap.QtyMultiplier`），调用方不按合约面值换算。

### 5. 符号解析

适配器有 `PriceSymbolCapability` 时调用它（panic 保护，错误直接返回），否则 `ResolveRuntimePriceSymbol` 用 `core.SplitSymbol` 的通用分隔符切分，仅用于构造边界校验。banbot 的业务代码不解析符号文本：`Base/Quote/Settle` 是 `orm.Instrument` 的字段，来自场所的 `banexg.Market`；用户写的短名（如 `BTC`）由 `Catalog.MarketSymbol` 按市场的 quote 偏好在场所市场表里解析，`label@symbol` 用 `Catalog.Lookup/FindMarkets` 指定市场。

### 6. 时间对齐

`exg` 不提供对齐偏移。所有 bar 的对齐、结束时间、相邻 bar 与期望根数都由品种的交易日历给出：`orm.Instrument.Calendar()` 返回 `*calendar.Calendar`（全天候为 `calendar.FullDay`），数据路径经 `Calendar.Bind(tfMS)` 得到的 `Grid` 调用 `Align`/`BarEnd`/`Next`/`Count` 等方法，见 [09](09_calendar.md)「时间网格」与 [02](02_data_storage.md)「运行时日历服务」。

### 6a. 交易日历：`calendar_id`、取数与装载（`exg/calendarsync/`）

这部分代码不使用任何包级状态，也没有交易所名/市场名分支：场所实例、市场、存储、注册表都由调用方传入。`CalendarRefOf` 由 `orm.NewInstrument` 调用，把 `calendar_id` 与时区写入证券主表（`Instrument.CalendarID/TZ`，经 `Catalog.CalendarOf(sid)` 读取）；同步与装载（`CalendarSyncer`/`CalendarLoader`）由 `orm.Calendars`（`Ensure`/`EnsureLive`，每个 `Catalog` 一个）驱动，见 02「运行时日历服务」。

**`calendar_id` 规则**（`CalendarRefOf(info *banexg.ExgInfo, market *banexg.Market) (CalendarRef, error)`）。日历所属的交易所取 `Market.CalendarMIC()`：品种跟随其节假日的交易所的 ISO 10383 MIC（适配器填了 `Market.Calendar` 时取它，否则为上市交易所 `ListingMIC()`），因此对同一交易所写法不同的适配器得到同一个 id；banexg 无法归一为 MIC 的 `ExgReal` 原样使用。按顺序判定：

1. `Market.Sessions` 里没有成 bar 时段（`regular`/`night`）：`ExgInfo.FullDay` 为真 → `calendar.FullDayID`（`24x7`）；否则时段未知，有交易所 → 交易所（假定全所同一日历），没有 → `<场所ID>:<symbol>`（独立日历，因为没有数据说明它与谁同时段）。
2. 有时段模板，且该交易所在 banexg 的 MIC 表里登记的默认时段（`banexg.MicOf(mic).Sessions` + 时区）与它是同一套成 bar 时段 → 交易所（如 `XNAS`、`XHKG`、`XSHG`）。
3. 其余 → `<base>@<hash>`：`base` 为交易所，没有交易所时为场所 ID；`hash` 为 `CalendarTemplateJSON`（时区 + 规范化后的成 bar 时段模板）SHA-256 的前 10 位十六进制。同一交易所同时段的品种共用一个日历，夜盘不同的期货品种各得其一。期货交易所没有登记默认时段，因此其品种的 id 总是带 hash。banexg 只说明日历属于哪个交易所，不区分品种作息，这一步仍在 banbot 完成。

- 只有成 bar 时段参与判定：盘前/盘后/集合竞价时段不改变分桶，所以附带这些模板的场所与只给常规时段的场所得到同一个 id。
- 没有上市交易所但跟随某交易所节假日的品种（如指数，`Market.Calendar` 已填）使用该交易所的日历。
- `CalendarRef` 同时带出 `TZ`（空则 `UTC`）、规范化的 `Sessions`、`Template`（即 `CalendarTemplateJSON`）、向 provider 取数用的 `Exchange`（`Market.Calendar`，未填则为 `Market.ExgReal`，即上市交易所，各适配器均填 MIC；两者都没有时为空）与 `Symbol`，以及 `ExchangeWide`（id 就是交易所）。

**模板规范化**（`CalendarTemplates([]banexg.SessionSpec) ([]calendar.Template, error)`）：日盘类时段的星期掩码为 0 时写成显式的周一至周五；越过本地零点的日盘类时段在每个零点切开，各段移到它实际交易的星期（"周一 00:00 至周五 22:00"的一条时段变成五个交易日）；夜盘保持整段（归入下一交易日）；同类型同时刻的片段合并星期掩码并排序，因此同一作息的不同写法得到相同模板。未知类型、`End <= Start`、负起点报错。

**交易日转换**（`CalendarDays([]*banexg.TradingDay, tz) ([]calendar.Day, error)`）：纯转换。回答必须满足 banexg 的 `CalendarProvider` 约定（交易日升序去重；时段按开始时刻升序并列在其结算所属的交易日下——夜盘排在当日日盘之前，其余类型落在当日自然日内；同类时段不重叠不相接；要么每天都有时段，要么都没有），先用 `banexg.CheckCalendar` 校验，违反约定即返回指明违例的错误，不做任何修正（排序、合并、零点切分、夜盘归属由适配器在返回前用 `banexg.NormCalendar` 完成）。所有交易日都没有时段时结果只带日期，由调用方用模板补时段。

**同步**（`(*CalendarSyncer).Sync(ctx, venue banexg.Venue, markets []*banexg.Market, from, to int32) (map[string]*calendar.Calendar, *errs.Error)`，日期为各日历自身时区下的 `YYYYMMDD`）：

- 24x7 的市场直接得到 `calendar.FullDay`，不访问存储。
- 只补已存覆盖缺的两端；已存来源为 `template` 而场所有 provider 时，对"已存 ∪ 请求"整段重取以升级；时区或模板与已存不同时同样整段替换。场所没给时段而已存记录有模板时，沿用已存模板。
- 场所实现 `banexg.CalendarProvider`（经 `Capability` 穿透包装判断）时先问 provider：请求恰为所需日期的闭区间（首日本地零点至末日最后一毫秒），先用 `CalendarRef.Exchange`、再用 symbol。带时段的全所回答不用于有自己作息的品种（id 带 hash），此时改用 symbol。
- 违反约定的回答整体丢弃并记录原因（`calendar: provider answer is unusable`），改用下一个来源（symbol，最后是时段模板）。
- 只有日期没有时段的回答与市场的时段模板组合：模板交易的星期里未被列出的日期作为假日传给 `calendar.ExpandTemplates`，夜盘因此不会跨假日。品种有夜盘时再向 provider 取所需区间之前 10 天的日期，用来判定首个交易日是否带夜盘（这 10 天没有交易日即视为休市）；取不到时按"前一个工作日是交易日"展开。时段模板的展开只有 `calendar.ExpandTemplates` 一个实现；`banexg.ExpandSessions` 与它不等价（不列出起始于非交易日的带星期掩码的夜盘，如周日傍晚开盘；且需要调用方指明节前夜盘是否开市），因此不使用。
- 知识范围：provider 实现 `banexg.CalendarSpanProvider` 时，先取其范围，只请求"所需区间 ∩ 范围"，范围内的回答完全采信（长休市视为真实），范围外不请求；范围读取失败时不使用该 provider 的回答。未声明范围的 provider 仍按启发式防护：两端连续超过 `MaxClosedDays`（默认 16）天没有交易日的部分视为"provider 没有数据"而不是"休市"，中间出现这样的空洞则整个回答作废。
- provider 没覆盖的部分用时段模板展开（跳过周末、没有节假日与半日市），该日历的来源记为 `template`。既无 provider 数据又无模板时不写入，返回的日历只有它已有的覆盖。

**装载**（`NewCalendarLoader(store calendarsync.CalendarStore, registry *calendar.Registry) *CalendarLoader`，一个 runtime 一个实例）：

- `Ensure(ctx, venue, markets, startMS, endMS) (map[string]string, *errs.Error)`：保证 `Registry()` 中每个市场的日历覆盖 `[startMS, endMS)`，返回 symbol → `calendar_id`。已注册且覆盖的日历不触发任何存储或网络访问；否则调用 `Sync` 扩展覆盖并用新日历替换注册表中的旧实例。
- 覆盖按整年扩展并对齐到整周（1 月 1 日所在周的周一 至 12 月 31 日所在周的周日），因为周/月/多日桶要求所依赖的自然周期被完整覆盖。扩展后仍未覆盖 `startMS` 或 `endMS-1` 时返回 `ErrBadConfig`。

**对 banexg 的依赖**：各适配器的 `FetchCalendar` 遵守同一约定（见 banexg 仓库中 `CalendarProvider` 的接口注释与 `docs/exg_workflow.md` 第 16 条），banbot 不修正列法。仍由 banbot 承担的两点：未声明 `CalendarSpanProvider` 的场所（来源按日期作答，或没有有效期信息）靠上面的空洞启发式识别"没有数据"；按交易所取数只返回日期的场所，时段由品种模板展开。

### 6b. `banexg.Market` → `rule.Spec`（`exg/rulemap/rulespec.go`）

`RuleSpec(venueID string, market *banexg.Market) (rule.Spec, error)`，只做字段映射，不按场所名或市场名判断；banexg 没给的事实留零值（未知）由 profile 兜底。`Market.Rules` 已由 banexg 在加载市场时合并了上市交易所的公开规则（`banexg.ApplyExchangeRules`）。

| `rule.Spec` | 来源 |
|---|---|
| `Scope` | `RuleScope`：`Market.ListingMIC()`（上市交易所的 ISO 10383 MIC，各适配器把它填在 `Market.ExgReal`）非空取之；否则场所 ID（场外、加密、数据商自编指数等没有上市交易所的品种）。两者都为空时报错 |
| `Asset` | `Market.Asset`，空为 `crypto` |
| `Kind` | `Option` → `option`；`Swap` → `perp`；`Future` 或带 `Expiry` 的合约 → `future`；其它合约 → `perp`；否则 `spot` |
| `Product` | 衍生品的 `Market.Product`（交易所写法的品种根），适配器未填时退回 `Market.Underlying` |
| `Exercise`/`Underlying`（期权） | `Market.Exercise`（映射为 rule 的行权方式写法）、`Market.Underlying` |
| `QtyUnit`/`Accrued`（债券） | `Market.Bond`：`QtyUnit` 为 face/bonds（未给 `Multiplier` 时按每 100 面值报价换算）、`QuoteMode` 决定净价/全价（`Accrued`） |
| `Base/Quote/Settle/Inverse` | 同名字段，原样取 banexg 上报的真实币种（合约总是同时带 `Quote` 与 `Settle`） |
| `Multiplier` | `rulemap.QtyMultiplier(Asset, Inverse, 是否期权, ContractSize)`：一个数量单位的价值。加密市场（`Asset` 空或 `crypto`）的 banexg 数量是基础币（适配器用 `ContractSize` 与交易所的张互换，见 `banexg.Order`），乘数为 1，期权（含币本位）也一样：价格是每 1 基础币的权利金；反向期货与永续（数量为张）和按手计价市场（其它 `Asset`）取 `ContractSize`。币本位期权账本仍不支持（`unsupported`）。`orm.Instrument.Normalize` 用同一函数读取已存行，所以旧行里的场所张面值不再生效。规则导入行给加密非反向品种与期权写的 `multiplier` 同样按 1 读取；规则覆盖（`rule_overrides` / `markets.*.override`）里的 `multiplier` 是显式覆盖、原样生效，这类品种不要设置 |
| `Lot`/`Fractional` | `Market.Stock.LotSize`（整手）/`Fractional` |
| `QtyStep` | `Precision.Amount` 换成步长（tick size 取原值，小数位数 n 取 10^-n，有效数字与未设置视为未知）。股票在这里上报的是股数步长（1 或零股步长），不是整手；买入的最小量与递增量是下面的 `MinBuyQty/BuyQtyStep` |
| `Tick`/`Ticks` | `Precision.Price` 换成步长；`Market.Ticks` 分段表 |
| `MinQty`/`MaxQty`/`MinNotional`/`MaxLeverage` | `Limits.Amount.Min/Max`、`Limits.Cost.Min`、`Limits.Leverage.Max` |
| `SellLock`、`CashDays` | `Rules.SellLockDays`、`Rules.SettleDays`（指针，nil=未知，0 是已知的 T+0） |
| `ShortSell`、`PriceLimit`、`StampDuty`、`TransferFee` | `Rules` 的同名 `Tri` |
| `LimitUpPct/LimitDownPct`、`MinBuyQty/BuyQtyStep` | `Rules` 的同名字段 |
| `OddLot` | `Rules.OddLot`（`none`/`close_all`/`sell`/`any`，与 `rule` 同写法） |
| `Cover` | `Rules.CloseMode`：`none` → `none`，`close_today` → `close_today`，`fifo` → `yesterday_first`，`today_first` → `today_first`，`close` → `close` |
| `Delivery` | `Rules.Delivery`（`cash`/`physical`） |
| `Maker`/`Taker`/`RatesKnown` | `Market.MakerTaker()`：非零费率恒为已知，零费率只有场所声明（`FeeSpec.RatesKnown`）才算已知 |
| `Fees`、`FeeSource`、`FeeCurrency` | `FeeSpec.Items`（`Basis` 的 `order` 写作 `flat`；`Close/CloseToday/Maker` 指针转为带 `Set` 标志的 `rule.Rate`）、`FeeSpec.Source`、`FeeSpec.Currency` |
| `MarginRate`、`Margin` | `Market.MarginRate`；`MarginSpec` 的多空初始/维持保证金率、每张金额、币种与来源 |
| `Status` | `Market.Status`；`Active=false` 且无状态时为 `suspended` |

banexg 将来新增而此处未列的 `OddLot`/`CloseMode`/`Delivery` 取值按未知处理。`Spec.Override` 不在此填写（来自品种自身的规则覆盖）。调用方：`orm.NewInstrument`（证券主表的规则事实）与 `execution/venue/banexg_instrument.go`。

### 6c. 品种目录（`catalog.Catalog`）

各 Runtime 持有一个 `*catalog.Catalog`（`goods.FilterContext.Symbols` 等），它是证券主表的内存视图；表结构、版本与写入细节见 02_data_storage "SID 与证券主表"，这里只列场所侧的约定。

- **身份**：品种由 `(Scope, Symbol)` 标识，`Scope` 即上表的 `RuleScope`（上市品种为 MIC，否则场所 ID；自定义品种为 `orm.ScopeCustom`）。资产类别与合约形态是 `Asset`、`Kind`、`Inverse` 三个字段，币种是 `Base/Quote/Settle` 字段，不解析符号字符串。目录同时容纳多个 scope 与场所的品种，不按交易所或市场拒绝。
- **别名解析**：场所的 banexg 符号是该场所的别名（`SymbolAlias{Source: 场所 ID, RawID: 符号}`）。`ResolveVenue(venue, symbol)` 先查场所别名，再查 scope 为该场所的品种；`ResolveExchange(exchange, symbol)` 用 `exchange.Info().ID` 作场所；`Resolve(symbol)` 等价于不带市场标签的 `Lookup`：在已绑定的市场中查找规范代码，同一代码被两个市场列出时返回歧义错误（须写 `label@symbol` 或直接传品种）；默认场所回退只用于未绑定市场的目录（`NewCatalogForVenue`、测试）。品种到市场的路由见 02_data_storage「市场绑定与启动同步」。`Get(scope, symbol)`、`BySID(sid)`、`ByAlias(source, rawID)`、`ByAliasAt(..., atMS)` 直接按身份、sid、别名查找。需要品种所在场所时用 `VenueOf(ins)` / `OnVenue(ins, venue)`，不要拿 `Scope` 与交易所名比较（上市品种的 scope 是 MIC）。
- **场所同步**：`Catalog.SyncVenue(ctx, exchange, catalog.SyncOptions{Markets, Covers, KeepFacts, KeepCalendar, Account, NowMS})` 用 `orm.NewInstrument(venueID, exchange.Info(), market)`（即 `RuleSpec` + `CalendarRefOf`）把场所市场表增量写入主表：未知品种新增、落库事实变化时写新版本、场所不再列出的标记下架并清除过期的下架时间、为每个品种写场所别名。`Markets` 只覆盖场所的一部分（一个市场类型、一个品种）时必须用 `Covers` 限定权威范围；`KeepFacts` 用于不是规则权威的场所（只贡献身份、别名与上市状态）；`KeepCalendar` 保留主表已有的 `calendar_id` 与时区（场所是规则权威、日历来自行情场所时使用）。
- **运行时登记**：`download.EnsureCurSymbols*`（见第 8 节）只登记本次运行用到的品种：未知的新增，已知品种的事实只在内存中刷新，不写新版本。
- **自定义品种**：`Catalog.Register(ctx, &orm.Instrument{Scope: orm.ScopeCustom, Symbol: ..., Asset: ...})` 登记没有场所上市的数据并返回带 sid 的品种（用户流程见 bandoc `guide/custom_data`）。
- **规则与日历**：`Catalog.RuleSet(sid)` 返回按品种落库事实（`Instrument.Spec()`）与 profile 解析并缓存的 `*rule.RuleSet`（profile 由 `SetRuleProfiles` 或默认的 `catalog.DefaultRuleProfile` 选择，见 10_rule）；`Catalog.CalendarOf(sid)` 返回 `calendar_id` 与时区。
- **banexg 市场类型字符串**：只在 banexg 边界（会话 `ExgInfo.MarketType` 比较、K 线交易所工厂、`identityConfig`、订单管理器的场所类型兜底）用 `market.MarketTypeOf(kind, inverse)` 推导，不落库；其余代码使用 `Asset/Kind/Inverse/IsContract()` 与市场标签（`Catalog.MarketOf(ins).Label` / `Catalog.MarketLabel(ins)`）。`ta.NewBarEnv` 与 `derive.Leg.Market` 的市场参数是市场标签（品种不属于任何市场时为空）。

### 7. 品种刷新入口

`RefreshSelection(deps, timeMS)`（goods/select.go）按（策略, 市场）选品并返回 `*Selection`；`RefreshPairList(deps, timeMS)`（goods/biz.go）是写入 `core.State` 的刷新入口（`Selection` 并集的 sid 列表 + 各策略显式品种的 `additional`），没有包级过滤器链或 producer：过滤器对象每次刷新按 `deps.Config` 重新构造。调用方为 `trader.RefreshPairs`（`biz/trader/jobs.go`，回测启动与 `pairmgr.cron` 轮换经它进入）、`biz/dataio/tools.go`、`entry/runtime_entry.go`、`entry/series.go`、`entry/fin_down.go`、`entry/factor_storage.go`，各自用所属 Runtime 的状态组装 `goods.FilterContext`。

### 8. 品种刷新顺序

`RefreshSelection` 读取的策略（`selectionPolicies`）是全部 time_series 策略，加上其他引擎（factor 等）中写了 `pairs` 的策略；没有 time_series 策略时，只在存在顶层池（顶层 `pairs`、市场 `universe` 或 `pairlists`）或没有任何写 `pairs` 的策略时再读一个隐含策略（顶层池），所以只含 factor 策略且各自写 `pairs` 的配置不需要顶层池；`RefreshPairList` 的 `additional` 同样包含这些策略的 `pairs`。它对每个策略（没有 `run_policy` 时为一个隐含策略）和该策略所跑的每个市场（`run_policy[].markets`，缺省全部市场）独立决定品种来源，优先级从高到低：

1. 策略自己的 `pairs`（经 `Catalog.FindMarkets` 在策略的市场内解析，归属本市场的部分；名字写成 `label@symbol` 可指定市场）；
2. 策略的 `universe`；
3. 策略没有 `pairs` 也没有 `universe` 时，根级 `pairs` 中归属本市场的部分；
4. 市场的 `markets.<label>.universe`；
5. 根级 `pairlists`（默认品种池，首个启用项为 producer，其余为过滤器）；
6. 都没有则报错 `market X has no pairs or universe`（策略不跑该市场时不会触发）。

一个市场用显式品种不会让其他市场也变成静态：每个（策略, 市场）各自决定。任何市场都不列出的名字、`universe.symbols` 中写错的名字都是错误（`ErrInvalidSymbol`），不会被静默保留。同一（市场, 来源）只计算一次，多个策略共享。

显式品种（来源 1/3）：`EnsureCurSymbolsWithRuntimeConfig`（`AllowRetiredPairs` 时为 `EnsureCurSymbolsSkippingUnavailable`：窗口内无存量 K 线的退市品种从池中拿掉并记入 `Selection.Skipped` / `FilterContext.SkippedPairs`，见 02 文档）；若非冻结（`freezeExplicitPairs`：因子 Weights 存储回放（`AllowRetiredPairs`）且无 `pairlists` 过滤器、`force_filters` 未开时，显式 `pairs` 恒为原样的品种集合，不需要 `bt_strict`/`bt_no_kline_download`；其他情形看 `useFrozenStaticPairsWithRuntime`：数据模式（`core.ModeData`）有显式品种即冻结，回测则要求无 `pairlists` 过滤器、`force_filters` 未开且 `bt_strict` + `bt_no_kline_download`）则读 `priceTimeframe()` 的最近一根（24x7 市场 `1h`，有交易日历的市场 `1d`）并 `filterByMinCostWithRuntime`，仅 `AllowRetiredPairs`（因子 Weights 存储回放）时，被过滤、但库内 K 线范围与回测窗口相交的退市品种由 `keepRetiredStaticPairs` 放回；`pairmgr.force_filters` 为真时再应用 `pairlists` 中首项之后的过滤器；最后 pairmgr `offset`/`limit` 截断。

`universe`（来源 2/4）与 `pairlists`（来源 5）经 `Universe.Select`：producer（`Produce`，按 `timeMS` 作答）→ 登记所产品种（`symbols` 走显式品种的登记与最小下单额检查）→ 排名（`top_by` 非空：内部为 `VolumePairFilter`，`max` = `limit`；无 `top_by` 的 `max` 只截断）→ `filters`。`pairlists` 另应用 pairmgr 的 `offset`/`limit`，`universe` 不应用（用 `max`）。

producer 种类（`config.UniverseConfig`，至多一个）：

- `symbols`：显式列表，名字在本市场内解析（`FindMarkets`，可带 `label@`），未知名字报错。
- `index`：指数成分，等价于 `MembershipFilter{include: [index:<id>]}`，取刷新时刻的成员（成员表 `[start, end)` 区间，回测在不同刷新时刻得到不同集合），只保留本市场且行情场所仍上市的品种。
- `future`：`product(s)` + `mode`。`main` 产出各品种的主力合约，`chain` 产出按到期升序的合约链（`depth` 取最近 N 个，`min_days` 去掉 N 天内到期的）。实盘/模拟经行情场所的 `banexg.ContractChainFetcher`（`venue.Require`，缺能力报 `CodeNotSupport`）；回测从不询问场所（它只列当前上市合约），改由证券主表按 `ListMs`/`Expiry` 重建 T 时刻的合约链，主力 = 前一交易日成交额（`amount`）最大者，没有 K 线时取最近到期合约。
- `producer: <name>` + `args`：`RegisterProducer(name, factory)` 注册的自定义 producer，或能产出的已注册过滤器（`MembershipFilter`，`args` 为其配置项）。
- 都不写：行情场所当前上市且被本市场接受的全部品种（计价币限于 `markets.<label>.quote`，未设置时为 `cfg.QuoteCurrencies()`）。

`future` 的 `main` 模式：市场目录里有该品种的连续合约（`Combined && Product`）时产出连续合约本身（`continuousOf`，`ContractSet.Continuous`），`ContractSet.Main` 仍记录当日主力合约；市场没有连续合约时产出主力合约。`chain` 只产出具体到期合约（回测 PIT），从不产出连续合约。换月本身由 `orm` 的换月表与 `biz/rolls` 的 `RollPositions` 完成（[04](04_strategy_runtime.md)「连续合约任务」、[05](05_biz_orders_live.md) §5b）。

展期元数据：`Production.Contracts` / `Selection.Contracts()` 每个（市场, 品种, 模式）一个 `ContractSet{Product, Mode, AsOfMS, Main, Chain[]Contract{Symbol, Sid, ExpiryMS, DeliveryMonth, Main}}`；`DiffContracts(prev, cur)` 给出两次刷新之间主力合约变化的 `RollChange{Product, From, To, AtMS}`。需要主力换月时以 `pairmgr.cron` 为刷新节奏，比较相邻两次刷新的 `Selection`。

`Selection`：`Entries []*SelectionEntry`（策略序、市场标签序；含 `Policy`、`Market`、`Source`、`Instruments`、`Contracts`）、`Instruments()`（并集：市场标签序、市场内选择序、sid 去重；同一代码在两个市场是两个品种）、`Pairs()`（符号视图，同代码只出现一次）、`ForPolicy(policy.ID())`、`ForMarket(label)`、`Contracts()`、`Skipped`。

按时点排名的边界：`bt_strict` + `bt_no_kline_download` 且无 `historical_coverage` 时榜单直接读库，`pairmgr.cron` 每次刷新按刷新时刻重排。候选来自当前交易所市场表或 `market_snapshot`，不在其中的已下架品种不会入选；离线（`--net-off`）且无快照的回测/数据模式，市场表由存储的品种主表合成（见 [02](02_data_storage.md)「离线回测的市场表」）。

`RefreshPairList` 最后 `deps.Core.SetPairs(sids, additional)`，并对已被禁用的 banned 标的清除 ban 时间；任何一步失败都不改变 `core.State`。

### 9. 历史量与 OHLCV 过滤的公共管线

- `GetSymbolVols` / `FilterContext.symbolVols`（filter_volume.go）→ `FilterContext.loadBars`：`FilterContext.LoadBars` 非 nil 时用它，否则 `download.FastBulkOHLCVWithSymbolStateAndOptions`（首参为 `*catalog.Catalog`）；回调中对每个标的取最近 `num` 根，按 `top_by` 取值（`barValue`，默认 `close*volume`）求均值，并以最新收盘价作为 `Price`。`bt_no_kline_download` 下（非 strict）不下载、直接读库；strict 且无 `historical_coverage` 时返回 download-disabled 错误。
- `filterByOHLCV`（bars.go）→ 同一批量读取，`download.ApplyAdj(adjs, arr, core.AdjFront, endMS, 0)` 后交给各过滤器回调，结果按原顺序保留。
- `FilterContext.querySeries`（bars.go）用于 `CorrelationFilter` 的单标的序列读取，会附带 `WithSeriesCatalog` / `WithExchange` / `WithKlineRuntimeOptions`。

### 9a. 参考数据过滤器（时点语义）

**求值时刻**：过滤器的 `timeMS` 参数就是求值时刻 T。回测由 `opt/backtest.go` 以回测当前时间调用 `trader.RefreshPairs`（启动与每次 `pairmgr.cron` 轮换），实盘传入当前时间；策略级 `run_policy[].filters` 传入 Runtime 时钟。`FilterContext.evalTime` 在 `timeMS <= 0` 时改用 `deps.Clock`（回测为回测时钟），两者都没有则报错，过滤器自身从不读取墙上时钟。

**参考数据缓存（`RefData`，fin_refdata.go）**：`NewRefData()` 创建，属于一个 Runtime（`FilterContext.Refs`；为 nil 时取挂在 `Symbols` 目录上的实例），并发安全，返回的索引与时间线不可变。品种经 `FilterContext.pairSids` 解析为 sid（限定市场时 `Catalog.ResolveIn`，否则 `ResolveExchange` / `Resolve`；解析不到即报错）。数据库连接取自 `deps.Storage`（为空时用 `deps.Symbols.Storage()`），都没有则报 `needs the runtime storage`。

- 分组关系：`refdata.LoadMembershipIndex(groups...)` 一次读入所配置分组的全部区间，按分组列表缓存。回测整个运行只读一次；非回测时索引超过 `refRecheckMS`（60 秒，按求值时刻计）即重读，即按刷新节奏更新。
- 基本面：按 `(statement, 读取视图)` 缓存一组 `fin.FinTimeline`，由一次 `fin.LoadFinTimelines` 读入全部候选 sid，之后每个品种只做 `tl.At(T)`，不按品种查询。已装载的字段、sid、时间窗口覆盖请求时直接复用；否则重读，并带上此前装载过的字段与 sid（同一视图上的多个过滤器收敛为一次装载）。回测装载到 `T + 370 天`（T 之后发布的行对 `At(T)` 不可见，后续刷新直接命中）；非回测装载到开区间末端，每隔 `refRecheckMS` 用 `GetFinFingerprint` 比较发布窗口的指纹（行只追加，指纹不变即数据不变），变化才重读。日度视图（估值）从 `T - lookback` 读起，`lookback` 为 `max_age`，未设置时为 45 天；财报视图读入全部历史。
- `SetMembership(idx)` / `SetFinTimelines(statement, period, lines)`：直接指定内存数据，之后不访问存储（研究与测试使用）。

**`MembershipFilter`**（membership_filter.go）：成员关系取自 `refdata.MembershipIndex`，区间为 `[start, end)`，因此 T 时刻加入的品种在 T 之前不是成员，T 时刻移出的品种自 T 起不是成员。分组写作 id（`index:000300.SH`、`sector:SW2021:801010.SI`、`flag:risk_warning`、`flag:suspended`，即 `refdata.IndexGroup` / `SectorGroup` / `FlagGroup`）或以 `:` 结尾的前缀（`sector:SW2021:` 表示该体系下任一行业，经 `GroupCode` 判定）。所配置的分组在库中没有任何行时默认报 `ErrBadConfig`（未同步或写错时，“无成员”与“未知”无法区分），`unknown_group: ignore` 时按无成员处理。作为 producer（`Produce`，要求 `include` 非空；`universe.index` 即用它）：取 `include` 各分组在 T 的成员并集，去掉 `exclude` 成员，只保留属于所限定市场（`Catalog.InMarket`）且其行情场所市场表中存在（`download.LookupVenueMarket`）的品种，按品种代码升序返回。

**`FundamentalFilter`**（fin_filter.go）：`statement` 为 `income`/`balance`/`cashflow`/`valuation`；`period` 为读取视图，空表示默认（财报为最新已发布报告 `report`，估值为 `daily`），其余取值须是该报表存有的周期（`fin.FinPeriods`）；`field` 经 `fin.ParseFinFieldRef` 解析，可带派生视图。字段值取 `tl.At(T)` 的当前报告（只含 `ts <= T` 的行，重述自其发布时刻起才生效）。以下情况视为“无可用值”：T 时刻没有可见报告、可见报告的发布时间早于 `T - max_age`、报告未披露该字段、派生视图缺少基期或值非有限数。无可用值的品种默认剔除（`missing: drop`），`missing: keep` 时保留。`min`/`max` 为指针字段：写出的边界即生效（包括 0），不写表示不限。日度视图未设置 `max_age` 时按 45 天处理，使结果与已装载的窗口无关。`sort` 按值排序（并列按品种代码升序，`missing: keep` 保留的品种排在已排序品种之后并保持输入顺序），`limit` 须与 `sort` 同用；不排序时保持输入顺序。

**`TradedFilter`**（membership_traded.go）：K 线各族没有停牌标记列，只能从 K 线本身判断“上一时段是否成交”。经 `FastBulkOHLCVWithSymbolStateAndOptions` 取每个候选在 T 之前的最后一根 `timeframe` K 线；同一 `calendar_id` 的候选互相比较，取其中有成交量的最新 K 线时间作为上一时段，品种的最后一根 K 线正是该根且成交量大于 0 才保留（没有 K 线、K 线更旧、成交量为 0 均剔除）。非回测时另外剔除证券主表当前 `Status` 为 `suspended` 的品种；主表只有当前状态，回测不使用它。T 当日才开始的停牌只能由 `flag:suspended` 分组（`MembershipFilter`）给出。

### 10. 最小下单额过滤

`filterByMinCostWithRuntime`（`filterByMinCostWithRuntime`，经 `download.LookupVenueMarket` 从场所的全量市场表取元数据）：取所有非 NoTrade 账户的 `stakeAmount` 最大值（若为 0 则用 default 账户的 stake；配置了 `stake_pct` 时它覆盖 `stake_amount` 且随权益变化，选品时未知，只按 `max_stake_amt` 上限过滤，下单时仍逐单校验最小额），对每个标的 `minCost = max(banexg.FillCost(market, Limits.Amount.Min, Price), Limits.Cost.Min)`（计价币；反向合约为面值 `Amount.Min × ContractSize`，线性为数量×价格；部分市场只给出最小名义价值，`Amount.Min` 为 0），超过则跳过并记录。`base_currency` 为反向合约的结算币时按 `minCost / Price` 换算，否则乘计价币汇率。`Limits` 是值类型，零值表示无限制（最小额按 0 处理）；无市场的标的不进入结果（`AllowRetiredPairs` 时库内有窗口内数据的由 `keepRetiredStaticPairs`（goods/biz.go） 放回）。

## 配置项与外部依赖

### 配置（doc/config.yml 为权威模板）

- 市场与场所：`markets.<label>`（`profile`、`venue` 或 `data`+`broker`、`type`、`asset`、`kind`、`quote`、`settle`、`adjust`、`options`）、`venues.<id>`（传给 banexg 的选项，key 自动转驼峰；`fees` 为嵌套 map；`market_snapshot` 为回测使用的历史品种表快照，可由 `tool market-snapshot` 从品种主表导出；离线无快照时回测直接用品种主表）、`base_currency`、`env`。校验规则见 [01](01_foundation.md)「市场、场所与账户配置」。
- 账户：`accounts.<name>` 的 `venue`、`prod`/`test`（各含 `api_key` / `api_secret` / `password`）、`no_trade`、`stake_rate`、`max_stake_amt`、`max_pair` 等（凭证由 `AccountConfig.Secret(venue, env)` 按环境取）。
- 品种：`pairs`（显式品种；只决定其所属市场，不影响其他市场）、`markets.<label>.universe` 与 `run_policy[].universe`（品种池，字段见 config/universe.go `UniverseConfig`，策略的覆盖市场的）、`pairmgr`（`cron`、`offset`、`limit`、`force_filters`、`use_latest`；offset/limit 只作用于显式品种与 `pairlists`）、`pairlists`（没有其他来源的市场的默认品种池，字段见 types.go 的 `yaml` tag）、`stake_amount`、`max_stake_amt`。`universe` 校验在 `NormalizeMarkets` 中（未知键、多个 producer、`top_by`/`future.mode` 取值、`back_period` 格式、负数、`min_value`/`back_period` 缺 `top_by`）。
- 策略级：`run_policy[].filters`（同样的过滤器配置，经 `strat/engine/main.go` 调用 `GetPairFiltersWithConfig`）、`run_policy[].pairs`、`run_policy[].universe`、`run_policy[].markets`。
- 品种名解析（`catalog.Catalog.MarketSymbol`）：配置中的名字或是场所的完整品种代码，或是简写（基础币/代码），按市场 `quote`、再按 `cfg.QuoteCurrencies()` 的优先顺序在场所品种表与证券主表中展开为唯一品种；币种取自场所字段，不解析字符串。

### 外部依赖

- **banexg**：`bex.New`（返回 `banexg.Venue`）、能力接口断言（`OHLCVFetcher`、`OrderTrader`、`FundingFetcher` ...，没有全能接口）、`AllMarkets`/`CurrencyByCode`、`Market`（`Sessions`/`TimeZone`/`Limits`/`Precision`/`ContractSize`）、`MapMarket`、`PriceOnePip`、`GetCurMarkets`、`FetchOrderBook`、`FetchTickers`。
- **bntp**：`bntp.LangCode`（NTP 语言，config.NTPLangCode）。
- **orm**：`catalog.Catalog`、`orm.Instrument`、`download.EnsureCurSymbols*`、`download.FastBulkOHLCVWithSymbolState*`、`download.ApplyAdj`、`series.Store.GetSeries`；参考数据：`refdata.LoadMembershipIndex`/`MembershipIndex`、`fin.LoadFinTimelines`/`FinTimeline`/`ParseFinFieldRef`/`GetFinFingerprint`。
- **core**：`State`（SetPairs / SetPairBanUntil / BannedPairs / PairEnabled）、`SplitSymbol`、`AdjFront`、`AmtDust`、`(*State).GetOdBook` / `SetOdBook`（Runtime 的订单簿缓存，供 `fireWsSeries` 判断价格来源）、`State.Markets`（`[]MarketRef`，该 Runtime 的市场身份）。
- **stats / gonum**：`corr.CalcCorrMat`、`stats.StdDevVolatility`、`floats.Sum`。
- **pgx**：`goods/bars.go` 的 `querySeries` 使用 `pgxpool.Conn`。

## 与其他模块的交互边界

- **banexg（上游）**：banbot 只能通过 `banexg.Venue` 核心接口和能力接口访问交易所；`internal/archtest` 的 `TestBanexgConcreteTypesAreNeverAsserted` 禁止导入具体交易所包、断言 `*banexg.Exchange` 或带 `GetExg` 的接口字面量。`exg` 用 `bex.New` 创建场所；`config/markets.go` 只用 `bex.Find`/`bex.Supports` 查询注册表做配置校验，`config/credentials.go` 用 `bex.Describe` 读取场所要求的凭据字段（离线，每个场所一次）。
- **config**：exg 只读规范化后的 `config.Config`（`Markets`、`Venues`、`Accounts`、`Env`）；goods 从 `FilterContext.Config` 读取 `PairFilters`、`PairMgr`、`RunPolicy`、`QuoteCurrencies()` 等。
- **orm**：goods 通过 `Catalog` / `Instrument` 读取品种与上市日期，经 `EnsureCurSymbolsWithRuntimeConfig` 等登记品种；`exg` 的日历转换（`CalendarRefOf` 等）与 `RuleSpec` 由 `orm.NewInstrument` 调用，日历装载由 `orm.Calendars` 驱动。
- **core**：goods 写入 `core.State` 的 pairs 与 ban 状态；`marketstate/price_state.go` 经证券目录把 ticker 符号映射到品种。
- **biz / live / entry / runtime / strat**：只通过各自 `RuntimeDeps.Markets`（`entry` 用 `NewMarkets` 创建后注入）与证券目录的市场路由使用本模块；品种刷新由各 entry 调用 `RefreshPairList`。
- **data**：`data/replay/ws_loader.go` 通过 `venue.BuildArchiveURLForExchange(deps.Exchange, ...)` 构造归档 URL；`web/live/orders/wallet_download.go` 调用账户导出。

## 扩展与修改指南

### 新增交易所专有行为

1. 在 banexg 对应适配器中实现能力接口（如 `PriceSymbolParts`、`BuildClientOrderID`）。**不要**在 banbot 中按交易所名写分支（AGENTS.md 开发规约）。
2. 如需新的能力，优先使用 banexg 已有的小接口；确需本地接口时在 `exg/venue` 定义，使用 `getExchangeCapability[T]` 解包，并参照 `callClientOrderCapability` 做 recover 与空值保护；能力失败时回落到兼容实现（参照 `BuildClientOrderID`）。
3. 若新增的是精度（`Prec*`）/ 杠杆分档类语义，优先放在 banexg 内；banbot 只做通用换算。

### 新增场所

- 场所在 banexg 注册（`bex`）后即可在 `markets` 中按 id 使用；banbot 没有场所白名单。行情场所须实现 `banexg.OHLCVFetcher`，下单场所须实现 `banexg.OrderTrader`。

### 新增品种过滤器

1. 在 `goods/types.go` 增加结构体（嵌入 `BaseFilter`，字段加 `yaml` 与 `mapstructure` tag）。
2. 实现 `Filter.Apply(ctx, pairs, timeMS)`（放进 `filter_volume.go`/`filter_price.go`/`filter_stat.go`/`filter_list.go` 中合适的一类）。只处理入参切片的过滤器（如 Block、Offset、Shuffle）忽略 `ctx`；需要品种、历史数据或交易所的过滤器读 `ctx`（复用 `filterByOHLCV` 或 `ctx.querySeries`），`ctx` 为 nil 时返回 `errNoContext`。
3. 在 `types.go` 的 `init()` 中 `MustRegisterFilter`（或在外部包 `init` 中注册，见 types.go 注释示例）。
4. 如需作为 producer，实现 `Produce(deps, timeMS)`（成为 `IProducer`，可作 `pairlists` 首项或 `universe.producer`）。只做 producer 不做过滤器时，改用 `RegisterProducer(name, factory)` 注册（工厂拿到 `universe.args`），在 `universe: {producer: <name>}` 中使用。配置需要校验时实现 `ConfigValidator`。读取随时间变化的数据时以 `deps.evalTime` 得到的求值时刻为准，跨刷新复用的数据放进 `RefData`。
5. 更新 `doc/config.yml` 的 `pairlists` 段（以及 `run_policy.filters` 的示例，如适用）。
6. 注意 `AllowEmpty` 语义：未启用 cron 时为 true，缺数据的标的应按此返回。

### 删除过滤器

- 删除 `types.go` 中结构体与 `init()` 的注册，删除 `filter_*.go` 中对应实现。用户配置中残留的名称会在 `CreateFilter` 报 `unknown symbol filter`。同时检查 `doc/config.yml` 与示例配置。

### 调整 offset / limit / producer 语义

- 来源决策与优先级只在 `RefreshSelection`（select.go）一处；producer 在 producers.go，排名与过滤在 `Universe.Select`（universe.go）。

### 注意事项与易踩坑

- `exg` 没有包级交易所实例：需要交易所的函数都以 `banexg.Venue` 为参数，传入 nil 时返回错误或中性值。
- 过滤器对象每次刷新都会重新构造（`GetPairFiltersWithConfig`），不跨刷新保留状态；跨刷新复用的参考数据放在 `FilterContext.Refs`。各入口组装的 `goods.FilterContext` 不设 `Refs` 时，参考数据缓存挂在该 Runtime 的 `Catalog` 上（`Attachment`，随目录释放），同一 Runtime 的多次刷新共用；没有 `Catalog` 时只活在单次调用内。
- `MembershipFilter` 作为 producer 时，场所市场表中已不存在的成分（已退市）不会产出：刷新流程随后用场所市场表登记全部候选。
- `OffsetFilter` / `ShuffleFilter` 先复制入参再处理，不会修改调用方切片。
- 过滤器的 `AllowEmpty` 来源于 `PairMgr.Cron`（经 `GetPairFiltersWithConfig` 传入），改动定时刷新配置会改变过滤器的空数据行为。
- 测试：`exg/venue/symbol_test.go`、`exg/calendarsync/calendar_test.go`、`exg/calendarsync/calendar_sync_test.go`、`exg/rulemap/rulespec_test.go`、`goods/biz_test.go` 覆盖主要路径；`goods/membership_filter_test.go`、`goods/fin_filter_test.go` 用内存数据覆盖时点语义，`goods/fin_realdb_test.go`（`TestRealDB*`，需 `BANBOT_TEST_INTEGRATION=1` 与 `BANBOT_TEST_QDB_URL` / `BANBOT_TEST_PG_URL`）在两种后端上覆盖装载与缓存；`TradedFilter` 的读取路径没有带库测试；过滤器的 `SpreadFilter` 与 `cache_secs` 没有行为测试。

## 已知限制与设计取舍

- `FundamentalFilter` 不做币种折算：同一市场内混有不同报告币种的品种时，金额类字段（市值等）按原值比较。
- `TradedFilter` 在日历上只有一个候选品种时没有可比对象，只要该品种有成交 K 线即保留。
- `SpreadFilter` 未实现，直接放行输入；`VolumePairFilter`/`RateOfChangeFilter` 的 `cache_secs` 字段不生效（`doc/config.yml` 已注明）。
- `CorrelationFilter` 仅设置 `min` 不会生效，只有 `max`、`top_n`、`top_rate` 至少一个非 0 才会执行。
- `VolumePairFilter` 无成交量数据时返回错误（快速失败），而非空列表。
- 日历：`calendar_id` 相同即视为同一日历，前提是"同一交易所、同一套成 bar 时段的品种节假日相同"；时段未知且无上市交易所的品种各占一个日历。未声明 `CalendarSpanProvider` 的 provider 只在请求区间两端做"长空洞"防护，区间内部若把未知节假日的日期按普通工作日返回则无法识别，对这类场所 `source=provider` 不等于节假日一定正确。只返回日期的回答在取不到区间之前的交易日时，首个交易日的夜盘按"前一个工作日是交易日"推定。
- `RuleSpec`：只映射 banexg 当前值，历史上的手数、费率、保证金由 `instrument` 版本表达；最小数量、最小金额、乘数等普通数值的零仍表示未知。保证金与费用的币种只是原样带出，`rule` 按结算币计算，不做折算；场所费用组件的币种与 profile 其余组件不一致时 `Resolve` 报错。
- 归档 URL、账户导出、历史市场表（`MarketHistoryProvider`）是 banexg 的可选能力，当前没有适配器实现：`BuildArchiveURLForExchange` 恒返回 `CodeNotSupport`，除非预设 `WsSymbol.ArchiveURL`。
- banexg 的 `china` 适配器是离线规则库（品种目录、乘数/保证金/费用/时段、`CalculateFee`、杠杆档位），没有行情/下单/查询能力（`Require[...]` 返回 `CodeNotSupport`），实盘不可用（行情与交易见 `tqsdk`）；`doc/cn_markets` 描述的 CTP、主力连续合约（888/88）与拼接复权在仓库中没有实现。
- 最小下单额按 `Limits.Amount.Min * Price`（反向合约为面值）与 `Limits.Cost.Min` 的较大者计算，单位语义取决于 banexg 对 `Limits.Amount` 的归一化。
- `rule.Spec` 与 `calendar_id` 推导（`CalendarRefOf`）不迁入 banexg：`rule.Spec`、`calendar.Template` 是 banbot 类型，banexg 以中性事实（`Market` 的 Limits/Precision/Rules/FeeSpec/MarginSpec/Sessions/Calendar/ExgReal）提供，`rulemap.RuleSpec`、`CalendarRefOf` 是唯一的映射层；若在 banexg 另造一套中性结构，只会在两侧各多一层字段映射。
