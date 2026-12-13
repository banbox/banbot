# exg Package

exg creates banexg venue sessions at task construction, organizes them into markets, and provides generic capability lookup plus the calendar and rule adapters. Venue-specific behavior belongs in banexg, not venue-name branches in banbot.

## Markets and venue sessions

A runtime's markets come from root `markets`. `NewMarkets(cfg *config.Config, opts MarketOptions) (*Markets, *errs.Error)` reads the normalized configuration (`config.Config.NormalizeMarkets`), creates a `MarketCtx` per market and reuses one session per (venue id, options, environment); the returned `*Markets` owns those sessions and `Close()` releases them. The exg package has no default session and no package-level session pool; every other function takes `exchange banexg.BanExchange` explicitly.

| Type | Description |
| --- | --- |
| `MarketOptions` | `Env` (`core.RunEnv*`, selects credentials and the test network), `RealAccounts` (true binds every tradable account under its own name; otherwise the accounts of a venue collapse into one paper account named `config.DefAcc`), `NetDisable`, `TradeOnly` (opens only the trading venue and uses it as the data venue too; a market without a broker is an error), `New` (session factory, nil uses `bex.New`) |
| `Markets` | The markets of one runtime, in label order. `Get(label)`, `List()`, `Labels()`, `Len()`, `First()`, `Select(labels...)`, `Sole(operation)` (the only market, or an error when there are several), `OnVenue(id)`, `TradeMarkets(id)`, `AccountMarkets(account)`, `AccountExchange(account)`, `Venues()` / `DataVenues()` / `TradeVenues()`, `Refs() []core.MarketRef`, `Close()` |
| `MarketCtx` | One market: `Label`, `Profile` (rule profile), `Type` (venue market type, empty for the venue default), `Assets`/`Kinds`/`Quotes`/`Settles` (instrument filter, empty for no restriction), `Data *Venue` (market and reference data), `Trade *Venue` (orders and account state, nil when there is no broker), `Accounts` (names of the accounts that trade the market) |
| `Venue` | One adapter session: `ID` (banexg venue id), `Key` (session identity), `Type` (the session's market type); `Exchange()` returns the `banexg.BanExchange`. A market that reads data from a venue and one that trades on it share the same `*Venue` |

`MarketCtx` methods: `DataExchange()` returns the data venue; `TradeExchange()` returns the trading venue, or a not-supported error when there is no broker; `PaperExchange()` returns the venue whose instrument rules a simulated fill uses (the broker when there is one, else the data venue); `CanTrade()`, `TradedBy(account)`, `DataVenueID()` / `TradeVenueID()`; `Accepts(asset, kind, quote, settle)` applies the instrument filter; `Params(params)` returns a copy of the request parameters carrying the market type; `Calendars()` returns the calendar ids the market uses.

`Markets.AccountExchange(account)` returns the trading venue of an account; an account that trades several venues or none has no single venue and yields an error. An instrument reaches its market through the catalog: sid -> `orm.Instrument` -> `Catalog.MarketOf(ins)`.

```go
markets, err := exg.NewMarkets(cfg, exg.MarketOptions{Env: cfg.Env})
if err != nil { return err }
defer markets.Close()
market := markets.Get("crypto")
exchange := market.DataExchange()
```

Several market types of one venue (for example perpetual and spot) are written as one market each. When `markets.<label>.kind` names only `perp` or only `future`, the session is restricted to that contract type as well. The venue proxy is read from `venues.<venue id>.proxy` (or the market's `options.proxy`): a URL, `no`, or empty; when empty the system proxy is probed (once per process) and otherwise `no` is used, and the value is always passed explicitly when the session is created. See the [configuration guide](../guide/configuration.md) for the keys.

`MarketsOf(exchanges ...banexg.BanExchange) *Markets` builds a market set over sessions the caller already owns (one market per session, labelled `<venue id>_<market type>`), for single-venue tools and tests; closing the set does not close the sessions. `MarketTypeOf(kind string, inverse bool) string` maps an instrument's contract form to the banexg market type (spot / linear / inverse / option).

## Capability lookup

`BotExchange` and `VenueExchange` are forwarding wrappers: they carry the whole `banexg.BanExchange` method set, and a method whose capability is missing returns a not-supported error (`errs.CodeNotSupport`). Carrying a method is not having the capability; ask with:

- `Capability[T any](exchange) (T, bool)`: resolves a capability of the adapter behind the wrappers
- `Require[T any](exchange) (T, *errs.Error)`: the same, with a not-supported error when it is missing
- `Supports[T any](exchange) bool`
- `Underlying(exchange any) any`: the adapter behind the wrappers; `AsBanExchange(venue banexg.Venue) banexg.BanExchange` presents any `banexg.Venue` as a `BanExchange`
- `NotSupported(exchange, what) *errs.Error` / `IsNotSupported(err) bool`
- `VenueID(exchange) string`: the id of the venue behind the session

Direct orders bypassing the strategy order manager can leave strategy state inconsistent with the real account.

## Precision, symbols and order ids

`PrecCost(exchange, symbol, cost)` returns a value and `*errs.Error`; price and amount precision use the session's own `PrecPrice(market, v)` / `PrecAmount(market, v)`. Precision helpers only round values; they do not guarantee funds, minimum order size or a fill. `OrderFee(exchange, symbol, orderType, side, filled, price)` calculates the fee of a filled order through the normalized interface.

`ResolveRuntimePriceSymbol(exchange, pair)` returns `([4]string, *errs.Error)` (base/quote/settle/identifier): the adapter's `PriceSymbolCapability` first, else generic delimiter parsing. `ResolvePriceSymbol` looks the pair up in `MapMarket` metadata when the adapter has no such capability. `BuildClientOrderID(exchange, exchangeName, namespace, orderID, clientID, randomize)` prefers the adapter's `ClientOrderCapability` and otherwise uses the generic `namespace_orderID_clientID` layout.

Account export (`StartAccountDownload` / `GetAccountDownload`) and archive URLs (`BuildArchiveURLForExchange(exchange, market, dataType, rawSymbol, date)`) return a not-supported error when the adapter lacks the capability. `FetchAccountAccess(exchange, params)` reports what the credentials may do; an adapter without that capability yields a report derived from the balance payload only instead of an error. `PutOrderRes` is used only to decode existing live dump files.

## Trading calendars

Bar alignment comes from the instrument's trading calendar: `Align` / `BarEnd` / `Next` of `orm.Instrument.Calendar().Bind(tfMS)`. exg obtains calendars from venues and stores them:

- `CalendarRefOf(info *banexg.ExgInfo, market *banexg.Market) (CalendarRef, error)`: which calendar a market uses (`ID`, `TZ`, `Sessions`, `Exchange`, `ExchangeWide` and more); a market that is always open uses `calendar.FullDayID`. `CalendarID(info, market)` returns only the id
- `CalendarStore`: the calendar persistence interface (`GetCalendarCoverage`, `ListCalendarCoverage`, `GetCalendarDays`, `SaveCalendar`); `calendarstore.CalendarStore` is the database implementation
- `CalendarCoverage{ID, TZ, From, To, Source, Template, UpdatedMS}`: the inclusive date range (YYYYMMDD) a stored calendar is complete for; `Source` is `CalendarSourceProvider` (dated days with holidays from the venue's `banexg.CalendarProvider`) or `CalendarSourceTemplate` (session templates expanded over weekdays, holidays unknown)
- `CalendarSyncer{Store, MaxClosedDays}`: `Sync(ctx, venue, markets, from, to)` obtains only the dates the stored coverage lacks and returns `*calendar.Calendar` values by calendar id
- `NewCalendarLoader(store, registry) *CalendarLoader`: one per runtime; `Ensure(ctx, venue, markets, startMS, endMS)` makes the registry hold calendars covering `[startMS, endMS)` and returns the calendar id of each symbol; coverage is extended in whole years

## Rule adapter

`RuleSpec(venueID string, market *banexg.Market) (rule.Spec, error)` turns the instrument facts banexg reports (asset class, contract form, multiplier, tick, quantity step, board lot, T+N, price limits, fee rates, margin and more) into the neutral input the rule package resolves a rule set from; a fact banexg does not report stays at its zero value and is supplied by the rule profile. `RuleScope(venueID, market) string` returns the scope an instrument's identity and rules are keyed by: the ISO 10383 MIC of the listing exchange, or the venue id for instruments without a listing exchange (OTC, crypto).

## Archive and derivatives data

Adapters may implement the following optional capabilities. `BotExchange` exposes methods of the same names; except for `FetchOHLCVArchive`, which exists only as a method, each also has a package-level function taking `exchange banexg.BanExchange` as the first argument. The `bool` result says whether the adapter supports the capability: `false` with a nil error means unsupported, and the caller should fall back to a normal REST fetch.

- `FetchOHLCVArchive(ctx, symbol, timeframe string, startMS, endMS int64) ([]*banexg.Kline, bool, *errs.Error)`
- `FetchPriceOHLCVArchive(ctx, priceType, symbol, timeframe string, startMS, endMS int64) ([]*banexg.Kline, bool, *errs.Error)`: `priceType` is `mark`/`index`/`premiumIndex`
- `FetchFundingRateArchive(ctx, symbol string, startMS, endMS int64) ([]*banexg.FundingRate, bool, *errs.Error)`
- `FetchDerivativesMetricsArchive(ctx, symbol, timeframe string, startMS, endMS int64) ([]*banexg.DerivativesMetric, bool, *errs.Error)`
- `FetchDerivativesMetrics(ctx, symbol, timeframe string, startMS, endMS int64, limit int, params map[string]interface{}) ([]*banexg.DerivativesMetric, bool, *errs.Error)`

```go
kl, ok, err := exg.FetchPriceOHLCVArchive(ctx, exchange, "mark", "BTC/USDT:USDT", "1h", startMS, endMS)
if err != nil { return err }
if !ok { /* adapter does not support it: fall back to a normal fetch */ }
```

See [Runtime API](runtime.md), [live trading](../guide/live_trading.md) and [factor API](factor.md).
