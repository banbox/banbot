---
title: "exg packages"
---

The `exg` directory itself has no Go files. It consists of four sub-packages that create banexg venue sessions at task construction and organize them into markets, provide capability lookup, and turn banexg calendar and instrument facts into neutral inputs for `calendar` / `rule`. Venue-specific behavior belongs in banexg, not venue-name branches in banbot.

This page documents host/engine API. It is outside the [stable import set](../guide/strat_custom.md#sdk_imports) for strategies and its signatures may change between versions; strategy code depends only on the stable set.

| Package | Import path | Role |
| --- | --- | --- |
| `venue` | `github.com/banbox/banbot/exg/venue` | Capability access (`Capability[T]`), package-level entry points for optional capabilities (precision, symbols, order ids, archives) |
| `market` | `github.com/banbox/banbot/exg/market` | `Markets` / `MarketCtx` / `Venue`: creates and owns the venue sessions of the configured `markets` |
| `calendarsync` | `github.com/banbox/banbot/exg/calendarsync` | Fetching, persistence interface and on-demand top-up of venue trading calendars |
| `rulemap` | `github.com/banbox/banbot/exg/rulemap` | Converts banexg instrument facts into `rule.Spec` |

The dependency direction is `venue <- market`; `calendarsync` and `rulemap` face `calendar` and `rule` respectively.

## market: markets and venue sessions

The markets of a runtime come from the root `markets` configuration. `NewMarkets(cfg *config.Config, opts MarketOptions) (*Markets, *errs.Error)` reads the normalized configuration (`config.Config.NormalizeMarkets`), creates a `MarketCtx` per market and reuses sessions by (venue id, parameters, environment); the returned `*Markets` owns those sessions and `Close()` releases them. The package has no default session or package-level session pool.

| Type | Description |
| --- | --- |
| `MarketOptions` | `Env` (`core.RunEnv*`, selects credentials and the test network), `RealAccounts` (true binds every tradable account under its own name; otherwise the accounts of a venue collapse into one paper account named `config.DefAcc`), `NetDisable`, `TradeOnly` (opens only the trading venue and uses it as the data venue too; a market without a broker is an error), `New` (session factory, nil uses `bex.New`) |
| `Markets` | The markets sorted by label. `Get(label)`, `List()`, `Labels()`, `Len()`, `First()`, `Select(labels...)`, `Sole(operation)` (the only market, otherwise an error), `Pick(operation, label, selector)` (same as `Sole` when label is empty), `OnVenue(id)`, `TradeMarkets(id)`, `AccountMarkets(account)`, `AccountExchange(account)`, `Venues()` / `DataVenues()` / `TradeVenues()`, `Refs() []core.MarketRef`, `AddMarket`, `Rebind(old, exchange)` (returns a copy with a session replaced by a wrapper; the copy does not own sessions), `Close()` |
| `MarketCtx` | One market: `Label`, `Profile` (rule profile), `Type` (venue market type, empty = venue default), `Assets`/`Kinds`/`Quotes`/`Settles` (instrument filters, empty = unrestricted), `Data *Venue` (quotes and reference data), `Trade *Venue` (orders and account, nil = no broker), `Accounts` (accounts trading this market) |
| `Venue` | One adapter session: `ID` (banexg venue id), `Key` (session identity), `Type` (market type of the session); `Exchange()` returns a `banexg.Venue` (the core interface: identity, market/currency catalogue, precision and fees, record/replay, close). A market that reads quotes and the market that trades on it share one `*Venue` |

`MarketCtx` methods: `DataExchange()` returns the data venue; `TradeExchange()` returns the trading venue, or a not-supported error when there is no broker; `PaperExchange()` returns the venue whose instrument rules simulated fills use (the broker if present, else the data venue); `CanTrade()`, `TradedBy(account)`, `DataVenueID()` / `TradeVenueID()`; `Accepts(asset, kind, quote, settle)` applies the instrument filters; `Params(params)` returns a copy of request parameters carrying the market type; `Calendars()` / `AddCalendar(id)` read and write the calendar ids the market uses; `SetRulePatches(class, symbols)` / `RulePatches(symbol)` read and write the market's own rule patches.

`Markets.AccountExchange(account)` returns the trading venue of an account; an account that trades several venues or none has no unique venue and returns an error. From an instrument to its market goes through the catalog: sid -> `orm.Instrument` -> `Catalog.MarketOf(ins)`.

```go
markets, err := market.NewMarkets(cfg, market.MarketOptions{Env: cfg.Env})
if err != nil { return err }
defer markets.Close()
mk := markets.Get("crypto")
exchange := mk.DataExchange()
```

Several market types of one venue (for example perp and spot) are written as separate markets. Venue proxies read `venues.<venue id>.proxy` (or the market's `options.proxy`); see the [configuration guide](../guide/configuration.md) for the keys.

`MarketsOf(exchanges ...banexg.Venue) *Markets` builds a set from sessions the caller already has (one market per session, labelled `<venue id>_<market type>`) for single-venue tools and tests; closing that set does not close the sessions. `MarketTypeOf(kind string, inverse bool) string` maps an instrument's contract form to a banexg market type (spot / linear / inverse / option), only for the boundary where an instrument is compared with a banexg session or market.

## venue: capability lookup and optional capabilities

A session holds the core `banexg.Venue` interface; ordering, queries and streams are small interfaces an adapter implements only when it really can (`OHLCVFetcher`, `OrderTrader`, `BalanceFetcher`, `PositionFetcher`, `FundingFetcher`, `OrderBookWatcher` ...), asserted when needed: there is no full-method-set interface and no forwarding wrapper. To look through wrappers (a sender fence or anything with `UnderlyingVenue() banexg.Venue`) use:

- `Capability[T any](exchange) (T, bool)`: resolves a capability of the adapter behind the wrapper
- `Require[T any](exchange) (T, *errs.Error)`: same, with a not-supported error when missing
- `Supports[T any](exchange) bool`
- `Underlying(exchange any) any`: the adapter behind a wrapper
- `NotSupported(exchange, what) *errs.Error` / `IsNotSupported(err) bool`
- `VenueID(exchange) string`: the venue id behind a session; `InitLeverageBrackets` installs the adapter's default leverage brackets. The market and currency catalogue is `Venue.AllMarkets()` and `Venue.CurrencyByCode(code)`; last prices come from `FetchLastPrices(exchange, symbols, params) ([]*banexg.LastPrice, *errs.Error)` (the adapter's `LastPriceFetcher`, else its tickers; the capability is resolved through wrappers, and for an unwrapped session it equals `banexg.LastPrices`)

Do not place orders around the strategy order manager; strategy state and the real account could disagree.

**Precision, symbols and order ids**: price and amount precision use the session's own `PrecPrice` / `PrecAmount`, which only round and do not guarantee balance, minimum notional or fills. `OrderFee(exchange, symbol, orderType, side, filled, price)` computes the fee of a filled order through the unified interface. `ResolveRuntimePriceSymbol(exchange, pair)` returns `([4]string, *errs.Error)` (base/quote/settle/identifier): it prefers the adapter's `PriceSymbolCapability` and falls back to generic separator parsing. `BuildClientOrderID(exchange, exchangeName, namespace, orderID, clientID, randomize)` prefers the adapter's `ClientOrderCapability` and falls back to the generic `namespace_orderID_clientID` layout. The capabilities themselves come from `GetPriceSymbolCapability(exchange)`, `GetClientOrderCapability(exchange)`, `GetAccountDownloadCapability(exchange)` and `GetArchiveURLCapability(exchange)`; `NewPriceSymbolParserWithError(exgName, exchange)` returns a symbol parser that reports errors and `ValidatePriceSymbolParser(parser, pairs...)` checks it.

**Account exports and archives**: `StartAccountDownload` / `GetAccountDownload` and `BuildArchiveURLForExchange(exchange, market, dataType, rawSymbol, date)` return a not-supported error when the adapter lacks the capability. `FetchAccountAccess(exchange, params)` reports credential permissions. `banexg.AccountDownloadCapability`, `banexg.ArchiveURLCapability` and `banexg.MarketHistoryProvider` (`FetchMarketHistory`, returning `banexg.MarketVersion` entries ascending by `FromMS`) are optional adapter capabilities defined by banexg.

**Archive and derivatives data**: adapters may implement the following capabilities; the package-level functions take `ctx, exchange` first (`FetchOHLCVArchive` has no package-level function: callers assert `banexg.OHLCVArchiveFetcher` and call it). The second return value `bool` tells whether the adapter supports it: `false` with a nil error means unsupported and the caller should fall back to an ordinary REST fetch.

- `FetchOHLCVArchive(ctx, symbol, timeframe, startMS, endMS) ([]*banexg.Kline, bool, *errs.Error)`
- `FetchPriceOHLCVArchive(ctx, exchange, priceType, symbol, timeframe, startMS, endMS)`: `priceType` is `mark`/`index`/`premiumIndex`
- `FetchFundingRateArchive(ctx, exchange, symbol, startMS, endMS)`
- `FetchDerivativesMetrics(ctx, exchange, symbol, timeframe, startMS, endMS, limit, params)`

```go
kl, ok, err := venue.FetchPriceOHLCVArchive(ctx, exchange, "mark", "BTC/USDT:USDT", "1h", startMS, endMS)
if err != nil { return err }
if !ok { /* unsupported by the adapter: fall back to an ordinary fetch */ }
```

## calendarsync: trading calendar sync

Bar alignment comes from the instrument's trading calendar: `Align` / `BarEnd` / `Next` of `orm.Instrument.Calendar().Bind(tfMS)` (see the `calendar` package). This package obtains calendars from venues and stores them:

- `CalendarRefOf(info *banexg.ExgInfo, market *banexg.Market) (CalendarRef, error)`: which calendar a market uses (`ID`, `TZ`, `Sessions`, `Template`, `Exchange`, ...); always-open markets get `calendar.FullDayID`. `CalendarID(info, market)` returns only the id
- `CalendarStore`: the persistence interface (`GetCalendarCoverage`, `ListCalendarCoverage`, `GetCalendarDays`, `SaveCalendar`); the database implementation is `orm/calendarstore.CalendarStore`
- `CalendarCoverage{ID, TZ, From, To, Source, Template, UpdatedMS}`: the date range (YYYYMMDD, inclusive) a stored calendar covers completely; `Source` is `CalendarSourceProvider` (dated days with holidays from the venue's `banexg.CalendarProvider`) or `CalendarSourceTemplate` (session templates expanded over weekdays; holidays unknown)
- `CalendarSyncer{Store, MaxClosedDays}`: `Sync(ctx, venue, markets, from, to)` fetches only the dates the stored coverage lacks and returns `*calendar.Calendar` by calendar id
- `NewCalendarLoader(store, registry) *CalendarLoader`: one per runtime; `Ensure(ctx, venue, markets, startMS, endMS)` makes the registry hold calendars covering `[startMS, endMS)` and returns the calendar id of each instrument; coverage is widened to whole years (`CalendarYears`)
- Helpers: `LoadCalendar`, `BuildCalendar`, `MergeCalendarCoverage`, `WidenCalendar`, `CalendarDays`, `CalendarTemplates`, `CalendarTemplateJSON`, `CalendarTemplateSpec`, `EncodeCalendarSessions` / `DecodeCalendarSessions`

## rulemap: rule adaptation

`RuleSpec(venueID string, market *banexg.Market) (rule.Spec, error)` turns the instrument facts banexg reports (asset class, contract form, multiplier, tick, amount step, lot size, T+N, price limits, fees and margin, ...) into the neutral input the `rule` package resolves rule sets from; facts banexg does not report stay zero and the rule profile fills them. `RuleScope(venueID, market) string` returns the scope of an instrument's identity and rules: the ISO 10383 MIC of the listing exchange, or the venue id for instruments without one (OTC, crypto).

See [Runtime API](runtime.md), [live trading](../guide/live_trading.md) and the [factor API](factor.md).
