package exg

import (
	"context"
	"reflect"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type BotExchange struct {
	banexg.BanExchange
}

// UnderlyingExchange exposes SDK-owned optional capabilities to integrations.
func (e *BotExchange) UnderlyingExchange() banexg.BanExchange { return e.BanExchange }

// FetchLastPrices keeps the adapter's cheaper last price source reachable through the wrapper; adapters
// without one are served from tickers by banexg.LastPrices.
func (e *BotExchange) FetchLastPrices(symbols []string, params map[string]interface{}) ([]*banexg.LastPrice, *errs.Error) {
	if capability, ok := Underlying(e.BanExchange).(banexg.LastPriceFetcher); ok {
		return capability.FetchLastPrices(symbols, params)
	}
	if _, ok := Underlying(e.BanExchange).(banexg.TickerFetcher); !ok {
		return nil, NotSupported(e.BanExchange, "FetchLastPrices")
	}
	return banexg.LastPrices(e.BanExchange, symbols, params)
}

// PutOrderRes is the record of one CreateOrder call as written to live dumps.
// Nothing produces it any more; the type stays registered with gob so dumps
// recorded by earlier versions still decode.
type PutOrderRes struct {
	Symbol    string
	OrderType string
	Side      string
	Amount    float64
	Price     float64
	Params    map[string]interface{}
	Order     *banexg.Order
	Err       *errs.Error
}

// unwrapOnce returns the object one wrapper level below exchange, nil when exchange is not a wrapper.
func unwrapOnce(exchange any) any {
	switch wrapper := exchange.(type) {
	case interface{ UnderlyingExchange() banexg.BanExchange }:
		if inner := wrapper.UnderlyingExchange(); inner != nil {
			return inner
		}
	case interface{ UnderlyingVenue() banexg.Venue }:
		if inner := wrapper.UnderlyingVenue(); inner != nil {
			return inner
		}
	}
	return nil
}

// Underlying returns the adapter behind the local wrappers (BotExchange, VenueExchange and any wrapper that
// exposes UnderlyingExchange / UnderlyingVenue). Capability checks are made against it: the wrappers carry the
// whole BanExchange method set, so asserting an interface on a wrapper proves nothing.
func Underlying(exchange any) any {
	for depth := 0; depth < 8 && exchange != nil; depth++ {
		inner := unwrapOnce(exchange)
		if inner == nil {
			break
		}
		exchange = inner
	}
	return exchange
}

// Capability resolves a capability of the adapter behind exchange. It is honest: a wrapper that merely carries
// the method (and would answer "not supported") does not count.
func Capability[T any](exchange banexg.BanExchange) (T, bool) {
	return getExchangeCapability[T](exchange)
}

// Supports reports whether the adapter behind exchange has capability T.
func Supports[T any](exchange banexg.BanExchange) bool {
	_, ok := getExchangeCapability[T](exchange)
	return ok
}

// Require is Capability with a typed "not supported by venue" error (errs.CodeNotSupport) for the callers that
// cannot continue without it.
func Require[T any](exchange banexg.BanExchange) (T, *errs.Error) {
	capability, ok := getExchangeCapability[T](exchange)
	if !ok {
		var zero T
		return zero, NotSupported(exchange, reflect.TypeFor[T]().Name())
	}
	return capability, nil
}

// NotSupported builds the error of a capability or feature the venue behind exchange does not have.
func NotSupported(exchange banexg.BanExchange, what string) *errs.Error {
	return errs.NewMsg(errs.CodeNotSupport, "%s is not supported by venue %s", what, VenueID(exchange))
}

// IsNotSupported reports whether err says that a venue lacks a capability.
func IsNotSupported(err *errs.Error) bool {
	return err != nil && err.Code == errs.CodeNotSupport
}

// VenueID is the id of the venue behind exchange, "" when it is nil or carries no metadata.
func VenueID(exchange banexg.BanExchange) (id string) {
	if exchange == nil {
		return ""
	}
	defer func() {
		if recover() != nil {
			id = ""
		}
	}()
	if info := exchange.Info(); info != nil {
		return info.ID
	}
	return ""
}

// getExchangeCapability decides on the innermost adapter and answers with the outermost object that carries T,
// so a wrapper that intercepts a capability (a sender fence, a recorder) stays in the call path.
func getExchangeCapability[T any](exchange banexg.BanExchange) (T, bool) {
	var zero T
	if exchange == nil {
		return zero, false
	}
	inner := Underlying(exchange)
	if _, ok := inner.(T); !ok {
		// BotExchange derives last prices from tickers when the adapter has no cheaper source.
		if reflect.TypeFor[T]() == reflect.TypeFor[banexg.LastPriceFetcher]() {
			if wrapper, isBot := exchange.(*BotExchange); isBot && wrapper != nil {
				if _, hasTickers := inner.(banexg.TickerFetcher); hasTickers {
					capability, ok := any(wrapper).(T)
					return capability, ok
				}
			}
		}
		return zero, false
	}
	for current := any(exchange); current != nil; current = unwrapOnce(current) {
		if capability, ok := current.(T); ok {
			return capability, true
		}
	}
	return zero, false
}

func (e *BotExchange) FetchOHLCVArchive(ctx context.Context, symbol, timeframe string, startMS, endMS int64) (
	[]*banexg.Kline, bool, *errs.Error) {
	fetcher, ok := e.BanExchange.(banexg.OHLCVArchiveFetcher)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchOHLCVArchive(ctx, symbol, timeframe, startMS, endMS)
}

func (e *BotExchange) FetchPriceOHLCVArchive(ctx context.Context, priceType, symbol, timeframe string, startMS, endMS int64) (
	[]*banexg.Kline, bool, *errs.Error) {
	fetcher, ok := e.BanExchange.(banexg.PriceOHLCVArchiveFetcher)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchPriceOHLCVArchive(ctx, priceType, symbol, timeframe, startMS, endMS)
}

// FetchPriceOHLCVArchive invokes the optional archive capability when the
// underlying exchange adapter supports immutable mark/index/premiumIndex files.
func FetchPriceOHLCVArchive(ctx context.Context, exchange banexg.BanExchange, priceType, symbol, timeframe string, startMS, endMS int64) (
	[]*banexg.Kline, bool, *errs.Error) {
	fetcher, ok := getExchangeCapability[banexg.PriceOHLCVArchiveFetcher](exchange)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchPriceOHLCVArchive(ctx, priceType, symbol, timeframe, startMS, endMS)
}

func (e *BotExchange) FetchFundingRateArchive(ctx context.Context, symbol string, startMS, endMS int64) (
	[]*banexg.FundingRate, bool, *errs.Error) {
	fetcher, ok := e.BanExchange.(banexg.FundingRateArchiveFetcher)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchFundingRateArchive(ctx, symbol, startMS, endMS)
}

// FetchFundingRateArchive invokes the optional archive capability when the
// underlying exchange adapter supports immutable historical funding files.
func FetchFundingRateArchive(ctx context.Context, exchange banexg.BanExchange, symbol string, startMS, endMS int64) (
	[]*banexg.FundingRate, bool, *errs.Error) {
	fetcher, ok := getExchangeCapability[banexg.FundingRateArchiveFetcher](exchange)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchFundingRateArchive(ctx, symbol, startMS, endMS)
}

func (e *BotExchange) FetchDerivativesMetricsArchive(ctx context.Context, symbol, timeframe string, startMS, endMS int64) (
	[]*banexg.DerivativesMetric, bool, *errs.Error) {
	fetcher, ok := e.BanExchange.(banexg.DerivativesMetricsArchiveFetcher)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchDerivativesMetricsArchive(ctx, symbol, timeframe, startMS, endMS)
}

// FetchDerivativesMetricsArchive invokes the optional archive capability when
// the underlying exchange adapter supports historical derivatives metrics files.
func FetchDerivativesMetricsArchive(ctx context.Context, exchange banexg.BanExchange, symbol, timeframe string, startMS, endMS int64) (
	[]*banexg.DerivativesMetric, bool, *errs.Error) {
	fetcher, ok := getExchangeCapability[banexg.DerivativesMetricsArchiveFetcher](exchange)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchDerivativesMetricsArchive(ctx, symbol, timeframe, startMS, endMS)
}

func (e *BotExchange) FetchDerivativesMetrics(ctx context.Context, symbol, timeframe string, startMS, endMS int64, limit int, params map[string]interface{}) (
	[]*banexg.DerivativesMetric, bool, *errs.Error) {
	fetcher, ok := e.BanExchange.(banexg.DerivativesMetricsFetcher)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchDerivativesMetrics(ctx, symbol, timeframe, startMS, endMS, limit, params)
}

// FetchDerivativesMetrics invokes the optional derivatives metrics capability
// (combining historical archives and recent REST endpoints when supported).
func FetchDerivativesMetrics(ctx context.Context, exchange banexg.BanExchange, symbol, timeframe string, startMS, endMS int64, limit int, params map[string]interface{}) (
	[]*banexg.DerivativesMetric, bool, *errs.Error) {
	fetcher, ok := getExchangeCapability[banexg.DerivativesMetricsFetcher](exchange)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchDerivativesMetrics(ctx, symbol, timeframe, startMS, endMS, limit, params)
}

// GetMarketStore returns the adapter-owned market catalog (every market type, with its locks) of a venue, or nil
// when the venue is not backed by a banexg base Exchange.
func GetMarketStore(exchange banexg.Venue) *banexg.MarketStore {
	if exchange == nil {
		return nil
	}
	base := exchange.GetExg()
	if base == nil {
		return nil
	}
	return &base.MarketStore
}

// AllMarkets returns the loaded markets of every market type of a venue. The map is owned by the adapter:
// treat it as read-only.
func AllMarkets(exchange banexg.Venue) banexg.MarketMap {
	store := GetMarketStore(exchange)
	if store == nil {
		return nil
	}
	store.MarketsLock.Lock()
	defer store.MarketsLock.Unlock()
	return store.Markets
}

// leverageBracketInitializer is implemented by adapters that can install default leverage brackets without
// querying the account.
type leverageBracketInitializer interface {
	InitLeverageBrackets() *errs.Error
}

// InitLeverageBrackets installs the adapter's default leverage brackets; adapters without defaults are a no-op.
func InitLeverageBrackets(exchange banexg.BanExchange) *errs.Error {
	if capability, ok := getExchangeCapability[leverageBracketInitializer](exchange); ok {
		return capability.InitLeverageBrackets()
	}
	return nil
}

// FetchAccountAccess reports what the credentials may do. Adapters without the optional capability yield an
// report derived from the balance payload only (usually nothing known) instead of an error.
func FetchAccountAccess(exchange banexg.BanExchange, params map[string]interface{}) (*banexg.AccountAccess, *errs.Error) {
	if capability, ok := getExchangeCapability[banexg.AccountAccessFetcher](exchange); ok {
		return capability.FetchAccountAccess(params)
	}
	res := &banexg.AccountAccess{}
	if balances, ok := params[banexg.ParamBalance].(*banexg.Balances); ok && balances != nil {
		banexg.FillAccountAccessFromInfo(res, balances.Info)
	}
	return res, nil
}

// CurrencyByCode returns the loaded currency metadata of a venue by unified code, or nil when unknown.
func CurrencyByCode(exchange banexg.Venue, code string) *banexg.Currency {
	store := GetMarketStore(exchange)
	if store == nil {
		return nil
	}
	store.CurrByCodeLock.Lock()
	defer store.CurrByCodeLock.Unlock()
	return store.CurrenciesByCode[code]
}
