package venue

import (
	"context"
	"reflect"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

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

// unwrapOnce returns the venue one wrapper level below v, nil when v is not a wrapper. A wrapper that
// intercepts calls (a sender fence, a recorder) exposes the venue it wraps through UnderlyingVenue.
func unwrapOnce(v any) any {
	if wrapper, ok := v.(interface{ UnderlyingVenue() banexg.Venue }); ok {
		if inner := wrapper.UnderlyingVenue(); inner != nil {
			return inner
		}
	}
	return nil
}

// Underlying returns the adapter behind the wrappers that expose UnderlyingVenue. Capability checks are made
// against it: a wrapper embedding banexg.Venue carries only the core methods, and one that forwards a capability
// it does not have would prove nothing.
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
func Capability[T any](exchange banexg.Venue) (T, bool) {
	return getExchangeCapability[T](exchange)
}

// Supports reports whether the adapter behind exchange has capability T.
func Supports[T any](exchange banexg.Venue) bool {
	_, ok := getExchangeCapability[T](exchange)
	return ok
}

// Require is Capability with a typed "not supported by venue" error (errs.CodeNotSupport) for the callers that
// cannot continue without it.
func Require[T any](exchange banexg.Venue) (T, *errs.Error) {
	capability, ok := getExchangeCapability[T](exchange)
	if !ok {
		var zero T
		return zero, NotSupported(exchange, reflect.TypeFor[T]().Name())
	}
	return capability, nil
}

// NotSupported builds the error of a capability or feature the venue behind exchange does not have.
func NotSupported(exchange banexg.Venue, what string) *errs.Error {
	return errs.NewMsg(errs.CodeNotSupport, "%s is not supported by venue %s", what, VenueID(exchange))
}

// IsNotSupported reports whether err says that a venue lacks a capability.
func IsNotSupported(err *errs.Error) bool {
	return err != nil && err.Code == errs.CodeNotSupport
}

// VenueID is the id of the venue behind exchange, "" when it is nil or carries no metadata.
func VenueID(exchange banexg.Venue) (id string) {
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
func getExchangeCapability[T any](exchange banexg.Venue) (T, bool) {
	var zero T
	if exchange == nil {
		return zero, false
	}
	inner := Underlying(exchange)
	if _, ok := inner.(T); !ok {
		return zero, false
	}
	for current := any(exchange); current != nil; current = unwrapOnce(current) {
		if capability, ok := current.(T); ok {
			return capability, true
		}
	}
	return zero, false
}

// FetchPriceOHLCVArchive invokes the optional archive capability when the
// underlying exchange adapter supports immutable mark/index/premiumIndex files.
func FetchPriceOHLCVArchive(ctx context.Context, exchange banexg.Venue, priceType, symbol, timeframe string, startMS, endMS int64) (
	[]*banexg.Kline, bool, *errs.Error) {
	fetcher, ok := getExchangeCapability[banexg.PriceOHLCVArchiveFetcher](exchange)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchPriceOHLCVArchive(ctx, priceType, symbol, timeframe, startMS, endMS)
}

// FetchFundingRateArchive invokes the optional archive capability when the
// underlying exchange adapter supports immutable historical funding files.
func FetchFundingRateArchive(ctx context.Context, exchange banexg.Venue, symbol string, startMS, endMS int64) (
	[]*banexg.FundingRate, bool, *errs.Error) {
	fetcher, ok := getExchangeCapability[banexg.FundingRateArchiveFetcher](exchange)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchFundingRateArchive(ctx, symbol, startMS, endMS)
}

// FetchDerivativesMetricsArchive invokes the optional archive capability when
// the underlying exchange adapter supports historical derivatives metrics files.
func FetchDerivativesMetricsArchive(ctx context.Context, exchange banexg.Venue, symbol, timeframe string, startMS, endMS int64) (
	[]*banexg.DerivativesMetric, bool, *errs.Error) {
	fetcher, ok := getExchangeCapability[banexg.DerivativesMetricsArchiveFetcher](exchange)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchDerivativesMetricsArchive(ctx, symbol, timeframe, startMS, endMS)
}

// FetchDerivativesMetrics invokes the optional derivatives metrics capability
// (combining historical archives and recent REST endpoints when supported).
func FetchDerivativesMetrics(ctx context.Context, exchange banexg.Venue, symbol, timeframe string, startMS, endMS int64, limit int, params map[string]interface{}) (
	[]*banexg.DerivativesMetric, bool, *errs.Error) {
	fetcher, ok := getExchangeCapability[banexg.DerivativesMetricsFetcher](exchange)
	if !ok {
		return nil, false, nil
	}
	return fetcher.FetchDerivativesMetrics(ctx, symbol, timeframe, startMS, endMS, limit, params)
}

// FetchLastPrices serves last prices from the adapter's LastPriceFetcher, else from its tickers. The capability is
// resolved through the wrappers (banexg.LastPrices asserts on the object it is given, which a wrapper carrying
// only the core methods fails).
func FetchLastPrices(exchange banexg.Venue, symbols []string, params map[string]interface{}) ([]*banexg.LastPrice, *errs.Error) {
	if fetcher, ok := getExchangeCapability[banexg.LastPriceFetcher](exchange); ok {
		return fetcher.FetchLastPrices(symbols, params)
	}
	tickers, err := Require[banexg.TickerFetcher](exchange)
	if err != nil {
		return nil, err
	}
	rows, err := tickers.FetchTickers(symbols, params)
	if err != nil {
		return nil, err
	}
	return banexg.TickersToLastPrices(rows, nil), nil
}

// InitLeverageBrackets installs the adapter's default leverage brackets; adapters without defaults are a no-op.
func InitLeverageBrackets(exchange banexg.Venue) *errs.Error {
	if capability, ok := getExchangeCapability[banexg.LeverageBracketsIniter](exchange); ok {
		return capability.InitLeverageBrackets()
	}
	return nil
}

// FetchAccountAccess reports what the credentials may do. Adapters without the optional capability yield an
// report derived from the balance payload only (usually nothing known) instead of an error.
func FetchAccountAccess(exchange banexg.Venue, params map[string]interface{}) (*banexg.AccountAccess, *errs.Error) {
	if capability, ok := getExchangeCapability[banexg.AccountAccessFetcher](exchange); ok {
		return capability.FetchAccountAccess(params)
	}
	res := &banexg.AccountAccess{}
	if balances, ok := params[banexg.ParamBalance].(*banexg.Balances); ok && balances != nil {
		banexg.FillAccountAccessFromInfo(res, balances.Info)
	}
	return res, nil
}
