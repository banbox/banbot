package data

import (
	"strconv"
	"strings"
	"time"

	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/web/workspace/fail"

	bdata "github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg"
	utils2 "github.com/banbox/banexg/utils"
)

const (
	downloadMaxSpan = 366 * 24 * time.Hour
	downloadMaxBars = 100_000
	// DownloadTimeout bounds one catalog series download.
	DownloadTimeout = 10 * time.Minute
	// DownloadBusy is the reason of a download refused while another maintenance task runs.
	DownloadBusy = "another task is running, please wait"
)

// DownloadArgs is a request to download one series range of one instrument.
type DownloadArgs struct {
	Source    string `json:"source" validate:"required,max=128"`
	TimeFrame string `json:"timeframe" validate:"required,max=32"`
	SID       int32  `json:"sid" validate:"gt=0"`
	StartMS   int64  `json:"start_ms" validate:"gt=0"`
	EndMS     int64  `json:"end_ms" validate:"gtfield=StartMS"`
	Key       string `json:"idempotency_key" validate:"required,max=128"`
}

// DownloadAvailable reports whether the runtime can download source history.
func DownloadAvailable(deps *bdata.RuntimeDeps, source string) bool {
	if source == "" || source == orm.SeriesSourceDerived || deps == nil || deps.Storage == nil ||
		deps.Symbols == nil || deps.Exchange == nil || deps.Catalog == nil {
		return false
	}
	_, market, err := deps.ResolveIdentity()
	if err != nil || deps.Exchange.GetNetDisable() {
		return false
	}
	options := deps.KlineOptions()
	if options.NetDisable || (options.Backtest && options.NoDownload) {
		return false
	}
	if source == orm.SeriesSourceKline {
		return options.ClockValid && deps.Exchange.HasApi(banexg.ApiFetchOHLCV, market)
	}
	src := deps.Catalog.GetDataSource(source)
	if src == nil {
		return false
	}
	info := src.Info()
	if info == nil || DownloadIntervalMS(info.TimeFrame) == 0 {
		return false
	}
	if ctrl, ok := src.(datasource.HistoryDownloadController); ok && !ctrl.AllowHistoryDownload() {
		return false
	}
	switch source {
	case orm.SeriesSourceFundingRate, orm.SeriesSourceOpenInterest, orm.SeriesSourceMarkKline,
		orm.SeriesSourceIndexKline, orm.SeriesSourcePremiumKline:
		return builtinDownloadAvailable(deps.Exchange, market, source)
	default:
		return true
	}
}

func builtinDownloadAvailable(exchange banexg.BanExchange, market, source string) bool {
	if market != banexg.MarketLinear && market != banexg.MarketInverse {
		return false
	}
	// The wrapper forwards optional methods even when its adapter lacks them.
	adapter := exchange
	for {
		wrapper, ok := adapter.(interface{ UnderlyingExchange() banexg.BanExchange })
		if !ok {
			break
		}
		adapter = wrapper.UnderlyingExchange()
	}
	switch source {
	case orm.SeriesSourceFundingRate:
		// The SDK's mandatory history method can be a stub. Its optional
		// archive interface gives us affirmative capability metabdata.
		_, ok := adapter.(banexg.FundingRateArchiveFetcher)
		return ok
	case orm.SeriesSourceOpenInterest:
		_, ok := adapter.(banexg.DerivativesMetricsFetcher)
		return ok
	default:
		// Plain OHLCV support alone says nothing about alternate prices.
		_, ok := adapter.(banexg.PriceOHLCVArchiveFetcher)
		return ok && exchange.HasApi(banexg.ApiFetchOHLCV, market)
	}
}

// DownloadIntervalMS is the bar interval of a timeframe in milliseconds; zero means unsupported.
func DownloadIntervalMS(timeframe string) int64 {
	if len(timeframe) > 32 || ValidateTimeframe(timeframe) != nil {
		return 0
	}
	seconds, err := utils2.TFToSecSafe(timeframe)
	if err != nil || int64(seconds) > int64(downloadMaxSpan/time.Second) {
		return 0
	}
	return int64(seconds) * 1000
}

// DownloadPlan is a validated series download: the market-scoped deps that run it and what to fetch.
type DownloadPlan struct {
	Deps   *bdata.RuntimeDeps
	Symbol *orm.Instrument
	// Market is the label of the market that serves the symbol.
	Market string
	// Sub is the catalog subscription of a non-K-line source; K-line downloads run through the data tools.
	Sub *orm.Subscription
}

// PlanDownload validates a download request against the runtime and resolves its symbol, market and
// subscription. now is the current time in milliseconds; the range must end before it.
func PlanDownload(deps *bdata.RuntimeDeps, args DownloadArgs, now int64) (*DownloadPlan, error) {
	args.Source = strings.TrimSpace(args.Source)
	args.TimeFrame = strings.TrimSpace(args.TimeFrame)
	if len(args.Source) > 128 || args.Source == "" {
		return nil, fail.Invalid("source", "expected a registered source")
	}
	if args.SID <= 0 {
		return nil, fail.Invalid("sid", "expected a positive sid")
	}
	if args.StartMS <= 0 || args.EndMS <= args.StartMS || args.EndMS > now {
		return nil, fail.Invalid("start_ms", "expected a positive historical range")
	}
	if (args.Source == orm.SeriesSourceKline || orm.IsPriceKlineSource(args.Source) || args.Source == orm.SeriesSourceOpenInterest) &&
		args.StartMS < MinAlignedBarTimeMS {
		return nil, fail.Invalid("start_ms", "expected Unix millisecond timestamps for bar alignment")
	}
	if strings.TrimSpace(args.Key) == "" || len(args.Key) > 128 {
		return nil, fail.Invalid("idempotency_key", "expected an idempotency_key of 1 to 128 bytes")
	}
	if len(args.TimeFrame) == 0 || len(args.TimeFrame) > 32 || args.TimeFrame == "event" {
		return nil, fail.Invalid("timeframe", "expected a supported bar timeframe")
	}
	if deps == nil || deps.Symbols == nil {
		return nil, fail.Invalid("source", "download is unavailable for this source")
	}
	// the sid names the instrument, the instrument its market: the download runs on that market's data venue
	symbol := deps.Symbols.BySID(args.SID)
	market := deps.Symbols.MarketOf(symbol)
	if symbol == nil || market == nil || symbol.Symbol == "" {
		return nil, fail.NotFound("sid", "sid is unavailable in the markets of this runtime")
	}
	scoped := deps.ForMarket(market)
	if !DownloadAvailable(scoped, args.Source) {
		return nil, fail.Invalid("source", "download is unavailable for this source")
	}
	span := args.EndMS - args.StartMS
	if args.Source == orm.SeriesSourceKline {
		if err := validateKlineDownload(args.TimeFrame, span); err != nil {
			return nil, err
		}
	} else if !downloadSupportsTimeframe(scoped.Catalog.GetDataSource(args.Source), args.TimeFrame) {
		return nil, fail.Invalid("timeframe", "timeframe is unavailable for this source")
	} else if interval := DownloadIntervalMS(args.TimeFrame); interval == 0 || !downloadSpanAllowed(span, interval, interval) {
		return nil, fail.Invalid("timeframe", "unsupported timeframe or range exceeds download limits")
	}
	plan := &DownloadPlan{Deps: scoped, Symbol: symbol, Market: market.Label}
	if args.Source == orm.SeriesSourceKline {
		canonical, err := scoped.Symbols.ResolveExchange(scoped.Exchange, symbol.Symbol)
		if err != nil || canonical == nil || canonical.ID != symbol.ID {
			return nil, fail.Invalid("sid", "sid cannot be resolved for K-line download")
		}
		return plan, nil
	}
	if !DownloadSupportsSymbol(scoped.Exchange, args.Source, symbol) {
		return nil, fail.Invalid("sid", "download is unavailable for this symbol")
	}
	plan.Sub = &orm.Subscription{Source: args.Source, TimeFrame: args.TimeFrame, Ins: symbol, Projection: orm.ProjectionAll}
	return plan, nil
}

func validateKlineDownload(timeframe string, span int64) error {
	// Bound aliases before passing a request value to the SDK's global timeframe cache.
	badTF := fail.Invalid("timeframe", "unsupported K-line download timeframe")
	if len(timeframe) < 2 || len(timeframe) > 4 || timeframe[0] < '1' || timeframe[0] > '9' ||
		!strings.ContainsRune("mhdwMQy", rune(timeframe[len(timeframe)-1])) {
		return badTF
	}
	if _, err := strconv.Atoi(timeframe[:len(timeframe)-1]); err != nil {
		return badTF
	}
	interval := DownloadIntervalMS(timeframe)
	if interval == 0 {
		return badTF
	}
	downTF, err := ormSeries.GetDownTF(timeframe)
	if err != nil {
		return badTF
	}
	if !downloadSpanAllowed(span, interval, DownloadIntervalMS(downTF)) {
		return fail.Invalid("start_ms", "range must cover at least one bar and at most 366 days and 100000 download bars")
	}
	return nil
}

func downloadSpanAllowed(span, interval, workInterval int64) bool {
	return span >= interval && span <= downloadMaxSpan.Milliseconds() && span <= downloadMaxBars*workInterval
}

func downloadSupportsTimeframe(src datasource.DataSource, timeframe string) bool {
	if src.Info().TimeFrame == timeframe {
		return true
	}
	multi, ok := src.(datasource.TimeFrameSeriesSource)
	if !ok {
		return false
	}
	info, ok := multi.SeriesInfoForTimeFrame(timeframe)
	return ok && info != nil && info.TimeFrame == timeframe && ormSeries.ValidateSeriesInfo(info) == nil
}

func DownloadSupportsSymbol(exchange banexg.BanExchange, source string, symbol *orm.Instrument) bool {
	switch source {
	case orm.SeriesSourceFundingRate, orm.SeriesSourceOpenInterest, orm.SeriesSourceMarkKline,
		orm.SeriesSourceIndexKline, orm.SeriesSourcePremiumKline:
		market, err := exchange.GetMarket(symbol.Symbol)
		if err != nil || market == nil || market.Inverse != symbol.Inverse || market.Future != (symbol.Kind == orm.KindFuture) || market.Spot || market.Option ||
			(!market.Swap && !market.Linear && !market.Inverse && !market.Contract) {
			return false
		}
		switch source {
		case orm.SeriesSourceFundingRate, orm.SeriesSourceOpenInterest, orm.SeriesSourcePremiumKline:
			return !market.Future
		}
	}
	return true
}
