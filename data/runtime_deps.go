package data

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

// CallbackTracker lets a composition root account for provider callbacks
// without making data depend on the runtime package.
type CallbackTracker interface {
	EnterCallback() bool
	LeaveCallback()
}

// LifecycleRegistrar is the optional owner-side lifecycle surface used when a
// provider is constructed directly from a Runtime. It is deliberately narrow
// so the data package does not depend on runtime or a dynamic service bag.
type LifecycleRegistrar interface {
	OnClose(func())
	OnCloseWait(func())
}

// RuntimeDeps is the narrow, typed dependency set needed by data providers.
// It is stored on a provider/feeder instance, never discovered dynamically.
// Accessors are nil-safe and return neutral values; they never read process
// globals. Constructors reject a nil dependency set.
type RuntimeDeps struct {
	// Prepared subscriptions own cancellation and feeder state independently
	// from active strategy jobs and the runtime's reception clock.
	SubscriptionContext   context.Context
	IsolatedSubscriptions bool
	// Env is the runtime's shared handles. Data is read per instrument from the data venue of its market
	// (Env.Markets): For returns the dependency view scoped to that market.
	*rtenv.Env
	Market     *marketstate.MarketState
	Strategies series.StrategyState
	Catalog    *DataSourceCatalog
	Dump       *orm.DumpSink
	Callbacks  CallbackTracker
	// Exchange, ExchangeName and MarketType scope the dependencies to ONE market (its data venue). For sets
	// them on the scoped view; a caller sets Exchange only to work on one venue directly.
	Exchange banexg.BanExchange
	// scopes caches the per-market views of For; views share it.
	scopes *sync.Map
	// limitGaps is the set of instruments whose traded bars lack their price band (MissingLimitSids); views
	// and isolated copies share it. Created by EnableScopes.
	limitGaps *limitGapSet
	// barCache is the optional history window cache, shared by the views (see SetBarCache). Created by EnableScopes.
	barCache *barCacheRef
	// IdentityErr records a fail-closed adapter metadata error discovered while
	// binding this dependency set. Keeping it on the typed view preserves the
	// original failure instead of silently treating a panic as empty identity.
	IdentityErr error

	ExchangeName string
	MarketType   string
}

// wsJobs is the websocket subscription view of the strategy state (nil without a state).
func (d *RuntimeDeps) wsJobs(symbols *ormCatalog.Catalog) series.WsJobs {
	if d == nil || d.Strategies == nil {
		return nil
	}
	return d.Strategies.WsJobs(symbols)
}

// hasDerivedSubscriptions reports whether the strategy state subscribes a derived series.
func (d *RuntimeDeps) hasDerivedSubscriptions() bool {
	return d != nil && d.Strategies != nil && d.Strategies.HasDerivedSubscriptions()
}

// Scoped reports whether the dependencies name one venue (Exchange set).
func (d *RuntimeDeps) Scoped() bool {
	return d != nil && d.Exchange != nil
}

func (d *RuntimeDeps) markets() *exg.Markets {
	if d == nil {
		return nil
	}
	if d.Markets.Len() > 0 {
		return d.Markets
	}
	if d.Symbols != nil {
		return d.Symbols.Markets()
	}
	return nil
}

// marketOf returns the market that serves an instrument: its market in the catalog, else the runtime's only
// market. nil = the runtime has several markets and none lists the instrument.
func (d *RuntimeDeps) marketOf(ins *orm.Instrument) *exg.MarketCtx {
	if d == nil {
		return nil
	}
	if d.Symbols != nil && d.Symbols.Markets().Len() > 0 {
		return d.Symbols.MarketFor(ins)
	}
	if markets := d.markets(); markets.Len() == 1 {
		return markets.First()
	}
	return nil
}

// ForMarket returns the dependency view scoped to one market: Exchange is the market's data venue. The view
// shares every runtime service with d; it is cached per market.
func (d *RuntimeDeps) ForMarket(market *exg.MarketCtx) *RuntimeDeps {
	if d == nil || market == nil || d.Exchange != nil {
		return d
	}
	if d.scopes == nil {
		// a dependency set built as a literal: nothing to cache into, return a private view
		return d.scopedTo(market)
	}
	if cached, ok := d.scopes.Load(market.Label); ok {
		return cached.(*RuntimeDeps)
	}
	cached, _ := d.scopes.LoadOrStore(market.Label, d.scopedTo(market))
	return cached.(*RuntimeDeps)
}

func (d *RuntimeDeps) scopedTo(market *exg.MarketCtx) *RuntimeDeps {
	scoped := *d
	scoped.Exchange = market.DataExchange()
	scoped.ExchangeName, scoped.MarketType = "", ""
	return &scoped
}

// NewRuntimeDeps assembles the data-side dependencies of one runtime from its shared Env and the subsystem
// handles the data package consumes. The composition root calls it once per runtime (or relay).
func NewRuntimeDeps(env *rtenv.Env, market *marketstate.MarketState, strategies series.StrategyState, catalog *DataSourceCatalog,
	dump *orm.DumpSink, callbacks CallbackTracker) *RuntimeDeps {
	if env == nil {
		env = &rtenv.Env{}
	}
	deps := &RuntimeDeps{Env: env, Market: market, Strategies: strategies, Catalog: catalog, Dump: dump, Callbacks: callbacks}
	return deps.EnableScopes()
}

// EnableScopes lets For/ForMarket cache the per-market views. The composition root calls it once on the
// dependency set it publishes.
func (d *RuntimeDeps) EnableScopes() *RuntimeDeps {
	if d != nil && d.scopes == nil {
		d.scopes = &sync.Map{}
	}
	if d != nil && d.limitGaps == nil {
		d.limitGaps = &limitGapSet{}
	}
	if d != nil && d.barCache == nil {
		d.barCache = &barCacheRef{}
	}
	return d
}

// For returns the dependency view of the market that serves an instrument (see ForMarket). When no market
// serves it, d itself is returned: its venue accessors then answer for the runtime's only market or report
// that there is none.
func (d *RuntimeDeps) For(ins *orm.Instrument) *RuntimeDeps {
	if d == nil || d.Exchange != nil {
		return d
	}
	if d.markets().Len() <= 1 {
		// one market: d already answers for it
		return d
	}
	if market := d.marketOf(ins); market != nil {
		return d.ForMarket(market)
	}
	return d
}

// ForSymbol is For for a canonical symbol: the view of the market that serves the instrument the catalog
// resolves the symbol to. d itself when the symbol is unknown.
func (d *RuntimeDeps) ForSymbol(symbol string) *RuntimeDeps {
	if d == nil || d.Exchange != nil || d.Symbols == nil || d.markets().Len() <= 1 {
		return d
	}
	if ins, _ := d.Symbols.Resolve(symbol); ins != nil {
		return d.For(ins)
	}
	return d
}

// IsReference reports whether an instrument is outside every market of the runtime: it is read as reference
// data only (it never drives the back-test clock, it cannot be traded). A runtime without markets has none.
func (d *RuntimeDeps) IsReference(ins *orm.Instrument) bool {
	if d == nil || d.Symbols == nil || ins == nil || d.Symbols.Markets().Len() == 0 {
		return false
	}
	return d.Symbols.MarketOf(ins) == nil
}

func (d *RuntimeDeps) storage() *ormStorage.Storage {
	if d == nil {
		return nil
	}
	if d.Storage != nil {
		return d.Storage
	}
	if d.Symbols != nil {
		return d.Symbols.Storage()
	}
	return nil
}

func (d *RuntimeDeps) conn() (*ormStorage.Queries, *pgxpool.Conn, *errs.Error) {
	if d == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "explicit runtime data dependencies are required")
	}
	storage := d.storage()
	if storage == nil {
		return nil, nil, errs.NewMsg(core.ErrDbConnFail, "explicit data storage is required")
	}
	if d.Clock == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "explicit data runtime clock is required")
	}
	sess, conn, err := storage.Conn(d.context())
	if exchange := d.exchange(); err == nil && exchange != nil {
		sess = sess.WithExchange(exchange)
	}
	if err == nil && d.Symbols != nil {
		sess = ormCatalog.On(sess).WithSeriesCatalog(d.Symbols)
	}
	if err == nil {
		sess = sess.WithKlineRuntimeOptions(d.KlineOptions())
	}
	return sess, conn, err
}

// ConnFor opens a query session bound to the runtime's storage, catalog and clock and to the exchange of the market
// that serves ins (the data adapter a read of its bars resolves calendars and bar schemas through). The caller
// releases the connection.
func (d *RuntimeDeps) ConnFor(ins *orm.Instrument) (*ormStorage.Queries, *pgxpool.Conn, *errs.Error) {
	return d.For(ins).conn()
}

func (d *RuntimeDeps) isQuestDB() bool {
	storage := d.storage()
	return storage != nil && storage.IsQuestDB()
}

func (d *RuntimeDeps) configView() *config.Config {
	if d == nil || d.Config == nil {
		return nil
	}
	return d.Config.View()
}

func (d *RuntimeDeps) timeRange() *config.TimeTuple {
	if cfg := d.configView(); cfg != nil {
		return cfg.TimeRange
	}
	return nil
}

func (d *RuntimeDeps) timeMS() int64 {
	if d != nil && d.Clock != nil {
		return d.Clock.TimeMS()
	}
	// Explicit dependencies must carry their own clock. Returning zero keeps
	// callers deterministic and lets validation/scheduling paths fail closed;
	// it must never silently switch a simulated run to wall-clock time.
	return 0
}

func (d *RuntimeDeps) utcStamp() int64 {
	// ClockState.TimeMS uses the simulated clock only for backtests and the
	// wall clock for live runs, so it is the correct instance-local equivalent
	// for data scheduling too.
	return d.timeMS()
}

func (d *RuntimeDeps) identity() (string, string) {
	name, market, err := d.ResolveIdentity()
	if err != nil {
		return "", ""
	}
	return name, market
}

// ResolveIdentity returns the complete exchange/market identity proven by the
// explicit adapter and dependency fields. Callers at construction boundaries
// should use the error result; hot-path compatibility callers can continue to
// use identity(), which maps an invalid identity to an empty pair.
func (d *RuntimeDeps) ResolveIdentity() (string, string, error) {
	if d == nil {
		return "", "", fmt.Errorf("runtime data dependencies are required")
	}
	if d.IdentityErr != nil {
		return "", "", d.IdentityErr
	}
	name, market := "", ""
	if d.ExchangeName != "" || d.MarketType != "" {
		if d.ExchangeName == "" || d.MarketType == "" {
			return "", "", fmt.Errorf("runtime data identity requires both exchange name and market")
		}
		name, market = d.ExchangeName, d.MarketType
	}
	exchange := d.exchange()
	if exchange == nil && d.markets().Len() > 1 {
		return "", "", fmt.Errorf("runtime has markets %v: the data identity is per instrument (RuntimeDeps.For)", d.markets().Labels())
	}
	if exchange != nil {
		info, err := runtimeExchangeInfo(exchange)
		if err != nil {
			return "", "", err
		}
		if info == nil || info.ID == "" || info.MarketType == "" {
			return "", "", fmt.Errorf("runtime adapter identity metadata is incomplete")
		}
		if (name != "" && name != info.ID) || (market != "" && market != info.MarketType) {
			return "", "", fmt.Errorf("runtime identity %q/%q does not match adapter %q/%q",
				name, market, info.ID, info.MarketType)
		}
		if name == "" {
			name = info.ID
		}
		if market == "" {
			market = info.MarketType
		}
	}
	if name == "" || market == "" {
		return "", "", fmt.Errorf("runtime data identity is incomplete")
	}
	return name, market, nil
}

func runtimeExchangeInfo(exchange banexg.BanExchange) (info *banexg.ExgInfo, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			info = nil
			err = fmt.Errorf("adapter Info panicked: %v", recovered)
		}
	}()
	if exchange == nil {
		return nil, fmt.Errorf("adapter is nil")
	}
	info = exchange.Info()
	if info == nil {
		return nil, fmt.Errorf("adapter Info returned nil")
	}
	return info, nil
}

// exchange returns the data venue of the scope: Exchange, else the data venue of the runtime's only market. nil
// when the runtime has several markets and the view is not scoped (use For).
func (d *RuntimeDeps) exchange() banexg.BanExchange {
	if d == nil {
		return nil
	}
	if d.Exchange != nil {
		return d.Exchange
	}
	if markets := d.markets(); markets.Len() == 1 {
		return markets.First().DataExchange()
	}
	return nil
}

func (d *RuntimeDeps) isBacktest() bool {
	return d != nil && d.Core != nil && d.Core.IsBacktest()
}

func (d *RuntimeDeps) isLive() bool {
	return d != nil && d.Core != nil && d.Core.IsLive()
}

// defaultNumTACache is used when the runtime core does not set NumTaCache.
const defaultNumTACache = 1500

func (d *RuntimeDeps) numTACache() int {
	if d != nil && d.Core != nil && d.Core.NumTaCache() > 0 {
		return d.Core.NumTaCache()
	}
	return defaultNumTACache
}

func (d *RuntimeDeps) setTimeMS(timeMS int64) {
	if d != nil && d.Clock != nil {
		d.Clock.SetTimeMS(timeMS)
	}
}

func (d *RuntimeDeps) sleep(delay time.Duration) bool {
	if d != nil && d.Core != nil {
		return d.Core.Sleep(delay)
	}
	time.Sleep(delay)
	return true
}

// KlineOptions snapshots the low-frequency K-line policy for ORM download
// helpers. The returned value is concrete and can be passed through hot
// callback setup without a dynamic lookup or context.Value access.
func (d *RuntimeDeps) KlineOptions() ormStorage.KlineRuntimeOptions {
	if d == nil {
		return ormStorage.NewKlineRuntimeOptions(nil, nil, 0, nil)
	}
	return ormStorage.NewKlineRuntimeOptions(d.Core, d.configView(), d.timeMS(), d.storage())
}

func (d *RuntimeDeps) context() context.Context {
	if d != nil && d.SubscriptionContext != nil {
		return d.SubscriptionContext
	}
	if d != nil && d.Core != nil {
		if ctx := d.Core.Context(); ctx != nil {
			return ctx
		}
	}
	return context.Background()
}

func (d *RuntimeDeps) dataDir() string {
	if d != nil && d.Config != nil {
		return d.Config.DataDir
	}
	return ""
}

func (d *RuntimeDeps) spiderAddr() string {
	if cfg := d.configView(); cfg != nil {
		return cfg.SpiderAddr
	}
	return ""
}

func (d *RuntimeDeps) preFire() float64 {
	if cfg := d.configView(); cfg != nil {
		return cfg.PreFire
	}
	return 0
}

func (d *RuntimeDeps) coverage(symbol string) *config.HistoricalCoverageConfig {
	cfg := d.configView()
	if cfg == nil || cfg.HistoricalCoverage == nil {
		return nil
	}
	coverage := cfg.HistoricalCoverage
	result := &config.HistoricalCoverageConfig{
		BaselineEndMS:         coverage.BaselineEndMS,
		HistoricalResultEndMS: coverage.HistoricalResultEndMS,
	}
	if timeframes := coverage.Bars[symbol]; len(timeframes) > 0 {
		result.Bars = map[string]map[string][]config.HistoricalCoverageRange{symbol: timeframes}
	}
	if coverage.PhysicalBars != nil {
		result.PhysicalBars = map[string]map[string][]config.HistoricalCoverageRange{
			symbol: coverage.PhysicalBars[symbol],
		}
	}
	if coverage.ListingPrefixes != nil {
		result.ListingPrefixes = map[string]map[string][]config.HistoricalCoverageRange{
			symbol: coverage.ListingPrefixes[symbol],
		}
	}
	return result
}

func (d *RuntimeDeps) priceState() *marketstate.PriceState {
	if d != nil && d.Market != nil {
		return d.Market.Prices
	}
	return nil
}

func (d *RuntimeDeps) pairCopiedState() *marketstate.PairCopiedState {
	if d != nil && d.Market != nil {
		return d.Market.PairCopied
	}
	return nil
}

// venueMarketType is the market type a venue session is bound to ("" when its metadata is unavailable).
func venueMarketType(exchange banexg.BanExchange) string {
	info, err := runtimeExchangeInfo(exchange)
	if err != nil {
		return ""
	}
	return info.MarketType
}

// dataVenue is the venue the feeder reads: the data venue of its instrument's market.
func (f *Feeder) dataVenue() banexg.BanExchange {
	if f == nil {
		return nil
	}
	return f.deps.For(f.Instrument).exchange()
}

// feederDownloadVenues returns, per feeder, the venue its K-lines are downloaded from: the data venue of the
// market of the feeder's instrument, nil when that venue serves no K-lines. canDown reports whether any feeder
// has one. A feeder no venue serves is an error.
func feederDownloadVenues[T any](deps *RuntimeDeps, feeders map[int32]T) (venues map[int32]banexg.BanExchange, canDown bool, err *errs.Error) {
	if len(feeders) == 0 && deps.exchange() == nil && deps.markets().Len() <= 1 {
		return nil, false, errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
	}
	venues = make(map[int32]banexg.BanExchange, len(feeders))
	for key, feeder := range feeders {
		var exchange banexg.BanExchange
		if scoped, ok := any(feeder).(interface{ dataVenue() banexg.BanExchange }); ok {
			exchange = scoped.dataVenue()
		}
		if exchange == nil {
			exchange = deps.exchange()
		}
		if exchange == nil {
			return nil, false, errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
		}
		if exchange.HasApi(banexg.ApiFetchOHLCV, venueMarketType(exchange)) {
			venues[key], canDown = exchange, true
		}
	}
	return venues, canDown, nil
}

// checkLiveInstrument checks that a live feeder can be built for an instrument: its market's venue (or the
// runtime's only exchange) serves live data.
func checkLiveInstrument(deps *RuntimeDeps, exs *orm.Instrument) *errs.Error {
	if deps.exchange() != nil {
		return nil
	}
	if deps.markets().Len() <= 1 {
		return errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
	}
	if deps.For(exs).exchange() == nil {
		return errs.NewMsg(core.ErrBadConfig, "%s belongs to no market of the runtime: live data needs a market for it in `markets`", exs.Symbol)
	}
	return nil
}

// pairIdentity returns the spider identity (data venue, venue market type) of a pair of this provider: the
// identity of the market that serves its instrument.
func (p *LiveProvider) pairIdentity(pair int32) (string, string) {
	if exchangeName, market := p.deps.identity(); exchangeName != "" || p.symbols == nil {
		// one data identity for the whole runtime
		return exchangeName, market
	}
	if p.SeriesWatcher != nil {
		if exchangeName, market, ok := p.SeriesWatcher.watchedIdentity(pair); ok {
			return exchangeName, market
		}
	}
	ins := p.symbols.BySID(pair)
	if ins == nil {
		return "", ""
	}
	return p.deps.For(ins).identity()
}
