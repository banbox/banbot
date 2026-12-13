package goods

import (
	"fmt"
	"slices"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/refdata"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
)

// Universe is a compiled config.UniverseConfig, or the `pairlists` of the configuration: a producer, an optional
// ranking and the filters that follow. One Universe answers for one market at one time (Select).
type Universe struct {
	name     string
	producer Producer
	// static marks a universe whose candidates are an explicit list: they go through the same tradability check
	// as `pairs` (registered symbols, minimum order cost against the stake) before the ranking and filters.
	static  bool
	rank    *VolumePairFilter
	max     int // keep the first N without a ranking
	filters []Filter
	// legacy marks the `pairlists` form: pairmgr offset/limit apply to its result.
	legacy bool
}

// NewUniverse compiles a universe configuration.
func NewUniverse(cfg *config.UniverseConfig, rt *config.Config) (*Universe, *errs.Error) {
	if cfg == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "universe config is required")
	}
	allowEmpty := allowEmptyOf(rt)
	u := &Universe{name: cfg.ProducerKind(), max: cfg.Max}
	var err *errs.Error
	switch cfg.ProducerKind() {
	case "symbols":
		u.producer, u.static = &symbolsProducer{names: cfg.Symbols}, true
	case "index":
		u.producer = &indexProducer{group: IndexGroup(cfg.Index)}
	case "future":
		u.producer = &futureProducer{products: cfg.Future.FutureProducts(), mode: cfg.Future.Mode,
			depth: cfg.Future.Depth, minDays: cfg.Future.MinDays}
	case "producer":
		if u.producer, err = buildProducer(cfg.Producer, cfg.Args, allowEmpty); err != nil {
			return nil, err
		}
		u.name = cfg.Producer
	default:
		u.producer = listedProducer{}
	}
	if cfg.TopBy != "" {
		u.rank = &VolumePairFilter{BaseFilter: BaseFilter{Name: "top_by:" + cfg.TopBy, AllowEmpty: allowEmpty},
			Limit: cfg.Max, MinValue: cfg.MinValue, BackPeriod: cfg.BackPeriod, TopBy: cfg.TopBy}
		u.max = 0
	}
	if u.filters, err = GetPairFiltersWithConfig(cfg.Filters, false, rt); err != nil {
		return nil, err
	}
	return u, nil
}

// pairlistsUniverse compiles the `pairlists` of the configuration: its first enabled entry produces, the others
// filter. nil with an error when there is none or the first cannot produce.
func pairlistsUniverse(cfg *config.Config) (*Universe, *errs.Error) {
	filters, err := GetPairFiltersWithConfig(pairFilters(cfg), false, cfg)
	if err != nil {
		return nil, err
	}
	if len(filters) == 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "pair filters are required for dynamic pairs")
	}
	producer, ok := filters[0].(IProducer)
	if !ok {
		return nil, errs.NewMsg(core.ErrBadConfig, "first pair filter must be IProducer")
	}
	return &Universe{name: producer.GetName(), producer: producer, filters: filters[1:], legacy: true}, nil
}

func allowEmptyOf(cfg *config.Config) bool {
	// without a periodic refresh an instrument without turnover stays a candidate
	return cfg == nil || cfg.PairMgr == nil || cfg.PairMgr.Cron == ""
}

// Select produces the instruments of the scoped market at timeMS: producer, registration of the produced
// instruments, ranking, filters.
func (u *Universe) Select(deps *FilterContext, timeMS int64) (*Production, *errs.Error) {
	prod, err := u.producer.Produce(deps, timeMS)
	if err != nil {
		return nil, err
	}
	symbols := prod.Symbols
	if runtimeShowLog(deps) {
		log.Info(fmt.Sprintf("universe %s: market %s produced %d symbols", u.name, marketLabelOf(deps), len(symbols)))
	}
	if u.static {
		if symbols, _, err = selectExplicit(deps, symbols, timeMS); err != nil {
			return nil, err
		}
	} else if err = download.EnsureCurSymbolsWithRuntimeConfig(deps.Context(), deps.Symbols, deps.Exchange, symbols, deps.ConfigView(), deps.DataDir(), deps.Core); err != nil {
		return nil, err
	}
	if u.rank != nil {
		if symbols, err = u.rank.Apply(deps, symbols, timeMS); err != nil {
			return nil, err
		}
	} else if u.max > 0 && u.max < len(symbols) {
		symbols = symbols[:u.max]
	}
	if symbols, err = FilterPairs(u.filters, deps, symbols, timeMS); err != nil {
		return nil, err
	}
	// a ranking or filter may drop the contracts the metadata describes: keep the chain, the symbols are the selection
	return &Production{Symbols: symbols, Contracts: prod.Contracts}, nil
}

// aroundTheClock reports whether the scoped market has no trading calendar of its own (every instrument it has
// seen trades 24x7).
func (d *FilterContext) aroundTheClock() bool {
	if d.Market == nil {
		return true
	}
	for _, id := range d.Market.Calendars() {
		if id != "" && id != calendar.FullDayID {
			return false
		}
	}
	return true
}

func (d *FilterContext) marketLabel() string { return marketLabelOf(d) }

func marketLabelOf(d *FilterContext) string {
	if d != nil && d.Market != nil {
		return d.Market.Label
	}
	return "(venue)"
}

// priceTimeframe is the timeframe the last price of an instrument is read from when only a price is needed: the
// hourly bar of a market that trades around the clock (every venue has it), else the daily bar, which exists for
// every market whatever finer timeframes were stored.
func (d *FilterContext) priceTimeframe() string {
	if d.aroundTheClock() {
		return "1h"
	}
	return "1d"
}

// fxRate converts one unit of currency into the account base currency as of tMS. A currency equal to the base
// (or an unknown base) needs no rate; any other without a rate is an error, never assumed to be 1.
func (d *FilterContext) fxRate(currency string, tMS int64) (float64, *errs.Error) {
	base := ""
	if d.ConfigView() != nil {
		base = d.ConfigView().BaseCurrency
	}
	if base == "" || currency == "" || currency == base {
		return 1, nil
	}
	fx := d.FX
	if fx == nil {
		fx = d.refData().fxFunc(d)
	}
	if fx != nil {
		if rate, ok := fx(currency, base, tMS); ok && rate > 0 {
			return rate, nil
		}
	}
	return 0, errs.NewMsg(core.ErrRunTime, "fx_unavailable: no %s/%s rate at %d to value turnover in the base currency", currency, base, tMS)
}

// toBaseCurrency converts the turnover of value rankings from each instrument's quote currency into the base
// currency (Vol) and records the rate for the price (Rate). A volume ranking counts units and is not converted.
// strict: a currency without a rate is an error; otherwise (the default close * volume ranking and the cost check
// of named pairs, which compared quote-currency amounts before) it stays unconverted with a warning.
func (d *FilterContext) toBaseCurrency(vols []*SymbolVol, topBy string, tMS int64, strict bool) *errs.Error {
	rates := make(map[string]float64)
	for _, item := range vols {
		ins, err := d.instrument(item.Symbol)
		if err != nil {
			return err
		}
		rate, ok := rates[ins.Quote]
		if !ok {
			if rate, err = d.fxRate(ins.Quote, tMS); err != nil {
				if strict && topBy != config.TopByVolume {
					return err
				}
				log.Warn(err.Short() + ": amounts of " + ins.Quote + " instruments are not converted")
				rate = 0
			}
			rates[ins.Quote] = rate
		}
		item.Rate = rate
		if topBy != config.TopByVolume && rate > 0 {
			item.Vol *= rate
		}
	}
	return nil
}

// marketsByLabel returns the markets of labels in the order of list; labels not in list are an error.
func marketsByLabel(list []*exgmarket.MarketCtx, labels []string) ([]*exgmarket.MarketCtx, *errs.Error) {
	if len(labels) == 0 {
		return list, nil
	}
	res := make([]*exgmarket.MarketCtx, 0, len(labels))
	for _, label := range labels {
		if !slices.ContainsFunc(list, func(m *exgmarket.MarketCtx) bool { return m.Label == label }) {
			return nil, errs.NewMsg(core.ErrBadConfig, "market %s is not part of this pair selection", label)
		}
	}
	for _, market := range list {
		if slices.Contains(labels, market.Label) {
			res = append(res, market)
		}
	}
	return res, nil
}

// fxFunc is the stored-rate provider of the runtime (nil without storage): the fx_rate series, as of the asked time.
func (r *RefData) fxFunc(d *FilterContext) refdata.FXRateFunc {
	storage := d.Storage
	if storage == nil && d.Symbols != nil {
		storage = d.Symbols.Storage()
	}
	if storage == nil || d.Symbols == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fx == nil {
		base := ""
		if d.ConfigView() != nil {
			base = d.ConfigView().BaseCurrency
		}
		r.fx = refdata.NewFXRates(d.context(), refdata.FXOptions{Base: base, Loader: refdata.NewFXStoreLoader(
			ormSeries.NewSeriesStore(ormSeries.NewSeriesRepo(storage)), d.Symbols, refdata.FXStoreOptions{})})
	}
	return r.fx.Rate
}
