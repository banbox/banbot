package strat

import (
	"context"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	ta "github.com/banbox/banta"
	"go.uber.org/zap"
)

// NewDataSub derives a subscription identity from an independent series.
// A KLineSeriesInfo can have an extension label as its Name; for those columns,
// declare DataSub{Source: "kline", TimeFrame: info.TimeFrame} explicitly instead.
func NewDataSub(info *orm.SeriesInfo) *DataSub {
	if info == nil {
		return nil
	}
	return &DataSub{Source: orm.NormalizeSeriesSource(info.Name), TimeFrame: info.TimeFrame}
}

// NewRefKlineSub builds a read-only K-line subscription for an auxiliary timeframe
// or a cross-symbol reference pair (such as "BTC/USDT:USDT" or "BTC").
// An empty symbol or "_cur_" targets the current StratJob symbol; non-empty
// symbols are normalized to the job's exchange/market and resolved or ensured
// in SymbolState without creating a trading StratJob.
func NewRefKlineSub(s *StratJob, symbol, timeframe string, warmupNum ...int) *DataSub {
	if s == nil {
		warm := 0
		if len(warmupNum) > 0 && warmupNum[0] > 0 {
			warm = warmupNum[0]
		}
		var exs *orm.Instrument
		sym := strings.TrimSpace(symbol)
		if sym != "" && sym != "_cur_" {
			// Without a job there is no runtime to resolve the identity from.
			exs = &orm.Instrument{Symbol: sym}
		}
		return &DataSub{
			Source:    orm.SeriesSourceKline,
			Ins:       exs,
			TimeFrame: timeframe,
			WarmupNum: warm,
		}
	}
	return s.Feeds().Ref(symbol, timeframe, warmupNum...)
}

// Ref builds a read-only K-line subscription for an auxiliary timeframe
// (symbol == "" or "_cur_") or another symbol in the same exchange and market
// (e.g. "BTC" or "BTC/USDT:USDT"). When warmupNum is omitted, WarmupNum defaults
// to max(0, s.Strat.WarmupNum) and can be customized on the returned *DataSub.
func (v JobFeeds) Ref(symbol, timeframe string, warmupNum ...int) *DataSub {
	s := v.j
	warm := 0
	if len(warmupNum) > 0 {
		warm = max(0, warmupNum[0])
	} else if s != nil && s.Strat != nil && s.Strat.WarmupNum > 0 {
		warm = s.Strat.WarmupNum
	}
	if s == nil {
		return NewRefKlineSub(nil, symbol, timeframe, warm)
	}
	sym := strings.TrimSpace(symbol)
	if sym == "" || sym == "_cur_" {
		return &DataSub{
			Source:    orm.SeriesSourceKline,
			Ins:       s.resolveRefExSymbol("", true),
			TimeFrame: timeframe,
			WarmupNum: warm,
		}
	}
	exs := s.resolveRefExSymbol(sym, true)
	return &DataSub{
		Source:    orm.SeriesSourceKline,
		Ins:       exs,
		TimeFrame: timeframe,
		WarmupNum: warm,
	}
}

// Ws declares a websocket push stream of an instrument for OnDataSubs: kind is WsTrade, WsDepth or WsKline and
// pair is a symbol (or `label@symbol`); "" or "_cur_" is the job's own instrument. The pushes arrive in OnData as
// DataRoleTrades, DataRoleDepth or DataRoleLive. Push streams need OnData.
func (v JobFeeds) Ws(kind WsKind, pair string) *DataSub {
	s := v.j
	sym := strings.TrimSpace(pair)
	sub := &DataSub{Source: wsSourcePrefix + kind}
	if s == nil {
		if sym != "" && sym != "_cur_" {
			sub.Ins = &orm.Instrument{Symbol: sym}
		}
		return sub
	}
	if sym == "" || sym == "_cur_" {
		sub.Ins = s.Ins
	} else {
		sub.Ins = s.resolveRefExSymbol(sym, true)
	}
	return sub
}

// Env returns the synchronized *ta.BarEnv of a subscribed auxiliary timeframe
// (symbol == "" or "_cur_") or cross-symbol reference K-line stream from s.DataHub.
// It returns nil until at least one K-line bar of that stream has arrived; once
// non-nil, Open, High, Low, Close, Volume, Quote, BuyVolume, and TradeNum are
// all guaranteed non-nil.
func (v JobFeeds) Env(symbol, timeframe string) *ta.BarEnv {
	env := v.env(symbol, timeframe)
	if env == nil {
		v.j.countFunnel(FunnelRefMiss)
	}
	return env
}

func (v JobFeeds) env(symbol, timeframe string) *ta.BarEnv {
	s := v.j
	if s == nil || timeframe == "" {
		return nil
	}
	sym := strings.TrimSpace(symbol)
	if (sym == "" || sym == "_cur_") && s.Ins != nil && timeframe == s.TimeFrame {
		if s.DataHub != nil {
			if df := s.DataHub.Get(timeframe, orm.SeriesSourceKline, s.Ins.ID); df != nil {
				if env := df.BarEnv(); env != nil {
					return env
				}
			}
		}
		if s.Env != nil && s.Env.Close != nil {
			return s.Env
		}
		return nil
	}
	exs := s.resolveRefExSymbol(sym, false)
	if exs != nil && exs.ID > 0 {
		if s.DataHub == nil {
			return nil
		}
		return s.DataHub.Get(timeframe, orm.SeriesSourceKline, exs.ID).BarEnv()
	}
	if s.DataHub != nil && s.effectiveSymbols() == nil && sym != "" && sym != "_cur_" {
		return s.DataHub.findKlineBySymbol(timeframe, sym).BarEnv()
	}
	return nil
}

// Data returns the DataHub view identified by sub. A nil ExSymbol uses the
// current job's already-bound symbol. When the job has a runtime catalog,
// explicit symbols are checked against it, without consulting a global catalog.
func (s *StratJob) Data(sub *DataSub) *DataFields {
	if s == nil || sub == nil {
		return nil
	}
	if sub.Source == orm.SeriesSourceDerived {
		if decl, ok := sub.Derived.(*derivedDeclaration); ok {
			if view := s.derivedSubs.Load(); view != nil {
				if bound := view.byDeclaration[decl.id]; bound != nil {
					return s.DataHub.Get(bound.Stream.TimeFrame, bound.Stream.Source, bound.Stream.SID)
				}
			}
			return nil
		}
		key := sub.Key()
		return s.DataHub.Get(key.TimeFrame, key.Source, key.SID)
	}
	exs := sub.Ins
	if exs == nil {
		if s.Ins == nil {
			return nil
		}
		return s.DataHub.Get(sub.TimeFrame, sub.Source, s.Ins.ID)
	}
	if symbols := s.effectiveSymbols(); symbols != nil {
		canonical := symbols.BySID(exs.ID)
		if canonical == nil || (canonical != exs && (canonical.Scope != exs.Scope || canonical.Kind != exs.Kind || canonical.Inverse != exs.Inverse || canonical.Symbol != exs.Symbol)) {
			return nil
		}
		exs = canonical
	}
	return s.DataHub.Get(sub.TimeFrame, sub.Source, exs.ID)
}

func (s *StratJob) effectiveSymbols() *ormCatalog.Catalog {
	if c := s.rtSymbols(); c != nil {
		return c
	}
	if h := s.host(); h != nil {
		return h.SymbolCatalog()
	}
	return nil
}

func (s *StratJob) effectiveExchange() banexg.Venue {
	if s == nil || s.rt == nil {
		return nil
	}
	if s.rt.Exchange != nil {
		return s.rt.Exchange
	}
	if s.rt.Host != nil {
		return s.rt.Host.Exchange(s.Ins)
	}
	return nil
}

func (s *StratJob) effectiveConfig() *config.Config {
	if h := s.host(); h != nil {
		return h.ConfigView()
	}
	return nil
}

func (s *StratJob) effectiveCore() *core.State {
	if c := s.rtCore(); c != nil {
		return c
	}
	if h := s.host(); h != nil {
		return h.CoreState()
	}
	return nil
}

// jobContext is the cancellation context of the job's runtime: the effective core's, else the bound env's
// (rtenv.Env.Context is the one sanctioned fallback for an unbound handle).
func (s *StratJob) jobContext() context.Context {
	if c := s.effectiveCore(); c != nil {
		if ctx := c.Context(); ctx != nil {
			return ctx
		}
	}
	return new(rtenv.Env).Context()
}

// refSymbol is the catalog's current version of the job's instrument (the job's own copy when the catalog does not
// know it), nil for a job without one. References of the job share its venue, asset class and contract form.
func (s *StratJob) refSymbol() *orm.Instrument {
	if s == nil || s.Ins == nil {
		return nil
	}
	if s.Ins.ID > 0 {
		if canonical := s.effectiveSymbols().BySID(s.Ins.ID); canonical != nil {
			return canonical
		}
	}
	return s.Ins
}

// refMarketContext is the venue and the market label references of the job resolve in: those of the job's
// instrument, else the venue of the job's exchange / the first instrument of the catalog. The label is "" when the
// job's instrument belongs to no market and the runtime has several.
func (s *StratJob) refMarketContext() (exgName, label string) {
	symbols := s.effectiveSymbols()
	if sym := s.refSymbol(); sym != nil {
		exgName = symbols.VenueOf(sym)
		if market := symbols.MarketFor(sym); market != nil {
			label = market.Label
		}
	}
	if exgName == "" {
		if exgObj := s.effectiveExchange(); exgObj != nil {
			if info := exgObj.Info(); info != nil {
				exgName = info.ID
			}
		}
	}
	if exgName == "" && symbols != nil {
		for _, item := range symbols.ListVenue("") {
			if item != nil {
				exgName = symbols.VenueOf(item)
				break
			}
		}
	}
	return exgName, label
}

// lookupRef finds a reference symbol: in the job's market first (a short name such as a base currency is expanded
// by that market's quote preference), then in any market of the runtime (`label@symbol` names one), then among the
// instruments of the job's venue (reference data no market lists). A symbol that several markets list is an error.
func lookupRef(symbols *ormCatalog.Catalog, cur *orm.Instrument, exgName, label, symbol string) (*orm.Instrument, *errs.Error) {
	if symbols == nil || symbol == "" {
		return nil, nil
	}
	if split, plain := symbols.SplitPairName(symbol); split != "" {
		label, symbol = split, plain
	}
	if label != "" {
		if market := symbols.Markets().Get(label); market != nil {
			if item, err := symbols.Lookup(symbol, label); err == nil {
				return item, nil
			}
			if name, err := symbols.MarketSymbol(market, symbol); err == nil && name != symbol {
				if item, err := symbols.Lookup(name, label); err == nil {
					return item, nil
				}
			}
		}
	}
	item, err := symbols.Lookup(symbol)
	if err != nil && strings.Contains(err.Short(), "ambiguous") {
		return nil, err
	}
	if item == nil && exgName != "" {
		item = symbols.ResolveVenue(exgName, symbol)
	}
	if item == nil {
		item = refByBase(symbols, cur, exgName, symbol)
	}
	return item, nil
}

// refByBase reads a short name as a base currency / root: the one instrument of the venue that has that base and
// the contract form and currencies (asset, kind, inverse, quote, settle) of the job's own instrument. It serves
// catalogs without bound markets; the fields come from the instruments, nothing is parsed from the names.
func refByBase(symbols *ormCatalog.Catalog, cur *orm.Instrument, exgName, base string) *orm.Instrument {
	if cur == nil || base == "" {
		return nil
	}
	var found *orm.Instrument
	for _, item := range symbols.ListVenue(exgName) {
		if item == nil || item.Base != base || item.Asset != cur.Asset || item.Kind != cur.Kind || item.Inverse != cur.Inverse ||
			item.Quote != cur.Quote || (!cur.Inverse && item.Settle != cur.Settle) {
			continue
		}
		if found != nil {
			return nil
		}
		found = item
	}
	return found
}

func (s *StratJob) resolveRefExSymbol(symbol string, ensure bool) *orm.Instrument {
	if s == nil {
		return nil
	}
	symbols := s.effectiveSymbols()
	symbol = strings.TrimSpace(symbol)
	if symbol == "" || symbol == "_cur_" {
		if s.Ins == nil {
			return nil
		}
		if symbols != nil {
			if canonical := canonicalDataSubSymbol(symbols, s.Ins); canonical != nil {
				return canonical
			}
		}
		return s.Ins
	}

	exgName, label := s.refMarketContext()
	if symbols == nil {
		if ensure {
			return s.unresolvedRef(exgName, symbol)
		}
		return nil
	}
	item, err := lookupRef(symbols, s.refSymbol(), exgName, label, symbol)
	if err != nil {
		log.Error("reference symbol is ambiguous", zap.String("symbol", symbol), zap.Error(err))
		if ensure {
			return s.unresolvedRef(exgName, symbol)
		}
		return nil
	}
	if item != nil {
		return item
	}
	if ensure && !s.planning() {
		// the canonical name the job's market gives the symbol (a short name is expanded), else the name itself
		cand := symbol
		if _, plain := symbols.SplitPairName(symbol); plain != symbol {
			cand = plain
		}
		if market := symbols.Markets().Get(label); market != nil {
			if name, err := symbols.MarketSymbol(market, cand); err == nil {
				cand = name
			}
		}
		exgObj := s.effectiveExchange()
		cfg := s.effectiveConfig()
		coreState := s.effectiveCore()
		if symbols.Storage() != nil {
			var ensureErr *errs.Error
			if exgObj != nil {
				if cfg != nil {
					ensureErr = download.EnsureCurSymbolsWithRuntimeConfigRetired(s.jobContext(), symbols, exgObj, []string{cand}, cfg, "", coreState, true)
				} else {
					ensureErr = download.EnsureCurSymbolsWithRuntimeConfig(s.jobContext(), symbols, exgObj, []string{cand}, nil, "", coreState)
				}
			}
			// a name the venue rejects stays unresolved (no sid): registering it would put a made-up instrument in the catalog
			rejected := ensureErr != nil && ensureErr.Code == core.ErrInvalidSymbol
			if it, _ := lookupRef(symbols, s.refSymbol(), exgName, label, cand); it == nil && !rejected && exgName != "" && label != "" {
				_ = symbols.EnsureInstruments(s.jobContext(), []*orm.Instrument{s.unresolvedRef(exgName, cand)}, exgName)
			}
		} else if exgObj != nil {
			if mar, err := exgObj.GetMarket(cand); err == nil && mar != nil {
				info := exgObj.Info()
				eName := exgName
				if info != nil && eName == "" {
					eName = info.ID
				}
				if it, err := orm.NewInstrument(eName, info, mar); err == nil {
					if it.Symbol == "" {
						it.Symbol = cand
					}
					it.ID = symbols.NextSID()
					_ = symbols.CacheChecked(it)
				}
			}
		}
		if it, _ := lookupRef(symbols, s.refSymbol(), exgName, label, cand); it != nil {
			return it
		}
		return s.unresolvedRef(exgName, cand)
	}
	if ensure {
		return s.unresolvedRef(exgName, symbol)
	}
	return nil
}

// unresolvedRef is the identity of a reference the catalog does not know yet (no sid): symbol on the job's venue,
// with the asset class, contract form and currencies' roles of the job's own instrument.
func (s *StratJob) unresolvedRef(scope, symbol string) *orm.Instrument {
	item := &orm.Instrument{Scope: scope, Symbol: symbol}
	if cur := s.refSymbol(); cur != nil {
		item.Asset, item.Kind, item.Inverse = cur.Asset, cur.Kind, cur.Inverse
	}
	return item
}
