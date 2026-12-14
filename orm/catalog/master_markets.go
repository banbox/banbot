package catalog

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/exg/calendarsync"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/market/calendar"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// maxListedGaps bounds the instruments an ErrFactsMissing message names.
const maxListedGaps = 20

// UsesStoredMaster reports whether a run resolves the instruments of a venue from the stored instrument master
// (instrument / instrument_ver) instead of a venue market table: a back-test or data run with no
// `venues.<venue>.market_snapshot`, offline (`--net-off` or a venue whose network is disabled), on a venue that
// cannot serve a market table without the network. A venue that already holds a table, or loads one offline (the
// adapter's cache), keeps it. The decision is made once per venue and market type and kept on the catalog.
// state may be nil (then false).
func UsesStoredMaster(state *Catalog, exchange banexg.Venue, load MarketLoad) bool {
	if state == nil || exchange == nil || exchange.Info() == nil || !marketSnapshotModeFor(load.Core) {
		return false
	}
	if hasConfiguredMarketSnapshotForConfig(load.Config, exgvenue.VenueID(exchange), load.Core) {
		return false
	}
	if !load.Core.NetDisabled() && !exchange.GetNetDisable() {
		return false
	}
	info := exchange.Info()
	key := info.ID + "|" + info.MarketType
	if decided, ok := state.masterVenues.Load(key); ok {
		return decided.(*masterDecision).use
	}
	d := &masterDecision{use: len(exchange.GetCurMarkets()) == 0}
	if d.use {
		markets, err := exchange.LoadMarkets(false, nil)
		d.use = err != nil
		if err == nil {
			if markets == nil {
				markets = banexg.MarketMap{}
			}
			d.probed.Store(&markets) // the first LoadMarkets of the run reuses what the probe fetched
		}
	}
	state.masterVenues.Store(key, d)
	return d.use
}

// masterDecision is the memo of UsesStoredMaster for one venue and market type.
type masterDecision struct {
	use    bool
	probed atomic.Pointer[banexg.MarketMap]
}

// takeProbedMarkets returns, once, the market table the UsesStoredMaster probe loaded from the venue.
func takeProbedMarkets(state *Catalog, exchange banexg.Venue) banexg.MarketMap {
	if state == nil || exchange == nil || exchange.Info() == nil {
		return nil
	}
	info := exchange.Info()
	if decided, ok := state.masterVenues.Load(info.ID + "|" + info.MarketType); ok {
		if m := decided.(*masterDecision).probed.Swap(nil); m != nil {
			return *m
		}
	}
	return nil
}

// MasterFactGap is one stored instrument whose facts are not enough to replay it.
type MasterFactGap struct {
	Sid     int32    `json:"sid"`
	Key     string   `json:"key"`
	Missing []string `json:"missing"`
}

// MasterFactsError builds the ErrFactsMissing error naming every gap (at most maxListedGaps are spelled out).
func MasterFactsError(venue string, gaps []MasterFactGap) *errs.Error {
	parts := make([]string, 0, min(len(gaps), maxListedGaps))
	for i, g := range gaps {
		if i == maxListedGaps {
			parts = append(parts, fmt.Sprintf("... and %d more", len(gaps)-maxListedGaps))
			break
		}
		parts = append(parts, fmt.Sprintf("sid=%d %s missing [%s]", g.Sid, g.Key, strings.Join(g.Missing, ",")))
	}
	return errs.NewMsg(core.ErrFactsMissing, "stored instrument master of venue %s lacks facts (facts_pending): %s; "+
		"complete it with an online market sync of the venue or set venues.%s.market_snapshot", venue, strings.Join(parts, "; "), venue)
}

// MasterGaps lists the factless instruments among list, ordered by sid.
func MasterGaps(list []*orm.Instrument) []MasterFactGap {
	var gaps []MasterFactGap
	for _, ins := range list {
		if missing := ins.MissingFacts(); len(missing) > 0 {
			gaps = append(gaps, MasterFactGap{Sid: ins.ID, Key: ins.Key(), Missing: missing})
		}
	}
	slices.SortFunc(gaps, func(a, b MasterFactGap) int { return int(a.Sid) - int(b.Sid) })
	return gaps
}

// ResolveStoredMaster returns the stored instruments a venue names by symbols (its aliases, else its own scope),
// a clone each. A symbol the master does not know is ErrInvalidSymbol; instruments without facts are
// ErrFactsMissing listing every one.
func ResolveStoredMaster(state *Catalog, venue string, symbols []string) ([]*orm.Instrument, *errs.Error) {
	out := make([]*orm.Instrument, 0, len(symbols))
	var unknown []string
	for _, symbol := range symbols {
		ins := state.ResolveVenue(venue, symbol)
		if ins == nil {
			unknown = append(unknown, symbol)
			continue
		}
		out = append(out, ins.Clone())
	}
	if len(unknown) > 0 {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "symbols %s are not in the stored instrument master of venue %s", strings.Join(unknown, ","), venue)
	}
	if gaps := MasterGaps(out); len(gaps) > 0 {
		return nil, MasterFactsError(venue, gaps)
	}
	return out, nil
}

// MarketsFromMaster is the venue market table the stored master of the catalog describes (see BuildMasterMarkets).
func MarketsFromMaster(state *Catalog, info *banexg.ExgInfo) (banexg.MarketMap, []MasterFactGap) {
	list := state.ListSession(info.ID, info.MarketType)
	rows := make([]*orm.Instrument, 0, len(list))
	rawIDs := make(map[int32]string, len(list))
	for sid, ins := range list {
		rows = append(rows, ins)
		for _, a := range state.Aliases(sid) {
			if a.Source == info.ID && a.EndMs == 0 {
				rawIDs[sid] = a.RawID
				break
			}
		}
	}
	return BuildMasterMarkets(info.ID, info.MarketType, rows, rawIDs, nil)
}

// BuildMasterMarkets is the venue market table the stored instruments describe: one market per instrument of
// marketType, keyed by the venue's symbol (rawIDs by sid; an instrument scoped to the venue itself is its own
// symbol). Instruments without facts are left out and returned as gaps. The table carries identity, currencies,
// contract form, precision, limits, contract size, tick ladder, status and time zone; adapter-private extras
// are not stored. rows must already be limited to the instruments the venue lists.
//
// templates (calendar id -> stored calendar template, calendarsync.CalendarTemplateJSON) makes the table
// reproduce the calendar of every instrument for a snapshot file: sessions and exchange are restored from the
// template, and an instrument whose calendar id the snapshot would derive differently is a gap
// ("calendar_template") instead of a market. nil = the table is only installed on the venue session, where the
// calendar ids are never derived again.
func BuildMasterMarkets(venue, marketType string, rows []*orm.Instrument, rawIDs map[int32]string, templates map[string]string) (banexg.MarketMap, []MasterFactGap) {
	markets := make(banexg.MarketMap)
	var factless []*orm.Instrument
	var gaps []MasterFactGap
	for _, ins := range rows {
		if exgmarket.MarketTypeOf(ins.Kind, ins.Inverse) != marketType {
			continue
		}
		rawID := rawIDs[ins.ID]
		if rawID == "" && ins.Scope == venue {
			rawID = ins.Symbol
		}
		if rawID == "" {
			continue
		}
		if ins.Factless() {
			factless = append(factless, ins)
			continue
		}
		m := marketOfInstrument(venue, marketType, ins, rawID)
		if templates != nil {
			if !restoreCalendar(venue, marketType, ins, m, templates[ins.CalendarID]) {
				gaps = append(gaps, MasterFactGap{Sid: ins.ID, Key: ins.Key(), Missing: []string{"calendar_template"}})
				continue
			}
		}
		markets[rawID] = m
	}
	return markets, append(MasterGaps(factless), gaps...)
}

// restoreCalendar gives m the sessions and calendar exchange of the stored calendar of ins and reports whether
// calendarsync.CalendarRefOf then derives the id the instrument has.
func restoreCalendar(venue, marketType string, ins *orm.Instrument, m *banexg.Market, template string) bool {
	if template != "" {
		var doc struct {
			TZ       string               `json:"tz"`
			Sessions []banexg.SessionSpec `json:"sessions"`
		}
		if json.Unmarshal([]byte(template), &doc) != nil {
			return false
		}
		m.Sessions, m.TimeZone = doc.Sessions, doc.TZ
	}
	// the calendar id names its exchange: "<exchange>" or "<exchange>@<hash>" (a venue-and-symbol id has a colon)
	if base, _, _ := strings.Cut(ins.CalendarID, "@"); base != "" && ins.CalendarID != calendar.FullDayID && !strings.Contains(base, ":") {
		switch {
		case m.ExgReal == "":
			m.ExgReal = base // a listing code that is not a MIC (the scope stays the venue)
		case m.ListingMIC() != base:
			m.Calendar = base // the calendar follows another exchange than the listing one
		}
	}
	info := &banexg.ExgInfo{ID: venue, MarketType: marketType, FullDay: ins.CalendarID == calendar.FullDayID}
	id, err := calendarsync.CalendarID(info, m)
	return err == nil && id == ins.CalendarID
}

func marketOfInstrument(venue, marketType string, ins *orm.Instrument, rawID string) *banexg.Market {
	m := &banexg.Market{
		ID: rawID, Symbol: rawID, Base: ins.Base, Quote: ins.Quote, Settle: ins.Settle, Type: marketType,
		Asset: ins.Asset, Combined: ins.Combined, Status: ins.Status, Product: ins.Product,
		ContractSize: ins.Multiplier, Expiry: ins.Expiry, Strike: ins.Strike, OptionType: ins.OptType,
		MarginRate: ins.MarginRate, Maker: ins.Maker, Taker: ins.Taker, Created: ins.ListMs, TimeZone: ins.TZ,
		Active: ins.Status != rule.StatusSuspended,
	}
	m.Limits.Leverage.Max = ins.MaxLeverage
	m.Limits.Amount = banexg.LimitRange{Min: ins.MinQty, Max: ins.Rules.MaxQty}
	m.Limits.Cost.Min = ins.Rules.MinNotional
	if ins.Scope != venue {
		m.ExgReal = ins.Scope
	}
	switch ins.Kind {
	case orm.KindOption:
		m.Option, m.Contract = true, true
	case orm.KindPerp:
		m.Swap, m.Contract = true, true
	case orm.KindFuture:
		m.Future, m.Contract = true, true
	default:
		m.Spot = true
	}
	m.Inverse = ins.Inverse && m.Contract
	m.Linear = m.Contract && !ins.Inverse
	prec := &banexg.Precision{ModeBase: banexg.PrecModeDecimalPlace, ModeQuote: banexg.PrecModeDecimalPlace, Base: 8, Quote: 8}
	prec.Price, prec.ModePrice = stepPrecision(ins.Tick)
	prec.Amount, prec.ModeAmount = stepPrecision(ins.Rules.QtyStep)
	m.Precision = prec
	for _, band := range ins.TickLadder {
		m.Ticks = append(m.Ticks, banexg.PriceTick{Upto: band.Upto, Tick: band.Tick})
	}
	if ins.Lot > 0 || ins.Fractional {
		m.Stock = &banexg.StockSpec{LotSize: ins.Lot, Fractional: ins.Fractional}
	}
	return m
}

// stepPrecision is a precision of a step size: the step itself, else (unknown) eight decimal places.
func stepPrecision(step float64) (float64, int) {
	if step > 0 {
		return step, banexg.PrecModeTickSize
	}
	return 8, banexg.PrecModeDecimalPlace
}

// loadStoredMasterMarkets is LoadMarkets of a run that resolves instruments from the stored master: it reads the
// venue's rows (when load.Ctx is set), builds the venue table from them and installs it on the venue session, as a
// configured snapshot does. Rows without facts are not in the table; they are logged, and a run that names one
// fails with ErrFactsMissing (ResolveStoredMaster).
func loadStoredMasterMarkets(state *Catalog, exchange banexg.Venue, load MarketLoad) (banexg.MarketMap, *errs.Error) {
	info := exchange.Info()
	if load.Ctx != nil && state.Storage() != nil {
		if err := state.loadScopes(load.Ctx, info.ID); err != nil {
			return nil, err
		}
	}
	markets, gaps := MarketsFromMaster(state, info)
	if len(gaps) > 0 {
		log.Warn("stored instrument master has instruments without facts (facts_pending)",
			zap.String("venue", info.ID), zap.Int("count", len(gaps)), zap.String("first", gaps[0].Key))
	}
	setter, ok := exgvenue.Capability[banexg.MarketSetter](exchange)
	if !ok {
		return nil, errs.NewMsg(core.ErrBadConfig, "venue %s cannot install a market table from the stored master", info.ID)
	}
	setter.SetMarkets(markets)
	return markets, nil
}
