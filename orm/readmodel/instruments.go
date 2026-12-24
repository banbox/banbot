package readmodel

import (
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
)

// Instrument is one instrument of the master as the read model publishes it. Money-like and rule facts that only
// the trading engine needs (fee schedules, margin tiers, rule patches) are not part of it.
type Instrument struct {
	Sid int32 `json:"sid"`
	// Scope is the identity namespace: the ISO 10383 MIC of the listing exchange when the instrument has one, else
	// the venue id, "custom" for user data. For instruments carried over from the former exsymbol catalog it is
	// exg_real when that was non-empty, else exchange (the venue); see Venues for the original venue name.
	Scope         string  `json:"scope"`
	Symbol        string  `json:"symbol"` // identity is (scope, symbol)
	Asset         string  `json:"asset"`  // crypto stock etf index future forex cfd bond
	Kind          string  `json:"kind"`   // spot perp future option
	Inverse       bool    `json:"inverse"`
	Product       string  `json:"product"`
	Base          string  `json:"base"`
	Quote         string  `json:"quote"`
	Settle        string  `json:"settle"`
	Multiplier    float64 `json:"multiplier"`
	Tick          float64 `json:"tick"`
	Lot           float64 `json:"lot"`
	MinQty        float64 `json:"min_qty"`
	ListMs        int64   `json:"list_ms"`
	DelistMs      int64   `json:"delist_ms"`
	Expiry        int64   `json:"expiry"`
	Strike        float64 `json:"strike"`
	OptType       string  `json:"opt_type"`
	UnderlyingSid int32   `json:"underlying_sid"`
	CalendarID    string  `json:"calendar_id"`
	TZ            string  `json:"tz"`
	Status        string  `json:"status"` // "" = normal
	Combined      bool    `json:"combined"`
	// FactsPending is true while the row holds identity, listing state and (at most) the currencies its symbol
	// names: it was carried over from the former exsymbol catalog and no venue market table has described it
	// yet, so tick, lot, min_qty, multiplier, calendar_id and tz are unknown (0 or "") until the first market
	// sync of a run completes it. quote and settle may also be empty then when the symbol names no pair.
	FactsPending bool `json:"facts_pending"`
	// Ver is the effective time of the stored version, UTC microseconds.
	Ver int64 `json:"ver"`
	// Names are the display names, at most one per language, ordered by lang; [] when none is stored.
	Names []Name `json:"names"`
	// Venues are the sources (venue ids) that carry an alias of the instrument, sorted. A migrated instrument
	// keeps the exchange name of the former exsymbol row here (its alias source), also when its Scope became the
	// listing MIC; [] when it has no alias.
	Venues []string `json:"venues"`
}

// Name is the display name of an instrument in one language. Lang is a language tag ("zh", "en", "zh-HK", "ko").
// Source is where the name comes from: the venue id whose market table reported it, or "user" for a name a user
// supplied. A user name wins over a venue name of the same language, and a language never falls back to another.
type Name struct {
	Lang   string `json:"lang"`
	Name   string `json:"name"`
	Source string `json:"source"`
}

// InstrumentDetail is an Instrument with the extra facts only a single-instrument lookup returns.
type InstrumentDetail struct {
	Instrument
	MarginRate  float64 `json:"margin_rate"`
	MaxLeverage float64 `json:"max_leverage"`
	Maker       float64 `json:"maker"`
	Taker       float64 `json:"taker"`
	Fractional  bool    `json:"fractional"`
	// Aliases are the ids other sources (venues) use for the instrument.
	Aliases []Alias `json:"aliases"`
}

// Alias is the id of an instrument at another source.
type Alias struct {
	Source  string `json:"source"`
	RawID   string `json:"raw_id"`
	StartMs int64  `json:"start_ms"`
	EndMs   int64  `json:"end_ms"` // 0 = open ended
}

func newInstrument(ins *orm.Instrument) Instrument {
	return Instrument{
		Sid: ins.ID, Scope: ins.Scope, Symbol: ins.Symbol, Asset: ins.Asset, Kind: ins.Kind, Inverse: ins.Inverse,
		Product: ins.Product, Base: ins.Base, Quote: ins.Quote, Settle: ins.Settle, Multiplier: ins.Multiplier,
		Tick: ins.Tick, Lot: ins.Lot, MinQty: ins.MinQty, ListMs: ins.ListMs, DelistMs: ins.DelistMs,
		Expiry: ins.Expiry, Strike: ins.Strike, OptType: ins.OptType, UnderlyingSid: ins.UnderlyingSid,
		CalendarID: ins.CalendarID, TZ: ins.TZ, Status: ins.Status, Combined: ins.Combined, FactsPending: ins.Factless(), Ver: ins.Ver,
		Names: []Name{}, Venues: []string{},
	}
}

// MarketFilter selects the instruments of a configured market (config `markets.<label>`): those a venue of the
// market lists, narrowed by the market's asset/kind/quote/settle filters exactly as the runtime does.
type MarketFilter struct {
	Label string
	ctx   *exgmarket.MarketCtx
}

// NewMarketFilter builds the filter of a configured market.
func NewMarketFilter(label string, cfg *config.MarketConfig) (*MarketFilter, error) {
	if cfg == nil {
		return nil, argError("market %q is not configured", label)
	}
	ctx := &exgmarket.MarketCtx{
		Label: label, Profile: cfg.Profile, Type: cfg.Type,
		Assets: slices.Clone(cfg.Asset), Kinds: slices.Clone(cfg.Kind), Quotes: slices.Clone(cfg.Quote),
		Settles: slices.Clone(cfg.Settle),
	}
	if id := cfg.DataVenue(); id != "" {
		ctx.Data = &exgmarket.Venue{ID: id}
	}
	if id := cfg.TradeVenue(); id != "" {
		ctx.Trade = &exgmarket.Venue{ID: id}
	}
	return &MarketFilter{Label: label, ctx: ctx}, nil
}

// Venues are the data and trade venue ids of the market.
func (m *MarketFilter) Venues() []string { return m.venues() }

// accepts is the market's decision for one instrument: a venue of the market lists it (its scope is that venue or
// the venue has an alias of it, listed) and the market's asset/kind/quote/settle filters take it.
func (m *MarketFilter) accepts(ins *orm.Instrument, listed map[int32]bool) bool {
	return (listed[ins.ID] || slices.Contains(m.venues(), ins.Scope)) && m.ctx.Accepts(ins.Asset, ins.Kind, ins.Quote, ins.Settle)
}

// InMarket reports which of the instruments sids belong to the market: the same decision SearchInstruments takes
// with InstrumentQuery.Market, for callers that hold sids already. Unknown sids are false.
func (r *Reader) InMarket(ctx context.Context, m *MarketFilter, sids ...int32) (map[int32]bool, error) {
	if m == nil {
		return nil, argError("a market filter is required")
	}
	rows, err := catalog.On(r.q).ListInstrumentsByIDs(ctx, sids)
	if err != nil {
		return nil, err
	}
	listed, err := r.venueListings(ctx, m)
	if err != nil {
		return nil, err
	}
	out := make(map[int32]bool, len(sids))
	for _, sid := range sids {
		out[sid] = false
	}
	for _, ins := range rows {
		out[ins.ID] = m.accepts(ins, listed)
	}
	return out, nil
}

// aliasSids are the sids that have an alias from any of the venues.
func (r *Reader) aliasSids(ctx context.Context, venues []string) (map[int32]bool, error) {
	if len(venues) == 0 {
		return nil, nil
	}
	out := make(map[int32]bool)
	for _, venue := range venues {
		aliases, err := catalog.On(r.q).ListAliases(ctx, venue)
		if err != nil {
			return nil, err
		}
		for _, a := range aliases {
			out[a.Sid] = true
		}
	}
	return out, nil
}

func (m *MarketFilter) venues() []string {
	var out []string
	for _, id := range []string{m.ctx.DataVenueID(), m.ctx.TradeVenueID()} {
		if id != "" && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// InstrumentQuery filters and pages the instrument search. Empty fields do not filter; the lists match any of
// their values. Results are ordered by sid, or by relevance when Rank is set, and paged with Cursor.
type InstrumentQuery struct {
	// Scopes match Instrument.Scope: the listing exchange (MIC) of a listed instrument, the venue id of a crypto
	// or OTC one.
	Scopes []string
	// Venues match the venues that carry the instrument: an instrument matches when its Scope is one of them or
	// one of them is a source of its aliases (Instrument.Venues). A stock listed on XSHG and served by the tushare
	// venue is found by Scopes ["XSHG"] and by Venues ["tushare"].
	Venues  []string
	Assets  []string
	Kinds   []string
	Market  *MarketFilter
	Keyword string // case-insensitive substring of symbol, base, product, raw alias id or a display name (any language or source)
	// Rank orders the matches by relevance instead of by sid (see rankInstruments), for searches a person reads.
	// A ranked cursor belongs to ranked searches only.
	Rank   bool
	Cursor string // Next of the previous page
	Limit  int    // 1..MaxLimit, 0 = DefaultLimit
}

// Paging bounds of the search.
const (
	DefaultLimit = 100
	MaxLimit     = 500
)

// InstrumentPage is one page of the search.
type InstrumentPage struct {
	Items []Instrument `json:"items"`
	// Total is the number of instruments that match the filters, over all pages.
	Total int `json:"total"`
	// Next is the cursor of the following page, "" on the last one. Treat it as opaque.
	Next string `json:"next"`
}

const cursorPrefix = "v1."

func parseCursor(cursor string) (int32, error) {
	if cursor == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(strings.TrimPrefix(cursor, cursorPrefix), 10, 32)
	if err != nil || n < 0 || !strings.HasPrefix(cursor, cursorPrefix) {
		return 0, argError("invalid cursor")
	}
	return int32(n), nil
}

// SearchInstruments lists the current version of the live instruments that match q.
func (r *Reader) SearchInstruments(ctx context.Context, q InstrumentQuery) (*InstrumentPage, error) {
	var after int32
	offset := 0
	var err error
	if q.Rank {
		offset, err = parseRankCursor(q.Cursor)
	} else {
		after, err = parseCursor(q.Cursor)
	}
	if err != nil {
		return nil, err
	}
	limit := q.Limit
	if limit == 0 {
		limit = DefaultLimit
	}
	if limit < 0 || limit > MaxLimit {
		return nil, argError("limit must be between 1 and %d", MaxLimit)
	}
	store := catalog.On(r.q)
	// scope, asset and kind are evaluated by the database; matchInstrument still applies every filter, so the
	// result does not depend on how much of it the database narrowed.
	rows, err := store.QueryInstruments(ctx, catalog.InstrumentFilter{Scopes: q.Scopes, Assets: q.Assets, Kinds: q.Kinds})
	if err != nil {
		return nil, err
	}
	listed, err := r.venueListings(ctx, q.Market)
	if err != nil {
		return nil, err
	}
	onVenues, err := r.aliasSids(ctx, q.Venues)
	if err != nil {
		return nil, err
	}
	keyword := strings.ToLower(strings.TrimSpace(q.Keyword))
	var raw map[int32][]string
	var names map[int32][]catalog.InstrumentName
	if keyword != "" {
		if raw, err = r.rawIDs(ctx); err != nil {
			return nil, err
		}
		if names, err = r.names(ctx, nil); err != nil {
			return nil, err
		}
	}
	page := &InstrumentPage{Items: []Instrument{}}
	var ranked []*orm.Instrument
	for _, ins := range rows {
		if !matchInstrument(ins, q, keyword, listed, onVenues, raw, names) {
			continue
		}
		page.Total++
		if q.Rank {
			ranked = append(ranked, ins)
			continue
		}
		switch {
		case ins.ID <= after:
		case len(page.Items) < limit:
			page.Items = append(page.Items, newInstrument(ins))
		case page.Next == "":
			// a further match proves another page exists
			page.Next = cursorPrefix + strconv.Itoa(int(page.Items[limit-1].Sid))
		}
	}
	if q.Rank {
		rankInstruments(ranked, rows, keyword, raw, names, r.now())
		for i := offset; i < len(ranked) && i-offset < limit; i++ {
			page.Items = append(page.Items, newInstrument(ranked[i]))
		}
		if offset+limit < len(ranked) {
			page.Next = rankCursorPrefix + strconv.Itoa(offset+limit)
		}
	}
	if len(page.Items) > 0 {
		sids := make([]int32, len(page.Items))
		for i := range page.Items {
			sids[i] = page.Items[i].Sid
		}
		if names == nil { // a keyword search read them all
			if names, err = r.names(ctx, sids); err != nil {
				return nil, err
			}
		}
		venues, err := r.venuesOf(ctx, sids)
		if err != nil {
			return nil, err
		}
		for i := range page.Items {
			page.Items[i].Names = chooseNames(names[page.Items[i].Sid], page.Items[i].Scope)
			page.Items[i].Venues = venues[page.Items[i].Sid]
			if page.Items[i].Venues == nil {
				page.Items[i].Venues = []string{}
			}
		}
	}
	return page, nil
}

// venuesOf reads the alias sources of sids: sid -> sorted distinct sources.
func (r *Reader) venuesOf(ctx context.Context, sids []int32) (map[int32][]string, error) {
	aliases, err := catalog.On(r.q).ListAliasesBySids(ctx, sids)
	if err != nil {
		return nil, err
	}
	out := make(map[int32][]string)
	for _, a := range aliases {
		if !slices.Contains(out[a.Sid], a.Source) {
			out[a.Sid] = append(out[a.Sid], a.Source)
		}
	}
	for _, list := range out {
		slices.Sort(list)
	}
	return out, nil
}

// names reads the stored display names of sids (nil = all), grouped by sid.
func (r *Reader) names(ctx context.Context, sids []int32) (map[int32][]catalog.InstrumentName, error) {
	rows, err := catalog.On(r.q).ListInstrumentNames(ctx, sids, "")
	if err != nil {
		return nil, err
	}
	out := make(map[int32][]catalog.InstrumentName)
	for _, row := range rows {
		out[row.Sid] = append(out[row.Sid], row)
	}
	return out, nil
}

// chooseNames picks one name per language: the user's, else the one the instrument's own scope (the venue that
// lists it) reported, else the first source in alphabetical order. The result is ordered by language.
func chooseNames(rows []catalog.InstrumentName, scope string) []Name {
	best := make(map[string]catalog.InstrumentName)
	rank := func(n catalog.InstrumentName) int {
		switch n.Source {
		case catalog.NameSourceUser:
			return 0
		case scope:
			return 1
		}
		return 2
	}
	for _, n := range rows {
		cur, ok := best[n.Lang]
		if !ok || rank(n) < rank(cur) || rank(n) == rank(cur) && n.Source < cur.Source {
			best[n.Lang] = n
		}
	}
	out := make([]Name, 0, len(best))
	for _, n := range best {
		out = append(out, Name{Lang: n.Lang, Name: n.Name, Source: n.Source})
	}
	slices.SortFunc(out, func(a, b Name) int { return strings.Compare(a.Lang, b.Lang) })
	return out
}

func matchInstrument(ins *orm.Instrument, q InstrumentQuery, keyword string, listed, onVenues map[int32]bool, raw map[int32][]string,
	names map[int32][]catalog.InstrumentName) bool {
	if len(q.Scopes) > 0 && !slices.Contains(q.Scopes, ins.Scope) ||
		len(q.Assets) > 0 && !slices.Contains(q.Assets, ins.Asset) ||
		len(q.Kinds) > 0 && !slices.Contains(q.Kinds, ins.Kind) {
		return false
	}
	if len(q.Venues) > 0 && !onVenues[ins.ID] && !slices.Contains(q.Venues, ins.Scope) {
		return false
	}
	if q.Market != nil && !q.Market.accepts(ins, listed) {
		return false
	}
	if keyword == "" {
		return true
	}
	for _, text := range append([]string{ins.Symbol, ins.Base, ins.Product}, raw[ins.ID]...) {
		if strings.Contains(strings.ToLower(text), keyword) {
			return true
		}
	}
	for _, n := range names[ins.ID] {
		if strings.Contains(strings.ToLower(n.Name), keyword) {
			return true
		}
	}
	return false
}

// venueListings are the sids a market's venues list through aliases (instruments scoped to another exchange).
func (r *Reader) venueListings(ctx context.Context, market *MarketFilter) (map[int32]bool, error) {
	if market == nil {
		return nil, nil
	}
	out := make(map[int32]bool)
	for _, venue := range market.venues() {
		aliases, err := catalog.On(r.q).ListAliases(ctx, venue)
		if err != nil {
			return nil, err
		}
		for _, a := range aliases {
			out[a.Sid] = true
		}
	}
	return out, nil
}

func (r *Reader) rawIDs(ctx context.Context) (map[int32][]string, error) {
	aliases, err := catalog.On(r.q).ListAliases(ctx, "")
	if err != nil {
		return nil, err
	}
	out := make(map[int32][]string)
	for _, a := range aliases {
		out[a.Sid] = append(out[a.Sid], a.RawID)
	}
	return out, nil
}

// GetInstrument returns the live instrument sid with its aliases, nil when it is unknown or deleted.
func (r *Reader) GetInstrument(ctx context.Context, sid int32) (*InstrumentDetail, error) {
	store := catalog.On(r.q)
	rows, err := store.ListInstrumentsByIDs(ctx, []int32{sid})
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	ins := rows[0]
	detail := &InstrumentDetail{
		Instrument: newInstrument(ins), MarginRate: ins.MarginRate, MaxLeverage: ins.MaxLeverage,
		Maker: ins.Maker, Taker: ins.Taker, Fractional: ins.Fractional, Aliases: []Alias{},
	}
	names, err := r.names(ctx, []int32{sid})
	if err != nil {
		return nil, err
	}
	detail.Names = chooseNames(names[sid], ins.Scope)
	aliases, err := store.ListAliasesBySids(ctx, []int32{sid})
	if err != nil {
		return nil, err
	}
	for _, a := range aliases {
		detail.Aliases = append(detail.Aliases, Alias{Source: a.Source, RawID: a.RawID, StartMs: a.StartMs, EndMs: a.EndMs})
		if !slices.Contains(detail.Venues, a.Source) {
			detail.Venues = append(detail.Venues, a.Source)
		}
	}
	slices.Sort(detail.Venues)
	return detail, nil
}

// ScopeSummary is the number of live instruments of one scope, by asset class.
type ScopeSummary struct {
	Scope       string         `json:"scope"`
	Instruments int            `json:"instruments"`
	Assets      map[string]int `json:"assets"`
}

// ListScopes summarizes the live instruments per scope, ordered by scope.
func (r *Reader) ListScopes(ctx context.Context) ([]ScopeSummary, error) {
	counts, err := catalog.On(r.q).ScopeAssetCounts(ctx) // grouped by the database: no instrument row is read
	if err != nil {
		return nil, err
	}
	out := make([]ScopeSummary, 0, len(counts))
	for _, c := range counts { // ordered by scope
		if n := len(out); n == 0 || out[n-1].Scope != c.Scope {
			out = append(out, ScopeSummary{Scope: c.Scope, Assets: map[string]int{}})
		}
		s := &out[len(out)-1]
		s.Instruments += c.Count
		s.Assets[c.Asset] += c.Count
	}
	return out, nil
}

// MarketSummary describes one configured market and how many live instruments it selects.
type MarketSummary struct {
	Label       string   `json:"label"`
	Profile     string   `json:"profile"`
	DataVenue   string   `json:"data_venue"`
	TradeVenue  string   `json:"trade_venue"` // "" = research and backtest only
	Type        string   `json:"type"`
	Assets      []string `json:"assets"`
	Kinds       []string `json:"kinds"`
	Quotes      []string `json:"quotes"`
	Settles     []string `json:"settles"`
	Instruments int      `json:"instruments"`
	// Rules is the default layer of the market's rule profile (description, time zone, session modes); null
	// when the profile is unknown.
	Rules *ProfileView `json:"rules"`
}

// SummarizeMarkets reports every configured market (by label) with the number of live instruments it selects.
func (r *Reader) SummarizeMarkets(ctx context.Context, markets map[string]*config.MarketConfig) ([]MarketSummary, error) {
	labels := make([]string, 0, len(markets))
	for label := range markets {
		labels = append(labels, label)
	}
	slices.Sort(labels)
	out := make([]MarketSummary, 0, len(labels))
	for _, label := range labels {
		cfg := markets[label]
		filter, err := NewMarketFilter(label, cfg)
		if err != nil {
			return nil, err
		}
		page, err := r.SearchInstruments(ctx, InstrumentQuery{Market: filter, Limit: 1})
		if err != nil {
			return nil, err
		}
		rules, err := ProfileOf(cfg.Profile)
		if err != nil {
			return nil, err
		}
		out = append(out, MarketSummary{
			Label: label, Profile: cfg.Profile, DataVenue: cfg.DataVenue(), TradeVenue: cfg.TradeVenue(), Type: cfg.Type,
			Assets: nonNil(cfg.Asset), Kinds: nonNil(cfg.Kind), Quotes: nonNil(cfg.Quote), Settles: nonNil(cfg.Settle),
			Instruments: page.Total, Rules: rules,
		})
	}
	return out, nil
}

func nonNil(v []string) []string {
	if v == nil {
		return []string{}
	}
	return slices.Clone(v)
}
