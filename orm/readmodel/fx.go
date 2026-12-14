package readmodel

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/series"
)

// FX paging bounds: a page holds at most MaxFXLimit rows or quotes.
const (
	DefaultFXLimit = 1000
	MaxFXLimit     = 5000
)

// FX quote sources (FXQuote.Source).
const (
	FXSourceIdentity    = "identity"    // from == to: 1
	FXSourceFixed       = "fixed"       // a configured fx_rates entry
	FXSourceStored      = "stored"      // the stored daily rates, direct, inverse or through the base currency
	FXSourceUnavailable = "unavailable" // no rate is known: the engine reports fx_unavailable
)

// fxReadEndMS is the upper bound of "everything stored" (2200-01-01), the engine's own bound.
const fxReadEndMS = int64(7258118400000)

const dayMS = int64(86_400_000)

// FXRatesQuery selects the stored daily rates of one currency pair, in the stored direction only.
type FXRatesQuery struct {
	Base, Quote string
	// StartMs and EndMs bound the day starts (the ts column), [StartMs, EndMs) in UTC ms; 0 = unbounded.
	StartMs, EndMs int64
	Limit          int // 1..MaxFXLimit, 0 = DefaultFXLimit
	Cursor         string
}

// FXRateRow is one stored daily rate.
type FXRateRow struct {
	TimeMs  int64   `json:"time_ms"`  // start of the day the rate is the close of
	KnownMs int64   `json:"known_ms"` // from this instant on the engine may use the rate (the end of the day)
	Rate    float64 `json:"rate"`     // one unit of base costs rate units of quote, as stored
	// Usable is false for a stored value the engine ignores (not positive or not finite).
	Usable bool `json:"usable"`
}

// FXRatesPage is one page of stored rates, ascending by day.
type FXRatesPage struct {
	Pair  string `json:"pair"` // BASE/QUOTE
	Base  string `json:"base"`
	Quote string `json:"quote"`
	Sid   int32  `json:"sid"` // sid of the pair's custom instrument, 0 when the pair is not stored
	// Stored tells that the pair BASE/QUOTE has an instrument; InverseStored that QUOTE/BASE has one. The engine
	// reads the inverse of a stored opposite pair, so InverseStored alone still converts (see ReadFXQuotes).
	Stored        bool        `json:"stored"`
	InverseStored bool        `json:"inverse_stored"`
	Items         []FXRateRow `json:"items"`
	Next          string      `json:"next"`
}

// fxInstruments finds the custom instruments of the given pairs ("BASE/QUOTE") with one keyed read.
func (r *Reader) fxInstruments(ctx context.Context, pairs ...string) (map[string]*orm.Instrument, error) {
	rows, err := catalog.On(r.q).QueryInstruments(ctx, catalog.InstrumentFilter{Scopes: []string{orm.ScopeCustom}, Symbols: pairs})
	if err != nil {
		if r.isMissingTable(err) {
			return map[string]*orm.Instrument{}, nil
		}
		return nil, fmt.Errorf("readmodel: fx instruments: %w", err)
	}
	out := make(map[string]*orm.Instrument, len(rows))
	for _, ins := range rows {
		out[ins.Symbol] = ins
	}
	return out, nil
}

func fxCurrency(name, what string) (string, error) {
	if name == "" {
		return "", argError("%s currency is required", what)
	}
	return name, nil
}

// ReadFXRates reads the stored daily rates of one pair as they are, keyed by the pair and paged by day. A pair
// that is not stored is an empty page (Stored false), not an error. Both backends return the same rows.
func (r *Reader) ReadFXRates(ctx context.Context, q FXRatesQuery) (*FXRatesPage, error) {
	base, err := fxCurrency(q.Base, "base")
	if err != nil {
		return nil, err
	}
	quote, err := fxCurrency(q.Quote, "quote")
	if err != nil {
		return nil, err
	}
	limit := q.Limit
	if limit == 0 {
		limit = DefaultFXLimit
	}
	if limit < 0 || limit > MaxFXLimit {
		return nil, argError("limit must be between 1 and %d", MaxFXLimit)
	}
	if q.StartMs < 0 || q.EndMs < 0 || q.EndMs > 0 && q.EndMs <= q.StartMs {
		return nil, argError("the window must satisfy 0 <= start < end")
	}
	cursor, hasCursor, err := parseTimeCursor(q.Cursor)
	if err != nil {
		return nil, err
	}
	pair, inverse := base+"/"+quote, quote+"/"+base
	page := &FXRatesPage{Pair: pair, Base: base, Quote: quote, Items: []FXRateRow{}}
	inss, err := r.fxInstruments(ctx, pair, inverse)
	if err != nil {
		return nil, err
	}
	_, page.InverseStored = inss[inverse]
	ins := inss[pair]
	if ins == nil {
		return page, nil
	}
	page.Stored, page.Sid = true, ins.ID
	start, end := q.StartMs, q.EndMs
	if end == 0 {
		end = fxReadEndMS
	}
	if hasCursor {
		start = max(start, cursor)
	}
	rows, rerr := r.fxStore().Read(ctx, refdata.NewFXRateSeriesInfo(), ins, start, end, limit+1)
	if rerr != nil {
		if r.isMissingTable(rerr) {
			return page, nil
		}
		return nil, rerr
	}
	if len(rows) > limit {
		page.Next = cursorPrefix + strconv.FormatInt(rows[limit].TimeMS, 10)
		rows = rows[:limit]
	}
	for _, row := range rows {
		rate, _ := row.FloatValueDefault(refdata.FieldFXRate)
		known := row.EndMS
		if known <= row.TimeMS {
			known = row.TimeMS
		}
		page.Items = append(page.Items, FXRateRow{TimeMs: row.TimeMS, KnownMs: known, Rate: finiteOrZero(rate),
			Usable: rate > 0 && !math.IsInf(rate, 0) && !math.IsNaN(rate)})
	}
	return page, nil
}

func finiteOrZero(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

func (r *Reader) fxStore() *series.SeriesStore {
	return series.NewSeriesStore(series.NewSeriesRepo(r.q.Storage()))
}

// FXQuotesQuery asks for the conversion rate the engine applies from one currency to another at given times.
// The times are AtMs, or the grid StartMs, StartMs+StepMs, ... below EndMs (StepMs 0 = one day).
type FXQuotesQuery struct {
	From, To string
	AtMs     []int64
	StartMs  int64
	EndMs    int64
	StepMs   int64
	Limit    int // 1..MaxFXLimit, 0 = DefaultFXLimit
	Cursor   string
	// Base is the currency a missing pair is converted through (the configuration's base_currency; the engine
	// triangulates through the account's base first). "" = no triangulation.
	Base string
	// Fixed are the configured fx_rates ("BASE/QUOTE" -> rate); the engine consults them before stored rates.
	Fixed map[string]float64
}

// FXQuote is the answer at one time.
type FXQuote struct {
	AtMs int64 `json:"at_ms"`
	// OK is false when no rate is known: the engine then treats the conversion as unavailable.
	OK bool `json:"ok"`
	// Rate is the value of one unit of From in To, null when not OK.
	Rate   *float64        `json:"rate"`
	Source string          `json:"source"`
	Legs   []refdata.FXLeg `json:"legs"` // the stored rows read: one for a direct or inverse pair, two through the base
}

// FXQuotesPage is one page of quotes in time order.
type FXQuotesPage struct {
	From  string    `json:"from"`
	To    string    `json:"to"`
	Base  string    `json:"base"`
	Items []FXQuote `json:"items"`
	Next  string    `json:"next"`
}

// ReadFXQuotes answers what the engine's FX lookup (refdata.FXRates, the provider the ledger, the reports and
// the universe filters use over the stored series) returns for each time: the newest stored rate whose day has
// ended at or before the time, direct, else inverse, else through Base; configured fixed rates first. No rule is
// repeated here: the lookup is the engine's. Prices of instruments that quote the pair (a layer the engine
// consults between fixed rates and stored rates while it runs) are runtime state and are not part of this read.
func (r *Reader) ReadFXQuotes(ctx context.Context, q FXQuotesQuery) (*FXQuotesPage, error) {
	from, err := fxCurrency(q.From, "from")
	if err != nil {
		return nil, err
	}
	to, err := fxCurrency(q.To, "to")
	if err != nil {
		return nil, err
	}
	limit := q.Limit
	if limit == 0 {
		limit = DefaultFXLimit
	}
	if limit < 0 || limit > MaxFXLimit {
		return nil, argError("limit must be between 1 and %d", MaxFXLimit)
	}
	times, next, err := fxQuoteTimes(q, limit)
	if err != nil {
		return nil, err
	}
	var loadErr error // the engine's provider treats a failed load as "no rate"; a read must tell the difference
	rates := refdata.NewFXRates(ctx, refdata.FXOptions{Base: q.Base, Loader: r.fxLoader(&loadErr)})
	page := &FXQuotesPage{From: from, To: to, Base: q.Base, Items: make([]FXQuote, 0, len(times)), Next: next}
	for _, at := range times {
		quote := FXQuote{AtMs: at, Legs: []refdata.FXLeg{}}
		switch {
		case from == to:
			quote.OK, quote.Source = true, FXSourceIdentity
			quote.Rate = fxRatePtr(1)
		default:
			if rate, ok := refdata.FixedRate(q.Fixed, from, to); ok {
				quote.OK, quote.Source, quote.Rate = true, FXSourceFixed, fxRatePtr(rate)
				break
			}
			rate, tr, ok := rates.Explain(from, to, at)
			if !ok {
				quote.Source = FXSourceUnavailable
				if loadErr != nil {
					return nil, fmt.Errorf("readmodel: fx rates: %w", loadErr)
				}
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				break
			}
			quote.OK, quote.Source, quote.Rate = true, FXSourceStored, fxRatePtr(rate)
			quote.Legs = append(quote.Legs, tr.Legs...)
		}
		page.Items = append(page.Items, quote)
	}
	return page, nil
}

func fxRatePtr(v float64) *float64 { return &v }

// fxLoader reads whole pair histories from the store without writing: the loader of the engine, read-only.
// The first load error is kept in *failed.
func (r *Reader) fxLoader(failed *error) refdata.FXLoader {
	inner := refdata.NewFXLoader(r.fxStore(), func(ctx context.Context, base, quote string) (*orm.Instrument, error) {
		inss, err := r.fxInstruments(ctx, base+"/"+quote)
		return inss[base+"/"+quote], err
	}, refdata.FXStoreOptions{ReadOnly: true})
	return func(ctx context.Context, base, quote string) ([]refdata.FXPoint, error) {
		points, err := inner(ctx, base, quote)
		if err != nil && *failed == nil {
			*failed = err
		}
		return points, err
	}
}

// fxQuoteTimes resolves the instants of a quote query and the cursor of the next page.
func fxQuoteTimes(q FXQuotesQuery, limit int) (times []int64, next string, err error) {
	cursor, hasCursor, err := parseTimeCursor(q.Cursor)
	if err != nil {
		return nil, "", err
	}
	if len(q.AtMs) > 0 {
		if q.StartMs != 0 || q.EndMs != 0 || q.StepMs != 0 {
			return nil, "", argError("give at_ms or a start/end window, not both")
		}
		all := slices.Clone(q.AtMs)
		slices.Sort(all)
		all = slices.Compact(all)
		for _, at := range all {
			if at < 0 {
				return nil, "", argError("times must not be negative")
			}
		}
		if hasCursor {
			i, _ := slices.BinarySearch(all, cursor)
			all = all[i:]
		}
		if len(all) > limit {
			next = cursorPrefix + strconv.FormatInt(all[limit], 10)
			all = all[:limit]
		}
		return all, next, nil
	}
	step := q.StepMs
	if step == 0 {
		step = dayMS
	}
	if step < 0 || q.StartMs <= 0 || q.EndMs <= q.StartMs {
		return nil, "", argError("give at_ms, or a window 0 < start < end with a positive step")
	}
	at := q.StartMs
	if hasCursor {
		at = max(at, cursor)
	}
	for ; at < q.EndMs && len(times) < limit; at += step {
		times = append(times, at)
	}
	if at < q.EndMs {
		next = cursorPrefix + strconv.FormatInt(at, 10)
	}
	return times, next, nil
}
