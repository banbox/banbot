package orm

import (
	"github.com/banbox/banbot/calendar"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// Ingestion enrichment of bar rows. The columns of a family that no banexg.Kline member feeds are filled from
// the daily reference records of the data venue, selected by CAPABILITY and by the family data (BarField.Feed),
// never by a venue, market or family name:
//   - columns fed by "limit.*" need banexg.PriceLimitFetcher: the limits (and the reference close) of a trading
//     day are written on every bar of that day;
//   - columns fed by "settle.*" need banexg.SettlementFetcher: a DayEnd column (settlement price, open interest)
//     is written on the daily bar of its trading day only, the previous day's settlement on every bar of the day.
//
// The trading day of a bar comes from the instrument's calendar (a night session belongs to the next trading
// day). A venue without the capability, a day the venue has no record for and a zero value leave the column
// absent from Values, i.e. NULL in storage.
//
// Enrichment is best effort: a failed reference request never loses bars. The columns of the failed kind stay
// absent, and the caller records the bars as an enrichment gap that a later download fills (bar_enrich_gap.go).

// Kinds of enrichment: the capability whose daily records feed a group of family columns.
const (
	BarEnrichLimit  = "limit"  // price limits and reference close (banexg.PriceLimitFetcher)
	BarEnrichSettle = "settle" // settlement price and open interest (banexg.SettlementFetcher)
)

// barEnrichPageMax bounds the follow-up requests of one reference fetch (venues page long ranges).
const barEnrichPageMax = 64

// NeedsEnrich reports whether the family has columns fed by daily reference records.
func (f *BarFamily) NeedsEnrich() bool {
	return f != nil && (len(f.limits) > 0 || len(f.settle) > 0)
}

// EnrichKinds lists the enrichment kinds (BarEnrich*) the family has columns for.
func (f *BarFamily) EnrichKinds() []string {
	if f == nil {
		return nil
	}
	var kinds []string
	if len(f.limits) > 0 {
		kinds = append(kinds, BarEnrichLimit)
	}
	if len(f.settle) > 0 {
		kinds = append(kinds, BarEnrichSettle)
	}
	return kinds
}

// enrichFields returns the columns of the family fed by one enrichment kind.
func (f *BarFamily) enrichFields(kind string) []*BarField {
	if f == nil {
		return nil
	}
	switch kind {
	case BarEnrichLimit:
		return f.limits
	case BarEnrichSettle:
		return f.settle
	}
	return nil
}

// LimitBandFields names the columns of the family that hold the price band of the bar's trading day (fed by
// the upper and the lower price limit); empty for a family without such columns. A NULL or absent value of
// one of them means the band is unknown for that bar, not that the instrument has no limit.
func (f *BarFamily) LimitBandFields() []string {
	if f == nil {
		return nil
	}
	var names []string
	for _, field := range f.limits {
		if field.Feed == BarFeedLimitUpper || field.Feed == BarFeedLimitLower {
			names = append(names, field.Name)
		}
	}
	return names
}

// barDayRecords holds the daily records of one capability by trading-day label, with the contiguous label span
// [from, to] already requested from the venue (to < from: nothing yet).
type barDayRecords[T any] struct {
	byDay    map[int64]T
	from, to int64
}

// BarEnricher fills the fed columns of the bars of one instrument and stored timeframe. It caches the records
// it fetched, so the batches of one download share the requests. Not safe for concurrent use.
type BarEnricher struct {
	fam     *BarFamily
	symbol  string
	cal     *calendar.Calendar
	tfMS    int64
	limitBy banexg.PriceLimitFetcher
	settBy  banexg.SettlementFetcher
	limits  barDayRecords[*banexg.PriceLimit]
	setts   barDayRecords[*banexg.Settlement]
	// hintFrom/hintTo widen the first fetch to the whole range being downloaded (0: none).
	hintFrom, hintTo int64
	// limitErr/settErr hold the first request error of a kind. A failed kind is not requested again by this
	// enricher: its columns stay absent on every later batch (see FailedKinds).
	limitErr, settErr *errs.Error
}

// NewBarEnricher returns the enricher of an instrument's bars of timeFrame fetched from exchange, nil when
// there is nothing to enrich: the family has no fed columns (no capability lookup, no allocation), or the venue
// has none of the capabilities its columns need. cal is the instrument's calendar (nil: Instrument.Calendar).
func NewBarEnricher(exchange banexg.BanExchange, exs *Instrument, timeFrame string, cal *calendar.Calendar) *BarEnricher {
	fam := exs.BarFamily()
	if !fam.NeedsEnrich() || exchange == nil || exs == nil {
		return nil
	}
	var limitBy banexg.PriceLimitFetcher
	var settBy banexg.SettlementFetcher
	if len(fam.limits) > 0 {
		limitBy, _ = exgvenue.Capability[banexg.PriceLimitFetcher](exchange)
	}
	if len(fam.settle) > 0 {
		settBy, _ = exgvenue.Capability[banexg.SettlementFetcher](exchange)
	}
	if limitBy == nil && settBy == nil {
		return nil
	}
	if cal == nil {
		cal = exs.Calendar()
	}
	return &BarEnricher{
		fam: fam, symbol: exs.Symbol, cal: cal, tfMS: int64(utils2.TFToSecs(timeFrame)) * 1000,
		limitBy: limitBy, settBy: settBy,
		limits: barDayRecords[*banexg.PriceLimit]{byDay: map[int64]*banexg.PriceLimit{}, from: 1},
		setts:  barDayRecords[*banexg.Settlement]{byDay: map[int64]*banexg.Settlement{}, from: 1},
	}
}

// SetRange declares the bar range [startMS, endMS) the caller is about to enrich in several batches, so that
// the reference records of the whole range are requested once.
func (e *BarEnricher) SetRange(startMS, endMS int64) {
	if e == nil || endMS <= startMS {
		return
	}
	e.hintFrom, e.hintTo = startMS, endMS
}

// only restricts the enricher to one kind (BarEnrich*); nil when the venue cannot serve that kind.
func (e *BarEnricher) only(kind string) *BarEnricher {
	if e == nil {
		return nil
	}
	if kind != BarEnrichLimit {
		e.limitBy = nil
	}
	if kind != BarEnrichSettle {
		e.settBy = nil
	}
	if e.limitBy == nil && e.settBy == nil {
		return nil
	}
	return e
}

// FailedKinds lists the kinds whose reference request failed: their columns were left absent on the rows of the
// failing Enrich call and of every later one.
func (e *BarEnricher) FailedKinds() []string {
	if e == nil {
		return nil
	}
	var kinds []string
	if e.limitErr != nil {
		kinds = append(kinds, BarEnrichLimit)
	}
	if e.settErr != nil {
		kinds = append(kinds, BarEnrichSettle)
	}
	return kinds
}

// Err returns the first request error of the enricher, nil when every kind was served.
func (e *BarEnricher) Err() *errs.Error {
	if e == nil {
		return nil
	}
	if e.limitErr != nil {
		return e.limitErr
	}
	return e.settErr
}

// EnrichBars fills the fed columns of rows (bars of exs for timeFrame, ascending or not) in place. It is a
// no-op for a family without fed columns and for a venue without the capabilities.
func EnrichBars(exchange banexg.BanExchange, exs *Instrument, timeFrame string, rows []*DataSeries, cal *calendar.Calendar) *errs.Error {
	return NewBarEnricher(exchange, exs, timeFrame, cal).Enrich(rows)
}

// dayLabel returns the label of the trading day ts belongs to (its local midnight; the UTC day around the
// clock). ok is false when the calendar cannot place ts on a trading day.
func (e *BarEnricher) dayLabel(ts int64) (int64, bool) {
	if e.cal.Full() {
		return ts - ts%dayMS, true
	}
	return e.cal.DayLabel(ts)
}

// Enrich fills the fed columns of rows in place (see the file comment). A nil enricher does nothing. A kind
// whose reference request fails is skipped (its columns stay absent, the rows remain valid bars) while the
// other kind is still filled; the returned error is Err(), and FailedKinds names what is missing.
func (e *BarEnricher) Enrich(rows []*DataSeries) *errs.Error {
	if e == nil || len(rows) == 0 {
		return nil
	}
	labels := make([]int64, len(rows))
	first, last := int64(0), int64(0)
	for i, row := range rows {
		if row == nil {
			continue
		}
		label, ok := e.dayLabel(row.TimeMS)
		if !ok {
			continue
		}
		labels[i] = label
		if first == 0 || label < first {
			first = label
		}
		if label > last {
			last = label
		}
	}
	if first == 0 {
		return nil
	}
	if e.hintTo > e.hintFrom {
		if label, ok := e.dayLabel(e.hintFrom); ok && label < first {
			first = label
		}
		if label, ok := e.dayLabel(e.hintTo - 1); ok && label > last {
			last = label
		}
	}
	if e.limitBy != nil && e.limitErr == nil {
		e.limitErr = ensureBarDayRecords(e, &e.limits, first, last, e.limitBy.FetchPriceLimits,
			barLimitTime)
	}
	if e.settBy != nil && e.settErr == nil {
		// The previous day's settlement feeds the bars of the first day.
		e.settErr = ensureBarDayRecords(e, &e.setts, e.cal.Bind(dayMS).Prev(first), last, e.settBy.FetchSettlements,
			barSettleTime)
	}
	fillLimits, fillSettle := e.limitBy != nil && e.limitErr == nil, e.settBy != nil && e.settErr == nil
	if !fillLimits && !fillSettle {
		return e.Err()
	}
	daily := e.tfMS == dayMS
	prevDay, prevLabel := int64(0), int64(0)
	for i, row := range rows {
		label := labels[i]
		if label == 0 {
			continue
		}
		if row.Values == nil {
			row.Values = make(map[string]any, len(e.fam.Fields))
		}
		if fillLimits {
			if rec := e.limits.byDay[label]; rec != nil {
				for _, field := range e.fam.limits {
					putBarFeed(row.Values, field, daily, limitFeedValue(rec, field.Feed))
				}
			}
		}
		if fillSettle {
			if label != prevDay {
				prevDay, prevLabel = label, e.cal.Bind(dayMS).Prev(label)
			}
			cur, prev := e.setts.byDay[label], e.setts.byDay[prevLabel]
			for _, field := range e.fam.settle {
				putBarFeed(row.Values, field, daily, settleFeedValue(cur, prev, field.Feed))
			}
		}
	}
	return e.Err()
}

// putBarFeed stores a fed value: zero means the venue did not give it, and a DayEnd column is only written on
// the daily bar.
func putBarFeed(values map[string]any, field *BarField, daily bool, value float64) {
	if value == 0 || (field.DayEnd && !daily) {
		return
	}
	values[field.Name] = value
}

func barLimitTime(rec *banexg.PriceLimit) int64 {
	if rec == nil {
		return 0
	}
	return rec.Time
}

func barSettleTime(rec *banexg.Settlement) int64 {
	if rec == nil {
		return 0
	}
	return rec.Time
}

func limitFeedValue(rec *banexg.PriceLimit, feed string) float64 {
	switch feed {
	case BarFeedLimitUpper:
		return rec.Upper
	case BarFeedLimitLower:
		return rec.Lower
	case BarFeedLimitRef:
		return rec.PrevClose
	}
	return 0
}

func settleFeedValue(cur, prev *banexg.Settlement, feed string) float64 {
	switch feed {
	case BarFeedSettle:
		if cur != nil {
			return cur.Price
		}
	case BarFeedSettleOI:
		if cur != nil {
			return cur.OpenInterest
		}
	case BarFeedPrevSettle:
		if prev != nil {
			return prev.Price
		}
	}
	return 0
}

// ensureBarDayRecords makes the records of the trading days labelled first..last available in store, asking
// the venue only for the part of the span that was not requested before.
func ensureBarDayRecords[T any](e *BarEnricher, store *barDayRecords[T], first, last int64,
	fetch func(string, int64, int, map[string]interface{}) ([]T, *errs.Error), timeOf func(T) int64,
) *errs.Error {
	if store.to < store.from {
		if err := fetchBarDayRecords(e, store, first, last, fetch, timeOf); err != nil {
			return err
		}
		store.from, store.to = first, last
		return nil
	}
	if first < store.from {
		if err := fetchBarDayRecords(e, store, first, store.from-1, fetch, timeOf); err != nil {
			return err
		}
		store.from = first
	}
	if last > store.to {
		if err := fetchBarDayRecords(e, store, store.to+1, last, fetch, timeOf); err != nil {
			return err
		}
		store.to = last
	}
	return nil
}

// fetchBarDayRecords requests the records of the trading days labelled inside [first, last] and stores them by
// label. Venues key a day by its date in their own convention (local or UTC midnight), so the request is a day
// wider on both sides and every record is placed by the calendar. A venue that pages is followed until the
// span is covered: an answer that ends before the last day is followed by one more request, which returns
// nothing new when the venue simply has no record for the tail.
func fetchBarDayRecords[T any](e *BarEnricher, store *barDayRecords[T], first, last int64,
	fetch func(string, int64, int, map[string]interface{}) ([]T, *errs.Error), timeOf func(T) int64,
) *errs.Error {
	since, until := first-dayMS, last+dayMS
	for page := 0; page < barEnrichPageMax && since <= until; page++ {
		items, err := fetch(e.symbol, since, 0, map[string]interface{}{banexg.ParamUntil: until})
		if err != nil {
			return err
		}
		maxTime := int64(0)
		for _, item := range items {
			at := timeOf(item)
			if at <= 0 {
				continue
			}
			maxTime = max(maxTime, at)
			if label, ok := e.dayLabel(at); ok && label >= first && label <= last {
				store.byDay[label] = item
			}
		}
		if len(items) == 0 || maxTime < since || maxTime >= last {
			break
		}
		since = maxTime + 1
	}
	return nil
}
