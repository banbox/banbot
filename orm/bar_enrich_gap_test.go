package orm

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

// enrichFlakyVenue has both reference capabilities; each can be made to fail.
type enrichFlakyVenue struct {
	banexg.BanExchange
	limits      []*banexg.PriceLimit
	settles     []*banexg.Settlement
	limitErr    *errs.Error
	settleErr   *errs.Error
	limitCalls  int
	settleCalls int
}

func (v *enrichFlakyVenue) FetchPriceLimits(_ string, since int64, _ int, params map[string]interface{}) ([]*banexg.PriceLimit, *errs.Error) {
	v.limitCalls++
	if v.limitErr != nil {
		return nil, v.limitErr
	}
	until, _ := params[banexg.ParamUntil].(int64)
	var out []*banexg.PriceLimit
	for _, item := range v.limits {
		if item.Time >= since && (until == 0 || item.Time <= until) {
			out = append(out, item)
		}
	}
	return out, nil
}

func (v *enrichFlakyVenue) FetchSettlements(_ string, since int64, _ int, params map[string]interface{}) ([]*banexg.Settlement, *errs.Error) {
	v.settleCalls++
	if v.settleErr != nil {
		return nil, v.settleErr
	}
	until, _ := params[banexg.ParamUntil].(int64)
	var out []*banexg.Settlement
	for _, item := range v.settles {
		if item.Time >= since && (until == 0 || item.Time <= until) {
			out = append(out, item)
		}
	}
	return out, nil
}

// countEnrichWarnings returns a storage whose enrichment warning sink is replaced, and the messages logged.
func countEnrichWarnings(t *testing.T) (*Storage, *[]string) {
	t.Helper()
	var msgs []string
	storage := testStorage(t, false, WithStorageOptions(func(o *StorageOptions) {
		o.Hooks.WarnBarEnrich = func(msg string, _ ...zap.Field) { msgs = append(msgs, msg) }
	}))
	return storage, &msgs
}

// enrichRetryPage is the page size a gap retry of storage uses.
func enrichRetryPage(t *testing.T, page int) int {
	t.Helper()
	return testStorage(t, false, WithStorageOptions(func(o *StorageOptions) { o.BarEnrichRetryPage = page })).barEnrichRetryPage()
}

type enrichGapCall struct {
	kind        string
	start, stop int64
}

// memEnrichStore is an in-memory barEnrichStore of one instrument and timeframe.
type memEnrichStore struct {
	pending  map[string][]MSRange
	cover    []*SRange
	bars     map[int64]map[string]any // stored columns by bar time
	hidden   bool                     // the bars are not readable yet
	writeErr *errs.Error              // the column write is not verifiable
	writes   []map[int64]map[string]any
	cleared  []enrichGapCall
}

func (s *memEnrichStore) gaps(_ context.Context, kind string) ([]MSRange, *errs.Error) {
	return append([]MSRange(nil), s.pending[kind]...), nil
}

func (s *memEnrichStore) coverage(_ context.Context, startMS, stopMS int64) ([]*SRange, *errs.Error) {
	var out []*SRange
	for _, span := range s.cover {
		if span.StopMs >= startMS && span.StartMs <= stopMS {
			out = append(out, span)
		}
	}
	return out, nil
}

func (s *memEnrichStore) barTimes(_ context.Context, startMS, stopMS int64, limit int) ([]int64, *errs.Error) {
	if s.hidden {
		return nil, nil
	}
	var out []int64
	for ts := range s.bars {
		if ts >= startMS && ts < stopMS {
			out = append(out, ts)
		}
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *memEnrichStore) writeColumns(_ context.Context, fields []*BarField, rows []*DataSeries) *errs.Error {
	if s.writeErr != nil {
		return s.writeErr
	}
	write := map[int64]map[string]any{}
	for _, run := range barColumnRuns(fields, rows) {
		for ts, bar := range s.bars {
			if ts < run.fromMS || ts > run.toMS {
				continue
			}
			write[ts] = map[string]any{}
			for i, name := range run.names {
				bar[name] = run.values[i]
				write[ts][name] = run.values[i]
			}
		}
	}
	s.writes = append(s.writes, write)
	return nil
}

func (s *memEnrichStore) clearGap(_ context.Context, kind string, startMS, stopMS int64) *errs.Error {
	s.cleared = append(s.cleared, enrichGapCall{kind, startMS, stopMS})
	var left []MSRange
	for _, gap := range s.pending[kind] {
		left = append(left, subtractMSRanges(gap, []MSRange{{Start: startMS, Stop: stopMS}})...)
	}
	s.pending[kind] = left
	return nil
}

func enrichStockIns() *Instrument {
	return &Instrument{ID: 7, Scope: "XSHG", Asset: banexg.AssetStock, Kind: KindSpot, Symbol: "600519.SH", Quote: "CNY"}
}

func enrichKlines(times ...int64) []*banexg.Kline {
	out := make([]*banexg.Kline, len(times))
	for i, ts := range times {
		out[i] = &banexg.Kline{Time: ts, Open: 10, High: 11, Low: 9, Close: 10.5, Volume: 100, Quote: 1000}
	}
	return out
}

// A failed reference request loses no bar: the kind's columns stay absent, the other columns are intact, and the
// venue is not asked again by the same enricher.
func TestEnrichBestEffortKeepsBarsWhenAKindFails(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := testAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	ins := enrichStockIns()
	venue := &enrichFlakyVenue{limitErr: errs.NewMsg(errs.CodeNetFail, "limits down")}
	enricher := NewBarEnricher(venue, ins, "1m", cal)
	rows := []*DataSeries{enrichRow(ins, "1m", at("2024-06-06 09:30")), enrichRow(ins, "1m", at("2024-06-06 09:31"))}
	err := enricher.Enrich(rows)
	if err == nil || err.Code != errs.CodeNetFail {
		t.Fatalf("the request error must be reported, got %v", err)
	}
	if got := enricher.FailedKinds(); !reflect.DeepEqual(got, []string{BarEnrichLimit}) {
		t.Fatalf("FailedKinds = %v", got)
	}
	for _, row := range rows {
		enrichWant(t, row, "failed limits", nil)
		if row.Values["close"] != 1.0 || len(row.Values) != 5 {
			t.Fatalf("the bar itself must be untouched: %v", row.Values)
		}
	}
	// A later batch of the same download: no new request, still reported as failed.
	more := []*DataSeries{enrichRow(ins, "1m", at("2024-06-07 09:30"))}
	if err = enricher.Enrich(more); err == nil || venue.limitCalls != 1 {
		t.Fatalf("a failed kind must not be requested again: err=%v calls=%d", err, venue.limitCalls)
	}
	if got := NewBarEnricher(venue, ins, "1m", cal).only(BarEnrichSettle); got != nil {
		t.Fatalf("a stock venue has no settlement enrichment")
	}
	if fam := ins.BarFamily(); !reflect.DeepEqual(fam.EnrichKinds(), []string{BarEnrichLimit}) ||
		!reflect.DeepEqual(fam.LimitBandFields(), []string{FieldLimitUp, FieldLimitDown}) {
		t.Fatalf("stock family kinds %v band %v", fam.EnrichKinds(), fam.LimitBandFields())
	}
	for _, name := range []string{BarFamilyCrypto, BarFamilyFX, BarFamilyFuture} {
		if band := BarFamilyByName(name).LimitBandFields(); len(band) != 0 {
			t.Fatalf("family %s has no price band columns, got %v", name, band)
		}
	}
}

// The bars of a download are always handed to storage. When the limit request fails every batch is recorded as
// an enrichment gap BEFORE it is returned for storing, and the failure is logged once for the download.
func TestBarBatchEnricherStoresBarsRecordsGapWarnsOnce(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := testAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	ins := enrichStockIns()
	storage, warnings := countEnrichWarnings(t)
	venue := &enrichFlakyVenue{limitErr: errs.NewMsg(errs.CodeNetFail, "limits down")}
	var recorded, derived []enrichGapCall
	batcher := &barBatchEnricher{
		storage: storage, enricher: NewBarEnricher(venue, ins, "1m", cal), exs: ins, timeFrame: "1m", cal: cal, tfMS: testMinMS,
		derived: derivedBarTimeframes(cal, "1m"),
		record: func(kind, tf string, startMS, stopMS int64) *errs.Error {
			if tf == "1m" {
				recorded = append(recorded, enrichGapCall{kind, startMS, stopMS})
			} else {
				derived = append(derived, enrichGapCall{kind + ":" + tf, startMS, stopMS})
			}
			return nil
		},
	}
	batches := [][]*banexg.Kline{
		enrichKlines(at("2024-06-06 09:30"), at("2024-06-06 09:31")),
		enrichKlines(at("2024-06-06 14:58"), at("2024-06-06 14:59")), // the last bar of the day
		enrichKlines(at("2024-06-07 09:30")),
	}
	for i, batch := range batches {
		rows, err := batcher.rows(batch)
		if err != nil || len(rows) != len(batch) {
			t.Fatalf("batch %d must be stored: rows=%d err=%v", i, len(rows), err)
		}
		for j, row := range rows {
			if row.TimeMS != batch[j].Time || row.Values["close"] != 10.5 || row.Values[FieldAmount] != 1000.0 {
				t.Fatalf("batch %d bar %d lost its values: %+v", i, j, row.Values)
			}
			if _, has := row.Values[FieldLimitUp]; has {
				t.Fatalf("batch %d bar %d: limit_up must be absent (NULL)", i, j)
			}
		}
	}
	want := []enrichGapCall{
		{BarEnrichLimit, at("2024-06-06 09:30"), at("2024-06-06 09:32")},
		// the bar after the close is the next session's first bar
		{BarEnrichLimit, at("2024-06-06 14:58"), at("2024-06-07 09:30")},
		{BarEnrichLimit, at("2024-06-07 09:30"), at("2024-06-07 09:31")},
	}
	if !reflect.DeepEqual(recorded, want) {
		t.Fatalf("recorded gaps = %+v\nwant %+v", recorded, want)
	}
	if len(*warnings) != 1 || venue.limitCalls != 1 {
		t.Fatalf("one warning and one request per download, got %d warnings %d requests", len(*warnings), venue.limitCalls)
	}
	if hull := batcher.recorded[BarEnrichLimit]; hull.Start != at("2024-06-06 09:30") || hull.Stop != at("2024-06-07 09:31") {
		t.Fatalf("recorded hull = %+v", hull)
	}
	// The stored timeframes aggregated from 1m get NULL columns too: the same batches are their gaps, aligned
	// outward to their bars. On a session calendar the chain is 1m -> 5m -> 15m -> 1h; daily bars are downloaded.
	wantDerived := []enrichGapCall{
		{"limit:5m", at("2024-06-06 09:30"), at("2024-06-06 09:35")},
		{"limit:15m", at("2024-06-06 09:30"), at("2024-06-06 09:45")},
		{"limit:1h", at("2024-06-06 09:30"), at("2024-06-06 10:30")},
		{"limit:5m", at("2024-06-06 14:55"), at("2024-06-07 09:30")},
		{"limit:15m", at("2024-06-06 14:45"), at("2024-06-07 09:30")},
		{"limit:1h", at("2024-06-06 14:00"), at("2024-06-07 09:30")},
		{"limit:5m", at("2024-06-07 09:30"), at("2024-06-07 09:35")},
		{"limit:15m", at("2024-06-07 09:30"), at("2024-06-07 09:45")},
		{"limit:1h", at("2024-06-07 09:30"), at("2024-06-07 10:30")},
	}
	if !reflect.DeepEqual(derived, wantDerived) {
		t.Fatalf("derived gaps = %+v\nwant %+v", derived, wantDerived)
	}
	if got := derivedBarTimeframes(calendar.FullDay, "1h"); len(got) != 1 || got[0].TimeFrame != "1d" {
		t.Fatalf("around the clock 1h feeds 1d, got %v", got)
	}
	if got := derivedBarTimeframes(cal, "1d"); len(got) != 0 {
		t.Fatalf("nothing is aggregated from daily bars, got %v", got)
	}

	// A gap that cannot be recorded fails the batch: bars are never stored without their marker.
	batcher.record = func(string, string, int64, int64) *errs.Error {
		return errs.NewMsg(core.ErrDbExecFail, "sranges down")
	}
	if rows, err := batcher.rows(batches[0]); err == nil || rows != nil {
		t.Fatalf("an unrecorded gap must fail the batch: rows=%v err=%v", rows, err)
	}

	// A venue that answers records nothing and warns nothing.
	*warnings, recorded = nil, nil
	ok := &enrichFlakyVenue{limits: []*banexg.PriceLimit{{Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9, PrevClose: 10}}}
	good := &barBatchEnricher{
		storage: storage, enricher: NewBarEnricher(ok, ins, "1m", cal), exs: ins, timeFrame: "1m", cal: cal, tfMS: testMinMS,
		record: func(kind, tf string, startMS, stopMS int64) *errs.Error {
			if tf == "1m" {
				recorded = append(recorded, enrichGapCall{kind, startMS, stopMS})
			} else {
				derived = append(derived, enrichGapCall{kind + ":" + tf, startMS, stopMS})
			}
			return nil
		},
	}
	rows, err := good.rows(batches[0])
	if err != nil || len(recorded) != 0 || len(*warnings) != 0 || rows[0].Values[FieldLimitUp] != 11.0 {
		t.Fatalf("served enrichment: rows=%v recorded=%v warnings=%v err=%v", rows[0].Values, recorded, *warnings, err)
	}
}

func enrichStockStore(t *testing.T, at func(string) int64) *memEnrichStore {
	t.Helper()
	store := &memEnrichStore{
		pending: map[string][]MSRange{BarEnrichLimit: {{Start: at("2024-06-06 09:30"), Stop: at("2024-06-07 09:32")}}},
		cover:   []*SRange{{StartMs: at("2024-06-05 09:30"), StopMs: at("2024-06-10 09:30"), HasData: true}},
		bars:    map[int64]map[string]any{},
	}
	for _, text := range []string{"2024-06-06 09:30", "2024-06-06 13:00", "2024-06-06 14:59", "2024-06-07 09:30", "2024-06-07 09:31"} {
		store.bars[at(text)] = map[string]any{"close": 10.5}
	}
	return store
}

// The gap survives every failed retry and is filled and cleared by the first one that succeeds: the limits land
// on every bar of their trading day, a day the venue has no record for stays NULL, and a cleared gap costs no
// further request.
func TestRetryBarEnrichGapsFailsThenFillsAndClears(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := testAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	ins := enrichStockIns()
	store := enrichStockStore(t, at)
	gap := store.pending[BarEnrichLimit][0]
	venue := &enrichFlakyVenue{
		limitErr: errs.NewMsg(errs.CodeNetFail, "limits down"),
		limits:   []*banexg.PriceLimit{{Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9, PrevClose: 10}},
	}
	for attempt := 1; attempt <= 2; attempt++ {
		filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, enrichRetryPage(t, 0))
		if err == nil || filled != 0 {
			t.Fatalf("attempt %d: a failed request must be reported: filled=%d err=%v", attempt, filled, err)
		}
		if got := store.pending[BarEnrichLimit]; len(got) != 1 || got[0] != gap || len(store.writes) != 0 || len(store.cleared) != 0 {
			t.Fatalf("attempt %d: the gap must be kept untouched: %+v writes=%d cleared=%v", attempt, got, len(store.writes), store.cleared)
		}
		if venue.limitCalls != attempt {
			t.Fatalf("attempt %d: every retry asks the venue again, calls=%d", attempt, venue.limitCalls)
		}
	}

	venue.limitErr = nil
	filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, enrichRetryPage(t, 0))
	if err != nil || filled != 5 {
		t.Fatalf("retry: filled=%d err=%v", filled, err)
	}
	for _, text := range []string{"2024-06-06 09:30", "2024-06-06 13:00", "2024-06-06 14:59"} {
		bar := store.bars[at(text)]
		if bar[FieldLimitUp] != 11.0 || bar[FieldLimitDown] != 9.0 || bar[FieldPreClose] != 10.0 || bar["close"] != 10.5 {
			t.Fatalf("bar %s after the retry: %v", text, bar)
		}
	}
	for _, text := range []string{"2024-06-07 09:30", "2024-06-07 09:31"} {
		if bar := store.bars[at(text)]; len(bar) != 1 {
			t.Fatalf("bar %s: the venue has no record for that day, got %v", text, bar)
		}
	}
	if len(store.pending[BarEnrichLimit]) != 0 || !reflect.DeepEqual(store.cleared, []enrichGapCall{{BarEnrichLimit, gap.Start, gap.Stop}}) {
		t.Fatalf("gap after the retry: %+v cleared %+v", store.pending, store.cleared)
	}
	calls := venue.limitCalls
	if filled, err = retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, enrichRetryPage(t, 0)); err != nil || filled != 0 || venue.limitCalls != calls {
		t.Fatalf("no gap, no request: filled=%d err=%v calls=%d", filled, err, venue.limitCalls-calls)
	}
	// A venue without the capability is never asked and leaves the gap alone.
	store.pending[BarEnrichLimit] = []MSRange{gap}
	if filled, err = retryBarEnrichGaps(context.Background(), store, &enrichPlainVenue{}, ins, "1m", cal, enrichRetryPage(t, 0)); err != nil || filled != 0 || len(store.pending[BarEnrichLimit]) != 1 {
		t.Fatalf("venue without capability: filled=%d err=%v gaps=%v", filled, err, store.pending)
	}
}

// The gap is cleared only for what is certain: bars inside the bar coverage that were read and rewritten, and
// parts the coverage records as empty. A part without coverage, a covered part whose bars cannot be read yet and
// a column write that could not be verified all keep their gap.
func TestRetryBarEnrichGapsClearsOnlyVerifiedParts(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := testAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	ins := enrichStockIns()
	venue := &enrichFlakyVenue{limits: []*banexg.PriceLimit{
		{Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9, PrevClose: 10},
		{Time: at("2024-06-07 00:00"), Upper: 12, Lower: 10, PrevClose: 11},
	}}

	t.Run("coverage", func(t *testing.T) {
		store := enrichStockStore(t, at)
		store.cover = []*SRange{
			{StartMs: at("2024-06-06 09:30"), StopMs: at("2024-06-06 15:00"), HasData: true},
			{StartMs: at("2024-06-06 15:00"), StopMs: at("2024-06-07 09:30"), HasData: false},
			// nothing recorded from 2024-06-07 09:30 on: that download did not finish
		}
		filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, enrichRetryPage(t, 0))
		if err != nil || filled != 3 {
			t.Fatalf("filled=%d err=%v", filled, err)
		}
		want := []MSRange{{Start: at("2024-06-07 09:30"), Stop: at("2024-06-07 09:32")}}
		if !reflect.DeepEqual(store.pending[BarEnrichLimit], want) {
			t.Fatalf("pending = %+v, want %+v", store.pending[BarEnrichLimit], want)
		}
		if bar := store.bars[at("2024-06-07 09:30")]; len(bar) != 1 {
			t.Fatalf("a bar outside the coverage was rewritten: %v", bar)
		}
	})

	t.Run("empty read", func(t *testing.T) {
		store := enrichStockStore(t, at)
		store.hidden = true
		gap := store.pending[BarEnrichLimit][0]
		filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, enrichRetryPage(t, 0))
		if err != nil || filled != 0 || len(store.cleared) != 0 || store.pending[BarEnrichLimit][0] != gap {
			t.Fatalf("an empty read must keep the gap: filled=%d err=%v cleared=%v", filled, err, store.cleared)
		}
	})

	t.Run("unverified write", func(t *testing.T) {
		store := enrichStockStore(t, at)
		store.writeErr = errs.NewMsg(core.ErrTimeout, "not visible")
		gap := store.pending[BarEnrichLimit][0]
		filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, enrichRetryPage(t, 0))
		if err == nil || err.Code != core.ErrTimeout || filled != 0 || len(store.cleared) != 0 || store.pending[BarEnrichLimit][0] != gap {
			t.Fatalf("an unverified write must keep the gap: filled=%d err=%v cleared=%v", filled, err, store.cleared)
		}
	})

	t.Run("pages", func(t *testing.T) {
		store := enrichStockStore(t, at)
		gap := store.pending[BarEnrichLimit][0]
		filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, enrichRetryPage(t, 2))
		if err != nil || filled != 5 || len(store.pending[BarEnrichLimit]) != 0 {
			t.Fatalf("filled=%d err=%v pending=%v", filled, err, store.pending)
		}
		want := []enrichGapCall{
			{BarEnrichLimit, gap.Start, at("2024-06-06 13:00") + 1},
			{BarEnrichLimit, at("2024-06-06 13:00") + 1, at("2024-06-07 09:30") + 1},
			{BarEnrichLimit, at("2024-06-07 09:30") + 1, gap.Stop},
		}
		if !reflect.DeepEqual(store.cleared, want) {
			t.Fatalf("cleared = %+v\nwant %+v", store.cleared, want)
		}
		if bar := store.bars[at("2024-06-07 09:31")]; bar[FieldLimitUp] != 12.0 {
			t.Fatalf("the last page was not written: %v", bar)
		}
		// A range holding an exact multiple of the page: the tail is cleared by the page that reads nothing.
		store = enrichStockStore(t, at)
		delete(store.bars, at("2024-06-07 09:31"))
		if filled, err = retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, enrichRetryPage(t, 0)); err != nil || filled != 4 || len(store.pending[BarEnrichLimit]) != 0 {
			t.Fatalf("exact pages: filled=%d err=%v pending=%v", filled, err, store.pending)
		}
	})
}

// A retry places the columns as the download does: the limits and the previous settlement on every bar of the
// trading day, the day's own settlement and open interest (DayEnd columns) on the daily bar only.
func TestRetryBarEnrichGapsColumnPlacement(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := enrichFutureCalendar(t)
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	ins := &Instrument{ID: 9, Scope: "XSGE", Asset: banexg.AssetFuture, Kind: KindFuture, Symbol: "rb2410", Quote: "CNY"}
	venue := &enrichFlakyVenue{settles: []*banexg.Settlement{
		{Time: at("2024-06-06 00:00"), Price: 3500, OpenInterest: 100},
		{Time: at("2024-06-07 00:00"), Price: 3550, OpenInterest: 120},
	}}
	if kinds := ins.BarFamily().EnrichKinds(); !reflect.DeepEqual(kinds, []string{BarEnrichSettle}) {
		t.Fatalf("future family kinds = %v", kinds)
	}

	minute := &memEnrichStore{
		pending: map[string][]MSRange{BarEnrichSettle: {{Start: at("2024-06-06 21:00"), Stop: at("2024-06-07 15:00")}}},
		cover:   []*SRange{{StartMs: at("2024-06-06 00:00"), StopMs: at("2024-06-08 00:00"), HasData: true}},
		bars: map[int64]map[string]any{
			at("2024-06-06 21:00"): {}, // Thursday night: Friday's trading day
			at("2024-06-06 21:01"): {},
			at("2024-06-07 09:00"): {},
			at("2024-06-07 14:59"): {},
		},
	}
	if filled, err := retryBarEnrichGaps(context.Background(), minute, venue, ins, "1m", cal, enrichRetryPage(t, 0)); err != nil || filled != 4 {
		t.Fatalf("1m retry: filled=%d err=%v", filled, err)
	}
	for ts, bar := range minute.bars {
		if !reflect.DeepEqual(bar, map[string]any{FieldPreSettle: 3500.0}) {
			t.Fatalf("1m bar %d: only pre_settle may be written intraday, got %v", ts, bar)
		}
	}
	// One UPDATE covers the whole trading day (night session included).
	fields := ins.BarFamily().enrichFields(BarEnrichSettle)
	rows := []*DataSeries{}
	for _, ts := range []int64{at("2024-06-06 21:00"), at("2024-06-06 21:01"), at("2024-06-07 09:00"), at("2024-06-07 14:59")} {
		rows = append(rows, &DataSeries{TimeMS: ts, Values: map[string]any{FieldPreSettle: 3500.0}})
	}
	rows = append(rows, &DataSeries{TimeMS: at("2024-06-07 21:00"), Values: map[string]any{}}) // no record: no run
	rows = append(rows, &DataSeries{TimeMS: at("2024-06-10 09:00"), Values: map[string]any{FieldPreSettle: 3550.0, FieldSettle: nil}})
	runs := barColumnRuns(fields, rows)
	if len(runs) != 2 || runs[0].fromMS != at("2024-06-06 21:00") || runs[0].toMS != at("2024-06-07 14:59") ||
		!reflect.DeepEqual(runs[0].names, []string{FieldPreSettle}) || runs[1].fromMS != at("2024-06-10 09:00") ||
		!reflect.DeepEqual(runs[1].values, []any{3550.0}) {
		t.Fatalf("runs = %+v", runs)
	}

	daily := &memEnrichStore{
		pending: map[string][]MSRange{BarEnrichSettle: {{Start: at("2024-06-06 00:00"), Stop: at("2024-06-08 00:00")}}},
		cover:   []*SRange{{StartMs: at("2024-06-01 00:00"), StopMs: at("2024-06-11 00:00"), HasData: true}},
		bars:    map[int64]map[string]any{at("2024-06-06 00:00"): {}, at("2024-06-07 00:00"): {}},
	}
	if filled, err := retryBarEnrichGaps(context.Background(), daily, venue, ins, "1d", cal, enrichRetryPage(t, 0)); err != nil || filled != 2 {
		t.Fatalf("1d retry: filled=%d err=%v", filled, err)
	}
	if got, want := daily.bars[at("2024-06-06 00:00")], (map[string]any{FieldSettle: 3500.0, FieldOpenInterest: 100.0}); !reflect.DeepEqual(got, want) {
		t.Fatalf("thu daily = %v, want %v", got, want)
	}
	if got, want := daily.bars[at("2024-06-07 00:00")], (map[string]any{FieldSettle: 3550.0, FieldOpenInterest: 120.0, FieldPreSettle: 3500.0}); !reflect.DeepEqual(got, want) {
		t.Fatalf("fri daily = %v, want %v", got, want)
	}
}

// questGapRows answers an sranges_q read with one row (start, stop, has_data, ts).
func questGapRows(startMS, stopMS int64, hasData bool) pgx.Rows {
	return newInterfaceRows([][]any{{startMS, stopMS, hasData, time.Time{}}})
}

// A recorded gap is confirmed against QuestDB's persisted sranges, not the in-process overlay: the wait polls
// until the WAL shows it, and a timeout is an error that leaves the record alone.
func TestConfirmBarEnrichGapPollsPersistedRecord(t *testing.T) {
	poll := questScriptedPoll(3)
	const (
		sid   = int32(7811)
		start = int64(1_717_600_000_000)
		stop  = start + 120_000
	)
	table := barEnrichGapTable(BarEnrichLimit)
	srangesCacheUpdate(sid, table, "1m", []srangeSpan{{StartMs: start, StopMs: stop, HasData: true}})
	defer srangesCacheDel(sid, table, "1m")

	queries := 0
	db := &visibilityDBStub{query: func(sql string, args ...interface{}) (pgx.Rows, error) {
		queries++
		if !strings.Contains(sql, "sranges_q") || args[1] != table || args[2] != "1m" {
			t.Fatalf("unexpected read %s %v", sql, args)
		}
		if queries < 3 {
			return newInterfaceRows(nil), nil
		}
		return questGapRows(start, stop, true), nil
	}}
	if err := confirmBarEnrichGap(context.Background(), testQueries(t, db, true, poll), sid, "1m", BarEnrichLimit, start, stop, true); err != nil {
		t.Fatal(err)
	}
	if queries != 3 {
		t.Fatalf("the overlay must not satisfy the persisted check: queries=%d", queries)
	}
}

func TestConfirmBarEnrichGapTimeoutKeepsRecord(t *testing.T) {
	poll := questScriptedPoll(2)
	const (
		sid   = int32(7812)
		start = int64(1_717_600_000_000)
		stop  = start + 120_000
	)
	execs := 0
	db := &visibilityDBStub{
		exec: func(string, ...interface{}) (pgconn.CommandTag, error) {
			execs++
			return pgconn.CommandTag{}, nil
		},
		query: func(string, ...interface{}) (pgx.Rows, error) { return newInterfaceRows(nil), nil },
	}
	err := confirmBarEnrichGap(context.Background(), testQueries(t, db, true, poll), sid, "1m", BarEnrichLimit, start, stop, true)
	if err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "gap not visible before timeout") {
		t.Fatalf("want a visibility timeout, got %v", err)
	}
	if execs != 0 {
		t.Fatalf("a visibility timeout must not write (no rollback, no re-insert): execs=%d", execs)
	}
	// The clear of a gap is confirmed the same way: a still pending persisted row is a timeout, a known-empty
	// one is the confirmation.
	db.query = func(string, ...interface{}) (pgx.Rows, error) { return questGapRows(start, stop, true), nil }
	if err = confirmBarEnrichGap(context.Background(), testQueries(t, db, true, poll), sid, "1m", BarEnrichLimit, start, stop, false); err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("a pending persisted gap is not a confirmed clear: %v", err)
	}
	db.query = func(string, ...interface{}) (pgx.Rows, error) { return questGapRows(start, stop, false), nil }
	if err = confirmBarEnrichGap(context.Background(), testQueries(t, db, true, poll), sid, "1m", BarEnrichLimit, start, stop, false); err != nil {
		t.Fatalf("a filled persisted gap confirms the clear: %v", err)
	}
	if execs != 0 {
		t.Fatalf("confirming never writes: execs=%d", execs)
	}
}

// questEnrichRetryDB scripts the QuestDB reads of one gap retry of a stock instrument: the pending gap, the bar
// coverage, two stored bars, and the read-back of their limit columns (NULL until visibleAfter checks).
type questEnrichRetryDB struct {
	t            *testing.T
	poll         StorageOption
	q            *Queries
	sid          int32
	start, stop  int64
	bars         []int64
	visibleAfter int // read-backs that still show NULL; <0: never visible
	gapVisible   bool
	readBacks    int
	execs        []string
}

func (d *questEnrichRetryDB) stub() *visibilityDBStub {
	return &visibilityDBStub{
		exec: func(sql string, _ ...interface{}) (pgconn.CommandTag, error) {
			d.execs = append(d.execs, sql)
			return pgconn.NewCommandTag("OK"), nil
		},
		query: func(sql string, args ...interface{}) (pgx.Rows, error) {
			switch {
			case strings.Contains(sql, "sranges_q"):
				if args[1] == barEnrichGapTable(BarEnrichLimit) {
					if d.cleared() && d.gapVisible {
						return questGapRows(d.start, d.stop, false), nil
					}
					return questGapRows(d.start, d.stop, true), nil
				}
				return questGapRows(d.start-600_000, d.stop+600_000, true), nil
			case strings.Contains(sql, "ORDER BY ts LIMIT"):
				rows := make([][]any, len(d.bars))
				for i, ts := range d.bars {
					rows[i] = []any{ts}
				}
				return newInterfaceRows(rows), nil
			case strings.HasPrefix(sql, "SELECT cast(\"ts\" as long)/1000, "):
				d.readBacks++
				rows := make([][]any, len(d.bars))
				for i, ts := range d.bars {
					rows[i] = []any{ts, nil, nil, nil}
					if d.visibleAfter >= 0 && d.readBacks > d.visibleAfter {
						rows[i] = []any{ts, 10.0, 11.0, 9.0}
					}
				}
				return newInterfaceRows(rows), nil
			}
			d.t.Fatalf("unexpected query %s", sql)
			return nil, nil
		},
	}
}

// queries binds a fresh stub of the scripted database to a test storage with the scripted visibility polling.
func (d *questEnrichRetryDB) queries() *Queries {
	if d.q == nil {
		d.q = testQueries(d.t, d.stub(), true, d.poll)
	}
	return d.q
}

func (d *questEnrichRetryDB) count(prefix string) int {
	n := 0
	for _, sql := range d.execs {
		if strings.HasPrefix(sql, prefix) {
			n++
		}
	}
	return n
}

func (d *questEnrichRetryDB) cleared() bool {
	return d.count("INSERT INTO sranges_q") > 0
}

func newQuestEnrichRetry(t *testing.T, sid int32, checks int) (*questEnrichRetryDB, *Instrument, *enrichFlakyVenue) {
	t.Helper()
	day := int64(1_717_632_000_000) // 2024-06-06 00:00 UTC
	d := &questEnrichRetryDB{t: t, poll: questScriptedPoll(checks), sid: sid, start: day + 60_000, stop: day + 180_000, bars: []int64{day + 60_000, day + 120_000}}
	ins := &Instrument{ID: sid, Scope: "XGAP", Asset: banexg.AssetStock, Kind: KindSpot, Symbol: "GAP.X", Quote: "CNY"}
	venue := &enrichFlakyVenue{limits: []*banexg.PriceLimit{{Time: day, Upper: 11, Lower: 9, PrevClose: 10}}}
	table := barEnrichGapTable(BarEnrichLimit)
	t.Cleanup(func() {
		srangesCacheDel(sid, table, "1m")
		srangesCacheDel(sid, ins.BarTable("1m"), "1m")
	})
	return d, ins, venue
}

// QuestDB applies an UPDATE asynchronously. The gap is cleared only after the written columns were read back:
// when the read-back never shows them the retry times out and writes NO gap record, so the next download
// retries the range.
func TestRetryBarEnrichGapsQuestUpdateNotVisibleKeepsGap(t *testing.T) {
	d, ins, venue := newQuestEnrichRetry(t, 7813, 3)
	d.visibleAfter = -1
	filled, err := RetryBarEnrichGaps(context.Background(), d.queries(), venue, ins, "1m")
	if err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "bar column update not visible before timeout") {
		t.Fatalf("want an update visibility timeout, got filled=%d err=%v", filled, err)
	}
	if filled != 0 || d.cleared() {
		t.Fatalf("the gap must not be cleared before the update is visible: filled=%d execs=%v", filled, d.execs)
	}
	if d.count(`UPDATE "bar_stock_1m" SET`) != 1 || d.readBacks != 3 {
		t.Fatalf("one UPDATE for the day and one read-back per poll: execs=%v readBacks=%d", d.execs, d.readBacks)
	}
	want := `UPDATE "bar_stock_1m" SET "pre_close" = $1, "limit_up" = $2, "limit_down" = $3 WHERE sid = $4 AND "ts" >= cast($5 as timestamp) AND "ts" <= cast($6 as timestamp)`
	if d.execs[0] != want {
		t.Fatalf("update SQL = %s\nwant %s", d.execs[0], want)
	}
}

// Once the read-back shows the columns the gap is cleared; the clear itself is then confirmed against the
// persisted records, and a timeout of that confirmation is reported without undoing the clear.
func TestRetryBarEnrichGapsQuestClearsAfterVisibleUpdate(t *testing.T) {
	d, ins, venue := newQuestEnrichRetry(t, 7814, 3)
	d.visibleAfter, d.gapVisible = 2, true
	filled, err := RetryBarEnrichGaps(context.Background(), d.queries(), venue, ins, "1m")
	if err != nil || filled != 2 {
		t.Fatalf("filled=%d err=%v execs=%v", filled, err, d.execs)
	}
	if d.readBacks != 3 || !d.cleared() {
		t.Fatalf("the clear must follow the third read-back: readBacks=%d execs=%v", d.readBacks, d.execs)
	}
	for i, sql := range d.execs {
		if strings.HasPrefix(sql, "INSERT INTO sranges_q") && i == 0 {
			t.Fatalf("a gap record was written before the bar update: %v", d.execs)
		}
	}

	d, ins, venue = newQuestEnrichRetry(t, 7815, 2)
	d.visibleAfter, d.gapVisible = 0, false
	filled, err = RetryBarEnrichGaps(context.Background(), d.queries(), venue, ins, "1m")
	if err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "gap not visible before timeout") {
		t.Fatalf("want a clear visibility timeout, got filled=%d err=%v", filled, err)
	}
	writes := d.count("INSERT INTO sranges_q")
	if writes == 0 {
		t.Fatalf("the clear must have been written: %v", d.execs)
	}
	// This process answers from its overlay: the range is no longer pending, and nothing is written again.
	gaps, gapErr := d.queries().BarEnrichGapsOf(context.Background(), ins.ID, "1m", BarEnrichLimit)
	if gapErr != nil || len(gaps) != 0 || d.count("INSERT INTO sranges_q") != writes {
		t.Fatalf("after the clear: gaps=%v err=%v", gaps, gapErr)
	}
}

var _ = calendar.FullDay
