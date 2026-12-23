package series

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

// countEnrichWarnings returns a storage whose enrichment warning sink is replaced, and the messages logged.
func countEnrichWarnings(t *testing.T) (*ormStorage.Storage, *[]string) {
	t.Helper()
	var msgs []string
	storage := storagetest.TestStorage(t, false)
	ormStorage.Attached[BarEnrichHooks](storage).Warn = func(msg string, _ ...zap.Field) { msgs = append(msgs, msg) }
	return storage, &msgs
}

// memEnrichStore is an in-memory barEnrichStore of one instrument and timeframe.
type memEnrichStore struct {
	pending  map[string][]orm.MSRange
	cover    []*orm.SRange
	bars     map[int64]map[string]any // stored columns by bar time
	hidden   bool                     // the bars are not readable yet
	writeErr *errs.Error              // the column write is not verifiable
	writes   []map[int64]map[string]any
	cleared  []ormtest.EnrichGapCall
}

func (s *memEnrichStore) gaps(_ context.Context, kind string) ([]orm.MSRange, *errs.Error) {
	return append([]orm.MSRange(nil), s.pending[kind]...), nil
}

func (s *memEnrichStore) coverage(_ context.Context, startMS, stopMS int64) ([]*orm.SRange, *errs.Error) {
	var out []*orm.SRange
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

func (s *memEnrichStore) writeColumns(_ context.Context, fields []*orm.BarField, rows []*orm.DataSeries) *errs.Error {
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
	s.cleared = append(s.cleared, ormtest.EnrichGapCall{Kind: kind, Start: startMS, Stop: stopMS})
	var left []orm.MSRange
	for _, gap := range s.pending[kind] {
		left = append(left, orm.SubtractMSRanges(gap, []orm.MSRange{{Start: startMS, Stop: stopMS}})...)
	}
	s.pending[kind] = left
	return nil
}

// A failed reference request loses no bar: the kind's columns stay absent, the other columns are intact, and the
// venue is not asked again by the same enricher.
func TestEnrichBestEffortKeepsBarsWhenAKindFails(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	ins := ormtest.EnrichStockIns()
	venue := &ormtest.EnrichFlakyVenue{LimitErr: errs.NewMsg(errs.CodeNetFail, "limits down")}
	enricher := NewBarEnricher(venue, ins, "1m", cal)
	rows := []*orm.DataSeries{ormtest.EnrichRow(ins, "1m", at("2024-06-06 09:30")), ormtest.EnrichRow(ins, "1m", at("2024-06-06 09:31"))}
	err := enricher.Enrich(rows)
	if err == nil || err.Code != errs.CodeNetFail {
		t.Fatalf("the request error must be reported, got %v", err)
	}
	if got := enricher.FailedKinds(); !reflect.DeepEqual(got, []string{orm.BarEnrichLimit}) {
		t.Fatalf("FailedKinds = %v", got)
	}
	for _, row := range rows {
		ormtest.EnrichWant(t, row, "failed limits", nil)
		if row.Values["close"] != 1.0 || len(row.Values) != 5 {
			t.Fatalf("the bar itself must be untouched: %v", row.Values)
		}
	}
	// A later batch of the same download: no new request, still reported as failed.
	more := []*orm.DataSeries{ormtest.EnrichRow(ins, "1m", at("2024-06-07 09:30"))}
	if err = enricher.Enrich(more); err == nil || venue.LimitCalls != 1 {
		t.Fatalf("a failed kind must not be requested again: err=%v calls=%d", err, venue.LimitCalls)
	}
	if got := NewBarEnricher(venue, ins, "1m", cal).Only(orm.BarEnrichSettle); got != nil {
		t.Fatalf("a stock venue has no settlement enrichment")
	}
	if fam := ins.BarFamily(); !reflect.DeepEqual(fam.EnrichKinds(), []string{orm.BarEnrichLimit}) ||
		!reflect.DeepEqual(fam.LimitBandFields(), []string{orm.FieldLimitUp, orm.FieldLimitDown}) {
		t.Fatalf("stock family kinds %v band %v", fam.EnrichKinds(), fam.LimitBandFields())
	}
	for _, name := range []string{orm.BarFamilyCrypto, orm.BarFamilyFX, orm.BarFamilyFuture} {
		if band := orm.BarFamilyByName(name).LimitBandFields(); len(band) != 0 {
			t.Fatalf("family %s has no price band columns, got %v", name, band)
		}
	}
}

// The bars of a download are always handed to storage. When the limit request fails every batch is recorded as
// an enrichment gap BEFORE it is returned for storing, and the failure is logged once for the download.
func TestBarBatchEnricherStoresBarsRecordsGapWarnsOnce(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	ins := ormtest.EnrichStockIns()
	storage, warnings := countEnrichWarnings(t)
	venue := &ormtest.EnrichFlakyVenue{LimitErr: errs.NewMsg(errs.CodeNetFail, "limits down")}
	var recorded, derived []ormtest.EnrichGapCall
	batcher := &barBatchEnricher{
		storage: storage, enricher: NewBarEnricher(venue, ins, "1m", cal), exs: ins, timeFrame: "1m", cal: cal, tfMS: ormtest.TestMinMS,
		derived: derivedBarTimeframes(cal, "1m"),
		record: func(kind, tf string, startMS, stopMS int64) *errs.Error {
			if tf == "1m" {
				recorded = append(recorded, ormtest.EnrichGapCall{Kind: kind, Start: startMS, Stop: stopMS})
			} else {
				derived = append(derived, ormtest.EnrichGapCall{Kind: kind + ":" + tf, Start: startMS, Stop: stopMS})
			}
			return nil
		},
	}
	batches := [][]*banexg.Kline{
		ormtest.EnrichKlines(at("2024-06-06 09:30"), at("2024-06-06 09:31")),
		ormtest.EnrichKlines(at("2024-06-06 14:58"), at("2024-06-06 14:59")), // the last bar of the day
		ormtest.EnrichKlines(at("2024-06-07 09:30")),
	}
	for i, batch := range batches {
		rows, err := batcher.Rows(batch)
		if err != nil || len(rows) != len(batch) {
			t.Fatalf("batch %d must be stored: rows=%d err=%v", i, len(rows), err)
		}
		for j, row := range rows {
			if row.TimeMS != batch[j].Time || row.Values["close"] != 10.5 || row.Values[orm.FieldAmount] != 1000.0 {
				t.Fatalf("batch %d bar %d lost its values: %+v", i, j, row.Values)
			}
			if _, has := row.Values[orm.FieldLimitUp]; has {
				t.Fatalf("batch %d bar %d: limit_up must be absent (NULL)", i, j)
			}
		}
	}
	want := []ormtest.EnrichGapCall{
		{Kind: orm.BarEnrichLimit, Start: at("2024-06-06 09:30"), Stop: at("2024-06-06 09:32")},
		// the bar after the close is the next session's first bar
		{Kind: orm.BarEnrichLimit, Start: at("2024-06-06 14:58"), Stop: at("2024-06-07 09:30")},
		{Kind: orm.BarEnrichLimit, Start: at("2024-06-07 09:30"), Stop: at("2024-06-07 09:31")},
	}
	if !reflect.DeepEqual(recorded, want) {
		t.Fatalf("recorded gaps = %+v\nwant %+v", recorded, want)
	}
	if len(*warnings) != 1 || venue.LimitCalls != 1 {
		t.Fatalf("one warning and one request per download, got %d warnings %d requests", len(*warnings), venue.LimitCalls)
	}
	if hull := batcher.recorded[orm.BarEnrichLimit]; hull.Start != at("2024-06-06 09:30") || hull.Stop != at("2024-06-07 09:31") {
		t.Fatalf("recorded hull = %+v", hull)
	}
	// The stored timeframes aggregated from 1m get NULL columns too: the same batches are their gaps, aligned
	// outward to their bars. On a session calendar the chain is 1m -> 5m -> 15m -> 1h; daily bars are downloaded.
	wantDerived := []ormtest.EnrichGapCall{
		{Kind: "limit:5m", Start: at("2024-06-06 09:30"), Stop: at("2024-06-06 09:35")},
		{Kind: "limit:15m", Start: at("2024-06-06 09:30"), Stop: at("2024-06-06 09:45")},
		{Kind: "limit:1h", Start: at("2024-06-06 09:30"), Stop: at("2024-06-06 10:30")},
		{Kind: "limit:5m", Start: at("2024-06-06 14:55"), Stop: at("2024-06-07 09:30")},
		{Kind: "limit:15m", Start: at("2024-06-06 14:45"), Stop: at("2024-06-07 09:30")},
		{Kind: "limit:1h", Start: at("2024-06-06 14:00"), Stop: at("2024-06-07 09:30")},
		{Kind: "limit:5m", Start: at("2024-06-07 09:30"), Stop: at("2024-06-07 09:35")},
		{Kind: "limit:15m", Start: at("2024-06-07 09:30"), Stop: at("2024-06-07 09:45")},
		{Kind: "limit:1h", Start: at("2024-06-07 09:30"), Stop: at("2024-06-07 10:30")},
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
	if rows, err := batcher.Rows(batches[0]); err == nil || rows != nil {
		t.Fatalf("an unrecorded gap must fail the batch: rows=%v err=%v", rows, err)
	}

	// A venue that answers records nothing and warns nothing.
	*warnings, recorded = nil, nil
	ok := &ormtest.EnrichFlakyVenue{Limits: []*banexg.PriceLimit{{Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9, PrevClose: 10}}}
	good := &barBatchEnricher{
		storage: storage, enricher: NewBarEnricher(ok, ins, "1m", cal), exs: ins, timeFrame: "1m", cal: cal, tfMS: ormtest.TestMinMS,
		record: func(kind, tf string, startMS, stopMS int64) *errs.Error {
			if tf == "1m" {
				recorded = append(recorded, ormtest.EnrichGapCall{Kind: kind, Start: startMS, Stop: stopMS})
			} else {
				derived = append(derived, ormtest.EnrichGapCall{Kind: kind + ":" + tf, Start: startMS, Stop: stopMS})
			}
			return nil
		},
	}
	rows, err := good.Rows(batches[0])
	if err != nil || len(recorded) != 0 || len(*warnings) != 0 || rows[0].Values[orm.FieldLimitUp] != 11.0 {
		t.Fatalf("served enrichment: rows=%v recorded=%v warnings=%v err=%v", rows[0].Values, recorded, *warnings, err)
	}
}

func enrichStockStore(t *testing.T, at func(string) int64) *memEnrichStore {
	t.Helper()
	store := &memEnrichStore{
		pending: map[string][]orm.MSRange{orm.BarEnrichLimit: {{Start: at("2024-06-06 09:30"), Stop: at("2024-06-07 09:32")}}},
		cover:   []*orm.SRange{{StartMs: at("2024-06-05 09:30"), StopMs: at("2024-06-10 09:30"), HasData: true}},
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
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	ins := ormtest.EnrichStockIns()
	store := enrichStockStore(t, at)
	gap := store.pending[orm.BarEnrichLimit][0]
	venue := &ormtest.EnrichFlakyVenue{
		LimitErr: errs.NewMsg(errs.CodeNetFail, "limits down"),
		Limits:   []*banexg.PriceLimit{{Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9, PrevClose: 10}},
	}
	for attempt := 1; attempt <= 2; attempt++ {
		filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, storagetest.EnrichRetryPage(t, 0))
		if err == nil || filled != 0 {
			t.Fatalf("attempt %d: a failed request must be reported: filled=%d err=%v", attempt, filled, err)
		}
		if got := store.pending[orm.BarEnrichLimit]; len(got) != 1 || got[0] != gap || len(store.writes) != 0 || len(store.cleared) != 0 {
			t.Fatalf("attempt %d: the gap must be kept untouched: %+v writes=%d cleared=%v", attempt, got, len(store.writes), store.cleared)
		}
		if venue.LimitCalls != attempt {
			t.Fatalf("attempt %d: every retry asks the venue again, calls=%d", attempt, venue.LimitCalls)
		}
	}

	venue.LimitErr = nil
	filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, storagetest.EnrichRetryPage(t, 0))
	if err != nil || filled != 5 {
		t.Fatalf("retry: filled=%d err=%v", filled, err)
	}
	for _, text := range []string{"2024-06-06 09:30", "2024-06-06 13:00", "2024-06-06 14:59"} {
		bar := store.bars[at(text)]
		if bar[orm.FieldLimitUp] != 11.0 || bar[orm.FieldLimitDown] != 9.0 || bar[orm.FieldPreClose] != 10.0 || bar["close"] != 10.5 {
			t.Fatalf("bar %s after the retry: %v", text, bar)
		}
	}
	for _, text := range []string{"2024-06-07 09:30", "2024-06-07 09:31"} {
		if bar := store.bars[at(text)]; len(bar) != 1 {
			t.Fatalf("bar %s: the venue has no record for that day, got %v", text, bar)
		}
	}
	if len(store.pending[orm.BarEnrichLimit]) != 0 || !reflect.DeepEqual(store.cleared, []ormtest.EnrichGapCall{{Kind: orm.BarEnrichLimit, Start: gap.Start, Stop: gap.Stop}}) {
		t.Fatalf("gap after the retry: %+v cleared %+v", store.pending, store.cleared)
	}
	calls := venue.LimitCalls
	if filled, err = retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, storagetest.EnrichRetryPage(t, 0)); err != nil || filled != 0 || venue.LimitCalls != calls {
		t.Fatalf("no gap, no request: filled=%d err=%v calls=%d", filled, err, venue.LimitCalls-calls)
	}
	// A venue without the capability is never asked and leaves the gap alone.
	store.pending[orm.BarEnrichLimit] = []orm.MSRange{gap}
	if filled, err = retryBarEnrichGaps(context.Background(), store, &ormtest.EnrichPlainVenue{}, ins, "1m", cal, storagetest.EnrichRetryPage(t, 0)); err != nil || filled != 0 || len(store.pending[orm.BarEnrichLimit]) != 1 {
		t.Fatalf("venue without capability: filled=%d err=%v gaps=%v", filled, err, store.pending)
	}
}

// The gap is cleared only for what is certain: bars inside the bar coverage that were read and rewritten, and
// parts the coverage records as empty. A part without coverage, a covered part whose bars cannot be read yet and
// a column write that could not be verified all keep their gap.
func TestRetryBarEnrichGapsClearsOnlyVerifiedParts(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	ins := ormtest.EnrichStockIns()
	venue := &ormtest.EnrichFlakyVenue{Limits: []*banexg.PriceLimit{
		{Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9, PrevClose: 10},
		{Time: at("2024-06-07 00:00"), Upper: 12, Lower: 10, PrevClose: 11},
	}}

	t.Run("coverage", func(t *testing.T) {
		store := enrichStockStore(t, at)
		store.cover = []*orm.SRange{
			{StartMs: at("2024-06-06 09:30"), StopMs: at("2024-06-06 15:00"), HasData: true},
			{StartMs: at("2024-06-06 15:00"), StopMs: at("2024-06-07 09:30"), HasData: false},
			// nothing recorded from 2024-06-07 09:30 on: that download did not finish
		}
		filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, storagetest.EnrichRetryPage(t, 0))
		if err != nil || filled != 3 {
			t.Fatalf("filled=%d err=%v", filled, err)
		}
		want := []orm.MSRange{{Start: at("2024-06-07 09:30"), Stop: at("2024-06-07 09:32")}}
		if !reflect.DeepEqual(store.pending[orm.BarEnrichLimit], want) {
			t.Fatalf("pending = %+v, want %+v", store.pending[orm.BarEnrichLimit], want)
		}
		if bar := store.bars[at("2024-06-07 09:30")]; len(bar) != 1 {
			t.Fatalf("a bar outside the coverage was rewritten: %v", bar)
		}
	})

	t.Run("empty read", func(t *testing.T) {
		store := enrichStockStore(t, at)
		store.hidden = true
		gap := store.pending[orm.BarEnrichLimit][0]
		filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, storagetest.EnrichRetryPage(t, 0))
		if err != nil || filled != 0 || len(store.cleared) != 0 || store.pending[orm.BarEnrichLimit][0] != gap {
			t.Fatalf("an empty read must keep the gap: filled=%d err=%v cleared=%v", filled, err, store.cleared)
		}
	})

	t.Run("unverified write", func(t *testing.T) {
		store := enrichStockStore(t, at)
		store.writeErr = errs.NewMsg(core.ErrTimeout, "not visible")
		gap := store.pending[orm.BarEnrichLimit][0]
		filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, storagetest.EnrichRetryPage(t, 0))
		if err == nil || err.Code != core.ErrTimeout || filled != 0 || len(store.cleared) != 0 || store.pending[orm.BarEnrichLimit][0] != gap {
			t.Fatalf("an unverified write must keep the gap: filled=%d err=%v cleared=%v", filled, err, store.cleared)
		}
	})

	t.Run("pages", func(t *testing.T) {
		store := enrichStockStore(t, at)
		gap := store.pending[orm.BarEnrichLimit][0]
		filled, err := retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, storagetest.EnrichRetryPage(t, 2))
		if err != nil || filled != 5 || len(store.pending[orm.BarEnrichLimit]) != 0 {
			t.Fatalf("filled=%d err=%v pending=%v", filled, err, store.pending)
		}
		want := []ormtest.EnrichGapCall{
			{Kind: orm.BarEnrichLimit, Start: gap.Start, Stop: at("2024-06-06 13:00") + 1},
			{Kind: orm.BarEnrichLimit, Start: at("2024-06-06 13:00") + 1, Stop: at("2024-06-07 09:30") + 1},
			{Kind: orm.BarEnrichLimit, Start: at("2024-06-07 09:30") + 1, Stop: gap.Stop},
		}
		if !reflect.DeepEqual(store.cleared, want) {
			t.Fatalf("cleared = %+v\nwant %+v", store.cleared, want)
		}
		if bar := store.bars[at("2024-06-07 09:31")]; bar[orm.FieldLimitUp] != 12.0 {
			t.Fatalf("the last page was not written: %v", bar)
		}
		// A range holding an exact multiple of the page: the tail is cleared by the page that reads nothing.
		store = enrichStockStore(t, at)
		delete(store.bars, at("2024-06-07 09:31"))
		if filled, err = retryBarEnrichGaps(context.Background(), store, venue, ins, "1m", cal, storagetest.EnrichRetryPage(t, 0)); err != nil || filled != 4 || len(store.pending[orm.BarEnrichLimit]) != 0 {
			t.Fatalf("exact pages: filled=%d err=%v pending=%v", filled, err, store.pending)
		}
	})
}

// A retry places the columns as the download does: the limits and the previous settlement on every bar of the
// trading day, the day's own settlement and open interest (DayEnd columns) on the daily bar only.
func TestRetryBarEnrichGapsColumnPlacement(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := ormtest.EnrichFutureCalendar(t)
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	ins := &orm.Instrument{ID: 9, Scope: "XSGE", Asset: banexg.AssetFuture, Kind: orm.KindFuture, Symbol: "rb2410", Quote: "CNY"}
	venue := &ormtest.EnrichFlakyVenue{Settles: []*banexg.Settlement{
		{Time: at("2024-06-06 00:00"), Price: 3500, OpenInterest: 100},
		{Time: at("2024-06-07 00:00"), Price: 3550, OpenInterest: 120},
	}}
	if kinds := ins.BarFamily().EnrichKinds(); !reflect.DeepEqual(kinds, []string{orm.BarEnrichSettle}) {
		t.Fatalf("future family kinds = %v", kinds)
	}

	minute := &memEnrichStore{
		pending: map[string][]orm.MSRange{orm.BarEnrichSettle: {{Start: at("2024-06-06 21:00"), Stop: at("2024-06-07 15:00")}}},
		cover:   []*orm.SRange{{StartMs: at("2024-06-06 00:00"), StopMs: at("2024-06-08 00:00"), HasData: true}},
		bars: map[int64]map[string]any{
			at("2024-06-06 21:00"): {}, // Thursday night: Friday's trading day
			at("2024-06-06 21:01"): {},
			at("2024-06-07 09:00"): {},
			at("2024-06-07 14:59"): {},
		},
	}
	if filled, err := retryBarEnrichGaps(context.Background(), minute, venue, ins, "1m", cal, storagetest.EnrichRetryPage(t, 0)); err != nil || filled != 4 {
		t.Fatalf("1m retry: filled=%d err=%v", filled, err)
	}
	for ts, bar := range minute.bars {
		if !reflect.DeepEqual(bar, map[string]any{orm.FieldPreSettle: 3500.0}) {
			t.Fatalf("1m bar %d: only pre_settle may be written intraday, got %v", ts, bar)
		}
	}
	// One UPDATE covers the whole trading day (night session included).
	fields := ins.BarFamily().EnrichFields(orm.BarEnrichSettle)
	rows := []*orm.DataSeries{}
	for _, ts := range []int64{at("2024-06-06 21:00"), at("2024-06-06 21:01"), at("2024-06-07 09:00"), at("2024-06-07 14:59")} {
		rows = append(rows, &orm.DataSeries{TimeMS: ts, Values: map[string]any{orm.FieldPreSettle: 3500.0}})
	}
	rows = append(rows, &orm.DataSeries{TimeMS: at("2024-06-07 21:00"), Values: map[string]any{}}) // no record: no run
	rows = append(rows, &orm.DataSeries{TimeMS: at("2024-06-10 09:00"), Values: map[string]any{orm.FieldPreSettle: 3550.0, orm.FieldSettle: nil}})
	runs := barColumnRuns(fields, rows)
	if len(runs) != 2 || runs[0].fromMS != at("2024-06-06 21:00") || runs[0].toMS != at("2024-06-07 14:59") ||
		!reflect.DeepEqual(runs[0].names, []string{orm.FieldPreSettle}) || runs[1].fromMS != at("2024-06-10 09:00") ||
		!reflect.DeepEqual(runs[1].values, []any{3550.0}) {
		t.Fatalf("runs = %+v", runs)
	}

	daily := &memEnrichStore{
		pending: map[string][]orm.MSRange{orm.BarEnrichSettle: {{Start: at("2024-06-06 00:00"), Stop: at("2024-06-08 00:00")}}},
		cover:   []*orm.SRange{{StartMs: at("2024-06-01 00:00"), StopMs: at("2024-06-11 00:00"), HasData: true}},
		bars:    map[int64]map[string]any{at("2024-06-06 00:00"): {}, at("2024-06-07 00:00"): {}},
	}
	if filled, err := retryBarEnrichGaps(context.Background(), daily, venue, ins, "1d", cal, storagetest.EnrichRetryPage(t, 0)); err != nil || filled != 2 {
		t.Fatalf("1d retry: filled=%d err=%v", filled, err)
	}
	if got, want := daily.bars[at("2024-06-06 00:00")], (map[string]any{orm.FieldSettle: 3500.0, orm.FieldOpenInterest: 100.0}); !reflect.DeepEqual(got, want) {
		t.Fatalf("thu daily = %v, want %v", got, want)
	}
	if got, want := daily.bars[at("2024-06-07 00:00")], (map[string]any{orm.FieldSettle: 3550.0, orm.FieldOpenInterest: 120.0, orm.FieldPreSettle: 3500.0}); !reflect.DeepEqual(got, want) {
		t.Fatalf("fri daily = %v, want %v", got, want)
	}
}

// A recorded gap is confirmed against QuestDB's persisted sranges, not the in-process overlay: the wait polls
// until the WAL shows it, and a timeout is an error that leaves the record alone.
func TestConfirmBarEnrichGapPollsPersistedRecord(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(3)
	const (
		sid   = int32(7811)
		start = int64(1_717_600_000_000)
		stop  = start + 120_000
	)
	table := BarEnrichGapTable(orm.BarEnrichLimit)
	tq := storagetest.TestQueries(t, nil, true, poll)
	srangesCacheUpdateOn(tq, sid, table, "1m", []srangeSpan{{StartMs: start, StopMs: stop, HasData: true}})

	queries := 0
	db := &ormtest.VisibilityDBStub{QueryX: func(sql string, args ...interface{}) (pgx.Rows, error) {
		queries++
		if !strings.Contains(sql, "sranges_q") || args[1] != table || args[2] != "1m" {
			t.Fatalf("unexpected read %s %v", sql, args)
		}
		if queries < 3 {
			return ormtest.NewInterfaceRows(nil), nil
		}
		return ormtest.QuestGapRows(start, stop, true), nil
	}}
	if err := confirmBarEnrichGap(context.Background(), storagetest.QueriesOn(tq.Store, db), sid, "1m", orm.BarEnrichLimit, start, stop, true); err != nil {
		t.Fatal(err)
	}
	if queries != 3 {
		t.Fatalf("the overlay must not satisfy the persisted check: queries=%d", queries)
	}
}

func TestConfirmBarEnrichGapTimeoutKeepsRecord(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(2)
	const (
		sid   = int32(7812)
		start = int64(1_717_600_000_000)
		stop  = start + 120_000
	)
	execs := 0
	db := &ormtest.VisibilityDBStub{
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			execs++
			return pgconn.CommandTag{}, nil
		},
		QueryX: func(string, ...interface{}) (pgx.Rows, error) { return ormtest.NewInterfaceRows(nil), nil },
	}
	err := confirmBarEnrichGap(context.Background(), storagetest.TestQueries(t, db, true, poll), sid, "1m", orm.BarEnrichLimit, start, stop, true)
	if err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "gap not visible before timeout") {
		t.Fatalf("want a visibility timeout, got %v", err)
	}
	if execs != 0 {
		t.Fatalf("a visibility timeout must not write (no rollback, no re-insert): execs=%d", execs)
	}
	// The clear of a gap is confirmed the same way: a still pending persisted row is a timeout, a known-empty
	// one is the confirmation.
	db.QueryX = func(string, ...interface{}) (pgx.Rows, error) { return ormtest.QuestGapRows(start, stop, true), nil }
	if err = confirmBarEnrichGap(context.Background(), storagetest.TestQueries(t, db, true, poll), sid, "1m", orm.BarEnrichLimit, start, stop, false); err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("a pending persisted gap is not a confirmed clear: %v", err)
	}
	db.QueryX = func(string, ...interface{}) (pgx.Rows, error) { return ormtest.QuestGapRows(start, stop, false), nil }
	if err = confirmBarEnrichGap(context.Background(), storagetest.TestQueries(t, db, true, poll), sid, "1m", orm.BarEnrichLimit, start, stop, false); err != nil {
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
	poll         ormStorage.StorageOption
	q            *ormStorage.Queries
	sid          int32
	start, stop  int64
	bars         []int64
	visibleAfter int // read-backs that still show NULL; <0: never visible
	gapVisible   bool
	readBacks    int
	execs        []string
}

func (d *questEnrichRetryDB) stub() *ormtest.VisibilityDBStub {
	return &ormtest.VisibilityDBStub{
		ExecX: func(sql string, _ ...interface{}) (pgconn.CommandTag, error) {
			d.execs = append(d.execs, sql)
			return pgconn.NewCommandTag("OK"), nil
		},
		QueryX: func(sql string, args ...interface{}) (pgx.Rows, error) {
			switch {
			case strings.Contains(sql, "sranges_q"):
				if args[1] == BarEnrichGapTable(orm.BarEnrichLimit) {
					if d.cleared() && d.gapVisible {
						return ormtest.QuestGapRows(d.start, d.stop, false), nil
					}
					return ormtest.QuestGapRows(d.start, d.stop, true), nil
				}
				return ormtest.QuestGapRows(d.start-600_000, d.stop+600_000, true), nil
			case strings.Contains(sql, "ORDER BY ts LIMIT"):
				rows := make([][]any, len(d.bars))
				for i, ts := range d.bars {
					rows[i] = []any{ts}
				}
				return ormtest.NewInterfaceRows(rows), nil
			case strings.HasPrefix(sql, "SELECT cast(\"ts\" as long)/1000, "):
				d.readBacks++
				rows := make([][]any, len(d.bars))
				for i, ts := range d.bars {
					rows[i] = []any{ts, nil, nil, nil}
					if d.visibleAfter >= 0 && d.readBacks > d.visibleAfter {
						rows[i] = []any{ts, 10.0, 11.0, 9.0}
					}
				}
				return ormtest.NewInterfaceRows(rows), nil
			}
			d.t.Fatalf("unexpected query %s", sql)
			return nil, nil
		},
	}
}

// queries binds a fresh stub of the scripted database to a test storage with the scripted visibility polling.
func (d *questEnrichRetryDB) Queries() *ormStorage.Queries {
	if d.q == nil {
		d.q = storagetest.TestQueries(d.t, d.stub(), true, d.poll)
	}
	return d.q
}

func (d *questEnrichRetryDB) Count(prefix string) int {
	n := 0
	for _, sql := range d.execs {
		if strings.HasPrefix(sql, prefix) {
			n++
		}
	}
	return n
}

func (d *questEnrichRetryDB) cleared() bool {
	return d.Count("INSERT INTO sranges_q") > 0
}

func newQuestEnrichRetry(t *testing.T, sid int32, checks int) (*questEnrichRetryDB, *orm.Instrument, *ormtest.EnrichFlakyVenue) {
	t.Helper()
	day := int64(1_717_632_000_000) // 2024-06-06 00:00 UTC
	d := &questEnrichRetryDB{t: t, poll: storagetest.QuestScriptedPoll(checks), sid: sid, start: day + 60_000, stop: day + 180_000, bars: []int64{day + 60_000, day + 120_000}}
	ins := &orm.Instrument{ID: sid, Scope: "XGAP", Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: "GAP.X", Quote: "CNY"}
	venue := &ormtest.EnrichFlakyVenue{Limits: []*banexg.PriceLimit{{Time: day, Upper: 11, Lower: 9, PrevClose: 10}}}
	return d, ins, venue
}

// QuestDB applies an UPDATE asynchronously. The gap is cleared only after the written columns were read back:
// when the read-back never shows them the retry times out and writes NO gap record, so the next download
// retries the range.
func TestRetryBarEnrichGapsQuestUpdateNotVisibleKeepsGap(t *testing.T) {
	d, ins, venue := newQuestEnrichRetry(t, 7813, 3)
	d.visibleAfter = -1
	filled, err := RetryBarEnrichGaps(context.Background(), d.Queries(), venue, ins, "1m")
	if err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "bar column update not visible before timeout") {
		t.Fatalf("want an update visibility timeout, got filled=%d err=%v", filled, err)
	}
	if filled != 0 || d.cleared() {
		t.Fatalf("the gap must not be cleared before the update is visible: filled=%d execs=%v", filled, d.execs)
	}
	if d.Count(`UPDATE "bar_stock_1m" SET`) != 3 || d.readBacks != 3 {
		t.Fatalf("one UPDATE per column for the day and one read-back per poll: execs=%v readBacks=%d", d.execs, d.readBacks)
	}
	// fill-only: a stored value is never replaced
	want := `UPDATE "bar_stock_1m" SET "pre_close" = $1 WHERE sid = $2 AND "ts" >= cast($3 as timestamp) AND "ts" <= cast($4 as timestamp) AND "pre_close" IS NULL`
	if d.execs[0] != want {
		t.Fatalf("update SQL = %s\nwant %s", d.execs[0], want)
	}
}

// Once the read-back shows the columns the gap is cleared; the clear itself is then confirmed against the
// persisted records, and a timeout of that confirmation is reported without undoing the clear.
func TestRetryBarEnrichGapsQuestClearsAfterVisibleUpdate(t *testing.T) {
	d, ins, venue := newQuestEnrichRetry(t, 7814, 3)
	d.visibleAfter, d.gapVisible = 2, true
	filled, err := RetryBarEnrichGaps(context.Background(), d.Queries(), venue, ins, "1m")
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
	filled, err = RetryBarEnrichGaps(context.Background(), d.Queries(), venue, ins, "1m")
	if err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "gap not visible before timeout") {
		t.Fatalf("want a clear visibility timeout, got filled=%d err=%v", filled, err)
	}
	writes := d.Count("INSERT INTO sranges_q")
	if writes == 0 {
		t.Fatalf("the clear must have been written: %v", d.execs)
	}
	// This process answers from its overlay: the range is no longer pending, and nothing is written again.
	gaps, gapErr := On(d.Queries()).BarEnrichGapsOf(context.Background(), ins.ID, "1m", orm.BarEnrichLimit)
	if gapErr != nil || len(gaps) != 0 || d.Count("INSERT INTO sranges_q") != writes {
		t.Fatalf("after the clear: gaps=%v err=%v", gaps, gapErr)
	}
}

// A gap reaches up to the next expected bar, the coverage only to the end of the last one: the rest of the gap, a
// weekend without any expected bar, is cleared too.
func TestRetryBarEnrichGapsClearsNonTradingTail(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	venue := &ormtest.EnrichFlakyVenue{Limits: []*banexg.PriceLimit{{Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9, PrevClose: 10}}}
	store := enrichStockStore(t, at)
	store.pending[orm.BarEnrichLimit] = []orm.MSRange{{Start: at("2024-06-06 09:30"), Stop: at("2024-06-10 09:30")}}
	store.cover = []*orm.SRange{{StartMs: at("2024-06-06 09:30"), StopMs: at("2024-06-07 15:00"), HasData: true}}
	if _, err := retryBarEnrichGaps(context.Background(), store, venue, ormtest.EnrichStockIns(), "1m", cal, storagetest.EnrichRetryPage(t, 0)); err != nil {
		t.Fatal(err)
	}
	last := store.cleared[len(store.cleared)-1]
	if last.Start != at("2024-06-07 15:00") || last.Stop != at("2024-06-10 09:30") {
		t.Fatalf("cleared = %+v", store.cleared)
	}
}

// On a calendar with unknown holidays a missing daily bucket is a listed bar like any other: the part of a gap past
// the coverage stays, and so does a gap whose coverage read is empty.
func TestRetryBarEnrichGapsKeepsMissingDaysOnGuessCalendar(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := ormtest.TestTemplateCalendar(t, calendar.TemplateSpec{
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 900}}, TZ: tz, From: 20240101, To: 20241231,
	}, false)
	if cal.HolidaysKnown() {
		t.Fatal("want a calendar with unknown holidays")
	}
	day := func(d int) int64 {
		return cal.Bind(86_400_000).First(ormtest.TestCalMS(t, tz, fmt.Sprintf("2024-06-%02d 00:00", d)))
	}
	venue := &ormtest.EnrichFlakyVenue{}
	for name, cover := range map[string][]*orm.SRange{
		"partly covered": {{StartMs: day(3), StopMs: day(4), HasData: true}},
		"empty read":     nil,
	} {
		store := enrichStockStore(t, func(text string) int64 { return ormtest.TestCalMS(t, tz, text) })
		store.pending[orm.BarEnrichLimit] = []orm.MSRange{{Start: day(3), Stop: day(5)}}
		store.cover, store.hidden = cover, true
		if _, err := retryBarEnrichGaps(context.Background(), store, venue, ormtest.EnrichStockIns(), "1d", cal, storagetest.EnrichRetryPage(t, 0)); err != nil {
			t.Fatal(err)
		}
		if len(store.cleared) != 0 {
			t.Fatalf("%s: cleared = %+v", name, store.cleared)
		}
	}
}
