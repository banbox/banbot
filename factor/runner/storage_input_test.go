package runner

import (
	"context"
	"errors"
	"io"
	"math"
	"reflect"
	"sort"
	"sync/atomic"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
	finput "github.com/banbox/banbot/factor/input"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

type strictFixtureFactory struct {
	rows   []fstore.VersionRecord
	closed *bool
}

func (s strictFixtureFactory) Identity() string { return "immutable-test-revisions" }
func (s strictFixtureFactory) Open(context.Context, finput.StorageStream, int64, int64, bool) (finput.VersionPageReader, error) {
	return &strictFixtureReader{rows: s.rows, closed: s.closed}, nil
}

type strictFixtureReader struct {
	rows   []fstore.VersionRecord
	at     int
	closed *bool
}

func (s *strictFixtureReader) NextPage(ctx context.Context, limit int) ([]fstore.VersionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.at == len(s.rows) {
		return nil, io.EOF
	}
	to := min(s.at+limit, len(s.rows))
	rows := s.rows[s.at:to]
	s.at = to
	return rows, nil
}
func (s *strictFixtureReader) Close() error {
	if s.closed != nil {
		*s.closed = true
	}
	return nil
}

func TestStorageStrictRevisionsDelayAndBoundedOwnership(t *testing.T) {
	record := func(event, available, ingested int64, revision uint64, value int64) fstore.VersionRecord {
		return fstore.VersionRecord{Series: orm.DataSeries{Source: "source", TimeFrame: "event", Sid: 1, TimeMS: event, EndMS: event, Closed: true, Values: map[string]any{"value": value, "null": nil}}, EventTime: event, AvailableAt: available, IngestedAt: ingested, Revision: revision, SourceVersion: "v1"}
	}
	rows := []fstore.VersionRecord{record(100, 100, 200, 1, 9007199254740993), record(150, 150, 250, 1, 2), record(100, 160, 260, 2, 3), record(180, 180, 270, 1, 4)}
	closed := false
	options := finput.StorageInputOptions{Namespace: "strict", PITPolicy: "strict", FromMS: 100, ToMS: 300, PageRows: 1, PrefetchRows: 1, Streams: []finput.StorageStream{{Subscription: orm.Subscription{Source: "source", TimeFrame: "event", Ins: &orm.Instrument{ID: 1}}, SourceVersion: "v1", SchemaHash: "s1"}}, VersionPages: strictFixtureFactory{rows: rows, closed: &closed}}
	factory, err := finput.NewStorageInputFactory(options)
	if err != nil {
		t.Fatal(err)
	}
	c := Config{
		InputConfig: InputConfig{
			Snapshot: fcore.SnapshotSpec{VisibilityPolicy: "strict", ReplayTime: 1, SourceVersions: map[string]string{"source": "v1"}, Schemas: map[string]string{"source": "s1"}},
		},
		OutputConfig: OutputConfig{
			MaxRecords: 5,
		},
	}
	input, err := factory.Open(context.Background(), c.InputRules(), factory.Ranges()[0])
	if err != nil {
		t.Fatal(err)
	}
	batch, err := input.Next(context.Background())
	if err != nil || batch.AtMS != 200 {
		t.Fatalf("reception not respected %+v %v", batch, err)
	}
	visible, err := input.Visible(context.Background(), 100, 200, 200)
	if err != nil || len(visible) != 1 || visible[0].Series.Values["value"] != int64(9007199254740993) {
		t.Fatalf("strict initial cutoff lost %+v %v", visible, err)
	}
	visible[0].Series.Values["value"] = int64(8)
	batch.Records[0].Series.Values["value"] = int64(9)
	visible, err = input.Visible(context.Background(), 100, 200, 200)
	if err != nil || visible[0].Series.Values["value"] != int64(9007199254740993) {
		t.Fatal("caller mutated stored Values")
	}
	for _, at := range []int64{250, 260, 270} {
		batch, err = input.Next(context.Background())
		if err != nil || batch.AtMS != at {
			t.Fatalf("bad next %+v %v", batch, err)
		}
		visible, err = input.Visible(context.Background(), 150, at, at)
		if err != nil || len(visible) != 1 || visible[0].EventTime != 150 || visible[0].Series.Values["value"] != int64(2) {
			t.Fatal("future event or old revision leaked into delayed grid")
		}
	}
	if _, err = input.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatal("final EOF omitted")
	}
	if err = input.Close(); err != nil || !closed {
		t.Fatal("strict reader not closed")
	}
	options.VersionPages = strictFixtureFactory{rows: []fstore.VersionRecord{record(100, 100, 100, 1, 1), record(101, 101, 101, 1, 2), record(102, 102, 102, 1, 3), record(103, 103, 103, 1, 4)}}
	factory, err = finput.NewStorageInputFactory(options)
	if err != nil {
		t.Fatal(err)
	}
	c.MaxRecords = 2
	input, err = factory.Open(context.Background(), c.InputRules(), factory.Ranges()[0])
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	for i := 0; i < 4; i++ {
		_, err = input.Next(context.Background())
		if err != nil {
			break
		}
	}
	if err == nil {
		t.Fatal("decision gap permitted unbounded raw retention")
	}
}

func TestReplayInputDelayedDecisionAndMaxTimestamp(t *testing.T) {
	input := &finput.ArchiveInput{Batches: []finput.HistoricalBatch{{AtMS: 100}, {AtMS: 103}, {AtMS: 110}}}
	driver := finput.NewReplayInput(input, finput.Rules{DecisionInterval: 10, DecisionDelayMS: 3}, finput.Chunk{From: 100, To: 115})
	var times []int64
	for {
		batch, err := driver.Next(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		times = append(times, batch.AtMS)
	}
	if !reflect.DeepEqual(times, []int64{100, 103, 110, 113}) {
		t.Fatalf("wrong delayed timeline %v", times)
	}
	driver = finput.NewReplayInput(&finput.ArchiveInput{}, finput.Rules{DecisionInterval: 10, DecisionDelayMS: 3}, finput.Chunk{From: math.MaxInt64 - 1, To: math.MaxInt64})
	if _, err := driver.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatal("decision overflow")
	}
}

func storageFixture(t *testing.T, c Config, page int) (finput.HistoricalInputFactory, int) {
	t.Helper()
	store, err := fstore.OpenVersionStore(c.Chunks[0].Path, c.MaxRecords)
	if err != nil {
		t.Fatal(err)
	}
	records, err := store.Records()
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string][]*orm.DataSeries{}
	streams := map[string]finput.StorageStream{}
	for _, r := range records {
		sub := orm.Subscription{Source: r.Series.Source, TimeFrame: r.Series.TimeFrame, Ins: &orm.Instrument{ID: r.Series.Sid, Symbol: c.Snapshot.SIDMap[r.Series.Sid]}}
		key := sub.Key().String()
		copySeries := r.Series
		rows[key] = append(rows[key], &copySeries)
		streams[key] = finput.StorageStream{Subscription: sub, SourceVersion: r.SourceVersion, SchemaHash: c.Snapshot.Schemas[r.Series.Source]}
	}
	list := make([]finput.StorageStream, 0, len(streams))
	for _, s := range streams {
		list = append(list, s)
	}
	var calls atomic.Int64
	factory, err := finput.NewStorageInputFactory(finput.StorageInputOptions{Namespace: "fixture", PITPolicy: "static-approximation", FromMS: c.Chunks[0].From, ToMS: c.Chunks[0].To, PageRows: page, Streams: list, QueryPage: func(ctx context.Context, sub orm.Subscription, start, end int64, limit int) ([]*orm.DataSeries, error) {
		calls.Add(1)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var result []*orm.DataSeries
		for _, r := range rows[sub.Key().String()] {
			if r.TimeMS >= start && r.TimeMS < end {
				result = append(result, r)
				if len(result) == limit {
					break
				}
			}
		}
		return result, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	return factory, len(records)
}

func TestStorageReplayMatchesFixedArchiveAndBounds(t *testing.T) {
	c := ArchiveConfig(t, false)
	archive := &Capture{Targets: map[int64]map[int32]float64{}}
	expected, err := Run(context.Background(), c, nil, archive)
	if err != nil {
		t.Fatal(err)
	}
	factory, total := storageFixture(t, c, 3)
	c.HistoricalInput = factory
	c.Chunks = nil
	c.Snapshot.VisibilityPolicy = "static-approximation"
	actual := &Capture{Targets: map[int64]map[int32]float64{}}
	result, err := Run(context.Background(), c, nil, actual)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(archive.Targets, actual.Targets) || !reflect.DeepEqual(archive.executed, actual.executed) || !reflect.DeepEqual(expected.Book, result.Book) || expected.Decisions != result.Decisions || expected.Unresolved != result.Unresolved || !reflect.DeepEqual(expected.Summary, result.Summary) {
		t.Fatalf("paged replay differs: targets=%v execution=%v book=%v decisions=%d/%d unresolved=%d/%d summary=%v\\narchive=%+v\\nstorage=%+v", reflect.DeepEqual(archive.Targets, actual.Targets), reflect.DeepEqual(archive.executed, actual.executed), reflect.DeepEqual(expected.Book, result.Book), expected.Decisions, result.Decisions, expected.Unresolved, result.Unresolved, reflect.DeepEqual(expected.Summary, result.Summary), expected.Book, result.Book)
	}
	if result.MaxRawRecords >= total || result.MaxRawRecords > c.MaxRecords {
		t.Fatalf("unbounded retention %d/%d", result.MaxRawRecords, total)
	}
	if result.Manifest.Snapshots[0].ID != factory.Identity() {
		t.Fatal("storage lineage omitted")
	}
	if result.Manifest.Snapshots[0].ContentDigest == "" || result.Manifest.Snapshots[0].ContentDigest == factory.Identity() {
		t.Fatal("storage content fingerprint is missing or contains only factory metadata")
	}
}

func TestStorageContentLineageTracksConsumedTypesNullsAndPageIndependence(t *testing.T) {
	c := ArchiveConfig(t, false)
	factory, _ := storageFixture(t, c, 3)
	options := factory.(*finput.StorageInputFactory).Options
	query := options.QueryPage
	c.Chunks = nil
	c.Snapshot.VisibilityPolicy = "static-approximation"
	run := func(value any, present bool, page int) (string, string) {
		t.Helper()
		opts := options
		opts.PageRows = page
		opts.QueryPage = func(ctx context.Context, sub orm.Subscription, from, to int64, limit int) ([]*orm.DataSeries, error) {
			rows, err := query(ctx, sub, from, to, limit)
			for _, row := range rows {
				if present {
					row.Values["lineage_custom"] = value
				} else {
					delete(row.Values, "lineage_custom")
				}
			}
			return rows, err
		}
		input, err := finput.NewStorageInputFactory(opts)
		if err != nil {
			t.Fatal(err)
		}
		cfg := c
		cfg.HistoricalInput = input
		result, err := Run(context.Background(), cfg, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return result.Manifest.Snapshots[0].ContentDigest, input.Identity()
	}
	integer, identity := run(int64(9007199254740993), true, 3)
	same, _ := run(int64(9007199254740993), true, 1)
	floating, sameIdentity := run(float64(9007199254740993), true, 3)
	null, _ := run(nil, true, 3)
	missing, _ := run(nil, false, 3)
	if integer != same || integer == floating || null == missing || identity != sameIdentity {
		t.Fatal("content lineage ignores values/types/NULL semantics or depends on page boundaries")
	}
	failed := c
	failed.HistoricalInput = factory
	failure := errors.New("observer stopped replay")
	failed.ObserveBatch = func(context.Context, finput.HistoricalBatch) error { return failure }
	result, err := Run(context.Background(), failed, nil, nil)
	if !errors.Is(err, failure) || len(result.Manifest.Snapshots) != 1 || result.Manifest.Snapshots[0].ID != factory.Identity() || result.Manifest.Snapshots[0].ContentDigest != "" || result.ManifestID != "" {
		t.Fatalf("partial replay claimed complete content lineage: result=%+v err=%v", result.Manifest, err)
	}
}

func TestStorageWarmupAdvancesIndicatorsWithoutEarlyTargetsOrFills(t *testing.T) {
	c := ArchiveConfig(t, false)
	c.Chunks[0].From = 6 * 3600000
	c.Factor.Window = 2
	factory, _ := storageFixture(t, c, 3)
	c.HistoricalInput = factory
	c.Chunks = nil
	c.Snapshot.VisibilityPolicy = "static-approximation"
	o := &Capture{Targets: map[int64]map[int32]float64{}}
	result, err := Run(context.Background(), c, nil, o)
	if err != nil {
		t.Fatal(err)
	}
	if len(o.Targets[6*3600000]) == 0 {
		t.Fatal("pre-range observations did not warm the first decision")
	}
	for at := range o.Targets {
		if at < 6*3600000 {
			t.Fatal("warmup produced a portfolio")
		}
	}
	for _, at := range o.executed {
		if at <= 6*3600000 {
			t.Fatal("warmup or same-grid price executed a trade")
		}
	}
	if result.Decisions != 23 || result.Executions == 0 {
		t.Fatalf("range changed by warmup: %+v", result)
	}
}

func TestStoragePolicyIdentityCancellationAndFinalPage(t *testing.T) {
	c := ArchiveConfig(t, false)
	factory, total := storageFixture(t, c, 2)
	c.Chunks = nil
	c.Snapshot.VisibilityPolicy = "static-approximation"
	input, err := factory.Open(context.Background(), c.InputRules(), factory.Ranges()[0])
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	last := int64(-1)
	for {
		batch, err := input.Next(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if batch.AtMS <= last {
			t.Fatal("unordered batches")
		}
		last = batch.AtMS
		seen += len(batch.Records)
		if _, err = input.Visible(context.Background(), batch.AtMS, batch.AtMS, 0); err != nil {
			t.Fatal(err)
		}
	}
	if seen != total || last != factory.Ranges()[0].To {
		t.Fatalf("last page lost %d/%d at %d", seen, total, last)
	}
	if err = input.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = factory.Open(ctx, c.InputRules(), factory.Ranges()[0]); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	bad := factory.(*finput.StorageInputFactory).Options
	bad.PITPolicy = "strict"
	if _, err = finput.NewStorageInputFactory(bad); err == nil {
		t.Fatal("strict PIT fabricated from latest values")
	}
	other := factory.(*finput.StorageInputFactory).Options
	other.Namespace = "other"
	second, err := finput.NewStorageInputFactory(other)
	if err != nil {
		t.Fatal(err)
	}
	if second.Identity() == factory.Identity() {
		t.Fatal("namespace absent from identity")
	}
	old := factory.Identity()
	view := factory.Ranges()
	view[0].From++
	if factory.Identity() != old || factory.Ranges()[0].From == view[0].From {
		t.Fatal("mutable range identity")
	}
}

func TestArchiveObserveBatchIncludesAllSourcesOnce(t *testing.T) {
	c := ArchiveConfig(t, false)
	count := 0
	seen := map[string]int{}
	c.ObserveBatch = func(_ context.Context, b finput.HistoricalBatch) error {
		count++
		for _, r := range b.Records {
			seen[r.Series.Source]++
		}
		return nil
	}
	if _, err := Run(context.Background(), c, nil, nil); err != nil {
		t.Fatal(err)
	}
	if seen["kline"] != 24*28 || count != 28*3 {
		t.Fatalf("observer omitted or repeated source rows: %v batches=%d", seen, count)
	}
	fail := errors.New("observer fail")
	c.ObserveBatch = func(context.Context, finput.HistoricalBatch) error { return fail }
	if _, err := Run(context.Background(), c, nil, nil); !errors.Is(err, fail) {
		t.Fatal("observer failure ignored")
	}
}

func TestStorageRejectsUnorderedForeignAndOverBudgetPages(t *testing.T) {
	c := ArchiveConfig(t, false)
	factory, _ := storageFixture(t, c, 2)
	base := factory.(*finput.StorageInputFactory).Options
	c.Chunks = nil
	c.Snapshot.VisibilityPolicy = "static-approximation"
	for _, kind := range []string{"foreign", "unordered", "oversize"} {
		t.Run(kind, func(t *testing.T) {
			options := base
			query := options.QueryPage
			options.QueryPage = func(ctx context.Context, sub orm.Subscription, start, end int64, limit int) ([]*orm.DataSeries, error) {
				rows, err := query(ctx, sub, start, end, limit)
				if err != nil || len(rows) == 0 {
					return rows, err
				}
				cloned := make([]*orm.DataSeries, len(rows))
				for i, r := range rows {
					cp := *r
					cloned[i] = &cp
				}
				switch kind {
				case "foreign":
					cloned[0].Sid = 999
				case "unordered":
					sort.Slice(cloned, func(i, j int) bool { return cloned[i].TimeMS > cloned[j].TimeMS })
				case "oversize":
					cloned = append(cloned, cloned[0])
				}
				return cloned, nil
			}
			f, err := finput.NewStorageInputFactory(options)
			if err != nil {
				t.Fatal(err)
			}
			input, err := f.Open(context.Background(), c.InputRules(), f.Ranges()[0])
			if err != nil {
				t.Fatal(err)
			}
			defer input.Close()
			if _, err = input.Next(context.Background()); err == nil {
				t.Fatal("invalid page accepted")
			}
		})
	}
}

func TestStorageOpenClosesEarlierReadersOnMetadataMismatch(t *testing.T) {
	closed := false
	stream := func(source string) finput.StorageStream {
		return finput.StorageStream{Subscription: orm.Subscription{Source: source, TimeFrame: "event", Ins: &orm.Instrument{ID: 1}}, SourceVersion: "v1", SchemaHash: "s1"}
	}
	options := finput.StorageInputOptions{Namespace: "strict", PITPolicy: "strict", FromMS: 100, ToMS: 300, PageRows: 1, PrefetchRows: 2, Streams: []finput.StorageStream{stream("a"), stream("b")}, VersionPages: strictFixtureFactory{closed: &closed}}
	factory, err := finput.NewStorageInputFactory(options)
	if err != nil {
		t.Fatal(err)
	}
	c := Config{
		InputConfig: InputConfig{
			Snapshot: fcore.SnapshotSpec{VisibilityPolicy: "strict", ReplayTime: 1, SourceVersions: map[string]string{"a": "v1", "b": "other"}, Schemas: map[string]string{"a": "s1", "b": "s1"}},
		},
		OutputConfig: OutputConfig{
			MaxRecords: 10,
		},
	}
	if _, err = factory.Open(context.Background(), c.InputRules(), factory.Ranges()[0]); err == nil {
		t.Fatal("metadata mismatch accepted")
	}
	if !closed {
		t.Fatal("reader opened for an earlier stream leaked")
	}
}

func TestStorageVisibleRejectsClosedInput(t *testing.T) {
	s := &finput.StorageInput{Latest: map[fcore.StreamKey]*finput.LatestStream{}}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Visible(context.Background(), 1, 1, 0); err == nil {
		t.Fatal("closed input silently returned no rows")
	}
}

// TestStorageOwnedPagesMatchCopiedPages replays the same K-line pages with and
// without OwnedPages (Values adopted instead of copied): batches, visibility and
// the isolation between the batch records and the retained history must agree.
func TestStorageOwnedPagesMatchCopiedPages(t *testing.T) {
	const tf = "1m"
	build := func(withNonScalar bool) func(context.Context, orm.Subscription, int64, int64, int) ([]*orm.DataSeries, error) {
		return func(_ context.Context, sub orm.Subscription, start, end int64, limit int) ([]*orm.DataSeries, error) {
			var rows []*orm.DataSeries
			for ts := (start + 59999) / 60000 * 60000; ts < end && len(rows) < limit && ts <= 600000; ts += 60000 {
				values := map[string]any{"close": float64(ts) / 1000, "open": 1.5, "volume": nil}
				if withNonScalar && ts == 120000 {
					values["extra"] = []any{1.0, "x"}
				}
				rows = append(rows, &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: sub.Ins.ID, TimeMS: ts, EndMS: ts + 60000, TimeFrame: tf, Closed: true, Values: values, Ins: sub.Ins})
			}
			return rows, nil
		}
	}
	replay := func(owned, nonScalar bool) (batches []finput.HistoricalBatch, visible [][]fstore.VersionRecord, maxRetained int) {
		var streams []finput.StorageStream
		for sid := int32(1); sid <= 3; sid++ {
			streams = append(streams, finput.StorageStream{Subscription: orm.Subscription{Source: orm.SeriesSourceKline, TimeFrame: tf, Ins: &orm.Instrument{ID: sid}}, SourceVersion: "v1", SchemaHash: "s1"})
		}
		factory, err := finput.NewStorageInputFactory(finput.StorageInputOptions{Namespace: "own", PITPolicy: "static-approximation", FromMS: 60000, ToMS: 600000, PageRows: 3, PrefetchRows: 9, Streams: streams, QueryPage: build(nonScalar), OwnedPages: owned})
		if err != nil {
			t.Fatal(err)
		}
		c := Config{
			InputConfig: InputConfig{
				Snapshot: fcore.SnapshotSpec{VisibilityPolicy: "static-approximation", SourceVersions: map[string]string{orm.SeriesSourceKline: "v1"}, Schemas: map[string]string{orm.SeriesSourceKline: "s1"}},
			},
			OutputConfig: OutputConfig{
				MaxRecords: 100,
			},
		}
		input, err := factory.Open(context.Background(), c.InputRules(), factory.Ranges()[0])
		if err != nil {
			t.Fatal(err)
		}
		defer input.Close()
		for {
			batch, err := input.Next(context.Background())
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			v, err := input.Visible(context.Background(), batch.AtMS, batch.AtMS, 0)
			if err != nil {
				t.Fatal(err)
			}
			// mutating handed-out records must not reach retained history
			for _, r := range batch.Records {
				r.Series.Values["close"] = -1.0
			}
			batches, visible = append(batches, batch), append(visible, v)
		}
		return batches, visible, input.(*finput.StorageInput).MaxRetainedRecords()
	}
	for _, nonScalar := range []bool{false, true} {
		wb, wv, wm := replay(false, nonScalar)
		gb, gv, gm := replay(true, nonScalar)
		if len(wb) == 0 || wm != gm || !reflect.DeepEqual(wb, gb) || !reflect.DeepEqual(wv, gv) {
			t.Fatalf("owned pages diverge (nonScalar=%v): batches %d/%d retained %d/%d", nonScalar, len(wb), len(gb), wm, gm)
		}
		for _, v := range gv {
			for _, r := range v {
				if r.Series.Values["close"] == -1.0 {
					t.Fatal("batch mutation leaked into retained history")
				}
			}
		}
	}
}

// TestStoragePruneMatchesFullHistory replays K-line pages with the runner's
// query shape (decision grids every 5 bars, grid = now-delay) with and without
// eager pruning / shared batch records: every Visible result, the retained-record
// maximum and the batches must agree.
func TestStoragePruneMatchesFullHistory(t *testing.T) {
	const tf = "1m"
	query := func(_ context.Context, sub orm.Subscription, start, end int64, limit int) ([]*orm.DataSeries, error) {
		var rows []*orm.DataSeries
		for ts := (start + 59999) / 60000 * 60000; ts < end && len(rows) < limit && ts <= 3000000; ts += 60000 {
			values := map[string]any{"close": float64(ts)/1000 + float64(sub.Ins.ID), "volume": nil}
			rows = append(rows, &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: sub.Ins.ID, TimeMS: ts, EndMS: ts + 60000, TimeFrame: tf, Closed: true, Values: values, Ins: sub.Ins})
		}
		return rows, nil
	}
	replay := func(prune, share bool, delay int64) (batches []finput.HistoricalBatch, visible [][]fstore.VersionRecord, maxRetained, listLen int) {
		var streams []finput.StorageStream
		for sid := int32(1); sid <= 3; sid++ {
			streams = append(streams, finput.StorageStream{Subscription: orm.Subscription{Source: orm.SeriesSourceKline, TimeFrame: tf, Ins: &orm.Instrument{ID: sid}}, SourceVersion: "v1", SchemaHash: "s1"})
		}
		factory, err := finput.NewStorageInputFactory(finput.StorageInputOptions{Namespace: "prune", PITPolicy: "static-approximation", FromMS: 60000, ToMS: 3000000, PageRows: 7, PrefetchRows: 21, Streams: streams, QueryPage: query, OwnedPages: true})
		if err != nil {
			t.Fatal(err)
		}
		c := Config{
			DecisionConfig: DecisionConfig{
				DecisionDelayMS: delay,
			},
			InputConfig: InputConfig{
				Snapshot: fcore.SnapshotSpec{VisibilityPolicy: "static-approximation", SourceVersions: map[string]string{orm.SeriesSourceKline: "v1"}, Schemas: map[string]string{orm.SeriesSourceKline: "s1"}},
			},
			OutputConfig: OutputConfig{
				MaxRecords: 100000,
			},
		}
		in, err := factory.Open(context.Background(), c.InputRules(), factory.Ranges()[0])
		if err != nil {
			t.Fatal(err)
		}
		defer in.Close()
		input := in.(*finput.StorageInput)
		input.Prune = prune
		if share {
			input.ShareBatchRecords()
		}
		for {
			batch, err := input.Next(context.Background())
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			batches = append(batches, batch)
			if grid := batch.AtMS - delay; grid > 0 && grid%(5*60000) == 0 {
				v, err := input.Visible(context.Background(), grid, batch.AtMS, 0)
				if err != nil {
					t.Fatal(err)
				}
				visible = append(visible, v)
			}
		}
		for _, st := range input.Latest {
			listLen = max(listLen, len(st.Rows))
		}
		return batches, visible, input.MaxRetainedRecords(), listLen
	}
	for _, delay := range []int64{0, 60000, 180000, 600000} {
		wb, wv, wm, wl := replay(false, false, delay)
		gb, gv, gm, gl := replay(true, true, delay)
		if len(wb) == 0 || len(wv) == 0 || wm != gm || !reflect.DeepEqual(wb, gb) || !reflect.DeepEqual(wv, gv) {
			t.Fatalf("pruned replay diverges (delay=%d): batches %d/%d visible %d/%d retained %d/%d", delay, len(wb), len(gb), len(wv), len(gv), wm, gm)
		}
		if gl >= wl && wl > 12 {
			t.Fatalf("delay %d: pruning kept %d rows per stream (full history %d)", delay, gl, wl)
		}
	}
}
