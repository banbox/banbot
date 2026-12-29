package entry

import (
	"context"
	"slices"
	"strings"
	"testing"

	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg/errs"
)

type entrySeriesSource struct {
	info    *orm.SeriesInfo
	fetches [][2]int64
}

func (s *entrySeriesSource) Info() *orm.SeriesInfo { return s.info }

func (s *entrySeriesSource) FetchHistory(_ context.Context, _ *series.DataSub, startMS, endMS int64) ([]*orm.DataRecord, error) {
	s.fetches = append(s.fetches, [2]int64{startMS, endMS})
	return nil, nil
}

func (s *entrySeriesSource) SubscribeLive(context.Context, []*series.DataSub, datasource.DataSink) error {
	return nil
}

type entrySeriesRepo struct {
	coverage [][2]int64
}

func (r *entrySeriesRepo) EnsureSeriesTable(context.Context, *orm.SeriesInfo) *errs.Error {
	return nil
}

func (r *entrySeriesRepo) InsertSeriesBatch(context.Context, *orm.SeriesInfo, []*orm.DataRecord) *errs.Error {
	return nil
}

func (r *entrySeriesRepo) QuerySeriesRange(context.Context, *orm.SeriesInfo, int32, int64, int64, int) ([]*orm.DataRecord, *errs.Error) {
	return nil, nil
}

func (r *entrySeriesRepo) DeleteSeriesRange(context.Context, *orm.SeriesInfo, int32, int64, int64) *errs.Error {
	return nil
}

func (r *entrySeriesRepo) UpdateSeriesRange(context.Context, *orm.SeriesInfo, int32, int64, int64) *errs.Error {
	return nil
}

func (r *entrySeriesRepo) UpdateSeriesCoverage(_ context.Context, _ *orm.SeriesInfo, _ int32, startMS, endMS int64, _ []*orm.DataRecord) *errs.Error {
	r.coverage = append(r.coverage, [2]int64{startMS, endMS})
	return nil
}

func (r *entrySeriesRepo) GetSeriesRange(context.Context, *orm.SeriesInfo, int32) (int64, int64, *errs.Error) {
	return 0, 0, nil
}

func (r *entrySeriesRepo) MissingSeriesRanges(_ context.Context, _ *orm.SeriesInfo, _ int32, startMS, endMS int64) ([]orm.MSRange, *errs.Error) {
	return []orm.MSRange{{Start: startMS, Stop: endMS}}, nil
}

func TestEnsureSeriesRangesClampsToLastClosedIntervalForEveryPair(t *testing.T) {
	const hour = int64(3_600_000)
	nowMS := int64(1_700_000_123_000)
	closedEnd := nowMS / hour * hour
	startMS := closedEnd - 2*hour
	source := &entrySeriesSource{info: orm.NewSeriesInfo("funding_rate", "1h", []orm.SeriesField{{Name: "rate", Type: "float"}})}
	repo := &entrySeriesRepo{}
	targets := []*orm.Instrument{{ID: 1, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, {ID: 2, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}}

	if err := ensureSeriesRanges(context.Background(), datasource.NewDataSourceCatalog(), repo, []datasource.DataSource{source}, targets, nil, false, startMS, nowMS+hour, nowMS); err != nil {
		t.Fatal(err)
	}
	if len(source.fetches) != 2 || len(repo.coverage) != 2 {
		t.Fatalf("expected one ensure per pair, fetches=%v coverage=%v", source.fetches, repo.coverage)
	}
	for _, fetch := range source.fetches {
		if fetch != ([2]int64{startMS, closedEnd}) {
			t.Fatalf("fetch included an open interval: got=%v want=[%d %d]", fetch, startMS, closedEnd)
		}
	}
}

func TestLastClosedSeriesEndRejectsInvalidTimeframe(t *testing.T) {
	_, err := lastClosedSeriesEnd("bad", 1_700_000_000_000, 1_700_000_000_000)
	if err == nil || !strings.Contains(err.Error(), "invalid timeframe") {
		t.Fatalf("expected invalid timeframe error, got %v", err)
	}
}

func TestSeriesDownJobs(t *testing.T) {
	oi := datasource.NewOpenInterestDataSource(nil)
	other := datasource.NewOpenInterestDataSource(nil) // a second source that has only some of the periods
	single := &singleFrameSource{DataSource: other}
	sources := []datasource.DataSource{oi, single}
	periods := func(jobs []seriesDownJob) []string {
		var out []string
		for _, job := range jobs {
			out = append(out, job.info.TimeFrame)
		}
		return out
	}
	jobs, err := seriesDownJobs(sources, nil, true)
	if err != nil || !slices.Equal(periods(jobs), []string{oi.Info().TimeFrame, oi.Info().TimeFrame}) {
		t.Fatalf("default periods = %v %v", periods(jobs), err)
	}
	// unnamed sources skip what they do not have
	jobs, err = seriesDownJobs(sources, []string{"15m", "1h"}, false)
	if err != nil || !slices.Equal(periods(jobs), []string{"15m", "1h"}) {
		t.Fatalf("expanded periods = %v %v", periods(jobs), err)
	}
	if _, err = seriesDownJobs(sources, []string{"15m"}, true); err == nil {
		t.Fatal("a named source without the period must fail")
	}
	if _, err = seriesDownJobs([]datasource.DataSource{single}, []string{"15m"}, false); err == nil {
		t.Fatal("no job at all must fail")
	}
}

// singleFrameSource hides the timeframe expansion of the source it wraps.
type singleFrameSource struct{ datasource.DataSource }
