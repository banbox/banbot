package download

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestAutoFetchSeriesStrictReadsLocalWithOriginalArgs(t *testing.T) {
	env := storagetest.NewHCEnv(t, true, config.Config{BTNoKlineDownload: true})

	downloads, reads := 0, 0
	_, rows, err := autoFetchSeriesWithOptions("1h", 0, 12345, 7, true, nil,
		func(string, int64, int64) *errs.Error {
			downloads++
			return nil
		}, func(startMS, endMS int64, limit int, withUnFinish bool) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
			reads++
			if startMS != 0 || endMS != 12345 || limit != 7 || !withUnFinish {
				t.Fatalf("read args=(%d,%d,%d,%v)", startMS, endMS, limit, withUnFinish)
			}
			return nil, []*orm.DataSeries{{TimeMS: 42}}, nil
		}, env.Opts())
	if err != nil || downloads != 0 || reads != 1 || len(rows) != 1 || rows[0].TimeMS != 42 {
		t.Fatalf("err=%v downloads=%d reads=%d rows=%v", err, downloads, reads, ormtest.SeriesTimes(rows))
	}
}

func TestAutoFetchSeriesDownloadPreservesLegacyReadWindow(t *testing.T) {
	env := storagetest.NewHCEnv(t, false, config.Config{})

	downloads, reads := 0, 0
	_, _, err := autoFetchSeriesWithOptions("1h", 1_699_999_200_001, 1_700_006_400_001, 7, true, nil,
		func(timeframe string, startMS, endMS int64) *errs.Error {
			downloads++
			if timeframe != "1h" || startMS != 1_700_002_800_000 || endMS != 1_700_010_000_000 {
				t.Fatalf("download args=(%s,%d,%d)", timeframe, startMS, endMS)
			}
			return nil
		}, func(startMS, endMS int64, limit int, withUnFinish bool) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
			reads++
			if startMS != 1_700_002_800_000 || endMS != 1_700_010_000_000 || limit != 7 || !withUnFinish {
				t.Fatalf("read args=(%d,%d,%d,%v)", startMS, endMS, limit, withUnFinish)
			}
			return nil, nil, nil
		}, env.Opts())
	if err != nil || downloads != 1 || reads != 1 {
		t.Fatalf("err=%v downloads=%d reads=%d", err, downloads, reads)
	}
}

func TestAutoFetchSeriesBacktestWithoutStrictGateDownloads(t *testing.T) {
	env := storagetest.NewHCEnv(t, true, config.Config{BTNoKlineDownload: false})

	downloads, reads := 0, 0
	_, _, err := autoFetchSeriesWithOptions("1h", 1_699_999_200_001, 1_700_006_400_001, 7, false, nil,
		func(string, int64, int64) *errs.Error {
			downloads++
			return nil
		}, func(int64, int64, int, bool) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
			reads++
			return nil, nil, nil
		}, env.Opts())
	if err != nil || downloads != 1 || reads != 1 {
		t.Fatalf("err=%v downloads=%d reads=%d", err, downloads, reads)
	}
}

func TestFastBulkHistoricalCoverageAndNoDownloadGate(t *testing.T) {
	env := storagetest.NewHCEnv(t, true, config.Config{BTStrict: true, BTNoKlineDownload: true})
	env.Cfg.HistoricalCoverage = &config.HistoricalCoverageConfig{
		BaselineEndMS: 1000,
		Bars: map[string]map[string][]config.HistoricalCoverageRange{
			"BTC/USDT:USDT": {"1h": {{StartMS: 100, StopMS: 500}}},
		},
	}
	if env.Opts().AllowDownload() {
		t.Fatal("strict historical backtest allowed FastBulk download")
	}
	if _, err := On(env.Queries()).DownOHLCV2DB(nil, nil, "1m", 100, 200, nil); err == nil ||
		!strings.Contains(strings.ToLower(err.Error()), "download is disabled") {
		t.Fatalf("low-level implicit download error=%v", err)
	}
	env.Backtest = false
	if !env.Opts().AllowDownload() || series.HistoricalCoverageForQueryWithOptions("BTC/USDT:USDT", env.Opts()) != nil {
		t.Fatal("live/raw K-line reads were constrained by historical coverage")
	}
}

func TestStrictBacktestRejectsEveryPublicKlineDownloadEntry(t *testing.T) {
	env := storagetest.NewHCEnv(t, true, config.Config{BTNoKlineDownload: true})

	tests := []struct {
		name string
		run  func() *errs.Error
	}{
		{"FetchApiOHLCV", func() *errs.Error {
			return FetchApiOHLCVWithOptions(context.Background(), nil, "BTC/USDT:USDT", "1m", 1, 2, nil, env.Opts())
		}},
		{"BulkDownOHLCV", func() *errs.Error {
			return BulkDownOHLCVWithOptions(nil, nil, "1m", 1, 2, 0, nil, env.Opts())
		}},
		{"DownOHLCV2DB", func() *errs.Error {
			_, err := On(env.Queries()).DownOHLCV2DB(nil, nil, "1m", 1, 2, nil)
			return err
		}},
		{"EnsureListDates", func() *errs.Error {
			return EnsureListDatesWithStateAndOptions(context.Background(), nil, catalog.NewCatalog(), nil, nil, nil, env.Opts())
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.run()
			if err == nil || !strings.Contains(err.Error(), test.name) ||
				!strings.Contains(strings.ToLower(err.Error()), "download is disabled") {
				t.Fatalf("error=%v", err)
			}
		})
	}
}

func TestStrictFastBulkAllowsAuditedDatabaseReadPath(t *testing.T) {
	env := storagetest.NewHCEnv(t, true, config.Config{BTStrict: true, BTNoKlineDownload: true})
	env.Cfg.HistoricalCoverage = &config.HistoricalCoverageConfig{
		BaselineEndMS: 1000,
		Bars: map[string]map[string][]config.HistoricalCoverageRange{
			"BTC/USDT:USDT": {"1h": {{StartMS: 100, StopMS: 500}}},
		},
	}

	if err := FastBulkOHLCVWithSymbolStateAndOptions(catalog.NewCatalog(), nil, nil, "1h", 100, 500, 0, nil, env.Opts()); err != nil {
		t.Fatalf("audited local FastBulk read was rejected: %v", err)
	}
}

// FastBulkOHLCV under bt_no_kline_download: a plain backtest reads the library (no download), bt_strict needs
// historical_coverage, bt_strict with coverage is the audited replay.
func TestFastBulkNoDownloadMatrix(t *testing.T) {
	cases := []struct {
		name     string
		strict   bool
		coverage *config.HistoricalCoverageConfig
		reject   bool
	}{
		{"non-strict no coverage reads locally", false, nil, false},
		{"non-strict with coverage config reads locally", false, &config.HistoricalCoverageConfig{}, false},
		{"strict without coverage is rejected", true, nil, true},
		{"strict with coverage is allowed", true, &config.HistoricalCoverageConfig{
			BaselineEndMS: 1000,
			Bars: map[string]map[string][]config.HistoricalCoverageRange{
				"BTC/USDT:USDT": {"1h": {{StartMS: 100, StopMS: 500}}},
			},
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := storagetest.NewHCEnv(t, true, config.Config{BTStrict: tc.strict, BTNoKlineDownload: true})
			env.Cfg.HistoricalCoverage = tc.coverage
			err := FastBulkOHLCVWithSymbolStateAndOptions(catalog.NewCatalog(), nil, nil, "1h", 100, 500, 0, nil, env.Opts())
			if tc.reject {
				if err == nil || !strings.Contains(err.Error(), "FastBulkOHLCV") ||
					!strings.Contains(strings.ToLower(err.Error()), "download is disabled") {
					t.Fatalf("error=%v", err)
				}
			} else if err != nil {
				t.Fatalf("rejected: %v", err)
			}
		})
	}
}

func TestStrictEnsureListDatesAllowsOnlyReadOnlyMetadataPaths(t *testing.T) {
	env := storagetest.NewHCEnv(t, true, config.Config{BTNoKlineDownload: true, Markets: config.SingleMarket("crypto", "binance", "linear")})

	linear, err := storagetest.NewTestExchange("binance", "linear")
	if err != nil {
		t.Fatal(err)
	}
	unknown := &orm.Instrument{ID: 1, Symbol: "NEW/USDT:USDT", Base: "NEW", Quote: "USDT", Settle: "USDT"}
	known := &orm.Instrument{ID: 2, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", ListMs: 100}
	if ensureErr := EnsureListDatesWithStateAndOptions(context.Background(), nil, catalog.NewCatalog(), linear, map[int32]*orm.Instrument{known.ID: known}, nil, env.Opts()); ensureErr != nil {
		t.Fatalf("linear list-date no-op was rejected: %v", ensureErr)
	}
	// a plain no-download backtest reads a symbol of unknown listing time as stored (WARN only)
	if ensureErr := EnsureListDatesWithStateAndOptions(context.Background(), nil, catalog.NewCatalog(), linear, map[int32]*orm.Instrument{unknown.ID: unknown}, nil, env.Opts()); ensureErr != nil {
		t.Fatalf("unknown linear list date must not fail a non-strict run: %v", ensureErr)
	}
	env.Cfg.BTStrict = true // strict replay cannot be audited without the listing time
	if ensureErr := EnsureListDatesWithStateAndOptions(context.Background(), nil, catalog.NewCatalog(), linear, map[int32]*orm.Instrument{unknown.ID: unknown}, nil, env.Opts()); ensureErr == nil ||
		!strings.Contains(strings.ToLower(ensureErr.Error()), "download is disabled") {
		t.Fatalf("strict unknown linear list date error=%v", ensureErr)
	}
	env.Cfg.BTStrict = false

	spot, err := storagetest.NewTestExchange("binance", "spot")
	if err != nil {
		t.Fatal(err)
	}
	if ensureErr := EnsureListDatesWithStateAndOptions(context.Background(), nil, catalog.NewCatalog(), spot, map[int32]*orm.Instrument{known.ID: known}, nil, env.Opts()); ensureErr != nil {
		t.Fatalf("known spot list date was rejected: %v", ensureErr)
	}
	if ensureErr := EnsureListDatesWithStateAndOptions(context.Background(), nil, catalog.NewCatalog(), spot, map[int32]*orm.Instrument{unknown.ID: unknown}, nil, env.Opts()); ensureErr != nil {
		t.Fatalf("unknown spot list date must not fail a non-strict run: %v", ensureErr)
	}
	env.Cfg.BTStrict = true
	if ensureErr := EnsureListDatesWithStateAndOptions(context.Background(), nil, catalog.NewCatalog(), spot, map[int32]*orm.Instrument{unknown.ID: unknown}, nil, env.Opts()); ensureErr == nil ||
		!strings.Contains(strings.ToLower(ensureErr.Error()), "download is disabled") {
		t.Fatalf("strict unknown spot list date error=%v", ensureErr)
	}
}

func TestNonBacktestFetchRetainsNetDisableSemantics(t *testing.T) {
	env := storagetest.NewHCEnv(t, false, config.Config{BTNoKlineDownload: true})
	env.NetDisable = true
	if err := FetchApiOHLCVWithOptions(context.Background(), nil, "BTC/USDT:USDT", "1m", 1, 2, nil, env.Opts()); err != nil {
		t.Fatalf("non-backtest fetch was rejected: %v", err)
	}
}

func TestFastBulkDoesNotRefilterAuditedQueryRows(t *testing.T) {
	env := storagetest.NewHCEnv(t, true, config.Config{})
	env.Cfg.HistoricalCoverage = &config.HistoricalCoverageConfig{
		BaselineEndMS: 1000,
		Bars: map[string]map[string][]config.HistoricalCoverageRange{
			"BTC/USDT:USDT": {"1h": {{StartMS: 100, StopMS: 500}, {StartMS: 700, StopMS: 1000}}},
		},
	}
	_ = env

	adj := &orm.AdjInfo{}
	var got []*banexg.Kline
	deliverFastBulkOHLCV(func(_ string, _ string, rows []*banexg.Kline, adjs []*orm.AdjInfo) {
		got = rows
		if len(adjs) != 1 || adjs[0] != adj {
			t.Fatalf("adjustments changed: %v", adjs)
		}
	}, "BTC/USDT:USDT", "1h", []*banexg.Kline{
		{Time: 500}, {Time: 600}, {Time: 700}, {Time: 800}, {Time: 900},
	}, []*orm.AdjInfo{adj})
	if times := ormtest.KlineTimes(got); !slices.Equal(times, []int64{500, 600, 700, 800, 900}) {
		t.Fatalf("FastBulk refiltered rows already audited by QuerySeries: %v", times)
	}
}
