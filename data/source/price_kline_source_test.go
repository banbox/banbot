package source

import (
	"context"
	"fmt"
	"sort"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

type mockPriceKlineExchange struct {
	banexg.BanExchange
	netDisable   bool
	nowMS        int64
	archiveCalls int
	restCalls    int
	archiveData  map[string][]*banexg.Kline // key: priceType + "|" + timeframe
	restData     map[string][]*banexg.Kline // key: priceType + "|" + timeframe
}

func newMockPriceKlineExchange(symbol string, nowMS int64) *mockPriceKlineExchange {
	market := &banexg.Market{
		ID:       "BTCUSDT",
		Symbol:   symbol,
		Type:     banexg.MarketLinear,
		Linear:   true,
		Swap:     true,
		Contract: true,
	}
	return &mockPriceKlineExchange{
		BanExchange: exg.AsBanExchange(&banexg.Exchange{
			ExgInfo: &banexg.ExgInfo{
				ID:         "mockex",
				MarketType: banexg.MarketLinear,
			},
			MarketStore: banexg.MarketStore{Markets: banexg.MarketMap{symbol: market}},
		}),
		nowMS:       nowMS,
		archiveData: make(map[string][]*banexg.Kline),
		restData:    make(map[string][]*banexg.Kline),
	}
}

func (m *mockPriceKlineExchange) GetNetDisable() bool { return m.netDisable }

func (m *mockPriceKlineExchange) SetNetDisable(v bool) { m.netDisable = v }

func (m *mockPriceKlineExchange) MilliSeconds() int64 { return m.nowMS }

func (m *mockPriceKlineExchange) FetchPriceOHLCVArchive(_ context.Context, priceType, _ string, timeframe string, startMS, endMS int64) ([]*banexg.Kline, bool, *errs.Error) {
	m.archiveCalls++
	src, ok := m.archiveData[priceType+"|"+timeframe]
	if !ok {
		return nil, false, nil
	}
	var out []*banexg.Kline
	for _, item := range src {
		if item.Time >= startMS && item.Time < endMS {
			cp := *item
			out = append(out, &cp)
		}
	}
	return out, true, nil
}

func (m *mockPriceKlineExchange) FetchOHLCV(_ string, timeframe string, since int64, limit int, params map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	m.restCalls++
	priceType := utils2.GetMapVal(params, "price", "")
	until := utils2.GetMapVal(params, banexg.ParamUntil, int64(0))
	src := m.restData[priceType+"|"+timeframe]
	var out []*banexg.Kline
	for _, item := range src {
		if since > 0 && item.Time < since {
			continue
		}
		if until > 0 && item.Time > until {
			continue
		}
		cp := *item
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time < out[j].Time })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func TestBuiltinPriceKlineSourcesRegisteredAndRuntimeIsolated(t *testing.T) {
	wantSources := []string{
		orm.SeriesSourceMarkKline,
		orm.SeriesSourceIndexKline,
		orm.SeriesSourcePremiumKline,
	}
	registered := registeredDataSourceNamesForTest()
	for _, want := range wantSources {
		found := false
		for _, got := range registered {
			if got == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected built-in %q in registeredDataSourceNamesForTest(), got %v", want, registered)
		}
	}

	cat1, err := RuntimeCatalogFromRegisteredSources()
	if err != nil {
		t.Fatal(err)
	}
	cat2, err := RuntimeCatalogFromRegisteredSources()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range wantSources {
		s1 := cat1.GetDataSource(name)
		s2 := cat2.GetDataSource(name)
		if s1 == nil || s2 == nil || s1 == s2 {
			t.Fatalf("expected distinct runtime instances for %s, got %p vs %p", name, s1, s2)
		}
		tfSrc, ok := s1.(TimeFrameSeriesSource)
		if !ok {
			t.Fatalf("expected %s to implement TimeFrameSeriesSource", name)
		}
		for _, tf := range []string{"1m", "5m", "15m", "1h", "4h", "8h", "1d"} {
			info, supported := tfSrc.SeriesInfoForTimeFrame(tf)
			if !supported || info == nil || info.Binding.Table != name+"_"+tf {
				t.Fatalf("unexpected SeriesInfo for %s@%s: supported=%v info=%+v", name, tf, supported, info)
			}
			if len(info.Binding.Fields) != 4 {
				t.Fatalf("expected 4 OHLC fields (no volume), got %+v", info.Binding.Fields)
			}
		}
		if _, supported := tfSrc.SeriesInfoForTimeFrame("7m"); supported {
			t.Fatalf("expected unsupported timeframe 7m to return false for %s", name)
		}
	}
}

func TestPriceKlineArchiveAndRESTStitchingAndOfflineControls(t *testing.T) {
	const symbol = "BTC/USDT:USDT"
	const hourMS = int64(3600 * 1000)
	const dayMS = 24 * hourMS
	const baseMS = int64(1704067200000) // 2024-01-01 00:00:00 UTC

	// nowMS = 2024-01-04 06:00 UTC -> archiveCutover = 2024-01-02 00:00 UTC.
	// [Jan 1 00:00, Jan 2 00:00) comes from Archive; [Jan 2 00:00, Jan 2 03:00) comes from REST!
	nowMS := baseMS + 3*dayMS + 6*hourMS
	ex := newMockPriceKlineExchange(symbol, nowMS)
	for h := 0; h < 24; h++ {
		ts := baseMS + int64(h)*hourMS
		ex.archiveData["index|1h"] = append(ex.archiveData["index|1h"], &banexg.Kline{
			Time: ts, Open: 42000 + float64(h), High: 42050 + float64(h), Low: 41950 + float64(h), Close: 42010 + float64(h),
		})
	}
	for h := 24; h < 27; h++ {
		ts := baseMS + int64(h)*hourMS
		ex.restData["index|1h"] = append(ex.restData["index|1h"], &banexg.Kline{
			Time: ts, Open: 42000 + float64(h), High: 42050 + float64(h), Low: 41950 + float64(h), Close: 42010 + float64(h),
		})
	}

	cat, err := RuntimeCatalogFromRegisteredSources()
	if err != nil {
		t.Fatal(err)
	}
	coreState, _ := core.NewState(context.Background())
	t.Cleanup(coreState.Close)
	cat.BindRuntimeDeps(&data.RuntimeDeps{
		Env: &rtenv.Env{Core: coreState, Clock: btime.NewClockState(true, nil)},

		Catalog:  cat,
		Exchange: ex,
	})

	repo := newMemMultiTableSeriesRepo()
	exs := &orm.Instrument{ID: 61, Symbol: symbol, Scope: "mockex", Kind: orm.KindPerp}
	sub := &orm.Subscription{Source: orm.SeriesSourceIndexKline, Ins: exs, TimeFrame: "1h"}
	if err := cat.EnsureSeriesSubsRange(context.Background(), repo, []*orm.Subscription{sub}, baseMS, baseMS+27*hourMS); err != nil {
		t.Fatalf("stitching EnsureSeriesSubsRange failed: %v", err)
	}
	if ex.archiveCalls == 0 || ex.restCalls == 0 {
		t.Fatalf("expected both archive (%d) and REST (%d) calls", ex.archiveCalls, ex.restCalls)
	}
	rows, qErr := repo.QuerySeriesRange(context.Background(), orm.NewIndexKlineSeriesInfo("1h"), exs.ID, baseMS, baseMS+27*hourMS, 0)
	if qErr != nil || len(rows) != 27 {
		t.Fatalf("expected 27 stitched index_kline rows, got len=%d err=%v", len(rows), qErr)
	}

	// Verify NetDisable and bt_no_kline_download skip all remote fetches.
	for _, mode := range []string{"bt_no_kline_download", "net_disable"} {
		t.Run(mode, func(t *testing.T) {
			exOff := newMockPriceKlineExchange(symbol, nowMS)
			exOff.restData["mark|1h"] = []*banexg.Kline{{Time: baseMS, Open: 1, High: 2, Low: 0.5, Close: 1.5}}
			catOff, err := RuntimeCatalogFromRegisteredSources()
			if err != nil {
				t.Fatal(err)
			}
			cState, _ := core.NewState(context.Background())
			t.Cleanup(cState.Close)
			var snap *config.Snapshot
			if mode == "bt_no_kline_download" {
				spec, lErr := config.LoadRunSpec(&config.CmdArgs{
					NoDefault:  true,
					DataDir:    t.TempDir(),
					ConfigData: fmt.Sprintf("config_version: 2\ntime_start: '20240101'\nbt_no_kline_download: true\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\npairs: [%q]\nrun_policy:\n  - name: dummy\n    run_timeframes: [1h]\n", symbol),
				}, false)
				if lErr != nil {
					t.Fatal(lErr)
				}
				snap, lErr = spec.RuntimeSnapshot()
				if lErr != nil {
					t.Fatal(lErr)
				}
			} else {
				cState.SetNetDisable(true)
			}
			catOff.BindRuntimeDeps(&data.RuntimeDeps{
				Env: &rtenv.Env{Core: cState, Clock: btime.NewClockState(true, nil), Config: snap},

				Catalog: catOff, Exchange: exOff,
			})
			memRepo := newMemMultiTableSeriesRepo()
			subMark := &orm.Subscription{Source: orm.SeriesSourceMarkKline, Ins: exs, TimeFrame: "1h"}
			if err := catOff.EnsureSeriesSubsRange(context.Background(), memRepo, []*orm.Subscription{subMark}, baseMS, baseMS+4*hourMS); err != nil {
				t.Fatalf("offline EnsureSeriesSubsRange failed: %v", err)
			}
			if exOff.archiveCalls != 0 || exOff.restCalls != 0 {
				t.Fatalf("expected 0 network calls in %s, got archive=%d rest=%d", mode, exOff.archiveCalls, exOff.restCalls)
			}
		})
	}
}
