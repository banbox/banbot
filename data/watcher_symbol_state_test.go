package data

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
)

func TestWatchJobsExplicitStateFailsBeforeSavingOrSending(t *testing.T) {
	state := orm.NewCatalogForVenue("binance")
	if err := state.SetInstruments([]*orm.Instrument{{
		ID: 1, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}}); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		exg    string
		market string
		jobs   []WatchJob
	}{
		{name: "missing symbol after valid symbol", exg: "binance", market: "spot", jobs: []WatchJob{
			{Symbol: "BTC/USDT", TimeFrame: "1m"},
			{Symbol: "ETH/USDT", TimeFrame: "1m"},
		}},
		{name: "foreign identity", exg: "okx", market: "spot", jobs: []WatchJob{
			{Symbol: "BTC/USDT", TimeFrame: "1m"},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			watcher := &SeriesWatcher{symbols: state, jobs: make(map[string]map[int32]*PairTFCache)}
			err := watcher.WatchJobs(test.exg, test.market, "ohlcv", test.jobs...)
			if err == nil || err.Code != core.ErrInvalidSymbol {
				t.Fatalf("WatchJobs error = %v, want invalid symbol", err)
			}
			if len(watcher.jobs) != 0 {
				t.Fatalf("WatchJobs saved jobs before validation: %+v", watcher.jobs)
			}
			if len(watcher.initMsgs) != 0 {
				t.Fatalf("WatchJobs saved subscription messages before validation: %+v", watcher.initMsgs)
			}
		})
	}
}

// A symbol listed by two markets is two instruments: the watcher keeps one job and one identity per sid.
func TestSeriesWatcherKeepsSameSymbolOfTwoMarketsApart(t *testing.T) {
	insA := &orm.Instrument{ID: 1, Scope: "venue_a", Kind: orm.KindSpot, Symbol: "AAA", Base: "AAA", Quote: "USD"}
	insB := &orm.Instrument{ID: 2, Scope: "venue_b", Kind: orm.KindSpot, Symbol: "AAA", Base: "AAA", Quote: "USD"}
	w := &SeriesWatcher{jobs: make(map[string]map[int32]*PairTFCache)}
	w.setJob("ohlcv", insA.ID, &PairTFCache{TimeFrame: "1m", TFSecs: 60, exSymbol: insA})
	w.setJob("ohlcv", insB.ID, &PairTFCache{TimeFrame: "5m", TFSecs: 300, exSymbol: insB})
	w.setPairIdentity(insA.ID, "venue_a", "spot")
	w.setPairIdentity(insB.ID, "venue_b", "spot")
	if a, b := w.GetJob("ohlcv", insA.ID), w.GetJob("ohlcv", insB.ID); a == nil || b == nil || a == b || a.TimeFrame != "1m" || b.TimeFrame != "5m" {
		t.Fatalf("jobs of the two markets = %+v, %+v", a, b)
	}
	if exg, _ := w.pairIdentity(insA.ID); exg != "venue_a" {
		t.Fatalf("identity of sid %d = %q", insA.ID, exg)
	}
	if exg, _ := w.pairIdentity(insB.ID); exg != "venue_b" {
		t.Fatalf("identity of sid %d = %q", insB.ID, exg)
	}
	w.addTfPairHits("1m", insA.ID, 3)
	w.addTfPairHits("1m", insB.ID, 5)
	if len(w.GetJobs("ohlcv")) != 2 {
		t.Fatalf("jobs = %v, want one per sid", w.GetJobs("ohlcv"))
	}
}
