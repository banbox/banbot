package biz

import (
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// ---- the pattern examples (strat/examples) on the real back-test path ----

func scnCryptoInstrument(symbol, base string) *orm.Instrument {
	return &orm.Instrument{Symbol: symbol, Asset: banexg.AssetCrypto, Kind: orm.KindSpot, Base: base, Quote: "USDT", Settle: "USDT",
		Multiplier: 1, Tick: 0.01, Lot: 0.001, MinQty: 0.001, Fractional: true,
		Rules: orm.InsRules{QtyStep: 0.001, MinNotional: 5}, Fees: orm.InsFees{RatesKnown: true}}
}

func scnHours(start time.Time, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = start.Add(time.Duration(i) * time.Hour).Format("2006-01-02 15:04")
	}
	return out
}

// session_breakout: kit.OpeningRange gives the range of the first two hours (high 105, low 95); the first close
// above the high after the range enters long with the range low as stop loss; the day roll closes it.
func TestExampleSessionBreakout(t *testing.T) {
	env := newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{scnCryptoInstrument("BTC/USDT", "BTC")},
		TF:          "1h", Base: "USDT", Wallet: map[string]float64{"USDT": 10_000}, Stake: 1000,
		Strat: "examples:session_breakout", Params: map[string]float64{"anchor": 0, "range": 120},
	})
	times := scnHours(time.Date(2024, 3, 5, 0, 0, 0, 0, time.UTC), 30)
	bars := map[int]scnBar{
		0: {O: 100, H: 105, L: 100, C: 102},
		1: {O: 102, H: 104, L: 95, C: 100},
	}
	for i, at := range times {
		bar, ok := bars[i]
		if !ok {
			bar = scnBar{C: 103} // inside the range
			if i >= 3 {
				bar.C = 108 // breakout
			}
		}
		bar.At = at
		env.feed(bar)
	}
	all := append(env.history(), env.openOrders()...)
	if len(all) == 0 {
		t.Fatal("the breakout above the opening range did not enter")
	}
	od := all[0]
	if od.EnterTag != "orb_up" || od.Short {
		t.Fatalf("entry %+v", od)
	}
	if od.InitPrice > 0 && od.Enter.Average < 105 {
		t.Fatalf("entered at %v inside the range", od.Enter.Average)
	}
}

// rank_pick: three symbols are scored in OnBar; only the strongest is entered in the batch callback.
func TestExampleRankPickEntersOnlyTheTopSymbol(t *testing.T) {
	env := newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{scnCryptoInstrument("AAA/USDT", "AAA"), scnCryptoInstrument("BBB/USDT", "BBB"), scnCryptoInstrument("CCC/USDT", "CCC")},
		TF:          "1h", Base: "USDT", Wallet: map[string]float64{"USDT": 10_000}, Stake: 500,
		Strat: "examples:rank_pick", Params: map[string]float64{"lookback": 2, "top": 1},
	})
	times := scnHours(time.Date(2024, 3, 5, 0, 0, 0, 0, time.UTC), 8)
	for i, at := range times {
		for sym, step := range []float64{0.5, 3, -1} { // BBB rises fastest
			env.feed(scnBar{Sym: sym, At: at, C: 100 + step*float64(i)})
		}
		// the batch of the bar fires once the delay after the last symbol has passed
		TryFireBatches(env.deps, env.trader.BatchState(), env.ms(at)+env.tfMS+core.DelayBatchMS+1, false)
	}
	got := map[string]bool{}
	for _, od := range append(env.history(), env.openOrders()...) {
		got[od.Symbol] = true
	}
	if !got["BBB/USDT"] || got["CCC/USDT"] || got["AAA/USDT"] {
		t.Fatalf("entered symbols %v, want the fastest riser and never the faller", got)
	}
}

// multi_tf: the 4h side input of the same instrument reaches OnData as DataRoleInfo; a golden cross of the 1h main
// timeframe enters only while the 4h trend is up.
func TestExampleMultiTFFollowsTheHigherTimeframe(t *testing.T) {
	closes := []float64{10, 10, 10, 10, 9, 8, 12, 14, 14, 14, 14, 14} // golden cross of 2/4 SMAs at bar 6
	run := func(t *testing.T, htfRising bool) int {
		env := newScenario(t, scnSetup{
			Instruments: []*orm.Instrument{scnCryptoInstrument("BTC/USDT", "BTC")},
			TF:          "1h", Base: "USDT", Wallet: map[string]float64{"USDT": 10_000}, Stake: 1000,
			Strat: "examples:multi_tf", Params: map[string]float64{"tf": 240, "fast": 2, "slow": 4},
		})
		ins := env.setup.Instruments[0]
		times := scnHours(time.Date(2024, 3, 5, 0, 0, 0, 0, time.UTC), len(closes))
		for i, at := range times {
			if i%4 == 0 { // a 4h bar closes every four hours: rising or falling with the hour
				start := env.ms(at)
				price := 100 + float64(i)
				if !htfRising {
					price = 100 - float64(i)
				}
				evt := orm.NewDataSeriesFromKline(ins, "4h", &banexg.Kline{Time: start - 4*env.tfMS, Open: price, High: price, Low: price, Close: price, Volume: 1e9}, nil, true, true)
				evt.EndMS = start
				if err := env.trader.FeedDataSeries(evt); err != nil {
					t.Fatalf("4h bar: %v", err)
				}
			}
			env.feed(scnBar{At: at, C: closes[i]})
		}
		return len(env.history()) + len(env.openOrders())
	}
	t.Run("rising 4h trend enters", func(t *testing.T) {
		if n := run(t, true); n == 0 {
			t.Fatal("no entry although the 4h trend is up")
		}
	})
	t.Run("falling 4h trend stays out", func(t *testing.T) {
		if n := run(t, false); n != 0 {
			t.Fatalf("%d orders although the 4h trend is down", n)
		}
	})
}
