package trader

import (
	"fmt"
	"github.com/banbox/banbot/strat/engine"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/log"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

const (
	manyInstruments = 200
	manyHeld        = 100
)

type manyRun struct {
	env    *scnEnv
	prices []float64
	rng    *blRand
	round  int64
}

func newManyRun(b testing.TB) *manyRun {
	b.Helper()
	quotes := []string{"USDT", "USDC", "BTC"}
	var inss []*orm.Instrument
	for i := 0; i < manyInstruments; i++ {
		q := quotes[i%len(quotes)]
		sym := fmt.Sprintf("C%03d/%s", i, q)
		step, minNotional := 0.001, 5.0
		if q == "BTC" {
			step, minNotional = 0.001, 0.0001
		}
		inss = append(inss, &orm.Instrument{Symbol: sym, Asset: banexg.AssetCrypto, Kind: orm.KindSpot, Base: fmt.Sprintf("C%03d", i), Quote: q, Settle: q,
			Multiplier: 1, Tick: 0.0001, Lot: step, MinQty: step, Fractional: true,
			Rules: orm.InsRules{QtyStep: step, MinNotional: minNotional}, Fees: orm.InsFees{RatesKnown: true}})
	}
	env := newScenario(b, scnSetup{Instruments: inss, TF: "1m", Base: "USDT",
		Wallet:  map[string]float64{"USDT": 1e9, "USDC": 1e9, "BTC": 1e5},
		FxRates: map[string]float64{"USDC/USDT": 1, "BTC/USDT": 40000}, Stake: 1000})
	r := &manyRun{env: env, rng: &blRand{s: 99}}
	for i := range inss {
		p := 10 + float64(i%13)
		if inss[i].Quote == "BTC" {
			p = (10 + float64(i%13)) / 40000
		}
		r.prices = append(r.prices, p)
	}
	return r
}

// bars delivers rounds x manyInstruments bars from round `from`; the first round also opens the held positions.
func (r *manyRun) feed(b testing.TB, from, rounds int) int {
	e := r.env
	var fed int
	for rd := from; rd < from+rounds; rd++ {
		start := int64(1_700_000_000_000) + int64(rd)*60_000
		end := start + e.tfMS
		for i, ins := range e.setup.Instruments {
			p := r.prices[i] * (1 + 0.002*r.rng.unit())
			p = float64(int64(p*1e8)) / 1e8
			if p <= 0 {
				p = r.prices[i]
			}
			r.prices[i] = p
			e.trader.SetTimeMS(end)
			row := orm.NewDataSeriesFromKline(ins, e.setup.TF, &banexg.Kline{Time: start, Open: p, High: p, Low: p, Close: p, Volume: 1e9, Quote: p * 1e9}, nil, true, true)
			row.EndMS, row.IsWarmUp = end, false
			if rd == from && i < manyHeld {
				idx := i
				e.script = func(job *strat.StratJob) {
					if !job.IsWarmUp() && job.Ins.ID == e.setup.Instruments[idx].ID {
						_ = engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "hold", LegalCost: 1000})
					}
				}
			} else {
				e.script = nil
			}
			if err := e.trader.FeedDataSeries(row); err != nil {
				b.Fatalf("feed %s: %v", ins.Symbol, err)
			}
			fed++
		}
	}
	e.script = nil
	return fed
}

func BenchmarkManyHeld(b *testing.B) {
	previous := deadlock.Opts.Disable
	deadlock.Opts.Disable = true
	level := log.Level().Level()
	log.Level().SetLevel(zap.ErrorLevel)
	defer func() { deadlock.Opts.Disable = previous; log.Level().SetLevel(level) }()
	const rounds = 10
	b.ReportAllocs()
	var fed int
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		run := newManyRun(b)
		run.feed(b, 0, 2) // opens and fills the held positions
		b.StartTimer()
		fed = run.feed(b, 2, rounds)
		b.StopTimer()
		if i == 0 {
			held := 0
			for _, li := range run.env.Ledger().Order {
				if run.env.Ledger().Book().Holds(li.Id) {
					held++
				}
			}
			if held < manyHeld/2 {
				b.Fatalf("only %d instruments held", held)
			}
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(fed), "bars/op")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*fed), "ns/bar")
}
