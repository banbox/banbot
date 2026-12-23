package orders

import (
	"context"
	"encoding/json"
	"math"
	"math/rand"
	"testing"

	"github.com/banbox/banbot/config"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/odvalue"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// Inverse "BTC" of hubProjectionTestManager: 1 contract = 100 USD, settled in coin. The lot bought (or sold) 5
// contracts at 40000 (0.0125 BTC) and 5 at 50000 (0.01 BTC): basis 0.0225 BTC, average 1000/0.0225 = 44444.444...
func inverseHubManager(t *testing.T) *TSOrderMgr {
	m := hubProjectionTestManager(t)
	i := m.Config.Bridge.Instruments["BTC"]
	i.Valuation, i.SettlementCurrency, i.MoneyScale = ledger.ValuationInversePerpetual, "BTC", 8
	i.QuantityStep, i.ContractSize = dnum.NewFromInt(1), dnum.NewFromInt(100)
	m.Config.Bridge.Instruments["BTC"] = i
	return m
}

// Take-profit rungs given as distances are measured from the harmonic average: +12.5% of 44444.44 is 50000 and
// +10000 is 54444.44; a short's -10% is 40000.
func TestHubInverseTakeProfitLadder(t *testing.T) {
	m := inverseHubManager(t)
	lot := hubViewTestLot(t, m, nil)
	lot.EntryCost = dnum.RequireFromString("0.0225")
	for _, c := range []struct {
		short   bool
		targets []strat.TakeProfitTarget
		want    []float64
	}{
		{false, []strat.TakeProfitTarget{{Rate: 0.125, ExitRate: 0.5}, {Val: 10000, ExitRate: 0.5}}, []float64{50000, 1000/0.0225 + 10000}},
		{true, []strat.TakeProfitTarget{{Rate: 0.1, ExitRate: 1}}, []float64{40000}},
	} {
		l, err := NewTPLadder(&strat.EnterReq{Short: c.short, TakeProfits: c.targets}, 45000)
		if err != nil {
			t.Fatal(err)
		}
		got, need := m.LadderStep(*l, lot, ledger.PendingDefinition{}, 10)
		if !need || len(got.Rungs) != len(c.want) {
			t.Fatal("ladder not installed", got)
		}
		for n, want := range c.want {
			if math.Abs(got.Rungs[n].Price-want) > 1e-6 {
				t.Fatalf("short=%v rung %d price %v want %v", c.short, n, got.Rungs[n].Price, want)
			}
		}
	}
}

type takeoverPort struct {
	exacct.HubPort
	bound []exacct.TimeSeriesTakeoverBinding
}

func (p *takeoverPort) BindTimeSeriesTakeover(_ context.Context, _ ledger.AccountKey, b exacct.TimeSeriesTakeoverBinding) error {
	p.bound = append(p.bound, b)
	return nil
}

// An adopted external short of 10 contracts with basis 0.0225 BTC entered at 44444.44. Marked at 50000 it is worth
// 0.02 BTC: a short inverse loses 0.0225 - 0.02 = 0.0025 BTC.
func TestHubInverseTakeover(t *testing.T) {
	m := inverseHubManager(t)
	port := &takeoverPort{}
	m.Config.Client, m.commit = port, noArchiveCommitter{&journalCommitter{path: m.Config.StatePath}}
	m.Deps.Config = hubTakeoverSpec("ts")
	m.Jobs = map[TSJobIdentity]*strat.StratJob{{Strategy: "ts", Symbol: "BTC", TimeFrame: "1m"}: {Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "ts"}}, Ins: &orm.Instrument{ID: 1}, TimeFrame: "1m"}}
	page := takeoverPage(t, m.Config.Bridge.Instruments["BTC"], -10, "0.0225")
	if err := m.adoptTakeoversLocked(page, map[string]exacct.TimeSeriesProjectionRecord{}); err != nil {
		t.Fatal(err)
	}
	lot := m.Journal.Lots[hubLotKey("a", "T1")]
	if lot == nil || len(port.bound) != 1 {
		t.Fatal("not adopted", port.bound)
	}
	if got := port.bound[0].Metadata.InitPrice.InexactFloat64(); math.Abs(got-1000/0.0225) > 1e-6 {
		t.Fatal("adopted entry price", got)
	}
	m.marks = map[string]float64{"BTC": 50000}
	od, err := m.viewLocked(lot, true)
	if err != nil {
		t.Fatal(err)
	}
	if !od.Short || math.Abs(od.Enter.Average-1000/0.0225) > 1e-6 || math.Abs(od.Profit+0.0025) > 1e-9 || math.Abs(od.EnterCost()-0.0225) > 1e-9 {
		t.Fatal("adopted view", od.Enter.Average, od.Profit, od.EnterCost())
	}
}

func hubTakeoverSpec(strategy string) *config.Spec {
	return config.NewSpec(&config.Config{TakeOverStrat: strategy})
}

// takeoverPage carries one adoption record. Its type belongs to execution/store, which biz/orders must not import:
// it is built through its JSON form.
func takeoverPage(t *testing.T, instrument ledger.Instrument, steps int64, basis string) exacct.TimeSeriesProjectionPage {
	t.Helper()
	body, err := json.Marshal(map[string]any{"Takeovers": []any{map[string]any{
		"Attribution":   map[string]any{"ID": "tk1", "Strategy": "a", "Lot": "T1", "Instrument": instrument, "ExpectedSignedSteps": steps, "AtMS": 9},
		"Position":      ledger.VirtualLot{CostBasis: dnum.RequireFromString(basis)},
		"SourceEventID": "e1"}}})
	if err != nil {
		t.Fatal(err)
	}
	var page exacct.TimeSeriesProjectionPage
	if err = json.Unmarshal(body, &page); err != nil || len(page.Takeovers) != 1 {
		t.Fatal(err)
	}
	page.Snapshot.Lots = []ledger.VirtualLot{{Strategy: "a", ID: "T1", SignedSteps: steps}}
	return page
}

// The ledger (exact decimals) and the strategy-facing order (floats) are two implementations of one valuation: for
// the same quantity and prices they must agree, inverse and linear, long and short.
func TestLedgerAndOrderValuationAgree(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for n := range 2000 {
		inverse, short := n%2 == 0, n%4 < 2
		i := ledger.Instrument{Valuation: ledger.ValuationLinearPerpetual, QuantityStep: dnum.RequireFromString("0.1"), ContractSize: dnum.NewFromInt(10), MoneyScale: 8}
		if inverse {
			i.Valuation, i.MoneyScale = ledger.ValuationInversePerpetual, 18
		}
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{Short: short}, Info: map[string]any{}}
		od.SetLedger(&ormo.OrderLedger{Multiplier: 10, Inverse: inverse})
		steps := 1 + rng.Int63n(100000)
		qty := float64(steps) / 10
		entry := dnum.New(1000+rng.Int63n(1000000), -1)
		mark := dnum.New(1000+rng.Int63n(1000000), -1)
		e, m := entry.InexactFloat64(), mark.InexactFloat64()
		near := func(name string, a dnum.Dec, b, scale float64) {
			if math.Abs(a.InexactFloat64()-b) > 1e-9*math.Max(1e-3, scale) {
				t.Fatalf("%s inverse=%v short=%v steps=%d entry=%v mark=%v: ledger %v order %v", name, inverse, short, steps, e, m, a, b)
			}
		}
		basis := i.Notional(steps, entry)
		near("notional", basis, od.Notional(e, qty), od.Notional(e, qty))
		// a linear odvalue average is value/qty as before this package existed: it does not divide by the multiplier
		scale := 1.0
		if !inverse {
			scale = od.Ledger().Multiplier
		}
		near("average", i.AveragePrice(steps, basis), odvalue.AveragePrice(od, od.Notional(e, qty), qty)/scale, e)
		near("pnl", i.OpenPnL(!short, steps, entry, mark), od.GrossProfit(e, m, qty), od.Notional(e, qty)+od.Notional(m, qty))
	}
}
