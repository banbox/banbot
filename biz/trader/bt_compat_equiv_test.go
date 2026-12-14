package trader

import (
	"encoding/csv"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"

	ta "github.com/banbox/banta"
)

// The fixtures under testdata/v0.9.7_equiv come from a real v0.9.7 rerun (banbot at v0.9.7-6, linear perpetual,
// 15m, ETH leg of an SMA 5/20 cross-and-reverse strategy, stake 200, leverage 1, taker fee 0.05%, tick 0.01, step
// 0.001, bt_net_cost 15s, no slippage): the bars are the stored klines of that run and the orders its orders.csv.
// bt_compat: v0.9 must reproduce every price, amount, cost, fee and the final balance of that run.
//
// v0.9.7 rounded entry prices to the price tick but booked exits at the unrounded simulated price
// (bt_legacy_exit_price), ran the default intra-bar path (the pre-v0.4.2 path of bt_legacy_intrabar is not part of
// the preset) and formed fill quantities exactly (87 steps of 0.001 are 0.087).

const equivStartMS, equivEndMS = int64(1704153600000), int64(1704844800000) // 2024-01-02 .. 2024-01-10 UTC

var equivRegisterOnce sync.Once

func equivRegisterStrategy() {
	equivRegisterOnce.Do(func() {
		strat.RegisterStrategy("equiv:ma_cross", func(_ *config.RunPolicyConfig) *strat.TradeStrat {
			return &strat.TradeStrat{
				Spec: strat.Spec{WarmupNum: 30, RunTimeFrames: []string{blTF}},
				Handlers: strat.Handlers{OnBar: func(s *strat.StratJob) {
					e := s.Env
					fast, slow := ta.SMA(e.Close, 5), ta.SMA(e.Close, 20)
					up := fast.Get(0) > slow.Get(0) && fast.Get(1) <= slow.Get(1)
					down := fast.Get(0) < slow.Get(0) && fast.Get(1) >= slow.Get(1)
					if up {
						_ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "cross_dn", Dirt: core.OdDirtShort})
						_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "cross_up"})
					} else if down {
						_ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "cross_up", Dirt: core.OdDirtLong})
						_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "cross_dn", Short: true})
					}
				}},
			}
		})
	})
}

func equivReadCSV(t *testing.T, name string) [][]string {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", "v0.9.7_equiv", name))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func equivBars(t *testing.T) []blBar {
	t.Helper()
	var bars []blBar
	for _, row := range equivReadCSV(t, "eth_perp_15m_bars.csv") {
		ms, _ := strconv.ParseInt(row[0], 10, 64)
		if ms < equivStartMS-30*blTFMS || ms >= equivEndMS {
			continue
		}
		v := func(i int) float64 { f, _ := strconv.ParseFloat(row[i], 64); return f }
		bars = append(bars, blBar{ms: ms, o: v(1), h: v(2), l: v(3), c: v(4), warm: ms < equivStartMS})
	}
	return bars
}

func runEquivCase(t *testing.T, compat string) ([][]string, float64) {
	t.Helper()
	equivRegisterStrategy()
	_, ods, total := runExactCore(t, exactOpts{
		symbol: "ETH/USDT:USDT", policy: "equiv:ma_cross", bars: equivBars(t), leverage: 1,
		tweakIns: func(ins *orm.Instrument) {
			ins.Maker, ins.Taker = 0.0002, 0.0005
			ins.Tick, ins.Lot, ins.MinQty = 0.01, 0.001, 0.001
			ins.Rules.QtyStep, ins.Rules.MinNotional = 0.001, 5
		},
		tweakCfg: func(c *config.Config) {
			c.BTSlippageBps, c.BTFundingApr, c.BTCompat = 0, 0, compat
			c.WalletAmounts = map[string]float64{"USDT": 10000}
		},
	})
	var closed []*ormo.InOutOrder
	for _, od := range ods {
		if od.Exit != nil && od.Exit.Filled > 0 {
			closed = append(closed, od)
		}
	}
	out := filepath.Join(t.TempDir(), "orders.csv")
	date := func(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02 15:04:05") }
	if err := report.WriteOrdersCSV(closed, out, date); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	return rows, total
}

func TestBtCompatV09ReproducesV097Orders(t *testing.T) {
	want := equivReadCSV(t, "eth_perp_15m_orders.csv")
	got, total := runEquivCase(t, config.BtCompatV09)
	if len(got) != len(want) {
		t.Fatalf("order rows = %d, v0.9.7 had %d", len(got), len(want))
	}
	head := want[0]
	// text columns are pinned exactly (prices to 8 decimals, cost/got to 4: the tie in entCost 199.79985 is
	// what a non-canonical 0.08700000000000001 quantity gets wrong); fees and profit within 1e-7 (8 decimals).
	exact := map[string]bool{"symbol": true, "timeframe": true, "direction": true, "leverage": true, "entAt": true, "entTag": true,
		"entPrice": true, "entAmount": true, "entCost": true, "exitAt": true, "exitTag": true, "exitPrice": true,
		"exitAmount": true, "exitGot": true, "funding": true}
	near := map[string]bool{"entFee": true, "exitFee": true, "profit": true}
	var profit float64
	for i := 1; i < len(want); i++ {
		for c, name := range head {
			switch {
			case exact[name]:
				if got[i][c] != want[i][c] {
					t.Errorf("order %d (%s %s) %s = %s, v0.9.7 = %s", i, want[i][5], want[i][3], name, got[i][c], want[i][c])
				}
			case near[name]:
				g, _ := strconv.ParseFloat(got[i][c], 64)
				w, _ := strconv.ParseFloat(want[i][c], 64)
				if math.Abs(g-w) > 1e-7 {
					t.Errorf("order %d (%s %s) %s = %v, v0.9.7 = %v", i, want[i][5], want[i][3], name, g, w)
				}
			}
		}
		p, _ := strconv.ParseFloat(want[i][20], 64)
		profit += p
	}
	if math.Abs(total-(10000+profit)) > 1e-6 {
		t.Errorf("final balance = %.8f, v0.9.7 = %.8f", total, 10000+profit)
	}
}

// Without the preset the engine rounds exits to the price tick like entries; entries and the quantities are the
// same as v0.9.7 (the preset differs only in the exit price and what follows from it).
func TestDefaultRoundsExitPricesToTick(t *testing.T) {
	want := equivReadCSV(t, "eth_perp_15m_orders.csv")
	got, _ := runEquivCase(t, "")
	if len(got) != len(want) {
		t.Fatalf("order rows = %d, v0.9.7 had %d", len(got), len(want))
	}
	for i := 1; i < len(want); i++ {
		for _, c := range []int{5, 6, 7, 8, 11, 12, 14} { // entAt entTag entPrice entAmount exitAt exitTag exitAmount
			if got[i][c] != want[i][c] {
				t.Errorf("order %d column %s = %s, v0.9.7 = %s", i, want[0][c], got[i][c], want[i][c])
			}
		}
		px, _ := strconv.ParseFloat(got[i][13], 64)
		if ticks := px / 0.01; math.Abs(ticks-math.Round(ticks)) > 1e-6 {
			t.Errorf("order %d exit price %v is not on the 0.01 grid", i, px)
		}
	}
}
