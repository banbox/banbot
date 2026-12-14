package entry

// A non-crypto back-test without `venues.<id>.market_snapshot` resolves its instruments from the stored
// instrument master (instrument / instrument_ver): the same run as with the snapshot gives the same orders.

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg"
)

func TestE2EMasterWithoutSnapshot(t *testing.T) {
	run := func(mode string) map[string]*e2eResult {
		return e2eRun(t, "master_no_snapshot", func(env *e2eEnv) *e2eSetup {
			t1m := e2eCNStock(env, "T1")
			venue := env.Venue("tushare", banexg.MarketSpot, t1m)
			env.SeedCalendar(venue, t1m, 20240101, 20241231, nil, nil)
			t1 := env.Seed(venue)[t1m.Symbol]
			from, to := shMS(t, "2024-02-29 00:00"), shMS(t, "2024-03-14 00:00")
			env.InsertBars(t1, "1h", env.SessionBars(t1, "1h", from, to, func(int64) (o, h, l, c float64) { return 10, 10, 10, 10 }))
			opts := map[string]map[string]any{}
			if mode == "exported" {
				// the snapshot file `tool market-snapshot` writes from the stored master
				reader := readmodel.On(env.Storage.NewQueries(env.Storage.Pool()))
				snap, err := reader.MarketSnapshot(env.Ctx, "tushare", banexg.MarketSpot)
				if err != nil {
					env.T.Fatalf("export: %v", err)
				}
				if !bytes.Contains(snap.Data, []byte(`"`+t1.Symbol+`"`)) {
					env.T.Fatalf("export: markets=%d pending=%+v lacks %s", snap.Markets, snap.Pending, t1.Symbol)
				}
				rel := filepath.Join("e2e", env.Tag, env.Backend.Name, "exported.json")
				if err := os.WriteFile(filepath.Join(env.DataDir, rel), snap.Data, 0o644); err != nil {
					env.T.Fatal(err)
				}
				opts["tushare"] = map[string]any{"market_snapshot": "@" + filepath.ToSlash(rel), "market_snapshot_sha256": snap.SHA256}
			}
			cfg := fmt.Sprintf(`
markets:
  cn: {data: tushare, type: spot, profile: cn_stock}
base_currency: CNY
wallet_amounts: {CNY: 1000000}
stake_amount: 10000
accounts: {default: {leverage: 1}}
run_policy:
  - name: e2e:script
    run_timeframes: [1h]
    pairs: [%s]
`, t1.Symbol)
			return &e2eSetup{Config: cfg, NoSnapshot: mode != "snapshot", VenueOptions: opts, TimeStart: "2024-03-03T16:00:00Z", TimeEnd: "2024-03-13T16:00:00Z",
				Script: &strat.TradeStrat{
					Spec: strat.Spec{WarmupNum: 4, EachMaxLong: 3, EachMaxShort: 3},
					Handlers: strat.Handlers{OnBar: func(s *strat.StratJob) {
						if s.IsWarmUp() {
							return
						}
						if cnKey(s.Env.TimeStop) == "2024-03-04 10:30" {
							_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "buy", LegalCost: 10_550})
						}
						if cnKey(s.Env.TimeStop) == "2024-03-05 10:30" {
							_ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "sell", Dirt: 0})
						}
					}},
				},
				Checks: func(t *testing.T, res *e2eResult) {
					if len(res.Orders) != 1 {
						t.Fatalf("%d orders, want 1", len(res.Orders))
					}
				}}
		})
	}
	with := run("snapshot")
	for _, mode := range []string{"master", "exported"} {
		for name, got := range run(mode) {
			if w := with[name]; w == nil || got.Dump != w.Dump {
				t.Errorf("%s (%s): result differs from the run on the configured snapshot:\n%s", name, mode, firstDiff(w.Dump, got.Dump))
			}
		}
	}
}

func cnKey(ms int64) string { return time.UnixMilli(ms).In(shLoc).Format("2006-01-02 15:04") }
