package portfolio

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/web/live/common"
)

// assertGolden compares the indented JSON of v with testdata/golden/<name>.json. UPDATE_GOLDEN=1 rewrites the
// file; a change of a golden file is a change of the documented payload and needs the schema version and the
// bandoc page "Dashboard & statistics API" reviewed together.
func assertGolden(t *testing.T, name string, v any) {
	t.Helper()
	got, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	path := filepath.Join("testdata", "golden", name+".json")
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run with UPDATE_GOLDEN=1)", err)
	}
	if string(got) != string(want) {
		t.Fatalf("%s payload changed:\n--- got\n%s--- want\n%s", name, got, want)
	}
	var probe struct {
		SchemaVersion int `json:"schema_version"`
	}
	if err := json.Unmarshal(got, &probe); err != nil || probe.SchemaVersion < 1 {
		t.Fatalf("%s must carry schema_version >= 1: %v", name, err)
	}
}

func f64(v float64) *float64 { return &v }

func TestPayloadGoldenBotInfo(t *testing.T) {
	assertGolden(t, "bot_info", botInfo{SchemaVersion: common.SchemaBotInfo, CPUPct: 12.5, RAMPct: 40.25,
		LastProcess: 1700000000000, Env: "prod", AllowTradeAt: 0})
}

func TestPayloadGoldenBalance(t *testing.T) {
	view := ledger.AccountView{Base: "USDT", Cash: []ledger.CashView{
		{Currency: "EUR", Total: 200, Free: 200},
		{Currency: "USDT", Total: 1000, Free: 900, Frozen: 100, Unsettled: 5, Receivable: 2, Margin: f64(50), Unrealized: f64(10), Rate: f64(1)},
	}}
	assertGolden(t, "balance_ledger", &BalancePayload{SchemaVersion: common.SchemaBalance, Items: balanceItems(view), Total: 1210})
	assertGolden(t, "balance_wallet", &BalancePayload{SchemaVersion: common.SchemaBalance, Total: 500, Items: []BalanceItem{
		{Symbol: "BTC", Total: 0.01, Upol: 0, Free: 0.01, Used: 0, TotalFiat: 500}}})
}

func TestPayloadGoldenAccountSnapshot(t *testing.T) {
	view := ledger.AccountView{Base: "USDT", Equity: f64(1000),
		Cash: []ledger.CashView{{Currency: "USDT", Total: 1000, Free: 1000, Rate: f64(1), TotalBase: f64(1000), FreeBase: f64(1000)}},
		Positions: []ledger.PositionView{{Instrument: "i1", Symbol: "BTC/USDT", Currency: "USDT",
			Long: ledger.SideView{Qty: 1, Sellable: 1, Today: 1, Cost: 100, AvgPrice: f64(100)}}},
	}
	assertGolden(t, "account_snapshot", &AccountSnapshotPayload{SchemaVersion: common.SchemaAccountSnapshot,
		Account: "acc", Source: accountSourceLedger, PositionsAvailable: true, BucketsKnown: true, AccountView: view})
}

func TestPayloadGoldenStratJobs(t *testing.T) {
	assertGolden(t, "stg_jobs", &stratJobs{SchemaVersion: common.SchemaStratJobs,
		Jobs:   []*stratJobItem{{Pair: "BTC/USDT", Strategy: "demo", TF: "1h", Price: 100.5, OdNum: 1, LastBarMS: 1700000000000}},
		Strats: map[string]int{"demo": 3}})
}

func TestPayloadGoldenTodayStats(t *testing.T) {
	assertGolden(t, "today_num", &todayStats{SchemaVersion: common.SchemaTodayStats, Running: true, DayDoneNum: 3,
		DayDonePft: 12.5, DayOpenNum: 2, DayOpenPft: -1.25, FxUnavailable: []string{"EUR"}})
}

func TestPayloadGoldenStatistics(t *testing.T) {
	assertGolden(t, "statistics", &accountStatistics{SchemaVersion: common.SchemaStatistics, FxUnavailable: []string{}, DoneProfitMean: 1.5,
		DoneProfitPctMean: 0.5, DoneProfitSum: 15, DoneProfitPctSum: 5, AllProfitMean: 1.4, AllProfitPctMean: 0.45,
		AllProfitSum: 16, AllProfitPctSum: 5.5, OrderNum: 11, DoneOrderNum: 10, FirstOdTs: 1700000000000,
		LastOdTs: 1700086400000, AvgDuration: 3600000, BestPair: "BTC/USDT", BestProfitPct: 12, WinNum: 6, LossNum: 4,
		ProfitFactor: new(1.8), WinRate: 0.6, Expectancy: 1.5, ExpectancyRatio: 0.3, MaxDrawdownPct: 8, MaxDrawdownVal: 80,
		TotalCost: 3, BotStartMs: 1699990000000, RunTfs: []string{"1h"},
		Markets: []core.MarketRef{{Label: "crypto", Profile: "crypto", DataVenue: "binance"}}, Pairs: []string{"BTC/USDT"}})
}

func TestPayloadGoldenTaskPairs(t *testing.T) {
	assertGolden(t, "task_pairs", &taskPairsOut{SchemaVersion: common.SchemaTaskPairs, Pairs: []string{"BTC/USDT", "ETH/USDT"}})
}

func TestPayloadGoldenGroupStats(t *testing.T) {
	item := &GroupItem{Key: "BTC/USDT", HoldHours: 2.5, TotalCost: 100, ProfitSum: 5, ProfitPct: 0.05, CloseNum: 2, WinNum: 1}
	assertGolden(t, "group_sta", &GroupStaPage{SchemaVersion: common.SchemaGroupStats,
		Items: []*GroupSta{{GroupItem: item, Nums: []int{1, 2}, MinTime: 1700000000000, MaxTime: 1700086400000}}})
}

func TestPayloadGoldenPerformance(t *testing.T) {
	item := &GroupItem{Key: "2026-12", HoldHours: 2.5, TotalCost: 100, ProfitSum: 5, ProfitPct: 0.05, CloseNum: 2, WinNum: 1}
	assertGolden(t, "performance", &performance{SchemaVersion: common.SchemaPerformance, Items: []*GroupItem{item},
		Enters: []*GroupItem{}, Exits: []*GroupItem{}, Total: item,
		Durations: &HoldDurations{Wins: 3600, Draws: 0, Losses: 120.5}})
}
