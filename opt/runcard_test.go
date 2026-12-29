package opt

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm/ormo"
)

func writeCardBytes(t *testing.T, r *BTResult) []byte {
	t.Helper()
	r.writeRunCard()
	data, err := os.ReadFile(filepath.Join(r.OutDir, report.RunCardFile))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestRunCardIsByteStableAndReadsOnly(t *testing.T) {
	run := func() (*BTResult, []byte) {
		r := goldenResult(t)
		r.DistortionWarnings = []DistortionWarning{{Code: "B"}, {Code: "A"}, {Code: "B"}}
		core := r.runtimeCore()
		core.SetStrategyTimeFrame("demo:x", 1, "1h")
		src := filepath.Join(r.OutDir, "strat_demo")
		if err := os.MkdirAll(src, 0o755); err != nil {
			t.Fatal(err)
		}
		for name, body := range map[string]string{"a.go": "package demo", "note.txt": r.OutDir} {
			if err := os.WriteFile(filepath.Join(src, name), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		orders := r.historyOrders()
		before, _ := json.Marshal(orders)
		profit := r.TotProfit
		data := writeCardBytes(t, r)
		after, _ := json.Marshal(r.historyOrders())
		if !bytes.Equal(before, after) || r.TotProfit != profit {
			t.Fatal("writing the run card changed the run")
		}
		return r, data
	}
	_, first := run()
	time.Sleep(2 * time.Millisecond)
	_, second := run()
	if !bytes.Equal(first, second) {
		t.Fatalf("run cards differ:\n%s\n%s", first, second)
	}
	var card report.RunCard
	if err := json.Unmarshal(first, &card); err != nil {
		t.Fatal(err)
	}
	if card.SchemaVersion != 1 || card.ConfigHash == "" || card.StrategySource.Files != 1 || card.Data.SymbolCount != 3 ||
		len(card.Warnings) != 2 || card.Warnings[0] != "A" || card.Metrics.OrderNum != 8 {
		t.Fatalf("%s", first)
	}
}

func TestRunCardWithoutSourceSnapshot(t *testing.T) {
	r := goldenResult(t)
	card := r.buildRunCard()
	if card.StrategySource.Hash != "" || card.StrategySource.Reason != report.RunCardNoSourceSnapshot {
		t.Fatalf("%+v", card.StrategySource)
	}
}

// BenchmarkRunCard10k is the cost the run card adds at the end of a backtest of ten thousand orders over three years.
func BenchmarkRunCard10k(b *testing.B) {
	t := &testing.T{}
	r := goldenResult(t)
	base := r.historyOrders()[0]
	deps := r.reportRuntimeDeps()
	for i := len(r.historyOrders()); i < 10000; i++ {
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{}, Enter: &ormo.ExOrder{}, Exit: &ormo.ExOrder{}}
		*od.IOrder, *od.Enter, *od.Exit = *base.IOrder, *base.Enter, *base.Exit
		od.ID = int64(i + 1)
		od.EnterAt += int64(i) * 3600_000
		deps.Orders.AddHistoricalOrder(od)
	}
	for i := 0; i < 1095; i++ {
		r.DailyReturns = append(r.DailyReturns, [2]float64{float64(i), float64(i%11-5) / 1000})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.writeRunCard()
	}
}
