package report

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

// orders.csv is read by programs and compared byte for byte: text that looks like a spreadsheet formula is written
// unchanged.
func TestOrdersCSVWritesTextVerbatim(t *testing.T) {
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{Symbol: "@X/USDT", Timeframe: "1h", EnterTag: "-brk", ExitTag: "=x", Strategy: "+s"}}
	path := filepath.Join(t.TempDir(), "orders.csv")
	if err := WriteOrdersCSV([]*ormo.InOutOrder{od}, path, func(int64) string { return "" }); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	rows, err := csv.NewReader(file).ReadAll()
	if err != nil || len(rows) != 2 {
		t.Fatalf("rows=%d err=%v", len(rows), err)
	}
	got := map[string]string{}
	for i, name := range rows[0] {
		got[name] = rows[1][i]
	}
	for name, want := range map[string]string{"symbol": "@X/USDT", "entTag": "-brk", "exitTag": "=x", "strategy": "+s"} {
		if got[name] != want {
			t.Errorf("%s=%q want %q", name, got[name], want)
		}
	}
}
