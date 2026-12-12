package opt

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

// The order CSV reports the exit commission and the funding in separate columns. Funding is the account
// ledger's entry of the order (OrderLedger.Funding, the "funding" info is what the order paid): it is not part
// of the exit fee, so the exit fee column is the commission whatever the funding was.
func TestOrdersCSVKeepsFundingOutOfExitFee(t *testing.T) {
	order := func(id int64, paid float64) *ormo.InOutOrder {
		od := &ormo.InOutOrder{
			IOrder: &ormo.IOrder{ID: id, Symbol: "BTC/USDT:USDT", Sid: 1, Timeframe: "1d", Strategy: "s", EnterTag: "in", ExitTag: "out",
				Leverage: 2, EnterAt: 1704067200000, ExitAt: 1704153600000, Status: ormo.InOutStatusFullExit},
			Enter: &ormo.ExOrder{Enter: true, Average: 100, Amount: 10, Filled: 10, Fee: 0.5, FeeQuote: 0.5, UpdateAt: 1704067215000},
			Exit:  &ormo.ExOrder{Average: 110, Amount: 10, Filled: 10, Fee: 0.55, FeeQuote: 0.55, UpdateAt: 1704153615000},
			Info:  map[string]any{},
		}
		if paid != 0 {
			od.SetInfo("funding", paid)
		}
		return od
	}
	path := filepath.Join(t.TempDir(), "orders.csv")
	if err := dumpOrdersCSV([]*ormo.InOutOrder{order(1, 0), order(2, 1.25), order(3, -0.75)}, path, nil); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	rows, err := csv.NewReader(file).ReadAll()
	if err != nil || len(rows) != 4 {
		t.Fatalf("rows=%d err=%v", len(rows), err)
	}
	col := map[string]int{}
	for i, name := range rows[0] {
		col[name] = i
	}
	wantFunding := map[string]bool{"0.00000000": true, "1.25000000": true, "-0.75000000": true}
	for _, row := range rows[1:] {
		if got := row[col["exitFee"]]; got != "0.55000000" {
			t.Fatalf("exitFee=%s with funding %s, want the commission 0.55000000", got, row[col["funding"]])
		}
		if !wantFunding[row[col["funding"]]] {
			t.Fatalf("unexpected funding column %q", row[col["funding"]])
		}
		delete(wantFunding, row[col["funding"]])
	}
}
