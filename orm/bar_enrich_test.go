package orm

import (
	"testing"
)

// The family data decides which capability a column needs, and which values wait for the end of the day.
func TestBarFamilyFeedData(t *testing.T) {
	for _, fam := range BarFamilies() {
		for _, field := range fam.Fields {
			if field.Feed != "" && field.Kline != "" {
				t.Fatalf("%s.%s is fed twice", fam.Name, field.Name)
			}
			if field.DayEnd && field.Feed == "" {
				t.Fatalf("%s.%s: DayEnd needs a feed", fam.Name, field.Name)
			}
		}
		if got := len(fam.Limits) + len(fam.Settle); fam.NeedsEnrich() != (got > 0) {
			t.Fatalf("%s: NeedsEnrich disagrees with its fed columns", fam.Name)
		}
	}
	stock, future := BarFamilyByName(BarFamilyStock), BarFamilyByName(BarFamilyFuture)
	if len(stock.Limits) != 3 || len(stock.Settle) != 0 || len(future.Limits) != 0 || len(future.Settle) != 3 {
		t.Fatalf("fed columns: stock %d/%d future %d/%d", len(stock.Limits), len(stock.Settle), len(future.Limits), len(future.Settle))
	}
}
