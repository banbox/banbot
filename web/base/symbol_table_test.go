package base_test

import (
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/workspace/symbols"
)

// The developer data table reads through symbols.Connect, which must carry the venue and the K-line runtime
// options of the runtime; without them every read is refused.
func TestSymbolTableReadsStoredBars(t *testing.T) {
	deps := base.RuntimeKlineDeps(t, 100)
	markets := exgmarket.MarketsOf(deps.Exchange)
	deps.Exchange, deps.Markets = nil, markets
	deps.Symbols.BindMarkets(markets)
	rows, err := symbols.ReadBars(t.Context(), &deps, symbols.BarQuery{Sid: 1, TimeFrame: "5m",
		StartMS: base.RuntimeKlineStartMS, EndMS: base.RuntimeKlineStartMS + 600000})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0][0] != float64(base.RuntimeKlineStartMS) || rows[0][1] != 101 {
		t.Fatalf("rows = %v", rows)
	}
}
