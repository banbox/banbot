package opt

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
)

// A symbol listed by two markets is two instruments: the report aggregates their orders under two sids, orders
// them by symbol then sid, and resolves each key to its own instrument.
func TestReportAggregatesSameSymbolOfTwoMarketsBySid(t *testing.T) {
	insA := &orm.Instrument{ID: 11, Scope: "venue_a", Kind: orm.KindSpot, Symbol: "AAA", Base: "AAA", Quote: "USD"}
	insB := &orm.Instrument{ID: 12, Scope: "venue_b", Kind: orm.KindSpot, Symbol: "AAA", Base: "AAA", Quote: "USD"}
	insC := &orm.Instrument{ID: 5, Scope: "venue_a", Kind: orm.KindSpot, Symbol: "ZZZ", Base: "ZZZ", Quote: "USD"}
	symbols := catalog.NewCatalogForVenue("venue_a")
	for _, ins := range []*orm.Instrument{insA, insB, insC} {
		symbols.Cache(ins)
	}
	deps := &ReportDeps{Symbols: symbols}
	newOrder := func(id int64, ins *orm.Instrument) *ormo.InOutOrder {
		return &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, Sid: int64(ins.ID), Symbol: ins.Symbol}}
	}
	orders := []*ormo.InOutOrder{newOrder(1, insB), newOrder(2, insC), newOrder(3, insA), newOrder(4, insB)}

	pairOrders := make(map[int32][]*ormo.InOutOrder)
	for _, od := range orders {
		sid := deps.orderSid(od)
		pairOrders[sid] = append(pairOrders[sid], od)
	}
	if len(pairOrders) != 3 || len(pairOrders[insA.ID]) != 1 || len(pairOrders[insB.ID]) != 2 || len(pairOrders[insC.ID]) != 1 {
		t.Fatalf("orders of the same symbol were merged: %v", pairOrders)
	}
	// symbol order first, the sid breaks the tie between the two markets of AAA
	if got := sortedPairSids(pairOrders); !slices.Equal(got, []int32{insA.ID, insB.ID, insC.ID}) {
		t.Fatalf("sorted sids = %v, want %v", got, []int32{insA.ID, insB.ID, insC.ID})
	}
	for _, ins := range []*orm.Instrument{insA, insB} {
		got, err := deps.pairInstrument(ins.ID, pairOrders[ins.ID])
		if err != nil || got != symbols.BySID(ins.ID) || got.Scope != ins.Scope {
			t.Fatalf("pairInstrument(%d) = %+v, %v; want the instrument of %s", ins.ID, got, err, ins.Scope)
		}
	}
}
