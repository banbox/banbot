package execution

import (
	"testing"

	"github.com/banbox/banbot/execution/dnum"
)

// The pure steps of applyTimeSeriesExit.

func tsDefinition(lot string, side OrderSide, qty int64) PendingDefinition {
	return PendingDefinition{Instrument: ledgerInstrument(), Order: PendingOrder{Strategy: "a", Lot: VirtualLotID(lot), Entry: EligibleIntent{Side: side, QuantitySteps: qty}}}
}

func TestMatchTimeSeriesExitTable(t *testing.T) {
	m := TimeSeriesMetadata{Symbol: "BTC/USDT", TimeFrame: "1m", OrderID: 7, EnterTag: "tag"}
	d := tsDefinition("l1", Buy, 10)
	cases := []struct {
		name         string
		c            TimeSeriesExitCommand
		d            PendingDefinition
		held         int64
		ok           bool
		filled, pend int64
	}{
		{"all", TimeSeriesExitCommand{}, d, 4, true, 4, 6},
		{"symbol filter", TimeSeriesExitCommand{Symbols: []string{"ETH/USDT"}}, d, 4, false, 0, 0},
		{"order id filter", TimeSeriesExitCommand{OrderID: 8}, d, 4, false, 0, 0},
		{"tag filter", TimeSeriesExitCommand{EnterTag: "other"}, d, 4, false, 0, 0},
		{"side filter", TimeSeriesExitCommand{Side: Sell}, d, 4, false, 0, 0},
		{"filled only needs fills", TimeSeriesExitCommand{FilledOnly: true}, d, 0, false, 0, 0},
		{"unfilled only needs a pending entry", TimeSeriesExitCommand{UnFillOnly: true}, d, 10, false, 0, 0},
		{"nothing held or pending", TimeSeriesExitCommand{}, tsDefinition("l2", Buy, 0), 0, false, 0, 0},
		{"a short holding counts by size", TimeSeriesExitCommand{}, tsDefinition("l3", Sell, 10), -3, true, 3, 7},
	}
	for _, c := range cases {
		symbols := map[string]bool{}
		for _, s := range c.c.Symbols {
			symbols[s] = true
		}
		got, ok := matchTimeSeriesExit(c.c, symbols, c.d, m, c.held)
		if ok != c.ok || ok && (got.filled != c.filled || got.pending != c.pend) {
			t.Errorf("%s: %+v %v", c.name, got, ok)
		}
	}
	canceled := d
	canceled.Order.Canceled = true
	if got, ok := matchTimeSeriesExit(TimeSeriesExitCommand{}, nil, canceled, m, 4); !ok || got.pending != 0 {
		t.Error("a canceled entry has no pending steps", got, ok)
	}
	exiting := d
	exiting.Order.Exit, exiting.Order.Desired = &EligibleIntent{}, 0
	if _, ok := matchTimeSeriesExit(TimeSeriesExitCommand{}, nil, exiting, m, 4); ok {
		t.Error("a lot with an exit in flight was matched again")
	}
}

func TestSplitTimeSeriesExitTable(t *testing.T) {
	o := &PendingOrder{Entry: EligibleIntent{QuantitySteps: 10}}
	cases := []struct {
		name                  string
		c                     TimeSeriesExitCommand
		held, units           int64
		reduce, cancel, f, pe int64
	}{
		{"budget covers the holding only", TimeSeriesExitCommand{}, 4, 4, 4, 0, 4, 6},
		{"budget reaches the pending entry", TimeSeriesExitCommand{}, 4, 8, 4, 4, 4, 6},
		{"budget larger than the lot", TimeSeriesExitCommand{}, 4, 100, 4, 6, 4, 6},
		{"filled only never cancels", TimeSeriesExitCommand{FilledOnly: true}, 4, 100, 4, 0, 4, 6},
		{"unfilled only never reduces", TimeSeriesExitCommand{UnFillOnly: true}, 4, 100, 0, 6, 4, 6},
		{"short holding", TimeSeriesExitCommand{}, -4, 2, 2, 0, 4, 6},
	}
	for _, c := range cases {
		r, ca, f, p := splitTimeSeriesExit(c.c, o, c.held, c.units)
		if r != c.reduce || ca != c.cancel || f != c.f || p != c.pe {
			t.Errorf("%s: got %d %d %d %d", c.name, r, ca, f, p)
		}
	}
}

func TestShrinkTimeSeriesEntry(t *testing.T) {
	o := PendingOrder{Entry: EligibleIntent{QuantitySteps: 10, ReservedSteps: 3}}
	shrinkTimeSeriesEntry(&o, 4, 4, 2)
	if o.Entry.QuantitySteps != 8 || o.Entry.State != PendingCondition || o.Canceled || o.Entry.ReservedSteps != 0 || o.Desired != 4 {
		t.Fatal(o)
	}
	shrinkTimeSeriesEntry(&o, 4, 4, 4)
	if !o.Canceled || o.Entry.State != Canceled || o.Entry.QuantitySteps != 4 {
		t.Fatal("an entry cut down to its fills must end", o)
	}
	shrinkTimeSeriesEntry(&o, 4, 4, 100)
	if o.Entry.QuantitySteps != 4 {
		t.Fatal("a cut beyond the entry must keep the quantity", o.Entry.QuantitySteps)
	}
}

func TestSortTimeSeriesExitLots(t *testing.T) {
	defs := []PendingDefinition{tsDefinition("l0", Buy, 10), tsDefinition("l1", Buy, 10), tsDefinition("l2", Buy, 10)}
	lot := func(i int, filled, pending, created int64, price string) timeSeriesExitLot {
		return timeSeriesExitLot{index: i, filled: filled, pending: pending, metadata: TimeSeriesMetadata{InitPrice: dnum.RequireFromString(price), CreatedMS: created}}
	}
	t.Run("pending cost first by default", func(t *testing.T) {
		ms := []timeSeriesExitLot{lot(0, 5, 1, 1, "10"), lot(1, 1, 5, 2, "10"), lot(2, 3, 3, 3, "10")}
		sortTimeSeriesExitLots(ms, defs, false)
		if ms[0].index != 1 || ms[1].index != 2 || ms[2].index != 0 {
			t.Fatal(ms)
		}
	})
	t.Run("filled cost first when preferred", func(t *testing.T) {
		ms := []timeSeriesExitLot{lot(0, 1, 5, 1, "10"), lot(1, 5, 1, 2, "10")}
		sortTimeSeriesExitLots(ms, defs, true)
		if ms[0].index != 1 {
			t.Fatal(ms)
		}
	})
	t.Run("ties go to the older, then the lower lot id", func(t *testing.T) {
		ms := []timeSeriesExitLot{lot(2, 1, 1, 5, "10"), lot(1, 1, 1, 5, "10"), lot(0, 1, 1, 4, "10")}
		sortTimeSeriesExitLots(ms, defs, false)
		if ms[0].index != 0 || ms[1].index != 1 || ms[2].index != 2 {
			t.Fatal(ms)
		}
	})
}

func TestRecentlyEntered(t *testing.T) {
	m := timeSeriesExitLot{filled: 1, entryAt: 0, metadata: TimeSeriesMetadata{TimeFrame: "1m"}}
	if !recentlyEntered(TimeSeriesExitCommand{}, m, 30_000) {
		t.Error("a lot filled within 0.9 timeframe must be left")
	}
	if recentlyEntered(TimeSeriesExitCommand{}, m, 60_000) {
		t.Error("a lot older than 0.9 timeframe may be exited")
	}
	if recentlyEntered(TimeSeriesExitCommand{Force: true}, m, 1) || recentlyEntered(TimeSeriesExitCommand{OrderID: 3}, m, 1) {
		t.Error("force or an explicit order id overrides the guard")
	}
	m.metadata.TimeFrame = "ws"
	if recentlyEntered(TimeSeriesExitCommand{}, m, 1) {
		t.Error("a ws lot has no timeframe guard")
	}
	if recentlyEntered(TimeSeriesExitCommand{}, timeSeriesExitLot{filled: 0, metadata: TimeSeriesMetadata{TimeFrame: "1m"}}, 1) {
		t.Error("an unfilled lot has no guard")
	}
}
