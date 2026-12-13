package venue

import (
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The pure steps of applyTimeSeriesExit.

func tsDefinition(lot string, side ledger.OrderSide, qty int64) ledger.PendingDefinition {
	return ledger.PendingDefinition{Instrument: ledgerInstrument(), Order: ledger.PendingOrder{Strategy: "a", Lot: ledger.VirtualLotID(lot), Entry: ledger.EligibleIntent{Side: side, QuantitySteps: qty}}}
}

func TestMatchTimeSeriesExitTable(t *testing.T) {
	m := store.TimeSeriesMetadata{Symbol: "BTC/USDT", TimeFrame: "1m", OrderID: 7, EnterTag: "tag"}
	d := tsDefinition("l1", ledger.Buy, 10)
	cases := []struct {
		name         string
		c            account.TimeSeriesExitCommand
		d            ledger.PendingDefinition
		held         int64
		ok           bool
		filled, pend int64
	}{
		{"all", account.TimeSeriesExitCommand{}, d, 4, true, 4, 6},
		{"symbol filter", account.TimeSeriesExitCommand{Symbols: []string{"ETH/USDT"}}, d, 4, false, 0, 0},
		{"order id filter", account.TimeSeriesExitCommand{OrderID: 8}, d, 4, false, 0, 0},
		{"tag filter", account.TimeSeriesExitCommand{EnterTag: "other"}, d, 4, false, 0, 0},
		{"side filter", account.TimeSeriesExitCommand{Side: ledger.Sell}, d, 4, false, 0, 0},
		{"filled only needs fills", account.TimeSeriesExitCommand{FilledOnly: true}, d, 0, false, 0, 0},
		{"unfilled only needs a pending entry", account.TimeSeriesExitCommand{UnFillOnly: true}, d, 10, false, 0, 0},
		{"nothing held or pending", account.TimeSeriesExitCommand{}, tsDefinition("l2", ledger.Buy, 0), 0, false, 0, 0},
		{"a short holding counts by size", account.TimeSeriesExitCommand{}, tsDefinition("l3", ledger.Sell, 10), -3, true, 3, 7},
	}
	for _, c := range cases {
		symbols := map[string]bool{}
		for _, s := range c.c.Symbols {
			symbols[s] = true
		}
		got, ok := account.MatchTimeSeriesExit(c.c, symbols, c.d, m, c.held)
		if ok != c.ok || ok && (got.Filled != c.filled || got.Pending != c.pend) {
			t.Errorf("%s: %+v %v", c.name, got, ok)
		}
	}
	canceled := d
	canceled.Order.Canceled = true
	if got, ok := account.MatchTimeSeriesExit(account.TimeSeriesExitCommand{}, nil, canceled, m, 4); !ok || got.Pending != 0 {
		t.Error("a canceled entry has no pending steps", got, ok)
	}
	exiting := d
	exiting.Order.Exit, exiting.Order.Desired = &ledger.EligibleIntent{}, 0
	if _, ok := account.MatchTimeSeriesExit(account.TimeSeriesExitCommand{}, nil, exiting, m, 4); ok {
		t.Error("a lot with an exit in flight was matched again")
	}
}

func TestSplitTimeSeriesExitTable(t *testing.T) {
	o := &ledger.PendingOrder{Entry: ledger.EligibleIntent{QuantitySteps: 10}}
	cases := []struct {
		name                  string
		c                     account.TimeSeriesExitCommand
		held, units           int64
		reduce, cancel, f, pe int64
	}{
		{"budget covers the holding only", account.TimeSeriesExitCommand{}, 4, 4, 4, 0, 4, 6},
		{"budget reaches the pending entry", account.TimeSeriesExitCommand{}, 4, 8, 4, 4, 4, 6},
		{"budget larger than the lot", account.TimeSeriesExitCommand{}, 4, 100, 4, 6, 4, 6},
		{"filled only never cancels", account.TimeSeriesExitCommand{FilledOnly: true}, 4, 100, 4, 0, 4, 6},
		{"unfilled only never reduces", account.TimeSeriesExitCommand{UnFillOnly: true}, 4, 100, 0, 6, 4, 6},
		{"short holding", account.TimeSeriesExitCommand{}, -4, 2, 2, 0, 4, 6},
	}
	for _, c := range cases {
		r, ca, f, p := account.SplitTimeSeriesExit(c.c, o, c.held, c.units)
		if r != c.reduce || ca != c.cancel || f != c.f || p != c.pe {
			t.Errorf("%s: got %d %d %d %d", c.name, r, ca, f, p)
		}
	}
}

func TestShrinkTimeSeriesEntry(t *testing.T) {
	o := ledger.PendingOrder{Entry: ledger.EligibleIntent{QuantitySteps: 10, ReservedSteps: 3}}
	account.ShrinkTimeSeriesEntry(&o, 4, 4, 2)
	if o.Entry.QuantitySteps != 8 || o.Entry.State != ledger.PendingCondition || o.Canceled || o.Entry.ReservedSteps != 0 || o.Desired != 4 {
		t.Fatal(o)
	}
	account.ShrinkTimeSeriesEntry(&o, 4, 4, 4)
	if !o.Canceled || o.Entry.State != ledger.Canceled || o.Entry.QuantitySteps != 4 {
		t.Fatal("an entry cut down to its fills must end", o)
	}
	account.ShrinkTimeSeriesEntry(&o, 4, 4, 100)
	if o.Entry.QuantitySteps != 4 {
		t.Fatal("a cut beyond the entry must keep the quantity", o.Entry.QuantitySteps)
	}
}

func TestSortTimeSeriesExitLots(t *testing.T) {
	defs := []ledger.PendingDefinition{tsDefinition("l0", ledger.Buy, 10), tsDefinition("l1", ledger.Buy, 10), tsDefinition("l2", ledger.Buy, 10)}
	lot := func(i int, filled, pending, created int64, price string) account.TimeSeriesExitLot {
		return account.TimeSeriesExitLot{Index: i, Filled: filled, Pending: pending, Metadata: store.TimeSeriesMetadata{InitPrice: dnum.RequireFromString(price), CreatedMS: created}}
	}
	t.Run("pending cost first by default", func(t *testing.T) {
		ms := []account.TimeSeriesExitLot{lot(0, 5, 1, 1, "10"), lot(1, 1, 5, 2, "10"), lot(2, 3, 3, 3, "10")}
		account.SortTimeSeriesExitLots(ms, defs, false)
		if ms[0].Index != 1 || ms[1].Index != 2 || ms[2].Index != 0 {
			t.Fatal(ms)
		}
	})
	t.Run("filled cost first when preferred", func(t *testing.T) {
		ms := []account.TimeSeriesExitLot{lot(0, 1, 5, 1, "10"), lot(1, 5, 1, 2, "10")}
		account.SortTimeSeriesExitLots(ms, defs, true)
		if ms[0].Index != 1 {
			t.Fatal(ms)
		}
	})
	t.Run("ties go to the older, then the lower lot id", func(t *testing.T) {
		ms := []account.TimeSeriesExitLot{lot(2, 1, 1, 5, "10"), lot(1, 1, 1, 5, "10"), lot(0, 1, 1, 4, "10")}
		account.SortTimeSeriesExitLots(ms, defs, false)
		if ms[0].Index != 0 || ms[1].Index != 1 || ms[2].Index != 2 {
			t.Fatal(ms)
		}
	})
}

func TestRecentlyEntered(t *testing.T) {
	m := account.TimeSeriesExitLot{Filled: 1, EntryAt: 0, Metadata: store.TimeSeriesMetadata{TimeFrame: "1m"}}
	if !account.RecentlyEntered(account.TimeSeriesExitCommand{}, m, 30_000) {
		t.Error("a lot filled within 0.9 timeframe must be left")
	}
	if account.RecentlyEntered(account.TimeSeriesExitCommand{}, m, 60_000) {
		t.Error("a lot older than 0.9 timeframe may be exited")
	}
	if account.RecentlyEntered(account.TimeSeriesExitCommand{Force: true}, m, 1) || account.RecentlyEntered(account.TimeSeriesExitCommand{OrderID: 3}, m, 1) {
		t.Error("force or an explicit order id overrides the guard")
	}
	m.Metadata.TimeFrame = "ws"
	if account.RecentlyEntered(account.TimeSeriesExitCommand{}, m, 1) {
		t.Error("a ws lot has no timeframe guard")
	}
	if account.RecentlyEntered(account.TimeSeriesExitCommand{}, account.TimeSeriesExitLot{Filled: 0, Metadata: store.TimeSeriesMetadata{TimeFrame: "1m"}}, 1) {
		t.Error("an unfilled lot has no guard")
	}
}
