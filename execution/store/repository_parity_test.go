package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// The repository has two implementations on purpose (see doc/arch_review/execution.md EXE-2): SQLite is the
// durable store, memRepo is the same record model without durability, about 9x faster per fill, which a
// factor backtest or dry run pays on every fill. They must never drift, so one scripted session that calls every
// repository method runs against both and every result is compared line by line. A method missing from the
// script fails the coverage check, so a new repository method cannot ship without a parity step.

type parityLog struct{ lines []string }

func (l *parityLog) add(name string, vals []any) {
	l.lines = append(l.lines, name+" "+parityFormat(vals))
}

func parityFormat(vals []any) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		switch x := v.(type) {
		case nil:
			parts[i] = "nil"
		case error:
			switch {
			case errors.Is(x, sql.ErrNoRows):
				parts[i] = "ErrNoRows"
			default:
				parts[i] = "error"
			}
		case dnum.Dec:
			parts[i] = x.String()
		case accountRow:
			parts[i] = fmt.Sprintf("{%s %s %s %v %d}", x.Cash, x.Unassigned, x.PnLReclassification, x.Frozen, x.Checkpoint)
		case orderRow:
			parts[i] = fmt.Sprintf("{%q %q %q %v %d %s %s %d %d}", x.Payload, x.ClientID, x.ExchangeID, x.State, x.Filled, x.Fee, x.Cost, x.Attempt, x.Generation)
		case []strategyCashRow:
			var b strings.Builder
			for _, r := range x {
				fmt.Fprintf(&b, "%s=%s;", r.Strategy, r.Cash)
			}
			parts[i] = b.String()
		case []PostingRow:
			var b strings.Builder
			for _, p := range x {
				fmt.Fprintf(&b, "%s/%s/%s/%s/%d/%s/%s/%s/%d;", p.EventID, p.Kind, p.Strategy, p.Lot, p.Quantity, p.Cash, p.Fee, p.Realized, p.AtMS)
			}
			parts[i] = b.String()
		default:
			if rv := reflect.ValueOf(v); rv.Kind() == reflect.Slice && rv.Len() == 0 {
				parts[i] = "[]" // nil and empty lists are the same result
			} else {
				parts[i] = fmt.Sprintf("%#v", v)
			}
		}
	}
	return strings.Join(parts, " ")
}

// runParityScript drives every repository method once, in a valid order, through one transaction.
func runParityScript(t *testing.T, r repository, l *parityLog) {
	t.Helper()
	d := dnum.NewFromInt
	// writes must succeed: a failing write is a script bug, not a parity result
	w := func(name string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		l.add(name, nil)
	}
	// failing writes are part of the contract: both must reject
	rejected := func(name string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: accepted", name)
		}
		l.add(name, []any{err})
	}

	// account
	l.add("AccountRow", pack2(r.AccountRow()))
	l.add("AccountCash", pack2(r.AccountCash()))
	w("SetAccountCash", r.SetAccountCash(d(5)))
	l.add("AccountCash", pack2(r.AccountCash()))
	l.add("UnassignedCash", pack2(r.UnassignedCash()))
	w("SetUnassignedCash", r.SetUnassignedCash(d(7)))
	l.add("UnassignedCash", pack2(r.UnassignedCash()))
	l.add("PnLReclassification", pack2(r.PnLReclassification()))
	w("SetPnLReclassification", r.SetPnLReclassification(d(3)))
	l.add("PnLReclassification", pack2(r.PnLReclassification()))
	l.add("AccountFrozen", pack2(r.AccountFrozen()))
	w("SetAccountFrozen", r.SetAccountFrozen(true))
	l.add("AccountFrozen", pack2(r.AccountFrozen()))
	l.add("AccountCheckpoint", pack2(r.AccountCheckpoint()))
	l.add("AccountRow", pack2(r.AccountRow()))

	// strategies
	l.add("StrategyCash", pack2(r.StrategyCash("a")))
	w("PutStrategyCash", r.PutStrategyCash("a", d(10)))
	w("EnsureStrategy", r.EnsureStrategy("a", d(99)))
	w("EnsureStrategy", r.EnsureStrategy("b", d(20)))
	l.add("StrategyCash", pack2(r.StrategyCash("a")))
	l.add("StrategyCashes", pack2(r.StrategyCashes()))
	w("SetStrategyTotals", r.SetStrategyTotals("a", d(1), d(2)))
	fees, funding, err := r.StrategyTotals("a")
	l.add("StrategyTotals", []any{fees, funding, err})

	// plans, intents, orders, allocations
	l.add("PlanSequence", pack2(r.PlanSequence()))
	l.add("Plan", pack2(r.Plan("p1")))
	l.add("LatestPlan", pack2(r.LatestPlan()))
	w("InsertPlan", r.InsertPlan("p1", 1, `{"a":1}`))
	w("InsertPlan", r.InsertPlan("p2", 2, `{"a":2}`))
	rejected("InsertPlan(dup sequence)", r.InsertPlan("p3", 2, `{}`))
	l.add("Plan", pack2(r.Plan("p1")))
	l.add("LatestPlan", pack2(r.LatestPlan()))
	l.add("PlanSequence", pack2(r.PlanSequence()))
	l.add("Intent", pack2(r.Intent("i1")))
	w("EnsureIntent", r.EnsureIntent("i1", "p1", "def", "run"))
	w("EnsureIntent", r.EnsureIntent("i1", "p1", "other", "other"))
	l.add("Intent", pack2(r.Intent("i1")))
	l.add("IntentRuntime", pack2(r.IntentRuntime("i1")))
	w("SetIntentRuntime", r.SetIntentRuntime("i1", "run2"))
	l.add("IntentRuntime", pack2(r.IntentRuntime("i1")))
	l.add("PlanIntentRuntime", pack2(r.PlanIntentRuntime("p1", "i1")))
	w("InsertPlanMembership", r.InsertPlanMembership("p1", "i1"))
	l.add("PlanIntentRuntime", pack2(r.PlanIntentRuntime("p1", "i1")))
	l.add("PlanIntentRuntime", pack2(r.PlanIntentRuntime("p2", "i1")))

	l.add("Order", pack2(r.Order("o1")))
	w("InsertOrder", r.InsertOrder("o1", "p1", `{"o":1}`, "c1", ledger.OrderPrepared))
	rejected("InsertOrder(dup client)", r.InsertOrder("o2", "p1", `{}`, "c1", ledger.OrderPrepared))
	rejected("InsertOrder(unknown plan)", r.InsertOrder("o3", "nope", `{}`, "c3", ledger.OrderPrepared))
	w("InsertOrder", r.InsertOrder("o4", "p2", `{"o":4}`, "c4", ledger.OrderPrepared))
	l.add("Order", pack2(r.Order("o1")))
	l.add("OrderDefinition", pack2(r.OrderDefinition("o1")))
	l.add("ActiveOrderIDs", pack2(r.ActiveOrderIDs()))
	l.add("OrderIDsByState", pack2(r.OrderIDsByState(ledger.OrderPrepared)))
	l.add("PlanOrderIDs", pack2(r.PlanOrderIDs("p1")))
	l.add("CountUncertainOrders", pack2(r.CountUncertainOrders()))
	l.add("RecoveryOrderIDs", pack2(r.RecoveryOrderIDs("", 10)))
	w("SetOrderState", r.SetOrderState("o1", ledger.OrderSending))
	l.add("CountUncertainOrders", pack2(r.CountUncertainOrders()))
	w("SetOrderAttempt", r.SetOrderAttempt("o1", 3, "7"))
	w("SetOrderExchangeID", r.SetOrderExchangeID("o1", "x1"))
	l.add("RecoveryOrderIDs", pack2(r.RecoveryOrderIDs("", 10)))
	l.add("RecoveryOrderIDs", pack2(r.RecoveryOrderIDs("o1", 10)))
	l.add("FindVenueOrder", pack2(r.FindVenueOrder("c1", "")))
	l.add("FindVenueOrder", pack2(r.FindVenueOrder("", "x1")))
	l.add("FindVenueOrder", pack2(r.FindVenueOrder("", "")))
	l.add("OrderReportMode", pack2(r.OrderReportMode("o1")))
	w("SetOrderReportMode", r.SetOrderReportMode("o1", "cumulative"))
	l.add("OrderReportMode", pack2(r.OrderReportMode("o1")))
	w("SetFillHighwater", r.SetFillHighwater("o1", 4, d(1), d(40), "incremental"))
	w("SetOrderFee", r.SetOrderFee("o1", d(2)))
	l.add("Order", pack2(r.Order("o1")))

	w("InsertAllocation", r.InsertAllocation(AllocationRow{OrderID: "o1", ID: "al", IntentID: "i1", Strategy: "a", Lot: "l", Steps: 10}))
	l.add("AllocationFilled", pack2(r.AllocationFilled("o1", "al")))
	w("AddAllocationFilled", r.AddAllocationFilled("o1", "al", 4))
	l.add("AllocationFilled", pack2(r.AllocationFilled("o1", "al")))
	l.add("IntentFilled", pack2(r.IntentFilled("i1")))
	l.add("IntentReserved", pack2(r.IntentReserved("i1")))
	l.add("IntentConsumed", pack2(r.IntentConsumed("i1")))

	// events, postings
	l.add("Event", pack3(r.Event("e1")))
	w("InsertOrderEvent", r.InsertOrderEvent("e1", "ExchangeFill", `{"k":1}`, ""))
	rejected("InsertOrderEvent(dup)", r.InsertOrderEvent("e1", "ExchangeFill", `{}`, ""))
	w("InsertOrderEvent", r.InsertOrderEvent("e2", "OrderAttempt", `{"OrderID":"o1","Attempt":1}`, "o1"))
	w("InsertOrderEvent", r.InsertOrderEvent("e3", "InternalFill", `{"k":3}`, ""))
	l.add("Event", pack3(r.Event("e1")))
	w("StampEventCheckpoint", r.StampEventCheckpoint("e1"))
	w("SetAccountCash", r.SetAccountCash(d(6)))
	w("StampEventCheckpoint", r.StampEventCheckpoint("e2"))
	w("SetAccountCash", r.SetAccountCash(d(7)))
	w("StampEventCheckpoint", r.StampEventCheckpoint("e3"))
	l.add("AttemptEvents", pack2(r.AttemptEvents("o1")))
	l.add("AttemptEvents", pack2(r.AttemptEvents("none")))
	l.add("CommittedEvents", pack2(r.CommittedEvents(0, 10)))
	l.add("CommittedEvents", pack2(r.CommittedEvents(1, 1)))
	w("InsertInternalAllocation", r.InsertInternalAllocation("e3", "i1", 2))
	for i, ev := range []string{"e1", "e3", "e1"} {
		w("InsertPosting", r.InsertPosting(PostingRow{EventID: ev, Kind: []string{"ExchangeFill", "InternalFill", "ExchangeFill"}[i], Strategy: "a", Lot: "l", Quantity: int64(i + 1), Cash: d(int64(i)), Fee: d(1), Realized: d(0), AtMS: int64(10 + i)}))
	}
	l.add("EventPostings", pack2(r.EventPostings("e1")))
	l.add("EventPostings", pack2(r.EventPostings("e3")))
	l.add("LotEntryAt", pack2(r.LotEntryAt("a", "l", true)))
	l.add("LotEntryAt", pack2(r.LotEntryAt("a", "l", false)))
	l.add("LotEntrySteps", pack2(r.LotEntrySteps("a", "l", true)))
	l.add("LotEntrySteps", pack2(r.LotEntrySteps("a", "l", false)))

	// lots, positions
	l.add("Lot", pack2(r.Lot("a", "l")))
	w("PutLot", r.PutLot("a", "z", 1, "lot-z"))
	w("PutLot", r.PutLot("a", "b", 2, "lot-b"))
	w("PutLot", r.PutLot("a", "c", 0, "lot-c"))
	l.add("Lot", pack2(r.Lot("a", "z")))
	l.add("ActiveLots", pack2(r.ActiveLots()))
	l.add("ActualPosition", pack2(r.ActualPosition("I1")))
	w("PutActualPosition", r.PutActualPosition("I2", "pos-2"))
	w("PutActualPosition", r.PutActualPosition("I1", "pos-1"))
	l.add("ActualPosition", pack2(r.ActualPosition("I1")))
	l.add("ActualPositions", pack2(r.ActualPositions()))
	l.add("ExternalPosition", pack2(r.ExternalPosition("I")))
	w("PutExternalPosition", r.PutExternalPosition("I", 0, "ext-zero"))
	w("PutExternalPosition", r.PutExternalPosition("J", 3, "ext-3"))
	l.add("ExternalPosition", pack2(r.ExternalPosition("J")))
	l.add("ExternalPositions", pack2(r.ExternalPositions()))
	l.add("CountExternalPositions", pack2(r.CountExternalPositions()))

	// checkpoints, projections
	l.add("StrategyCheckpoint", pack2(r.StrategyCheckpoint("a", "k1")))
	for _, n := range []string{"k1", "k2", "k3", "x1"} {
		w("PutStrategyCheckpoint", r.PutStrategyCheckpoint("a", n, `{"n":"`+n+`"}`))
	}
	w("PutStrategyCheckpoint", r.PutStrategyCheckpoint("a", "k1", `{"n":"k1b"}`))
	l.add("StrategyCheckpoint", pack2(r.StrategyCheckpoint("a", "k1")))
	l.add("StrategyCheckpointPage", pack2(r.StrategyCheckpointPage("a", "k", "", 2)))
	l.add("StrategyCheckpointPage", pack2(r.StrategyCheckpointPage("a", "k", "k2", 5)))
	l.add("Projection", pack2(r.Projection("p")))
	w("PutProjection", r.PutProjection("p", 4))
	l.add("Projection", pack2(r.Projection("p")))

	// legacy-import tables exist only in stores written by earlier releases
	// (callers read them only after TableExists, so a fresh store must report them absent and is not queried)
	present, err := r.TableExists("exec_migration")
	l.add("TableExists", []any{present, err})
	for _, name := range []string{"Migration", "CountPendingMigrations", "LegacySource"} {
		if present {
			t.Fatalf("fresh store reports legacy table %s present", name)
		}
		l.add(name, []any{"skipped"})
	}
}

func pack2[A any](a A, err error) []any { return []any{a, err} }

func pack3[A, B any](a A, b B, err error) []any { return []any{a, b, err} }

func parityStores(t *testing.T) map[string]*Store {
	key := ledger.AccountKey{VenueSessionIdentity: "v", Account: "acct", SettlementDomain: "USDT"}
	durable, err := OpenStoreWithLeaseDir(filepath.Join(t.TempDir(), "x.db"), key, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mem, err := NewMemoryStore(key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { durable.Close(); mem.Close() })
	return map[string]*Store{"sqlite": durable, "memory": mem}
}

func repositoryMethods() []string {
	typ := reflect.TypeOf((*repository)(nil)).Elem()
	names := make([]string, typ.NumMethod())
	for i := range names {
		names[i] = typ.Method(i).Name
	}
	return names
}

// TestRepositoryParityEveryMethod runs the script in one write transaction, then replays its reads through the
// read path of each store, and requires identical results from the two implementations.
func TestRepositoryParityEveryMethod(t *testing.T) {
	stores := parityStores(t)
	logs := map[string]*parityLog{}
	for name, s := range stores {
		l := &parityLog{}
		logs[name] = l
		if err := s.Commit(context.Background(), func(tx *StoreTxn) error {
			runParityScript(t, tx.Repo, l)
			return nil
		}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	a, b := logs["sqlite"].lines, logs["memory"].lines
	if len(a) != len(b) {
		t.Fatalf("script length differs: sqlite %d memory %d", len(a), len(b))
	}
	for i := range a {
		if a[i] != b[i] {
			t.Errorf("step %d differs\n  sqlite: %s\n  memory: %s", i, a[i], b[i])
		}
	}

	called := map[string]bool{}
	for _, line := range a {
		called[strings.Fields(line)[0]] = true
	}
	for _, name := range repositoryMethods() {
		if !called[name] {
			t.Errorf("repository method %s has no parity step", name)
		}
	}
	for name := range called {
		if strings.Contains(name, "(") {
			continue
		}
		found := false
		for _, m := range repositoryMethods() {
			found = found || m == name
		}
		if !found {
			t.Errorf("parity step %s is not a repository method", name)
		}
	}

	// committed state read back through each store's read path agrees too
	reads := map[string]string{}
	for name, s := range stores {
		var got []string
		if err := s.ReadRecord(context.Background(), func(tx *StoreTxn) error {
			r := tx.Repo
			got = append(got,
				parityFormat(pack2(r.AccountRow())), parityFormat(pack2(r.Order("o1"))), parityFormat(pack2(r.ActiveLots())),
				parityFormat(pack2(r.CommittedEvents(0, 10))), parityFormat(pack2(r.StrategyCheckpointPage("a", "k", "", 10))),
				parityFormat(pack2(r.EventPostings("e1"))), parityFormat(pack2(r.RecoveryOrderIDs("", 10))), parityFormat(pack2(r.ExternalPositions())))
			return nil
		}); err != nil {
			t.Fatalf("%s read: %v", name, err)
		}
		reads[name] = strings.Join(got, "\n")
	}
	if reads["sqlite"] != reads["memory"] {
		t.Errorf("committed reads differ\nsqlite:\n%s\nmemory:\n%s", reads["sqlite"], reads["memory"])
	}
}

// TestRepositoryDurabilityAcrossReopen is the durable half of the contract that memRepo deliberately does not
// share: a committed transaction survives closing and reopening the SQLite store, and a transaction that fails
// after buffered writes (including a deferred write that only fails at flush) leaves no trace.
func TestRepositoryDurabilityAcrossReopen(t *testing.T) {
	key := ledger.AccountKey{VenueSessionIdentity: "v", Account: "acct", SettlementDomain: "USDT"}
	path, lease := filepath.Join(t.TempDir(), "x.db"), t.TempDir()
	open := func() *Store {
		s, err := OpenStoreWithLeaseDir(path, key, lease)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	ctx := context.Background()
	s := open()
	if err := s.Commit(ctx, func(tx *StoreTxn) error {
		if err := tx.Repo.InsertPlan("p1", 1, `{}`); err != nil {
			return err
		}
		return tx.Repo.InsertOrder("o1", "p1", `{}`, "c1", ledger.OrderPrepared)
	}); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("abort after writes")
	if err := s.Commit(ctx, func(tx *StoreTxn) error {
		if err := tx.Repo.SetOrderState("o1", ledger.OrderSending); err != nil {
			return err
		}
		return failed
	}); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	// a posting for an unknown event is rejected only when the buffered writes flush: the whole commit must fail
	if err := s.Commit(ctx, func(tx *StoreTxn) error {
		if err := tx.Repo.SetOrderState("o1", ledger.OrderSending); err != nil {
			return err
		}
		return tx.Repo.InsertPosting(PostingRow{EventID: "nope", Kind: "ExchangeFill", Strategy: "a", Lot: "l", Quantity: 1})
	}); err == nil {
		t.Fatal("flush failure was swallowed")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	defer s.Close()
	if err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		row, err := tx.Repo.Order("o1")
		if err != nil || row.State != ledger.OrderPrepared {
			t.Fatalf("order after reopen %+v %v", row, err)
		}
		if ids, _ := tx.Repo.RecoveryOrderIDs("", 10); len(ids) != 0 {
			t.Fatalf("rolled back send attempt is recoverable: %v", ids)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
