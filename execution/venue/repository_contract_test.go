package venue

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// repositoryBackends opens every repository implementation; each contract test runs against all of them.
func repositoryBackends(t *testing.T) map[string]func(t *testing.T) *store.Store {
	key := testIntent(ledger.Buy).Account
	return map[string]func(t *testing.T) *store.Store{
		"sqlite": func(t *testing.T) *store.Store {
			s, err := store.OpenStoreWithLeaseDir(filepath.Join(t.TempDir(), "x.db"), key, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			return s
		},
		"memory": func(t *testing.T) *store.Store {
			s, err := store.NewMemoryStore(key)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			return s
		},
	}
}

func eachRepository(t *testing.T, fn func(t *testing.T, s *store.Store)) {
	for name, open := range repositoryBackends(t) {
		t.Run(name, func(t *testing.T) { fn(t, open(t)) })
	}
}

func noRows(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("want ErrNoRows, got %v", err)
	}
}

func TestRepositoryContractAccountAndStrategies(t *testing.T) {
	eachRepository(t, func(t *testing.T, s *store.Store) {
		err := s.Commit(context.Background(), func(tx *store.StoreTxn) error {
			r := tx.Repo
			row, err := r.AccountRow()
			if err != nil || !row.Cash.IsZero() || row.Frozen || row.Checkpoint != 0 {
				t.Fatalf("fresh account %+v %v", row, err)
			}
			if err := r.SetAccountCash(dnum.NewFromInt(5)); err != nil {
				return err
			}
			if cp, _ := r.AccountCheckpoint(); cp != 1 {
				t.Fatal("SetAccountCash must advance the checkpoint", cp)
			}
			if err := r.SetAccountFrozen(true); err != nil {
				return err
			}
			if f, _ := r.AccountFrozen(); !f {
				t.Fatal("freeze lost")
			}
			_, err = r.StrategyCash("a")
			noRows(t, err)
			if err := r.EnsureStrategy("a", dnum.NewFromInt(3)); err != nil {
				return err
			}
			if err := r.EnsureStrategy("a", dnum.NewFromInt(9)); err != nil {
				return err
			}
			if c, _ := r.StrategyCash("a"); !c.Equal(dnum.NewFromInt(3)) {
				t.Fatal("EnsureStrategy must not overwrite", c)
			}
			if err := r.PutStrategyCash("b", dnum.NewFromInt(1)); err != nil {
				return err
			}
			if err := r.SetStrategyTotals("a", dnum.NewFromInt(2), dnum.NewFromInt(4)); err != nil {
				return err
			}
			if fee, fund, _ := r.StrategyTotals("a"); !fee.Equal(dnum.NewFromInt(2)) || !fund.Equal(dnum.NewFromInt(4)) {
				t.Fatal("totals", fee, fund)
			}
			cashes, _ := r.StrategyCashes()
			if len(cashes) != 2 || cashes[0].Strategy != "a" || cashes[1].Strategy != "b" {
				t.Fatalf("cash order %+v", cashes)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestRepositoryContractPlansOrdersAllocations(t *testing.T) {
	eachRepository(t, func(t *testing.T, s *store.Store) {
		err := s.Commit(context.Background(), func(tx *store.StoreTxn) error {
			r := tx.Repo
			if seq, _ := r.PlanSequence(); seq != -1 {
				t.Fatal("empty plan sequence", seq)
			}
			_, err := r.LatestPlan()
			noRows(t, err)
			if err := r.InsertPlan("p1", 1, `{"a":1}`); err != nil {
				return err
			}
			if err := r.InsertPlan("p2", 2, `{"a":2}`); err != nil {
				return err
			}
			if err := r.InsertPlan("p3", 2, `{}`); err == nil {
				t.Fatal("duplicate sequence accepted")
			}
			if body, _ := r.LatestPlan(); body != `{"a":2}` {
				t.Fatal("latest plan", body)
			}
			if err := r.EnsureIntent("i1", "p1", "def", "run"); err != nil {
				return err
			}
			if err := r.InsertPlanMembership("p1", "i1"); err != nil {
				return err
			}
			if v, _ := r.IntentRuntime("i1"); v != "run" {
				t.Fatal("runtime", v)
			}
			if v, _ := r.PlanIntentRuntime("p1", "i1"); v != "run" {
				t.Fatal("plan intent", v)
			}
			_, err = r.PlanIntentRuntime("p2", "i1")
			noRows(t, err)
			if err := r.InsertOrder("o1", "p1", "{}", "c1", ledger.OrderPrepared); err != nil {
				return err
			}
			if err := r.InsertOrder("o2", "p1", "{}", "c1", ledger.OrderPrepared); err == nil {
				t.Fatal("duplicate client id accepted")
			}
			if err := r.InsertAllocation(store.AllocationRow{OrderID: "o1", ID: "al", IntentID: "i1", Strategy: "a", Lot: "l", Steps: 10}); err != nil {
				return err
			}
			if got, _ := r.IntentReserved("i1"); got != 10 {
				t.Fatal("reserved", got)
			}
			if err := r.AddAllocationFilled("o1", "al", 4); err != nil {
				return err
			}
			if got, _ := r.IntentFilled("i1"); got != 4 {
				t.Fatal("filled", got)
			}
			if err := r.SetOrderState("o1", ledger.OrderCanceled); err != nil {
				return err
			}
			if got, _ := r.IntentConsumed("i1"); got != 4 {
				t.Fatal("canceled order consumes only its fills", got)
			}
			if got, _ := r.IntentReserved("i1"); got != 0 {
				t.Fatal("terminal order reserves nothing", got)
			}
			if ids, _ := r.ActiveOrderIDs(); len(ids) != 0 {
				t.Fatal("active", ids)
			}
			row, err := r.Order("o1")
			if err != nil || row.State != ledger.OrderCanceled || row.ClientID != "c1" || row.Generation != 0 || !row.Fee.IsZero() {
				t.Fatalf("order %+v %v", row, err)
			}
			if err := r.SetOrderAttempt("o1", 3, "7"); err != nil {
				return err
			}
			if err := r.SetFillHighwater("o1", 4, dnum.NewFromInt(1), dnum.NewFromInt(40), "cumulative"); err != nil {
				return err
			}
			row, _ = r.Order("o1")
			if row.Attempt != 3 || row.Generation != 7 || row.Filled != 4 || !row.Cost.Equal(dnum.NewFromInt(40)) {
				t.Fatalf("order %+v", row)
			}
			if id, _ := r.FindVenueOrder("c1", ""); id != "o1" {
				t.Fatal("venue lookup", id)
			}
			_, err = r.FindVenueOrder("", "")
			noRows(t, err)
			if ids, _ := r.PlanOrderIDs("p1"); !reflect.DeepEqual(ids, []string{"o1"}) {
				t.Fatal("plan orders", ids)
			}
			if ids, _ := r.RecoveryOrderIDs("", 10); !reflect.DeepEqual(ids, []string{"o1"}) {
				t.Fatal("recovery orders", ids)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestRepositoryContractEventsPostingsCheckpoints(t *testing.T) {
	eachRepository(t, func(t *testing.T, s *store.Store) {
		err := s.Commit(context.Background(), func(tx *store.StoreTxn) error {
			r := tx.Repo
			if err := r.InsertOrderEvent("e1", "Kind", "{}", ""); err != nil {
				return err
			}
			if err := r.InsertOrderEvent("e1", "Kind", "{}", ""); err == nil {
				t.Fatal("duplicate event accepted")
			}
			if err := r.InsertOrderEvent("e1", "Kind", "{}", "o"); err == nil {
				t.Fatal("duplicate order event accepted")
			}
			if err := r.InsertOrderEvent("e-order", "Kind", "{}", "o"); err != nil {
				return err
			}
			if kind, body, err := r.Event("e-order"); err != nil || kind != "Kind" || body != "{}" {
				t.Fatal("order event not readable", kind, body, err)
			}
			if err := r.InsertPosting(store.PostingRow{EventID: "e1", Kind: "ExchangeFill", Strategy: "a", Lot: "l", Quantity: 3, Cash: dnum.NewFromInt(-30), AtMS: 9}); err != nil {
				return err
			}
			if at, _ := r.LotEntryAt("a", "l", true); at != 9 {
				t.Fatal("entry at", at)
			}
			if n, _ := r.LotEntrySteps("a", "l", true); n != 3 {
				t.Fatal("entry steps", n)
			}
			if n, _ := r.LotEntrySteps("a", "l", false); n != 0 {
				t.Fatal("sell steps", n)
			}
			ps, _ := r.EventPostings("e1")
			if len(ps) != 1 || !ps[0].Cash.Equal(dnum.NewFromInt(-30)) || ps[0].Quantity != 3 {
				t.Fatalf("postings %+v", ps)
			}
			if err := r.SetAccountCash(dnum.Zero); err != nil {
				return err
			}
			if err := r.StampEventCheckpoint("e1"); err != nil {
				return err
			}
			evs, _ := r.CommittedEvents(0, 10)
			if len(evs) != 1 || evs[0].ID != "e1" || evs[0].Checkpoint != 1 {
				t.Fatalf("events %+v", evs)
			}
			for _, name := range []string{"x/1", "x/2", "y/1"} {
				if err := r.PutStrategyCheckpoint("a", name, `{"n":"`+name+`"}`); err != nil {
					return err
				}
			}
			page, _ := r.StrategyCheckpointPage("a", "x/", "", 10)
			if len(page) != 2 || page[0].Name != "x/1" {
				t.Fatalf("page %+v", page)
			}
			page, _ = r.StrategyCheckpointPage("a", "x/", "x/1", 10)
			if len(page) != 1 || page[0].Name != "x/2" {
				t.Fatalf("page after %+v", page)
			}
			if err := r.PutProjection("p", 5); err != nil {
				return err
			}
			if v, _ := r.Projection("p"); v != 5 {
				t.Fatal("projection", v)
			}
			_, err := r.Projection("none")
			noRows(t, err)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestRepositoryContractLotsPositionsAndRollback(t *testing.T) {
	eachRepository(t, func(t *testing.T, s *store.Store) {
		ctx := context.Background()
		boom := errors.New("boom")
		err := s.Commit(ctx, func(tx *store.StoreTxn) error {
			if err := tx.Repo.PutLot("a", "z", 1, "{}"); err != nil {
				return err
			}
			if err := tx.Repo.PutLot("a", "y", 0, "{}"); err != nil {
				return err
			}
			if err := tx.Repo.PutActualPosition("I2", "p2"); err != nil {
				return err
			}
			if err := tx.Repo.PutActualPosition("I1", "p1"); err != nil {
				return err
			}
			return boom
		})
		if !errors.Is(err, boom) {
			t.Fatal(err)
		}
		err = s.Commit(ctx, func(tx *store.StoreTxn) error {
			if lots, _ := tx.Repo.ActiveLots(); len(lots) != 0 {
				t.Fatal("rolled back lot visible", lots)
			}
			_, err := tx.Repo.ActualPosition("I1")
			noRows(t, err)
			if err := tx.Repo.PutLot("a", "z", 1, "z"); err != nil {
				return err
			}
			if err := tx.Repo.PutLot("a", "b", 2, "b"); err != nil {
				return err
			}
			if err := tx.Repo.PutExternalPosition("I", 0, "e"); err != nil {
				return err
			}
			if n, _ := tx.Repo.CountExternalPositions(); n != 0 {
				t.Fatal("zero external counted")
			}
			if err := tx.Repo.PutActualPosition("I2", "p2"); err != nil {
				return err
			}
			if err := tx.Repo.PutActualPosition("I1", "p1"); err != nil {
				return err
			}
			lots, _ := tx.Repo.ActiveLots()
			if !reflect.DeepEqual(lots, []string{"b", "z"}) {
				t.Fatal("lot order", lots)
			}
			pos, _ := tx.Repo.ActualPositions()
			if !reflect.DeepEqual(pos, []string{"p1", "p2"}) {
				t.Fatal("position order", pos)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestRepositoryContractCanceledContext(t *testing.T) {
	eachRepository(t, func(t *testing.T, s *store.Store) {
		ctx, cancel := context.WithCancel(context.Background())
		err := s.Commit(ctx, func(tx *store.StoreTxn) error {
			cancel()
			if _, err := tx.Repo.AccountCheckpoint(); !errors.Is(err, context.Canceled) {
				t.Fatal("read ignored cancellation", err)
			}
			if err := tx.Repo.SetAccountFrozen(true); !errors.Is(err, context.Canceled) {
				t.Fatal("write ignored cancellation", err)
			}
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

// TestRepositoryContractPostingForUnknownEventFailsTheTransaction: the SQLite repository defers postings to the
// end of the transaction, so the contract is that the transaction fails (at the call or at its end), never that
// the error is immediate.
func TestRepositoryContractPostingForUnknownEventFailsTheTransaction(t *testing.T) {
	eachRepository(t, func(t *testing.T, s *store.Store) {
		err := s.Commit(context.Background(), func(tx *store.StoreTxn) error {
			return tx.Repo.InsertPosting(store.PostingRow{EventID: "missing", Kind: "x"})
		})
		if err == nil {
			t.Fatal("posting for unknown event committed")
		}
	})
}

// TestRepositoryContractReadsSeeEarlierWritesOfTheTransaction interleaves every deferred write with the reads
// that could observe it; both implementations must answer as if each write had run immediately, and a rolled
// back transaction must leave nothing behind.
func TestRepositoryContractReadsSeeEarlierWritesOfTheTransaction(t *testing.T) {
	eachRepository(t, func(t *testing.T, s *store.Store) {
		ctx := context.Background()
		boom := errors.New("boom")
		body := func(tx *store.StoreTxn, finish error) error {
			r := tx.Repo
			if err := r.InsertPlan("p", 1, "{}"); err != nil {
				return err
			}
			if err := r.EnsureIntent("i", "p", "def", "run"); err != nil {
				return err
			}
			if err := r.InsertPlanMembership("p", "i"); err != nil {
				return err
			}
			if err := r.InsertOrder("o1", "p", "{}", "c1", ledger.OrderPrepared); err != nil {
				return err
			}
			if err := r.InsertAllocation(store.AllocationRow{OrderID: "o1", ID: "al", IntentID: "i", Strategy: "a", Lot: "l", Steps: 5}); err != nil {
				return err
			}
			// order setters, then readers of the columns they touch
			if err := r.SetOrderState("o1", ledger.OrderAcknowledged); err != nil {
				return err
			}
			if ids, _ := r.OrderIDsByState(ledger.OrderAcknowledged); len(ids) != 1 {
				t.Fatal("state not visible to a state query", ids)
			}
			if err := r.SetOrderExchangeID("o1", "x1"); err != nil {
				return err
			}
			if id, err := r.FindVenueOrder("", "x1"); err != nil || id != "o1" {
				t.Fatal("exchange id not visible to a venue lookup", id, err)
			}
			if err := r.SetFillHighwater("o1", 2, dnum.NewFromInt(1), dnum.NewFromInt(20), "incremental"); err != nil {
				return err
			}
			if err := r.SetOrderAttempt("o1", 3, "7"); err != nil {
				return err
			}
			row, err := r.Order("o1")
			if err != nil || row.State != ledger.OrderAcknowledged || row.ExchangeID != "x1" || row.Filled != 2 || row.Attempt != 3 || row.Generation != 7 || !row.Cost.Equal(dnum.NewFromInt(20)) {
				t.Fatalf("order row %+v %v", row, err)
			}
			if mode, _ := r.OrderReportMode("o1"); mode != "incremental" {
				t.Fatal("report mode", mode)
			}
			if err := r.SetOrderState("missing", ledger.OrderFilled); err != nil {
				t.Fatal("setter of a missing order must be a no-op", err)
			}
			if err := r.AddAllocationFilled("o1", "al", 2); err != nil {
				return err
			}
			if n, _ := r.AllocationFilled("o1", "al"); n != 2 {
				t.Fatal("allocation filled", n)
			}
			if n, _ := r.IntentReserved("i"); n != 3 {
				t.Fatal("reserved must see the buffered order state and allocation", n)
			}
			// account cash and event checkpoints
			if err := r.InsertOrderEvent("ev1", "K", "{}", ""); err != nil {
				return err
			}
			if err := r.InsertOrderEvent("ev2", "K", "{}", ""); err != nil {
				return err
			}
			if err := r.SetAccountCash(dnum.NewFromInt(3)); err != nil {
				return err
			}
			if err := r.StampEventCheckpoint("ev1"); err != nil {
				return err
			}
			if err := r.SetAccountCash(dnum.NewFromInt(4)); err != nil {
				return err
			}
			if err := r.StampEventCheckpoint("ev2"); err != nil {
				return err
			}
			if cash, _ := r.AccountCash(); !cash.Equal(dnum.NewFromInt(4)) {
				t.Fatal("account cash", cash)
			}
			if events, _ := r.CommittedEvents(0, 10); len(events) != 2 || events[0].ID != "ev1" || events[0].Checkpoint != 1 || events[1].Checkpoint != 2 {
				t.Fatalf("stamped events %+v", events)
			}
			if acc, _ := r.AccountRow(); !acc.Cash.Equal(dnum.NewFromInt(4)) || acc.Checkpoint != 2 {
				t.Fatalf("account row %+v", acc)
			}
			// strategy rows
			if _, err := r.StrategyCash("a"); !errors.Is(err, sql.ErrNoRows) {
				t.Fatal("absent strategy", err)
			}
			if err := r.SetStrategyTotals("a", dnum.NewFromInt(9), dnum.NewFromInt(9)); err != nil {
				t.Fatal("totals of an absent strategy must be a no-op", err)
			}
			if err := r.PutStrategyCash("a", dnum.NewFromInt(5)); err != nil {
				return err
			}
			if err := r.SetStrategyTotals("a", dnum.NewFromInt(1), dnum.NewFromInt(2)); err != nil {
				return err
			}
			if cashes, _ := r.StrategyCashes(); len(cashes) != 1 || !cashes[0].Cash.Equal(dnum.NewFromInt(5)) {
				t.Fatalf("strategy cashes %+v", cashes)
			}
			if fee, fund, _ := r.StrategyTotals("a"); !fee.Equal(dnum.NewFromInt(1)) || !fund.Equal(dnum.NewFromInt(2)) {
				t.Fatal("strategy totals", fee, fund)
			}
			if err := r.EnsureStrategy("a", dnum.Zero); err != nil {
				return err
			}
			if cashes, _ := r.StrategyCashes(); len(cashes) != 1 || !cashes[0].Cash.Equal(dnum.NewFromInt(5)) {
				t.Fatalf("EnsureStrategy rewrote an existing strategy %+v", cashes)
			}
			// postings in call order, readable by event and by lot
			for i, ev := range []string{"ev1", "ev2", "ev1"} {
				if err := r.InsertPosting(store.PostingRow{EventID: ev, Kind: "ExchangeFill", Strategy: "a", Lot: "l", Quantity: int64(i + 1), AtMS: int64(10 + i)}); err != nil {
					return err
				}
			}
			if ps, _ := r.EventPostings("ev1"); len(ps) != 2 || ps[0].Quantity != 1 || ps[1].Quantity != 3 {
				t.Fatalf("postings of ev1 %+v", ps)
			}
			if n, _ := r.LotEntrySteps("a", "l", true); n != 6 {
				t.Fatal("lot entry steps", n)
			}
			// strategy checkpoints: later write wins, readable at once, visible to paging
			if err := r.PutStrategyCheckpoint("a", "n/1", `{"v":1}`); err != nil {
				return err
			}
			if err := r.PutStrategyCheckpoint("a", "n/1", `{"v":2}`); err != nil {
				return err
			}
			if err := r.PutStrategyCheckpoint("a", "n/2", `{"v":3}`); err != nil {
				return err
			}
			if p, err := r.StrategyCheckpoint("a", "n/1"); err != nil || p != `{"v":2}` {
				t.Fatal("checkpoint read", p, err)
			}
			if page, _ := r.StrategyCheckpointPage("a", "n/", "", 10); len(page) != 2 || page[0].Payload != `{"v":2}` {
				t.Fatalf("checkpoint page %+v", page)
			}
			return finish
		}
		if err := s.Commit(ctx, func(tx *store.StoreTxn) error { return body(tx, boom) }); !errors.Is(err, boom) {
			t.Fatal(err)
		}
		err := s.Commit(ctx, func(tx *store.StoreTxn) error {
			if acc, _ := tx.Repo.AccountRow(); !acc.Cash.IsZero() || acc.Checkpoint != 0 {
				t.Fatalf("rolled back account visible %+v", acc)
			}
			if _, err := tx.Repo.Order("o1"); !errors.Is(err, sql.ErrNoRows) {
				t.Fatal("rolled back order visible", err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Commit(ctx, func(tx *store.StoreTxn) error { return body(tx, nil) }); err != nil {
			t.Fatal(err)
		}
		// the committed state is what a fresh transaction (and, for SQLite, a fresh read snapshot) sees
		check := func(tx *store.StoreTxn) error {
			row, err := tx.Repo.Order("o1")
			if err != nil || row.State != ledger.OrderAcknowledged || row.Filled != 2 || row.ExchangeID != "x1" {
				t.Fatalf("committed order %+v %v", row, err)
			}
			if acc, _ := tx.Repo.AccountRow(); !acc.Cash.Equal(dnum.NewFromInt(4)) || acc.Checkpoint != 2 {
				t.Fatalf("committed account %+v", acc)
			}
			if fee, _, _ := tx.Repo.StrategyTotals("a"); !fee.Equal(dnum.NewFromInt(1)) {
				t.Fatal("committed totals", fee)
			}
			if ps, _ := tx.Repo.EventPostings("ev2"); len(ps) != 1 {
				t.Fatal("committed postings", ps)
			}
			if p, _ := tx.Repo.StrategyCheckpoint("a", "n/1"); p != `{"v":2}` {
				t.Fatal("committed checkpoint", p)
			}
			return nil
		}
		if err := s.ReadRecord(ctx, check); err != nil {
			t.Fatal(err)
		}
	})
}
