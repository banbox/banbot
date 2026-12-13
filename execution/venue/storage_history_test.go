package venue

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

func TestMemoryHistoryBoundsInactiveRecordsAndReadsOldFacts(t *testing.T) {
	ctx := context.Background()
	s, err := store.NewMemoryStoreWithHistory(testIntent(ledger.Buy).Account, filepath.Join(t.TempDir(), "history.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var hotAt100 int
	for n := 0; n < 1000; n++ {
		id := fmt.Sprintf("history-%04d", n)
		err := s.Commit(ctx, func(tx *store.StoreTxn) error {
			planBody, _ := ledger.Payload(ledger.Plan{ID: id, Sequence: int64(n), DecisionMS: 10, ExpiresMS: 1000})
			if err := tx.Repo.InsertPlan(id, int64(n), planBody); err != nil {
				return err
			}
			orderBody, _ := ledger.Payload(ledger.OrderIntent{ID: id, PlanID: id, Instrument: ledgerInstrument(), Side: ledger.Buy, Steps: 1})
			if err := tx.Repo.InsertOrder(id, id, orderBody, "client-"+id, ledger.OrderFilled); err != nil {
				return err
			}
			lotBody, _ := ledger.Payload(ledger.VirtualLot{Strategy: "a", ID: ledger.VirtualLotID(id), Instrument: ledgerInstrument()})
			if err := tx.Repo.PutLot("a", ledger.VirtualLotID(id), 0, lotBody); err != nil {
				return err
			}
			if err := tx.Repo.InsertOrderEvent(id, "Audit", fmt.Sprintf(`{"n":%d}`, n), ""); err != nil {
				return err
			}
			if err := s.Ledger(tx, ledger.LedgerEntry{EventID: id, Kind: "Audit", AtMS: int64(n), CashDelta: intentPrice("0")}); err != nil {
				return err
			}
			return s.CommitAccountEvent(tx, id, intentPrice("0"), nil)
		})
		if err != nil {
			t.Fatal(n, err)
		}
		if n == 99 {
			stats, _ := s.MemoryHistoryStats(ctx)
			hotAt100 = stats.HotRecords
		}
	}
	stats, err := s.MemoryHistoryStats(ctx)
	if err != nil || stats.HotRecords != hotAt100 || stats.HotRecords > 3 || stats.ColdRecords < 5000 {
		t.Fatalf("inactive history accumulated in memory: %+v at100=%d err=%v", stats, hotAt100, err)
	}
	for _, id := range []string{"history-0000", "history-0099", "history-0999"} {
		order, err := s.Order(ctx, id)
		if err != nil || order.Intent.ID != id || order.State != ledger.OrderFilled || order.ClientID != "client-"+id {
			t.Fatalf("cold order lost: %+v %v", order, err)
		}
	}
	page, err := s.EventsAfter(ctx, 0, 3)
	if err != nil || len(page) != 3 || page[0].ID != "history-0000" || len(page[0].Ledger) != 1 || page[2].Checkpoint != 3 {
		t.Fatalf("lagging projection cannot read cold history: %+v %v", page, err)
	}
	err = s.Commit(ctx, func(tx *store.StoreTxn) error {
		fresh, err := s.RecordEvent(tx, "history-0000", "Audit", `{"n":0}`)
		if fresh {
			t.Fatal("cold event applied twice")
		}
		return err
	})
	if err != nil {
		t.Fatal("old exact duplicate rejected", err)
	}
	if err := s.Commit(ctx, func(tx *store.StoreTxn) error {
		_, err := s.RecordEvent(tx, "history-0000", "Audit", `{"n":1}`)
		return err
	}); err == nil {
		t.Fatal("cold identity accepted different content")
	}
	if s.Db != nil || s.ReleaseLease != nil || s.Durability() != store.MemoryOnly {
		t.Fatal("cold output became a real execution store/sender")
	}
}

func TestMemoryHistoryWriteFailureRollsBackHotAndColdState(t *testing.T) {
	s, err := store.NewMemoryStoreWithHistory(testIntent(ledger.Buy).Account, filepath.Join(t.TempDir(), "history.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	fundStrategies(t, s)
	before, _ := s.Snapshot(ctx)
	version := s.Memory.Version
	if _, err := s.Memory.History.Db.Exec(`CREATE TRIGGER reject_event BEFORE INSERT ON history_record WHEN NEW.id='history-failure' BEGIN SELECT RAISE(ABORT,'archive failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ApplyCashEvent(ctx, ledger.CashEvent{ID: "history-failure", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Strategy: "a", Amount: intentPrice("-10")}, {Strategy: "b", Amount: intentPrice("10")}}}); err == nil {
		t.Fatal("failed archive silently committed")
	}
	after, err := s.Snapshot(ctx)
	a, _ := ledger.Payload(before)
	b, _ := ledger.Payload(after)
	if err != nil || a != b || s.Memory.Version != version {
		// Neither the failed commit nor the Snapshot read advances the version.
		t.Fatalf("failed archive changed domain state: before=%s after=%s version=%d err=%v", a, b, s.Memory.Version, err)
	}
	var count int
	if err := s.Memory.History.Db.QueryRow("SELECT COUNT(*) FROM history_record WHERE id='history-failure'").Scan(&count); err != nil || count != 0 {
		t.Fatal("failed cold transaction partially published", count, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.EventsAfter(canceled, 0, 3); !errors.Is(err, context.Canceled) {
		t.Fatal("cold read ignored cancellation", err)
	}
}

func TestMemoryHistoryNeverOverwritesExistingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.sqlite")
	s, err := store.NewMemoryStoreWithHistory(testIntent(ledger.Buy).Account, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := store.NewMemoryStoreWithHistory(testIntent(ledger.Buy).Account, path); err == nil {
		t.Fatal("existing history overwritten")
	}
}

func TestMemoryHistoryBoundsStrategyRevisions(t *testing.T) {
	t.Run("MemoryHistory", func(t *testing.T) {
		borrow, venue := strategyService(t, true)
		ctx := context.Background()
		var hotAt80 int
		first := strategyRequest("a", "revision-000", 10, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "rolling", SignedSteps: 0})
		for n := 0; n < 160; n++ {
			request := strategyRequest("a", fmt.Sprintf("revision-%03d", n), int64(10+n*2), account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "rolling", SignedSteps: int64(n % 2)})
			if err := borrow.RebalanceStrategy(request, request.DecisionMS+1); err != nil {
				t.Fatal(n, err)
			}
			if n == 79 {
				stats, err := borrow.Service().AccountStore.MemoryHistoryStats(ctx)
				if err != nil {
					t.Fatal(err)
				}
				hotAt80 = stats.HotRecords
			}
		}
		stats, err := borrow.Service().AccountStore.MemoryHistoryStats(ctx)
		if err != nil || stats.HotRecords != hotAt80 {
			t.Fatalf("strategy revisions accumulated in memory: %+v at80=%d err=%v", stats, hotAt80, err)
		}
		fills := venue.Metrics().Fills
		if err := borrow.RebalanceStrategy(first, 400); err != nil {
			t.Fatal("cold revision replay failed", err)
		}
		if venue.Metrics().Fills != fills {
			t.Fatal("old strategy revision executed twice")
		}
		first.Requests[0].Targets[0].SignedSteps = 2
		if _, err := borrow.PrepareStrategy(first); err == nil {
			t.Fatal("cold revision accepted different targets")
		}
	})
}
