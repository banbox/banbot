package venue

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

func gateLotSteps(t *testing.T, b *account.SharedAccountBorrow, lot ledger.VirtualLotID) int64 {
	t.Helper()
	snapshot, err := b.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range snapshot.Lots {
		if l.ID == lot {
			return l.SignedSteps
		}
	}
	return 0
}

// A closed gate refuses a new entry with the typed code and stores nothing; exits and edits of an existing lot,
// and a plan that only reduces, still run; reopening admits entries again.
func TestEntryGateRefusesEntriesAndLetsExitsThrough(t *testing.T) {
	for _, memory := range []bool{true, false} {
		t.Run(map[bool]string{true: "memory", false: "sqlite"}[memory], func(t *testing.T) {
			b, _ := strategyService(t, memory)
			ctx := context.Background()
			svc := b.Service()
			// a position and a pending entry exist before the gate closes
			if err := b.RebalanceStrategy(strategyRequest("a", "open", 10, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "held", SignedSteps: 6}), 11); err != nil {
				t.Fatal(err)
			}
			if _, err := b.ApplyPendingCommand(ctx, pendingCreate("pre", "b"), 12); err != nil {
				t.Fatal(err)
			}
			gate, err := svc.SetEntryGate(ctx, true, "ops", "maintenance")
			if err != nil || gate.Open || len(gate.Reasons) != 1 || gate.Reasons[0].Code != store.GateOperator || gate.Reasons[0].By != "ops" {
				t.Fatalf("gate %+v err %v", gate, err)
			}
			// new entry: typed refusal, nothing stored
			_, err = b.ApplyPendingCommand(ctx, pendingCreate("new", "a"), 13)
			if code, ok := account.RejectionCode(err); !ok || code != account.RejectEntriesClosed {
				t.Fatalf("want entries_closed, got %v", err)
			}
			book, _ := b.PendingOrders(ctx)
			for _, d := range book {
				if d.Order.Strategy == "a" && d.Order.Lot == "lot-a" {
					t.Fatal("refused entry left a pending definition")
				}
			}
			// an edit/cancel of the existing pending entry is not an entry
			cancel := account.PendingCommand{ID: "cancel-pre", Strategy: "b", Lot: "lot-b", Action: account.PendingCancelEntry, ExpectedRevision: 1}
			if _, err := b.ApplyPendingCommand(ctx, cancel, 14); err != nil {
				t.Fatalf("cancel refused by the gate: %v", err)
			}
			// a target that adds to the held lot is held at the position; one that reduces executes
			if err := b.RebalanceStrategy(strategyRequest("a", "add", 20, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "held", SignedSteps: 9}), 21); err != nil {
				t.Fatal(err)
			}
			if got := gateLotSteps(t, b, "held"); got != 6 {
				t.Fatalf("closed gate let a lot grow to %d", got)
			}
			if err := b.RebalanceStrategy(strategyRequest("a", "flip", 30, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "held", SignedSteps: -3}), 31); err != nil {
				t.Fatal(err)
			}
			if got := gateLotSteps(t, b, "held"); got != 0 {
				t.Fatalf("flip must stop at flat, got %d", got)
			}
			// a brand-new lot cannot open
			if err := b.RebalanceStrategy(strategyRequest("a", "fresh", 40, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "fresh", SignedSteps: 5}), 41); err != nil {
				t.Fatal(err)
			}
			if got := gateLotSteps(t, b, "fresh"); got != 0 {
				t.Fatalf("closed gate opened a lot: %d", got)
			}
			// reopen: entries are admitted again
			if gate, err = svc.SetEntryGate(ctx, false, "ops", ""); err != nil || !gate.Open {
				t.Fatalf("reopen %+v %v", gate, err)
			}
			if _, err := b.ApplyPendingCommand(ctx, pendingCreate("new2", "a"), 50); err != nil {
				t.Fatalf("reopened gate refused an entry: %v", err)
			}
		})
	}
}

// The loss-stop pause is part of the same gate, with its own reason.
func TestEntryGateMergesLossStopAndHalt(t *testing.T) {
	op := store.EntryGateRecord{Closed: true, By: "ops", AtMS: 5}
	pause := store.LossStopStatus{PausedUntilMS: 100, TrippedAtMS: 50, Reason: store.GateMaintenanceMargin}
	got := store.MergeEntryGate(op, pause, store.OrderHalt{Halted: true, SinceMS: 60}, 70)
	if got.Open || len(got.Reasons) != 3 || got.Reasons[0].Code != "operator" || got.Reasons[1].Code != "maintenance_margin" || got.Reasons[1].UntilMS != 100 || got.Reasons[2].Code != "order_rate_halt" {
		t.Fatalf("%+v", got)
	}
	if got := store.MergeEntryGate(store.EntryGateRecord{}, pause, store.OrderHalt{}, 100); !got.Open || got.Reasons == nil {
		t.Fatalf("an expired pause must not close the gate: %+v", got)
	}
	if got := store.MergeEntryGate(store.EntryGateRecord{}, store.LossStopStatus{PausedUntilMS: 100}, store.OrderHalt{}, 10); got.Reasons[0].Code != "loss_stop" {
		t.Fatalf("%+v", got)
	}
}

// The closed gate is stored before it takes effect: a new owner over the same store starts closed.
func TestEntryGateSurvivesRestart(t *testing.T) {
	dir, leases := t.TempDir(), t.TempDir()
	open := func(start *bool) (*account.SharedAccount, func()) {
		registry := &account.AccountRegistry{}
		owner, err := registry.Acquire(testIntent(ledger.Buy).Account)
		if err != nil {
			t.Fatal(err)
		}
		adapter, err := NewPaperAdapter(intentPrice("1000"), intentPrice("0"), intentPrice("0"))
		if err != nil {
			t.Fatal(err)
		}
		svc, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{Adapter: adapter, AuthoritativeSnapshot: true, StorePath: filepath.Join(dir, "execution.db"), SenderLeaseDir: leases, EntryGate: start})
		if err != nil {
			t.Fatal(err)
		}
		return svc, func() { registry.Close(); svc.Close() }
	}
	svc, closeFn := open(nil)
	if _, err := svc.SetEntryGate(context.Background(), true, "ops", ""); err != nil {
		t.Fatal(err)
	}
	closeFn()
	svc, closeFn = open(nil)
	gate, err := svc.EntryGateStatus(context.Background())
	if err != nil || gate.Open || gate.Reasons[0].Code != store.GateOperator {
		t.Fatalf("restart lost the closed gate: %+v %v", gate, err)
	}
	closeFn()
	// the startup config key reopens it (true), and closes it again (false)
	yes, no := true, false
	svc, closeFn = open(&yes)
	if gate, err = svc.EntryGateStatus(context.Background()); err != nil || !gate.Open {
		t.Fatalf("entry_gate.allow_open=true did not reopen: %+v %v", gate, err)
	}
	closeFn()
	svc, closeFn = open(&no)
	defer closeFn()
	if gate, err = svc.EntryGateStatus(context.Background()); err != nil || gate.Open || gate.Reasons[0].By != "config" {
		t.Fatalf("entry_gate.allow_open=false did not close: %+v %v", gate, err)
	}
	if _, err := svc.SetEntryGate(context.Background(), false, "", ""); err == nil {
		t.Fatal("a change without an operator name was accepted")
	}
}

// BenchmarkEntryCommandGate is the per-entry-command decision of the owner: the gate read plus the admission
// check. Open must be memory reads only (0 allocs); closed builds the typed refusal.
func BenchmarkEntryCommandGate(b *testing.B) {
	for _, closed := range []bool{false, true} {
		name := map[bool]string{false: "open", true: "closed"}[closed]
		b.Run(name, func(b *testing.B) {
			borrow, _ := strategyService(b, true)
			ctx := context.Background()
			svc := borrow.Service()
			if closed {
				if _, err := svc.SetEntryGate(ctx, true, "ops", ""); err != nil {
					b.Fatal(err)
				}
			}
			create := pendingCreate("bench", "a")
			ex := svc.Executor
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				gate := store.EntryGateStatus{Open: true}
				if open, ok := ex.EntriesOpen(10); !ok || !open {
					gate, _ = ex.EntryGate(ctx, 10)
				}
				err := account.AdmitPendingGate(create, true, true, 10, gate, 0)
				if (err != nil) != closed {
					b.Fatal(err)
				}
			}
		})
	}
}

// gatedEvents lists the lots that heard an entries_closed rejection, with the command id of the event.
func gatedEvents(t *testing.T, b *account.SharedAccountBorrow) map[ledger.VirtualLotID][]string {
	t.Helper()
	events, err := b.Service().AccountStore.EventsAfter(context.Background(), 0, 10000)
	if err != nil {
		t.Fatal(err)
	}
	out := map[ledger.VirtualLotID][]string{}
	for _, e := range events {
		if e.Kind != "StrategyAccepted" {
			continue
		}
		var accepted store.StrategyAcceptedEvent
		if err := json.Unmarshal(e.Payload, &accepted); err != nil {
			t.Fatal(err)
		}
		if accepted.Rejected == account.RejectEntriesClosed {
			out[accepted.Lot] = append(out[accepted.Lot], accepted.CommandID)
		}
	}
	return out
}

// A target the closed gate holds back is reported to its strategy as the typed entries_closed rejection: a flip
// sells the held lot to flat (the exit leg fills) and reports the entry leg; an add reports the whole increase.
func TestEntryGateReportsClampedTargets(t *testing.T) {
	b, _ := strategyService(t, true)
	ctx := context.Background()
	if err := b.RebalanceStrategy(strategyRequest("a", "open", 10, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "held", SignedSteps: 6}), 11); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Service().SetEntryGate(ctx, true, "ops", ""); err != nil {
		t.Fatal(err)
	}
	prepared, err := b.PrepareStrategy(strategyRequest("a", "add", 20, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "held", SignedSteps: 9}))
	if err != nil || len(prepared.Gated) != 1 || prepared.Gated[0].Wanted != 9 || prepared.Gated[0].Held != 6 || prepared.Gated[0].Flip {
		t.Fatalf("add: %+v %v", prepared.Gated, err)
	}
	if got := gatedEvents(t, b)["held"]; len(got) != 1 || got[0] != "gated-add" {
		t.Fatalf("events after add: %v", got)
	}
	if err := b.RebalanceStrategy(strategyRequest("a", "flip", 30, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "held", SignedSteps: -3}), 31); err != nil {
		t.Fatal(err)
	}
	if got := gateLotSteps(t, b, "held"); got != 0 {
		t.Fatalf("the exit leg must fill to flat, got %d", got)
	}
	got := gatedEvents(t, b)["held"]
	if len(got) != 2 || got[1] != "gated-flip" {
		t.Fatalf("events after flip: %v", got)
	}
	// a reduction alone reports nothing
	if err := b.RebalanceStrategy(strategyRequest("a", "open2", 40, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "held", SignedSteps: 0}), 41); err != nil {
		t.Fatal(err)
	}
	if n := len(gatedEvents(t, b)["held"]); n != 2 {
		t.Fatalf("a plan that only reduces reported %d events", n)
	}
}

// An entry that was pending (not yet sent) when the gate closed ends with entries_closed at the next tick; the
// lot is cancelled, so reopening does not revive it.
func TestEntryGateEndsPendingEntriesAtTheTick(t *testing.T) {
	b, _ := strategyService(t, true)
	ctx := context.Background()
	if _, err := b.ApplyPendingCommand(ctx, pendingCreate("pre", "b"), 12); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Service().SetEntryGate(ctx, true, "ops", ""); err != nil {
		t.Fatal(err)
	}
	// the limit now crosses the market: the entry would be sent at the next tick (an edit is not an entry)
	edit := account.PendingCommand{ID: "edit", Strategy: "b", Lot: "lot-b", ExpectedRevision: 1, Action: account.PendingEditLimit, Limit: intentPrice("100")}
	if _, err := b.ApplyPendingCommand(ctx, edit, 15); err != nil {
		t.Fatalf("edit refused by the gate: %v", err)
	}
	if err := b.AdvancePendingExecution(ctx, 20); err != nil {
		t.Fatal(err)
	}
	if got := gatedEvents(t, b)["lot-b"]; len(got) != 1 {
		t.Fatalf("the pending entry must hear entries_closed once: %v", got)
	}
	book, _ := b.PendingOrders(ctx)
	if len(book) != 1 || !book[0].Order.Canceled {
		t.Fatalf("the pending entry stays live: %+v", book)
	}
	if err := b.AdvancePendingExecution(ctx, 21); err != nil {
		t.Fatal(err)
	}
	if got := gatedEvents(t, b)["lot-b"]; len(got) != 1 {
		t.Fatalf("a second tick repeated the report: %v", got)
	}
}
