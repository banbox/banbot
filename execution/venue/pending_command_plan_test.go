package venue

import (
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The pure revision functions of applyPendingCommand: no account, store or adapter.

func TestAdmitPendingGateTable(t *testing.T) {
	create := pendingCreate("c", "a")
	staleMeta := create
	staleMeta.Metadata = &store.TimeSeriesMetadata{TimeFrame: "1m", CreatedMS: 1}
	lifted := staleMeta
	count := func(n uint64) *uint64 { return &n }
	lifted.RiskLifts = count(2)
	never, behind := staleMeta, staleMeta
	never.RiskLifts, behind.RiskLifts = count(0), count(1)
	edit := account.PendingCommand{ID: "e", Strategy: "a", Lot: "lot-a", Action: account.PendingCancelEntry}
	cases := []struct {
		name            string
		c               account.PendingCommand
		declared, ready bool
		now             int64
		code            string // typed rejection, "" for a plain error
		bad             bool
	}{
		{"ready and declared", create, true, true, 10, "", false},
		{"undeclared strategy", create, false, true, 10, "", true},
		{"unready new entry is a typed refusal", create, true, false, 10, account.RejectAccountNotReady, true},
		{"unready edit is a hard error", edit, true, false, 10, "", true},
		{"stale time-series create is a typed refusal", lifted, true, true, 10 * 60 * 1000, account.RejectStaleEntry, true},
		{"fresh time-series create", lifted, true, true, 1000, "", false},
		{"create counting no lift", never, true, true, 1000, account.RejectEntryBeforeUnfreeze, true},
		{"create without a count follows the readiness rule", staleMeta, true, true, 1000, "", false},
		{"create without a count still needs a ready account", staleMeta, true, false, 1000, account.RejectAccountNotReady, true},
		{"create built before the last unfreeze", behind, true, true, 1000, account.RejectEntryBeforeUnfreeze, true},
		{"create without time-series metadata is not ordered", create, true, true, 10, "", false},
	}
	for _, c := range cases {
		err := account.AdmitPendingGate(c.c, c.declared, c.ready, c.now, store.EntryGateStatus{Open: true}, 2)
		if (err != nil) != c.bad {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if code, _ := account.RejectionCode(err); code != c.code {
			t.Errorf("%s: code %q, want %q (%v)", c.name, code, c.code, err)
		}
	}
}

func TestCheckLotFree(t *testing.T) {
	c := pendingCreate("c", "a")
	if err := account.CheckLotFree(c, ledger.AccountSnapshot{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := account.CheckLotFree(c, ledger.AccountSnapshot{Lots: []ledger.VirtualLot{{Strategy: "a", ID: c.Lot}}}, nil); err == nil {
		t.Error("a lot with inventory was free")
	}
	if err := account.CheckLotFree(c, ledger.AccountSnapshot{}, &ledger.Plan{Targets: []ledger.ExecutableTarget{{Strategy: "a", Lot: c.Lot}}}); err == nil {
		t.Error("a lot with a target was free")
	}
	if err := account.CheckLotFree(c, ledger.AccountSnapshot{Lots: []ledger.VirtualLot{{Strategy: "b", ID: c.Lot}}}, &ledger.Plan{Targets: []ledger.ExecutableTarget{{Strategy: "b", Lot: c.Lot}}}); err != nil {
		t.Error("another strategy's lot blocked the create", err)
	}
}

func TestPlanPendingCreateIdentityAndOCO(t *testing.T) {
	c := pendingCreate("c", "a")
	c.Create.OCOGroup = "g"
	hash := [32]byte{1}
	d, err := account.PlanPendingCreate(c, hash, testIntent(ledger.Buy).Account, ledgerInstrument(), []ledger.PendingDefinition{{Order: ledger.PendingOrder{OCOSeq: 4}}})
	if err != nil || d.Order.OCOSeq != 5 || d.Order.Entry.State != ledger.PendingCondition || d.Order.Entry.ID == "" {
		t.Fatal(d, err)
	}
	again, _ := account.PlanPendingCreate(c, hash, testIntent(ledger.Buy).Account, ledgerInstrument(), nil)
	if again.Order.Entry.ID != d.Order.Entry.ID {
		t.Fatal("the entry identity must depend on the command hash only")
	}
	c.Create.QuantitySteps = 0
	if _, err := account.PlanPendingCreate(c, hash, testIntent(ledger.Buy).Account, ledgerInstrument(), nil); err == nil {
		t.Fatal("an empty entry was planned")
	}
}

func TestReviseEntryTable(t *testing.T) {
	base := func() *ledger.PendingDefinition {
		return &ledger.PendingDefinition{Instrument: ledgerInstrument(), Order: ledger.PendingOrder{Strategy: "a", Lot: "lot-a", Entry: ledger.EligibleIntent{Side: ledger.Buy, QuantitySteps: 10, State: ledger.PendingCondition, Conditions: ledger.IntentConditions{Limit: intentPrice("90")}}}}
	}
	hash := [32]byte{2}
	t.Run("cancel keeps the holding", func(t *testing.T) {
		d := base()
		account.ReviseEntry(d, account.PendingCommand{Action: account.PendingCancelEntry}, 4, hash)
		if !d.Order.Canceled || d.Order.Entry.State != ledger.Canceled || d.Order.Desired != 4 || d.Order.Entry.FilledSteps != 4 {
			t.Fatal(d.Order)
		}
	})
	t.Run("edit re-arms the entry", func(t *testing.T) {
		d := base()
		account.ReviseEntry(d, account.PendingCommand{Action: account.PendingEditLimit, Limit: intentPrice("91")}, 4, hash)
		if d.Order.Canceled || d.Order.Entry.State != ledger.PendingCondition || !d.Order.Entry.Conditions.Limit.Equal(intentPrice("91")) || d.Order.Entry.FilledSteps != 4 {
			t.Fatal(d.Order)
		}
	})
	t.Run("an edit of a fully held entry ends it", func(t *testing.T) {
		d := base()
		account.ReviseEntry(d, account.PendingCommand{Action: account.PendingEditLimit, Limit: intentPrice("91")}, 10, hash)
		if d.Order.Entry.State != ledger.Filled {
			t.Fatal(d.Order.Entry.State)
		}
	})
	t.Run("checks", func(t *testing.T) {
		d := base()
		if err := account.CheckEntryCommand(d, account.PendingCommand{Action: account.PendingEditLimit}); err != nil {
			t.Fatal(err)
		}
		d.Order.Entry.State = ledger.Filled
		if err := account.CheckEntryCommand(d, account.PendingCommand{Action: account.PendingEditLimit}); err == nil {
			t.Fatal("a filled entry was edited")
		}
		d.Order.Exit = &ledger.EligibleIntent{}
		if err := account.CheckEntryCommand(d, account.PendingCommand{Action: account.PendingCancelEntry}); err == nil {
			t.Fatal("an entry command after an exit was accepted")
		}
	})
}

func TestReviseExitTable(t *testing.T) {
	acct := testIntent(ledger.Buy).Account
	hash := [32]byte{3}
	base := func() *ledger.PendingDefinition {
		return &ledger.PendingDefinition{Instrument: ledgerInstrument(), Order: ledger.PendingOrder{Strategy: "a", Lot: "lot-a", Entry: ledger.EligibleIntent{Side: ledger.Buy, QuantitySteps: 10, State: ledger.Filled}}}
	}
	set := account.PendingCommand{Strategy: "a", Lot: "lot-a", Action: account.PendingSetExit, Exit: &account.PendingExitSpec{QuantitySteps: 4}}
	t.Run("set exit reduces part of the holding", func(t *testing.T) {
		d := base()
		account.ReviseExit(d, set, acct, 10, hash)
		o := d.Order
		if o.Exit == nil || o.Exit.Side != ledger.Sell || o.Exit.QuantitySteps != 4 || o.Desired != 6 || o.Exit.State != ledger.PendingCondition || !o.Canceled {
			t.Fatal(o.Exit, o)
		}
	})
	t.Run("zero quantity closes everything", func(t *testing.T) {
		d := base()
		c := set
		c.Exit = &account.PendingExitSpec{}
		account.ReviseExit(d, c, acct, -10, hash)
		if d.Order.Exit.QuantitySteps != 10 || d.Order.Desired != 0 {
			t.Fatal(d.Order.Exit, d.Order.Desired)
		}
	})
	t.Run("an exit on an empty lot disappears", func(t *testing.T) {
		d := base()
		account.ReviseExit(d, set, acct, 0, hash)
		if d.Order.Exit != nil || d.Order.Desired != 0 {
			t.Fatal(d.Order)
		}
	})
	t.Run("cancel exit keeps the holding", func(t *testing.T) {
		d := base()
		account.ReviseExit(d, set, acct, 10, hash)
		account.ReviseExit(d, account.PendingCommand{Action: account.PendingCancelExit}, acct, 8, hash)
		if d.Order.Exit.State != ledger.Canceled || d.Order.Desired != 8 {
			t.Fatal(d.Order.Exit, d.Order.Desired)
		}
	})
	t.Run("checks", func(t *testing.T) {
		o := &base().Order
		if err := account.CheckExitCommand(o, set); err != nil {
			t.Fatal(err)
		}
		if err := account.CheckExitCommand(o, account.PendingCommand{Action: account.PendingCancelExit}); err == nil {
			t.Fatal("cancel without an exit was accepted")
		}
		o.Exit = &ledger.EligibleIntent{State: ledger.PendingCondition}
		if err := account.CheckExitCommand(o, account.PendingCommand{Action: account.PendingEditExitLimit}); err == nil {
			t.Fatal("editing a market exit was accepted")
		}
	})
}

func TestPendingCommandCheckpointsCarryReceiptAndEvent(t *testing.T) {
	c := pendingCreate("c", "a")
	revised := ledger.PendingDefinition{Order: ledger.PendingOrder{Strategy: "a", Lot: c.Lot}}
	cp, err := account.PendingCommandCheckpoints(c, [32]byte{9}, 3, "plan-x", 77, revised, []store.StrategyCheckpoint{{Name: "order"}}, []store.StrategyCheckpoint{{Name: "extra"}})
	if err != nil || len(cp) != 4 || cp[0].Name != "pending-command:c" || cp[1].Name != "pending-revision:lot-a" || cp[2].Name != "order" || cp[3].Name != "extra" {
		t.Fatal(cp, err)
	}
	if len(cp[0].Events) != 1 || cp[0].Events[0].Kind != ledger.EntryIntent || cp[0].Events[0].AtMS != 77 || cp[0].Events[0].CommandID != "c" {
		t.Fatal(cp[0].Events)
	}
}
