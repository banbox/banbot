package execution

import (
	"testing"
)

// The pure revision functions of applyPendingCommand: no account, store or adapter.

func TestAdmitPendingGateTable(t *testing.T) {
	create := pendingCreate("c", "a")
	staleMeta := create
	staleMeta.Metadata = &TimeSeriesMetadata{TimeFrame: "1m", CreatedMS: 1}
	edit := PendingCommand{ID: "e", Strategy: "a", Lot: "lot-a", Action: PendingCancelEntry}
	cases := []struct {
		name            string
		c               PendingCommand
		declared, ready bool
		now             int64
		code            string // typed rejection, "" for a plain error
		bad             bool
	}{
		{"ready and declared", create, true, true, 10, "", false},
		{"undeclared strategy", create, false, true, 10, "", true},
		{"unready new entry is a typed refusal", create, true, false, 10, RejectAccountNotReady, true},
		{"unready edit is a hard error", edit, true, false, 10, "", true},
		{"stale time-series create is a typed refusal", staleMeta, true, true, 10 * 60 * 1000, RejectStaleEntry, true},
		{"fresh time-series create", staleMeta, true, true, 1000, "", false},
	}
	for _, c := range cases {
		err := admitPendingGate(c.c, c.declared, c.ready, c.now)
		if (err != nil) != c.bad {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if code, _ := RejectionCode(err); code != c.code {
			t.Errorf("%s: code %q, want %q (%v)", c.name, code, c.code, err)
		}
	}
}

func TestCheckLotFree(t *testing.T) {
	c := pendingCreate("c", "a")
	if err := checkLotFree(c, AccountSnapshot{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := checkLotFree(c, AccountSnapshot{Lots: []VirtualLot{{Strategy: "a", ID: c.Lot}}}, nil); err == nil {
		t.Error("a lot with inventory was free")
	}
	if err := checkLotFree(c, AccountSnapshot{}, &Plan{Targets: []ExecutableTarget{{Strategy: "a", Lot: c.Lot}}}); err == nil {
		t.Error("a lot with a target was free")
	}
	if err := checkLotFree(c, AccountSnapshot{Lots: []VirtualLot{{Strategy: "b", ID: c.Lot}}}, &Plan{Targets: []ExecutableTarget{{Strategy: "b", Lot: c.Lot}}}); err != nil {
		t.Error("another strategy's lot blocked the create", err)
	}
}

func TestPlanPendingCreateIdentityAndOCO(t *testing.T) {
	c := pendingCreate("c", "a")
	c.Create.OCOGroup = "g"
	hash := [32]byte{1}
	d, err := planPendingCreate(c, hash, testIntent(Buy).Account, ledgerInstrument(), []PendingDefinition{{Order: PendingOrder{OCOSeq: 4}}})
	if err != nil || d.Order.OCOSeq != 5 || d.Order.Entry.State != PendingCondition || d.Order.Entry.ID == "" {
		t.Fatal(d, err)
	}
	again, _ := planPendingCreate(c, hash, testIntent(Buy).Account, ledgerInstrument(), nil)
	if again.Order.Entry.ID != d.Order.Entry.ID {
		t.Fatal("the entry identity must depend on the command hash only")
	}
	c.Create.QuantitySteps = 0
	if _, err := planPendingCreate(c, hash, testIntent(Buy).Account, ledgerInstrument(), nil); err == nil {
		t.Fatal("an empty entry was planned")
	}
}

func TestReviseEntryTable(t *testing.T) {
	base := func() *PendingDefinition {
		return &PendingDefinition{Instrument: ledgerInstrument(), Order: PendingOrder{Strategy: "a", Lot: "lot-a", Entry: EligibleIntent{Side: Buy, QuantitySteps: 10, State: PendingCondition, Conditions: IntentConditions{Limit: intentPrice("90")}}}}
	}
	hash := [32]byte{2}
	t.Run("cancel keeps the holding", func(t *testing.T) {
		d := base()
		reviseEntry(d, PendingCommand{Action: PendingCancelEntry}, 4, hash)
		if !d.Order.Canceled || d.Order.Entry.State != Canceled || d.Order.Desired != 4 || d.Order.Entry.FilledSteps != 4 {
			t.Fatal(d.Order)
		}
	})
	t.Run("edit re-arms the entry", func(t *testing.T) {
		d := base()
		reviseEntry(d, PendingCommand{Action: PendingEditLimit, Limit: intentPrice("91")}, 4, hash)
		if d.Order.Canceled || d.Order.Entry.State != PendingCondition || !d.Order.Entry.Conditions.Limit.Equal(intentPrice("91")) || d.Order.Entry.FilledSteps != 4 {
			t.Fatal(d.Order)
		}
	})
	t.Run("an edit of a fully held entry ends it", func(t *testing.T) {
		d := base()
		reviseEntry(d, PendingCommand{Action: PendingEditLimit, Limit: intentPrice("91")}, 10, hash)
		if d.Order.Entry.State != Filled {
			t.Fatal(d.Order.Entry.State)
		}
	})
	t.Run("checks", func(t *testing.T) {
		d := base()
		if err := checkEntryCommand(d, PendingCommand{Action: PendingEditLimit}); err != nil {
			t.Fatal(err)
		}
		d.Order.Entry.State = Filled
		if err := checkEntryCommand(d, PendingCommand{Action: PendingEditLimit}); err == nil {
			t.Fatal("a filled entry was edited")
		}
		d.Order.Exit = &EligibleIntent{}
		if err := checkEntryCommand(d, PendingCommand{Action: PendingCancelEntry}); err == nil {
			t.Fatal("an entry command after an exit was accepted")
		}
	})
}

func TestReviseExitTable(t *testing.T) {
	acct := testIntent(Buy).Account
	hash := [32]byte{3}
	base := func() *PendingDefinition {
		return &PendingDefinition{Instrument: ledgerInstrument(), Order: PendingOrder{Strategy: "a", Lot: "lot-a", Entry: EligibleIntent{Side: Buy, QuantitySteps: 10, State: Filled}}}
	}
	set := PendingCommand{Strategy: "a", Lot: "lot-a", Action: PendingSetExit, Exit: &PendingExitSpec{QuantitySteps: 4}}
	t.Run("set exit reduces part of the holding", func(t *testing.T) {
		d := base()
		reviseExit(d, set, acct, 10, hash)
		o := d.Order
		if o.Exit == nil || o.Exit.Side != Sell || o.Exit.QuantitySteps != 4 || o.Desired != 6 || o.Exit.State != PendingCondition || !o.Canceled {
			t.Fatal(o.Exit, o)
		}
	})
	t.Run("zero quantity closes everything", func(t *testing.T) {
		d := base()
		c := set
		c.Exit = &PendingExitSpec{}
		reviseExit(d, c, acct, -10, hash)
		if d.Order.Exit.QuantitySteps != 10 || d.Order.Desired != 0 {
			t.Fatal(d.Order.Exit, d.Order.Desired)
		}
	})
	t.Run("an exit on an empty lot disappears", func(t *testing.T) {
		d := base()
		reviseExit(d, set, acct, 0, hash)
		if d.Order.Exit != nil || d.Order.Desired != 0 {
			t.Fatal(d.Order)
		}
	})
	t.Run("cancel exit keeps the holding", func(t *testing.T) {
		d := base()
		reviseExit(d, set, acct, 10, hash)
		reviseExit(d, PendingCommand{Action: PendingCancelExit}, acct, 8, hash)
		if d.Order.Exit.State != Canceled || d.Order.Desired != 8 {
			t.Fatal(d.Order.Exit, d.Order.Desired)
		}
	})
	t.Run("checks", func(t *testing.T) {
		o := &base().Order
		if err := checkExitCommand(o, set); err != nil {
			t.Fatal(err)
		}
		if err := checkExitCommand(o, PendingCommand{Action: PendingCancelExit}); err == nil {
			t.Fatal("cancel without an exit was accepted")
		}
		o.Exit = &EligibleIntent{State: PendingCondition}
		if err := checkExitCommand(o, PendingCommand{Action: PendingEditExitLimit}); err == nil {
			t.Fatal("editing a market exit was accepted")
		}
	})
}

func TestPendingCommandCheckpointsCarryReceiptAndEvent(t *testing.T) {
	c := pendingCreate("c", "a")
	revised := PendingDefinition{Order: PendingOrder{Strategy: "a", Lot: c.Lot}}
	cp, err := pendingCommandCheckpoints(c, [32]byte{9}, 3, "plan-x", 77, revised, []StrategyCheckpoint{{Name: "order"}}, []StrategyCheckpoint{{Name: "extra"}})
	if err != nil || len(cp) != 4 || cp[0].Name != "pending-command:c" || cp[1].Name != "pending-revision:lot-a" || cp[2].Name != "order" || cp[3].Name != "extra" {
		t.Fatal(cp, err)
	}
	if len(cp[0].Events) != 1 || cp[0].Events[0].Kind != EntryIntent || cp[0].Events[0].AtMS != 77 || cp[0].Events[0].CommandID != "c" {
		t.Fatal(cp[0].Events)
	}
}
