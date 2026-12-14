package account

import (
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

func TestObserveMaintenancePausesEntries(t *testing.T) {
	r, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	rs, err := r.Resolve("cn_future", &rule.Spec{Symbol: "rb2701", Scope: "XSGE", Asset: "future", Kind: rule.KindFuture, Product: "rb", Quote: "CNY", Settle: "CNY", Multiplier: 10, Tick: 1})
	if err != nil {
		t.Fatal(err)
	}
	inst, err := ledger.NewInstrument(ledger.InstrumentSpec{ID: "rb2701", Rules: rs, MoneyScale: 2})
	if err != nil {
		t.Fatal(err)
	}
	bound := func(id string) (ledger.Instrument, bool) { return inst, id == inst.ID }
	snap := ledger.AccountSnapshot{Base: "CNY", ActualPositions: []ledger.VirtualLot{{Instrument: inst, SignedSteps: 2}}}
	marks := map[string]dnum.Dec{inst.ID: dnum.NewFromInt(3000)}
	var state store.LossStopState
	const now = int64(1_000_000)
	// margin in use 7200 (2 lots x 3000 x 10 x 12%); equity above it: nothing
	if observeMaintenance(&state, snap, marks, dnum.NewFromInt(9000), bound, now) || state.PausedUntilMS != 0 {
		t.Fatal("a covered account must not pause")
	}
	// below it: paused with the reason, once; a later observation inside the pause does not rewrite the state
	if !observeMaintenance(&state, snap, marks, dnum.NewFromInt(7000), bound, now) || state.Reason != PauseMaintenanceMargin || state.PausedUntilMS != now+maintenancePauseMS {
		t.Fatalf("breach: %+v", state)
	}
	if observeMaintenance(&state, snap, marks, dnum.NewFromInt(7000), bound, now+1000) {
		t.Fatal("state rewritten inside the pause")
	}
	// the pause runs low: extended while the breach lasts
	if !observeMaintenance(&state, snap, marks, dnum.NewFromInt(7000), bound, now+maintenancePauseMS*3/4) || state.PausedUntilMS != now+maintenancePauseMS*7/4 {
		t.Fatalf("extension: %+v", state)
	}
	// a position without a rule set and an unmarked position make no decision
	if observeMaintenance(&state, snap, map[string]dnum.Dec{}, dnum.Zero, bound, now+10*maintenancePauseMS) {
		t.Fatal("an unvalued account was paused")
	}
}
