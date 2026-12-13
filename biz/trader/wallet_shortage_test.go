package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// Entries the account ledger cannot fund are recorded on the wallet: one opened below the requested size
// (funds above min_open_rate of the need) and one cancelled for lack of funds. The rejected order carries the
// typed code and is counted by the manager.
func TestWalletRecordsFundShortage(t *testing.T) {
	ins := ledgerInsForTest(1, "SHORT/USDT:USDT", orm.KindPerp)
	rig := newLedgerRigForTest(t, &config.Config{WalletAmounts: map[string]float64{"USDT": 100}}, ins)
	wallets := rig.wallets
	if wallets.FundShortage() != nil {
		t.Fatal("a fresh wallet reports shortages")
	}
	// 150 of 100 available: above min_open_rate, so the entry is reduced; the next one finds no free funds.
	reduced := rig.Open(t, ins, 10, &strat.EnterReq{Tag: "reduced", Amount: 15})
	if reduced.Status != ormo.InOutStatusFullEnter || reduced.Enter.Filled != 10 || reduced.Enter.Amount != 10 || reduced.Reject() != "" {
		t.Fatalf("reduced entry: status=%d filled=%v amount=%v reject=%q, want 10 filled", reduced.Status, reduced.Enter.Filled, reduced.Enter.Amount, reduced.Reject())
	}
	if free, ok := wallets.Ledger().FreeFunds(); !ok || math.Abs(free) > 1e-9 {
		t.Fatalf("free funds after the reduced entry = %v (known %v), want 0", free, ok)
	}
	rejected := rig.Open(t, ins, 10, &strat.EnterReq{Tag: "rejected", Amount: 15})
	if rejected.Status < ormo.InOutStatusFullExit || rejected.Enter.Filled != 0 || rejected.Reject() != ledger.RejectInsufficientFunds {
		t.Fatalf("entry without funds: status=%d filled=%v reject=%q", rejected.Status, rejected.Enter.Filled, rejected.Reject())
	}
	if counts := rig.mgr.RejectCounts(); len(counts) != 1 || counts[ins.Symbol+" "+ledger.RejectInsufficientFunds] != 1 {
		t.Fatalf("reject counts = %v", counts)
	}
	if pos := wallets.Ledger().Exposure(ins.ID); pos.Long != 10 {
		t.Fatalf("ledger position = %v, want the 10 of the reduced entry", pos.Long)
	}

	got := wallets.FundShortage()
	if got == nil || got.EntryReduced != 1 || got.EntryRejects != 1 || len(got.Events) != 2 {
		t.Fatalf("shortage = %+v", got)
	}
	if ev := got.Events[0]; ev.Kind != account.FundShortEntryReduced || ev.Order != reduced.Key() || ev.Coin != "USDT" || ev.Required != 150 || ev.Available != 100 {
		t.Fatalf("reduced event = %+v", ev)
	}
	if ev := got.Events[1]; ev.Kind != account.FundShortEntryReject || ev.Order != rejected.Key() || ev.Coin != "USDT" || ev.Required != 150 || math.Abs(ev.Available) > 1e-9 {
		t.Fatalf("reject event = %+v", ev)
	}
}
