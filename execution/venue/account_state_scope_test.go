package venue

import (
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

// Quote bookkeeping belongs to its SharedAccount, not to a package table.
func TestPendingQuoteStateIsPerAccount(t *testing.T) {
	a, b := &account.SharedAccount{}, &account.SharedAccount{}
	a.PendingQuoteState().RecordMark("x", ledger.VisibleQuote{Bid: intentPrice("1"), Ask: intentPrice("3"), ReceivedMS: 10}, 10)
	if _, ok := a.PendingQuoteState().LastMark("x", 10); !ok {
		t.Fatal("mark not kept on its account")
	}
	if _, ok := b.PendingQuoteState().LastMark("x", 10); ok {
		t.Fatal("mark leaked to another account")
	}
}

func TestExecutionTimingDefaultsAndAdapterBinding(t *testing.T) {
	d := account.ExecutionTiming{}.WithDefaults()
	if d.ReportTick != 5*time.Second || d.ReconcileInterval != 30*time.Second || d.ReconcileRacePause != 500*time.Millisecond {
		t.Fatalf("defaults %+v", d)
	}
	if got := (account.ExecutionTiming{ReportTick: time.Millisecond}).WithDefaults(); got.ReportTick != time.Millisecond {
		t.Fatal("explicit value overridden")
	}
	var nilPaper *PaperAdapter
	if account.AdapterBound(nil) || account.AdapterBound(nilPaper) || account.AdapterBound(&BanexgAdapter{}) == false {
		t.Fatal("adapter binding validation")
	}
}
