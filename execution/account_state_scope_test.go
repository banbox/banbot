package execution

import (
	"testing"
	"time"
)

// Quote bookkeeping belongs to its SharedAccount, not to a package table.
func TestPendingQuoteStateIsPerAccount(t *testing.T) {
	a, b := &SharedAccount{}, &SharedAccount{}
	a.pendingQuoteState().recordMark("x", VisibleQuote{Bid: intentPrice("1"), Ask: intentPrice("3"), ReceivedMS: 10}, 10)
	if _, ok := a.pendingQuoteState().lastMark("x", 10); !ok {
		t.Fatal("mark not kept on its account")
	}
	if _, ok := b.pendingQuoteState().lastMark("x", 10); ok {
		t.Fatal("mark leaked to another account")
	}
}

func TestExecutionTimingDefaultsAndAdapterBinding(t *testing.T) {
	d := ExecutionTiming{}.withDefaults()
	if d.ReportTick != 5*time.Second || d.ReconcileInterval != 30*time.Second || d.ReconcileRacePause != 500*time.Millisecond {
		t.Fatalf("defaults %+v", d)
	}
	if got := (ExecutionTiming{ReportTick: time.Millisecond}).withDefaults(); got.ReportTick != time.Millisecond {
		t.Fatal("explicit value overridden")
	}
	var nilPaper *PaperAdapter
	if adapterBound(nil) || adapterBound(nilPaper) || adapterBound(&BanexgAdapter{}) == false {
		t.Fatal("adapter binding validation")
	}
}
