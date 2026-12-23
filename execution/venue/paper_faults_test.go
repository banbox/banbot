package venue

import (
	"testing"

	"github.com/banbox/banbot/execution/ledger"
)

// Faults exist on the simulated venue only, and only once a caller asks for them.
func TestPaperFaultsAreOptInAndPaperOnly(t *testing.T) {
	paper, err := NewPaperAdapter(intentPrice("1000"), intentPrice("0"), intentPrice("0"))
	if err != nil {
		t.Fatal(err)
	}
	if paper.injected() != (PaperFaults{}) || paper.LosesStops() {
		t.Fatal("a new paper venue has faults")
	}
	var live ledger.ExecutionAdapter = &BanexgAdapter{}
	if _, ok := live.(interface{ InjectFaults(PaperFaults) }); ok {
		t.Fatal("the live adapter accepts injected faults")
	}
	if _, ok := live.(interface{ LosesStops() bool }); ok {
		t.Fatal("the live adapter can lose stops")
	}
	paper.InjectFaults(PaperFaults{RefuseExits: true})
	receipt, err := paper.Submit(t.Context(), ledger.OrderIntent{ID: "x", ReduceOnly: true}, "client")
	if err != nil || !receipt.Rejected {
		t.Fatalf("receipt %+v, err %v", receipt, err)
	}
}
