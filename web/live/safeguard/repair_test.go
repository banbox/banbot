package safeguard

import "testing"

// A running repair is reported until every caller that started one has finished, per account.
func TestRunningRepair(t *testing.T) {
	h := &Safeguard{}
	unfreeze := h.repairing("a", "unfreeze")
	preview := h.repairing("a", "align")
	apply := h.repairing("a", "align")
	if got := h.runningRepair("a"); got != "align" {
		t.Fatal(got)
	}
	if got := h.runningRepair("b"); got != "" {
		t.Fatal(got)
	}
	preview()
	preview()
	if got := h.runningRepair("a"); got != "align" {
		t.Fatalf("a repeated release ended another repair: %q", got)
	}
	apply()
	if got := h.runningRepair("a"); got != "unfreeze" {
		t.Fatal(got)
	}
	unfreeze()
	if got := h.runningRepair("a"); got != "" {
		t.Fatal(got)
	}
}
