package marketstate

import "testing"

func TestPairCopiedStateDeleteRefreshesLastBarMs(t *testing.T) {
	state := NewPairCopiedState()
	state.SetPairMsAt(100, int32(1), 100, 60)
	state.SetPairMsAt(200, 2, 200, 60)

	state.DelPairCopieds(1)
	if got := state.LastBarMs(); got != 200 {
		t.Fatalf("last bar ms after deleting non-maximum = %d, want 200", got)
	}

	state.DelPairCopieds(2)
	if got := state.LastBarMs(); got != 0 {
		t.Fatalf("last bar ms after deleting maximum = %d, want 0", got)
	}
}
