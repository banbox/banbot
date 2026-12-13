package research

import "testing"

func TestSlippageBounds(t *testing.T) {
	low, high := slippageBounds(100, 110, 10, true)
	if low != 100 || high != 110*1.001 {
		t.Fatalf("adverse high: %v %v", low, high)
	}
	low, high = slippageBounds(100, 110, 10, false)
	if low != 100*0.999 || high != 110 {
		t.Fatalf("adverse low: %v %v", low, high)
	}
}

func TestAcceptedEntriesKeepsEarliest(t *testing.T) {
	ev := func(at int64, status string) signalEvent {
		return signalEvent{Kind: "signal", Action: "entry", Status: status, At: at, Symbol: "S", OrderIDs: []string{"o1"}}
	}
	got := acceptedEntries([]signalEvent{ev(30, "accepted"), ev(10, "accepted"), ev(5, "rejected")})
	if len(got) != 1 || got[signalKey(ev(0, ""), "o1")] != 10 {
		t.Fatalf("got %v", got)
	}
}
