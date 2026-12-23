package orders

import "testing"

// Live order IDs are short, stable per journal, never reused (a dropped entry gives its command serial back, not
// its order ID) and exact as JSON numbers.
func TestHubFacadeOrderID(t *testing.T) {
	journal := &HubOrderJournal{Session: "0f9a", Serial: 7}
	first := hubFacadeOrderID(journal)
	journal.Serial-- // the dropped entry
	second := hubFacadeOrderID(journal)
	if second != first+1 || first/1_000_000 < 1000 || first/1_000_000 > 9999 || first%1_000_000 != 1 {
		t.Fatal(first, second)
	}
	other := &HubOrderJournal{Session: "77c1"}
	if hubFacadeOrderID(other)/1_000_000 == first/1_000_000 {
		t.Fatal("two sessions share a prefix")
	}
}
