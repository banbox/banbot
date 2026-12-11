package ormo

import "testing"

// An option that expires worthless closes at a price of exactly 0: the loss is the whole premium, not the
// "price unset" fallback that returned the entry price and a profit of 0 before fees.
func TestCalcProfitOfAClosedExitAtZero(t *testing.T) {
	od := newFilledTestOrder() // 1 unit bought at 100
	od.Status = InOutStatusFullExit
	od.Exit = &ExOrder{Price: 0, Average: 0, Amount: 1, Filled: 1, Status: OdStatusClosed}
	if got := od.CalcProfit(0); got != -100 {
		t.Fatalf("profit of a position closed at 0 = %v, want -100", got)
	}
	// an exit that has not filled keeps the fallbacks: the entry price when nothing else is known
	open := newFilledTestOrder()
	open.Exit = &ExOrder{Amount: 1, Status: OdStatusInit}
	if got := open.CalcProfit(0); got != 0 {
		t.Fatalf("profit of an open position without a price = %v, want 0", got)
	}
}
