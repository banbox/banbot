package portfolio

import "testing"

func TestProfitFactorHasNoValueWithoutLoss(t *testing.T) {
	for _, win := range []float64{0, 0.155} {
		if got := ratioToLoss(win, 0); got != nil {
			t.Fatalf("ratioToLoss(%v, 0) = %v, want none", win, *got)
		}
	}
	if got := ratioToLoss(9, -5); got == nil || *got != 1.8 {
		t.Fatalf("ratioToLoss(9, -5) = %v", got)
	}
}
