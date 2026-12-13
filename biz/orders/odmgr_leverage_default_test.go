package orders

import (
	"testing"
)

func TestAccountLeverageOmittedDefaultsToOne(t *testing.T) {
	mgr := &SimBroker{}
	if got := mgr.accountLeverage(); got != 1 {
		t.Fatalf("omitted leverage = %v, want 1 to avoid infinite margin", got)
	}
	mgr.RuntimeCfg.accountLeverage = 3
	if got := mgr.accountLeverage(); got != 3 {
		t.Fatalf("explicit leverage changed: %v", got)
	}
}
