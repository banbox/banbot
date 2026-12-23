package signal

import (
	"errors"
	"testing"
)

// The runner refuses rule settings it would not enforce.
func TestActivationUnsupportedSettingsAreRefused(t *testing.T) {
	if err := (Activation{Pairs: []string{"BTC/USDT"}, Carrier: "s", MaxCost: 1}).Unsupported(); err != nil {
		t.Fatal(err)
	}
	for name, a := range map[string]Activation{
		"params": {Params: map[string]any{"a": 1}}, "tick": {TickMS: 1000}, "order": {OrderEvents: []string{OrderExitFill}},
		"dry run": {DryRun: true}, "expiry": {ExpiresMS: 1}, "limits": {Limits: Limits{Once: true}},
		"filter": {OrderFilter: &OrderFilter{}}, "positions": {Pairs: []string{PairsPositions}},
	} {
		if err := a.Unsupported(); !errors.Is(err, ErrNotSupported) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
