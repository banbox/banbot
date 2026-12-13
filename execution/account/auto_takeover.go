package account

import (
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

func takeoverSnapshotMatches(local ledger.AccountSnapshot, cash dnum.Dec, positions map[string]int64) bool {
	if !local.AccountSettledCash.Equal(cash) {
		return false
	}
	seen := make(map[string]bool)
	for _, actual := range local.ActualPositions {
		if positions[actual.Instrument.ID] != actual.SignedSteps {
			return false
		}
		seen[actual.Instrument.ID] = true
	}
	for instrument, quantity := range positions {
		if quantity != 0 && !seen[instrument] {
			return false
		}
	}
	return true
}
