package ledger

import (
	"fmt"
	"strings"
)

// AccountKey identifies a venue session/account/settlement boundary, never a
// Runtime. VenueSessionIdentity must be a stable, non-secret environment ID.
type AccountKey struct {
	VenueSessionIdentity string
	Account              string
	SettlementDomain     string
}

func (k AccountKey) Validate() error {
	for _, value := range []string{k.VenueSessionIdentity, k.Account, k.SettlementDomain} {
		if value == "" || strings.TrimSpace(value) != value {
			return fmt.Errorf("execution: account identity requires three non-empty canonical fields")
		}
	}
	return nil
}
