package cmdkit

import (
	"fmt"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/internal/startfail"
)

// RT6-004: the capital refusal made inside a Hub keeps its class and reason on the robot's side.
func TestHubCapitalRefusalIsClassified(t *testing.T) {
	refused := startfail.Refuse(fmt.Errorf("%w: the strategies declare 6000, settled cash 3000", account.ErrCapitalExceedsBalance), "capital_exceeds_balance", nil)
	got, status := ClassifyError(fmt.Errorf("register account: %w", account.NewHubFailure(account.HubFailureCode(refused))))
	if got.Code != "low_funds" || got.Detail != "capital_exceeds_balance" || got.Reason != "capital_exceeds_balance" || status == ExitInternal {
		t.Fatalf("%+v exit %d", got, status)
	}
}
