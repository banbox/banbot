package tool

import (
	"errors"
	"fmt"
	"testing"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry/preflight"
)

// A running bot holding the account's lease is a typed refusal that names the Dashboard action.
func TestPositionModeFailureAccountInUse(t *testing.T) {
	err := positionModeFailure(fmt.Errorf("%w: account %q", preflight.ErrAccountBusy, "good"))
	var failure *cmdkit.QueryError
	if !errors.As(err, &failure) || failure.Code != "account_in_use" || failure.Message == "" {
		t.Fatalf("failure = %#v", err)
	}
}
