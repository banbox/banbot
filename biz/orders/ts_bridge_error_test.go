package orders

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banexg/errs"
)

// A venue or Hub failure keeps its class through the bridge; only a wrong request is a configuration error.
func TestTSBridgeErrorKeepsTheClass(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		code     int
		degraded bool
	}{
		{"venue code", fmt.Errorf("quote: %w", errs.NewMsg(errs.CodeTimeout, "slow")), errs.CodeTimeout, true},
		{"hub failure of a network error", exacct.NewHubFailure(errs.CodeNetFail), errs.CodeNetFail, true},
		{"unclassified hub failure", exacct.ErrHubOperationFailed, core.ErrRunTime, true},
		{"hub unreachable", exacct.ErrHubRequestFailed, errs.CodeNetFail, true},
		{"deadline", context.DeadlineExceeded, errs.CodeNetFail, true},
		{"rejected key", exacct.NewHubFailure(errs.CodeUnauthorized), errs.CodeUnauthorized, false},
		{"configuration", hubConfigError("biz: undeclared Hub symbol"), core.ErrBadConfig, false},
		{"local failure", errors.New("disk full"), core.ErrRunTime, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tsBridgeError(tc.err)
			if got.Code != tc.code || exacct.DegradedError(got) != tc.degraded {
				t.Fatalf("code %d degraded %v: %v", got.Code, exacct.DegradedError(got), got)
			}
		})
	}
}
