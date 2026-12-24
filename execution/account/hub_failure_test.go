package account

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/banbox/banexg/errs"
)

func TestHubFailureClasses(t *testing.T) {
	for _, tc := range []struct {
		name            string
		owner           error
		degraded, fatal bool
	}{
		{"unexpected EOF", errs.NewMsg(errs.CodeNetFail, "unexpected EOF"), true, false},
		{"timeout", errs.NewMsg(errs.CodeTimeout, "timeout"), true, false},
		{"deadline", context.DeadlineExceeded, true, false},
		{"HTTP 5xx", errs.NewMsg(errs.CodeServerError, "502"), true, false},
		{"HTTP 429", errs.NewMsg(errs.CodeRateLimit, "429"), true, false},
		{"unknown submit outcome", errs.NewMsg(errs.CodeExecutionUnknown, "unknown"), true, false},
		{"held quote expired", ErrAccountQuoteNotVisible, true, false},
		{"unclassified owner failure", errors.New("secret text"), true, false},
		{"rejected key", errs.NewMsg(errs.CodeUnauthorized, "401"), false, true},
		{"bad signature", errs.NewMsg(errs.CodeSignFail, "sign"), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// what a robot receives: only the code of the owner's error crosses the Hub
			got := fmt.Errorf("visible quote: %w", NewHubFailure(HubFailureCode(tc.owner)))
			if !errors.Is(got, ErrHubOperationFailed) {
				t.Fatalf("lost the Hub failure: %v", got)
			}
			if DegradedError(got) != tc.degraded || AuthError(got) != tc.fatal {
				t.Fatalf("degraded %v auth %v: %v", DegradedError(got), AuthError(got), got)
			}
		})
	}
	if DegradedError(context.Canceled) || DegradedError(nil) || DegradedError(errors.New("broken journal")) {
		t.Fatal("cancellation and local failures are not degradation")
	}
	if !DegradedError(ErrHubRequestFailed) {
		t.Fatal("an unreachable Hub is degradation")
	}
}
