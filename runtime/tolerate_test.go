package runtime

import (
	"fmt"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banexg/errs"
)

// A live round that fails transiently or runs out of time leaves the run up; other failures end it.
func TestRuntimeToleratesTransientRoundFailures(t *testing.T) {
	rt := newHubTSFixture(t, nil).rt
	for name, err := range map[string]error{
		"unexpected EOF":    errs.NewMsg(errs.CodeNetFail, "unexpected EOF"),
		"HTTP 429":          errs.NewMsg(errs.CodeRateLimit, "429"),
		"round out of time": fmt.Errorf("decision: %w", fcore.ErrRoundExpired),
	} {
		if !rt.tolerates(err, "decision") {
			t.Errorf("%s ends the run", name)
		}
	}
	for name, err := range map[string]error{
		"none": nil, "rejected key": errs.NewMsg(errs.CodeUnauthorized, "401"), "stale round": fcore.ErrRoundStale,
	} {
		if rt.tolerates(err, "decision") {
			t.Errorf("%s is tolerated", name)
		}
	}
}
