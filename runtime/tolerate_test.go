package runtime

import (
	"fmt"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/internal/botstatus"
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
	// a skipped round is not replayed: it is recorded until a later round succeeds
	if !roundSkipped() {
		t.Error("the skipped round is not on the status board")
	}
	if err := (&factorLiveSourceSink{runtime: rt}).roundDone(); err != nil || roundSkipped() {
		t.Error("a successful round does not resolve it")
	}
	for name, err := range map[string]error{
		"none": nil, "rejected key": errs.NewMsg(errs.CodeUnauthorized, "401"), "stale round": fcore.ErrRoundStale,
	} {
		if rt.tolerates(err, "decision") {
			t.Errorf("%s is tolerated", name)
		}
	}
}

func roundSkipped() bool {
	for _, c := range botstatus.Conditions() {
		if c.Code == botstatus.RoundSkipped && c.ResolvedMS == 0 {
			return true
		}
	}
	return false
}
