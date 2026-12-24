package runtime

import (
	"errors"

	exacct "github.com/banbox/banbot/execution/account"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/internal/botstatus"
	"go.uber.org/zap"
)

// tolerates reports a failure of one live round that must not end the run, and logs it: a transient venue or Hub
// failure, or a decision round that took longer than it had. The next round tries again; ending the run would leave
// open positions unmanaged.
func (r *Runtime) tolerates(err error, stage string) bool {
	if err == nil || r.Core.IsBacktest() || r.Context().Err() != nil ||
		!(exacct.DegradedError(err) || errors.Is(err, fcore.ErrRoundExpired)) {
		return false
	}
	r.Core.Log().Warn("live round failed transiently; the run continues", zap.String("stage", stage), zap.Error(err))
	// Not replayed: the next round decides from current data and positions, while a replay would trade on the
	// prices and targets of a moment that has passed. The skip is recorded instead.
	if stage == "observe" || stage == "decision" {
		botstatus.Set(botstatus.RoundSkipped, "", "a decision round was skipped and is not replayed ("+stage+"): "+err.Error(),
			map[string]any{"stage": stage, "error": botstatus.Clip(err.Error())})
	}
	return true
}

// roundDone resolves the record of a skipped round once a later one went through.
func (s *factorLiveSourceSink) roundDone() error {
	botstatus.Clear(botstatus.RoundSkipped, "")
	return nil
}
