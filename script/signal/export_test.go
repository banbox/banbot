package signal

import "time"

// GuardIdle reports that no stop guard round is running.
func (h *RuleHost) GuardIdle() bool { return !h.runner.guardBusy.Load() }

// SetReplayTimeout shortens the time limit of a replay for one test.
func SetReplayTimeout(t interface{ Cleanup(func()) }, d time.Duration) {
	old := replayTimeout
	replayTimeout = d
	t.Cleanup(func() { replayTimeout = old })
}
