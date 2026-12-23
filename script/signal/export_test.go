package signal

// GuardIdle reports that no stop guard round is running.
func (h *RuleHost) GuardIdle() bool { return !h.runner.guardBusy.Load() }
