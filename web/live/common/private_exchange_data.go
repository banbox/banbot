package common

func (h *Core) HubCredentialsRequired() bool {
	// Match the execution account precedence without fetching Hub metrics.
	return h.Deps.RemoteLedger()
}
