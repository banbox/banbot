package live

func (h *apiHandlers) hubCredentialsRequired() bool {
	// Match the execution account precedence without fetching Hub metrics.
	return h.deps.RemoteLedger()
}
