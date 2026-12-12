package live

import (
	"github.com/banbox/banbot/biz"
)

func (h *apiHandlers) hubCredentialsRequired() bool {
	// Match the execution account precedence without fetching Hub metrics.
	return h.deps.SharedExecution == nil &&
		(h.deps.HubOrderBridge != nil || biz.BoundHubAccountReader(*h.deps) != nil)
}
