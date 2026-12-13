package live

import (
	"github.com/banbox/banbot/biz/orders"
)

func (h *apiHandlers) hubCredentialsRequired() bool {
	// Match the execution account precedence without fetching Hub metrics.
	return h.deps.SharedExecution == nil &&
		(h.deps.HubOrderBridge != nil || orders.BoundHubAccountReader(h.deps) != nil)
}
