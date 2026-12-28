package orders

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

type Orders struct {
	*common.Core
	*portfolio.Portfolio

	keyMu    sync.Mutex
	keyCalls map[string][]time.Time
}

// keyLimit bounds what one paired API key may ask of the exchange without any approval.
func keyLimit(name string) (calls int, window time.Duration) {
	switch name {
	case "refresh_wallet":
		return 6, time.Minute
	case "start_trade_download":
		return 10, time.Hour
	}
	return 0, 0
}

// limitKey holds a paired key to the operate level and, for the calls keyLimit names, to its hourly or
// minute budget. A person is judged by the account role of the route.
func (h *Orders) limitKey(ctx context.Context, name string) error {
	p, _ := op.PrincipalFrom(ctx)
	if p.KeyID == "" {
		return nil
	}
	if p.Level < mcp.Operate {
		return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "level", Reason: "an AI client key needs the operate level for this"}
	}
	calls, window := keyLimit(name)
	if calls == 0 {
		return nil
	}
	h.keyMu.Lock()
	defer h.keyMu.Unlock()
	now, id := time.Now(), name+" "+p.KeyID
	recent := slices.DeleteFunc(h.keyCalls[id], func(at time.Time) bool { return now.Sub(at) >= window })
	if len(recent) >= calls {
		h.keyCalls[id] = recent
		return &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "rate_limit", Reason: "this AI client key called " + name + " too often",
			Retryable: true, RetryAfterMS: (window - now.Sub(recent[0])).Milliseconds()}
	}
	if h.keyCalls == nil {
		h.keyCalls = make(map[string][]time.Time)
	}
	h.keyCalls[id] = append(recent, now)
	return nil
}
