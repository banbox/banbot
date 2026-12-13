package common

import (
	"github.com/banbox/banbot/web/mcp"
)

// mcpIdem is the process-local idempotency journal of the write tools in this
// package. See mcp.Idempotency.
type McpIdem struct{ mcp.Idempotency }

func (c *McpIdem) Do(tool, key string, args any, run func() (any, error)) (any, error) {
	return c.Do(tool, key, args, run)
}

// mcpNeedConfirm is the confirm gate shared by destructive research tools.
// Without confirm=true the tool performs no change and returns the summary
// for the user to approve.
func McpNeedConfirm(confirm bool, summary map[string]any) (any, bool) {
	if confirm {
		return nil, false
	}
	summary["confirmation_required"] = true
	summary["next"] = "ask the user to approve, then repeat the call with confirm=true and the same idempotency_key"
	return summary, true
}
