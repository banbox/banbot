package common

import (
	"github.com/banbox/banbot/web/mcp"
)

func LiveToolError(stage, field, reason string) *mcp.ToolError {
	return &mcp.ToolError{Stage: stage, Field: field, Reason: reason}
}
