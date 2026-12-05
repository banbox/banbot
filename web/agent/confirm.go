package agent

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	"github.com/cloudwego/eino/schema"
)

var approvalIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

func (s *Server) call(ctx context.Context, access Access, available map[string]mcp.Tool, call schema.ToolCall) mcp.Result {
	name := call.Function.Name
	args := json.RawMessage(call.Function.Arguments)
	tool, ok := available[name]
	if !ok {
		return rejected("tool is unavailable")
	}
	if !access.Live || tool.Level == mcp.Read {
		return access.Registry.Call(ctx, access.Level, name, args)
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(args, &object) != nil || object == nil {
		return rejected("expected a JSON object")
	}
	// Reject legacy confirmation fields before calling the registry. Go matches
	// JSON struct fields case-insensitively.
	for k := range object {
		if strings.EqualFold(k, "confirm") {
			return rejected("live approvals must be reviewed in the dashboard")
		}
	}
	result := access.Registry.Call(ctx, access.Level, name, args)
	if result.Error != nil {
		return result
	}
	data, ok := result.Data.(map[string]any)
	if !ok || data["confirmation_required"] != true || access.Account == "" || data["account"] != access.Account {
		return rejected("tool did not return an approval preview")
	}
	id, _ := data["approval_id"].(string)
	url := "/dash/approvals?id=" + id
	if !approvalIDPattern.MatchString(id) || data["approval_url"] != url {
		return rejected("tool did not return an approval preview")
	}
	preview, err := json.Marshal(data["preview"])
	if err != nil || len(preview) == 0 || preview[0] != '{' {
		return rejected("tool did not return an approval preview")
	}
	result.Data = map[string]any{
		"confirmation_required": true, "account": access.Account,
		"approval_id": id, "approval_url": url, "preview": data["preview"],
	}
	if raw, err := json.Marshal(result); err != nil || len(raw) > maxResult {
		return rejected("approval preview is unavailable")
	}
	return result
}

func rejected(reason string) mcp.Result {
	return mcp.Result{Error: &mcp.ToolError{Stage: "confirmation", Reason: reason}}
}
