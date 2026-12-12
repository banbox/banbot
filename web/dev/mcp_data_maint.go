package dev

import (
	"context"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

type mcpDataMaintArgs struct {
	Action      string   `json:"action" jsonschema:"export, import, purge or correct. Use submit_data_download for downloads"`
	Folder      string   `json:"folder,omitempty" jsonschema:"export and import only: folder inside the data directory"`
	Market      string   `json:"market,omitempty" jsonschema:"purge and correct only: market label of this runtime; required when it has several markets"`
	Pairs       []string `json:"pairs,omitempty"`
	Periods     []string `json:"periods,omitempty"`
	StartMS     int64    `json:"start_ms,omitempty"`
	EndMS       int64    `json:"end_ms,omitempty"`
	Concurrency int      `json:"concurrency,omitempty"`
	Confirm     bool     `json:"confirm,omitempty" jsonschema:"False returns the plan only. Set true after the user approved it"`
	Key         string   `json:"idempotency_key"`
}

func (s *DevServer) registerMCPDataMaintenance(r *mcp.Registry) {
	// get_symbol_info and get_symbol_gaps: the symbol operations behind the data pages.
	op.MCP(r, s.symbolOps()[:2]...)
	mcp.Register(r, "run_data_maintenance", "Export, import, purge or correct stored market data as a persistent task. Use it for repairs the user asked for; first call without confirm to see the plan, then repeat with confirm=true. Poll get_task. Purge and import change stored data", mcp.Edit, s.mcpDataMaintenance)
}

func setQuery(query url.Values, key, value string) {
	if value != "" {
		query.Set(key, value)
	}
}

// mcpDataFolder resolves a maintenance folder inside the data directory.
func (s *DevServer) mcpDataFolder(folder string) (string, error) {
	root := s.DataDir()
	if root == "" || strings.TrimSpace(folder) == "" || hasParentPathComponent(folder) ||
		strings.HasPrefix(folder, "$") || strings.HasPrefix(folder, "@") {
		return "", mcpError("validation", "folder", "expected a folder path inside the data directory")
	}
	root = filepath.Clean(root)
	path := folder
	if !filepath.IsAbs(path) {
		path = filepath.Join(root, path)
	}
	path = filepath.Clean(path)
	if path == root || !pathWithin(path, root) {
		return "", mcpError("validation", "folder", "expected a folder path inside the data directory")
	}
	return path, nil
}

func (s *DevServer) mcpDataMaintenance(ctx context.Context, args mcpDataMaintArgs, source *mcp.Source) (any, error) {
	switch args.Action {
	case "export", "import", "purge", "correct":
	default:
		return nil, mcpError("validation", "action", "expected export, import, purge or correct")
	}
	if len(args.Pairs) > 100 || len(args.Periods) > 10 || args.Concurrency < 0 || args.Concurrency > 16 ||
		args.StartMS < 0 || args.EndMS < 0 || args.EndMS != 0 && args.EndMS <= args.StartMS {
		return nil, mcpError("validation", "arguments", "provide at most 100 pairs, 10 periods and a valid time range")
	}
	for _, tf := range args.Periods {
		if err := validateMCPTF(tf); err != nil {
			return nil, err
		}
	}
	dataArgs := &DataToolsArgs{Action: args.Action, Market: args.Market, Pairs: args.Pairs,
		Periods: args.Periods, StartMs: args.StartMS, EndMs: args.EndMS, Concurrency: args.Concurrency}
	if args.Action == "export" || args.Action == "import" {
		folder, err := s.mcpDataFolder(args.Folder)
		if err != nil {
			return nil, err
		}
		dataArgs.Folder = folder
	} else if args.Folder != "" {
		return nil, mcpError("validation", "folder", "folder applies to export and import only")
	}
	if !args.Confirm {
		// Without Force the service only describes the run and changes nothing.
		result, err := s.startDataTool(ctx, dataArgs, nil)
		if err != nil {
			return nil, mcpResearchTaskError(err, "plan", "action")
		}
		if result.code == http.StatusBadRequest {
			return nil, mcpError("validation", "arguments", boundedDiagnostic(result.message))
		}
		return map[string]any{"confirmation_required": true, "action": args.Action, "plan": result.message,
			"next": "ask the user to approve, then repeat with confirm=true and the same idempotency_key"}, nil
	}
	keyed := args
	keyed.Confirm = false
	return s.mcpWrites.do("run_data_maintenance", args.Key, keyed, func() (any, error) {
		dataArgs.Force = true
		result, err := s.startDataTool(ctx, dataArgs, nil)
		if err != nil {
			return nil, mcpResearchTaskError(err, "submission", "action")
		}
		if result.code != http.StatusOK {
			if result.code == http.StatusConflict || result.code == http.StatusBadRequest && strings.Contains(result.message, "running") {
				return nil, &mcp.ToolError{Code: mcp.CodeInProgress, Stage: "submission", Field: "action", Reason: result.message, Retryable: true, RetryAfterMS: 1000}
			}
			return nil, mcpError("submission", "action", boundedDiagnostic(result.message))
		}
		if result.task == nil {
			return map[string]any{"status": "started"}, nil
		}
		setMCPTaskSource(source, result.task)
		return s.mcpLoadTaskView(ctx, result.task)
	})
}
