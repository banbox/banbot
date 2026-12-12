package dev

import (
	"context"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/banbox/banbot/web/workspace/fail"
)

type dataMaintIn struct {
	Action      string   `json:"action" validate:"required,oneof=export import purge correct" jsonschema:"export, import, purge or correct. Use submit_data_download for downloads"`
	Folder      string   `json:"folder,omitempty" jsonschema:"export and import only: folder inside the data directory"`
	Market      string   `json:"market,omitempty" jsonschema:"purge and correct only: market label of this runtime; required when it has several markets"`
	Pairs       []string `json:"pairs,omitempty" validate:"max=100"`
	Periods     []string `json:"periods,omitempty" validate:"max=10"`
	StartMS     int64    `json:"start_ms,omitempty" validate:"gte=0"`
	EndMS       int64    `json:"end_ms,omitempty" validate:"gte=0"`
	Concurrency int      `json:"concurrency,omitempty" validate:"gte=0,lte=16"`
	Confirm     bool     `json:"confirm,omitempty" jsonschema:"False returns the plan only. Set true after the user approved it"`
	Key         string   `json:"idempotency_key" validate:"required,max=128"`
}

func (in *dataMaintIn) Validate() error {
	if in.EndMS != 0 && in.EndMS <= in.StartMS {
		return op.Invalid("end_ms", "expected end_ms after start_ms")
	}
	if in.Action != "export" && in.Action != "import" && in.Folder != "" {
		return op.Invalid("folder", "folder applies to export and import only")
	}
	for _, tf := range in.Periods {
		if err := wdata.ValidateTimeframe(tf); err != nil {
			return workspaceError(err)
		}
	}
	return nil
}

func (s *DevServer) dataMaintenanceOp() op.Op {
	return op.Operation[*DevServer, dataMaintIn, any]{
		Meta: op.Meta{Name: "run_data_maintenance", Level: op.Edit, MaxBytes: 8 << 20,
			Summary: "Export, import, purge or correct stored market data as a persistent task. Use it for repairs the user asked for; first call without confirm to see the plan, then repeat with confirm=true. Poll get_task. Purge and import change stored data"},
		Handle: func(ctx context.Context, s *DevServer, in dataMaintIn) (any, error) {
			return s.mcpDataMaintenance(ctx, in)
		},
	}.Bind(s)
}

func (s *DevServer) registerMCPDataMaintenance(r *mcp.Registry) {
	// get_symbol_info and get_symbol_gaps: the symbol operations behind the data pages.
	op.MCP(r, opsNamed(s.symbolOps(), "get_symbol_info", "get_symbol_gaps")...)
	op.MCP(r, s.dataMaintenanceOp())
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

func (s *DevServer) mcpDataMaintenance(ctx context.Context, args dataMaintIn) (any, error) {
	dataArgs := &DataToolsArgs{Action: args.Action, Market: args.Market, Pairs: args.Pairs,
		Periods: args.Periods, StartMs: args.StartMS, EndMs: args.EndMS, Concurrency: args.Concurrency}
	if args.Action == "export" || args.Action == "import" {
		folder, err := s.mcpDataFolder(args.Folder)
		if err != nil {
			return nil, err
		}
		dataArgs.Folder = folder
	}
	if !args.Confirm {
		// Without Force the service only describes the run and changes nothing.
		result, err := s.startDataTool(ctx, dataArgs, nil)
		if err != nil {
			return nil, mcpResearchTaskError(err, "plan", "action")
		}
		if result.code == http.StatusBadRequest {
			return nil, mcpError("validation", "arguments", fail.Bounded(result.message))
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
			return nil, mcpError("submission", "action", fail.Bounded(result.message))
		}
		if result.task == nil {
			return map[string]any{"status": "started"}, nil
		}
		op.AnnotateSource(ctx, func(source *mcp.Source) { setMCPTaskSource(source, result.task) })
		return s.mcpLoadTaskView(ctx, result.task)
	})
}
