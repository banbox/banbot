package data

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"slices"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/confirm"
	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/fail"
)

type dataMaintIn struct {
	Action      string   `json:"action" validate:"required,oneof=export import purge correct" jsonschema:"export, import, purge or correct. Use submit_data_download for downloads"`
	Folder      string   `json:"folder,omitempty" jsonschema:"export and import only: folder inside the data directory"`
	Market      string   `json:"market,omitempty" jsonschema:"purge and correct only: market label of this runtime; required when it has several markets"`
	Pairs       []string `json:"pairs,omitempty" validate:"max=100"`
	Periods     []string `json:"periods,omitempty" validate:"max=10"`
	StartMS     int64    `json:"start_ms,omitempty" validate:"gte=0" jsonschema:"not used by these actions; purge removes all stored data of the periods and rejects a time range"`
	EndMS       int64    `json:"end_ms,omitempty" validate:"gte=0"`
	Concurrency int      `json:"concurrency,omitempty" validate:"gte=0,lte=16"`
	Confirm     bool     `json:"confirm,omitempty" jsonschema:"Rejected from MCP clients; only the built-in assistant sets it after the user agreed"`
	ConfirmID   string   `json:"confirm_id,omitempty" validate:"max=64" jsonschema:"ID of the confirmation the user approved in the Web UI"`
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
			return devapi.WorkspaceError(err)
		}
	}
	return nil
}

func (s *Handlers) dataMaintenanceOp() op.Op {
	return devapi.Bind(s, op.Meta{Name: "run_data_maintenance", Level: op.Edit, MaxBytes: 8 << 20,
		Summary: "Export, import, purge or correct stored market data as a persistent task. Use it for repairs the user asked for; the first call returns the plan and a confirmation the user approves in the Web UI (confirm_url), then repeat the identical call with confirm_id. Poll get_task. Purge and import change stored data"},
		func(ctx context.Context, in dataMaintIn) (any, error) { return s.mcpDataMaintenance(ctx, in) })
}

func (s *Handlers) RegisterMCPDataMaintenance(r *mcp.Registry) {
	// get_symbol_info and get_symbol_gaps: the symbol operations behind the data pages.
	op.MCP(r, append(opsNamed(s.SymbolOps(), "get_symbol_info", "get_symbol_gaps"), s.dataMaintenanceOp())...)
}

func (s *Handlers) mcpDataMaintenance(ctx context.Context, args dataMaintIn) (any, error) {
	dataArgs := &DataToolsArgs{Action: args.Action, Market: args.Market, Pairs: args.Pairs,
		Periods: args.Periods, StartMs: args.StartMS, EndMs: args.EndMS, Concurrency: args.Concurrency}
	if args.Action == "export" || args.Action == "import" {
		folder, err := wdata.ToolFolder(s.DataDir(), args.Folder)
		if err != nil {
			return nil, devapi.WorkspaceError(err)
		}
		dataArgs.Folder = folder
	}
	keyed := args
	keyed.Confirm, keyed.ConfirmID = false, ""
	call := confirm.Call{Tool: "run_data_maintenance", Args: keyed, Confirm: args.Confirm, ID: args.ConfirmID,
		Describe: func() (map[string]any, any, error) { return s.maintenancePlan(ctx, *dataArgs) }}
	prompt, err := s.McpWrites.Confirms.Ask(ctx, call)
	if err != nil {
		return nil, err
	}
	if prompt != nil {
		return prompt.Fields(map[string]any{"action": args.Action, "plan": prompt.Preview["plan"]}), nil
	}
	return s.McpWrites.Do("run_data_maintenance", args.Key, keyed, func() (any, error) {
		if err := s.McpWrites.Confirms.Run(ctx, call); err != nil {
			return nil, err
		}
		dataArgs.Force = true
		result, err := wdata.StartTool(ctx, s, dataArgs, nil)
		if err != nil {
			return nil, devapi.McpResearchTaskError(err, "submission", "action")
		}
		if err := result.Err("submission", "action"); err != nil {
			return nil, err
		}
		if result.Task == nil {
			return map[string]any{"status": "started"}, nil
		}
		op.AnnotateSource(ctx, func(source *mcp.Source) { devapi.SetMCPTaskSource(source, result.Task) })
		return s.LoadTaskView(ctx, result.Task)
	})
}

// maintenancePlan describes a maintenance run without changing anything. plan is a copy: the service fills
// in the resolved market and symbols.
func (s *Handlers) maintenancePlan(ctx context.Context, plan DataToolsArgs) (map[string]any, any, error) {
	// Without Force the service only describes the run.
	result, err := wdata.StartTool(ctx, s, &plan, nil)
	if err != nil {
		return nil, nil, devapi.McpResearchTaskError(err, "plan", "action")
	}
	if result.Code == http.StatusBadRequest {
		return nil, nil, devapi.McpError("validation", "arguments", fail.Bounded(result.Message))
	}
	preview := map[string]any{"action": plan.Action, "plan": result.Message, "data_dir": s.DataDir()}
	if plan.Market != "" {
		preview["market"] = plan.Market
	}
	if len(plan.Periods) > 0 {
		preview["periods"] = plan.Periods
	}
	pairs := slices.Sorted(slices.Values(plan.Pairs))
	if len(pairs) > 0 {
		preview["pair_count"], preview["pairs"] = len(pairs), pairs[:min(len(pairs), 100)]
	}
	var files []string
	if plan.Folder != "" {
		folder := s.ParsePath(plan.Folder)
		preview["folder"] = folder
		entries, err := os.ReadDir(folder)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, nil, devapi.WorkspaceError(err)
		}
		for _, entry := range entries {
			info, err := entry.Info()
			if err != nil {
				return nil, nil, devapi.WorkspaceError(err)
			}
			files = append(files, fmt.Sprintf("%s %d %d", entry.Name(), info.Size(), info.ModTime().UnixNano()))
		}
		preview["folder_files"] = len(files)
	}
	return preview, []any{preview, pairs, files}, nil
}
