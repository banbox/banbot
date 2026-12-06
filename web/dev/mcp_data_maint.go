package dev

import (
	"context"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/banbox/banbot/web/mcp"
)

type mcpSymbolRef struct {
	ID       int32  `json:"id" jsonschema:"Symbol ID from list_symbols"`
	Exchange string `json:"exchange,omitempty"`
	Market   string `json:"market,omitempty"`
}

type mcpGapsArgs struct {
	mcpSymbolRef
	Timeframe string `json:"timeframe" jsonschema:"Timeframe whose coverage gaps are listed"`
	StartMS   int64  `json:"start_ms,omitempty"`
	EndMS     int64  `json:"end_ms,omitempty"`
	Offset    int    `json:"offset,omitempty"`
	Limit     int    `json:"limit,omitempty" jsonschema:"1 to 200, default 20"`
}

type mcpDataMaintArgs struct {
	Action      string   `json:"action" jsonschema:"export, import, purge or correct. Use submit_data_download for downloads"`
	Folder      string   `json:"folder,omitempty" jsonschema:"export and import only: folder inside the data directory"`
	Exchange    string   `json:"exchange,omitempty"`
	Market      string   `json:"market,omitempty"`
	Pairs       []string `json:"pairs,omitempty"`
	Periods     []string `json:"periods,omitempty"`
	StartMS     int64    `json:"start_ms,omitempty"`
	EndMS       int64    `json:"end_ms,omitempty"`
	Concurrency int      `json:"concurrency,omitempty"`
	Confirm     bool     `json:"confirm,omitempty" jsonschema:"False returns the plan only. Set true after the user approved it"`
	Key         string   `json:"idempotency_key"`
}

func validMCPSymbolRef(ref mcpSymbolRef) error {
	if ref.ID <= 0 {
		return mcpError("validation", "id", "expected a positive symbol ID")
	}
	if len(ref.Exchange) > 64 || len(ref.Market) > 32 {
		return mcpError("validation", "exchange", "exchange or market is too long")
	}
	return nil
}

func (s *DevServer) registerMCPDataMaintenance(r *mcp.Registry) {
	mcp.Register(r, "get_symbol_info", "Read one symbol with its stored data ranges and adjustment factors. Use it before a download or repair to see what already exists", mcp.Read,
		func(ctx context.Context, args mcpSymbolRef, _ *mcp.Source) (any, error) {
			if err := validMCPSymbolRef(args); err != nil {
				return nil, err
			}
			query := url.Values{"id": {strconv.Itoa(int(args.ID))}}
			setQuery(query, "exchange", args.Exchange)
			setQuery(query, "market", args.Market)
			return mcp.CallFiber(ctx, s.getSymbolInfo, mcp.FiberCall{Query: query})
		})
	mcp.Register(r, "get_symbol_gaps", "List missing-data intervals of one symbol and timeframe. Use it to decide what to download; page with offset", mcp.Read,
		func(ctx context.Context, args mcpGapsArgs, source *mcp.Source) (any, error) {
			if err := validMCPSymbolRef(args.mcpSymbolRef); err != nil {
				return nil, err
			}
			if err := validateMCPTF(args.Timeframe); err != nil {
				return nil, err
			}
			if args.StartMS < 0 || args.EndMS < 0 || args.Offset < 0 || args.Limit < 0 || args.Limit > 200 || args.EndMS != 0 && args.EndMS <= args.StartMS {
				return nil, mcpError("validation", "range", "expected a nonnegative range, offset and a limit of at most 200")
			}
			query := url.Values{"id": {strconv.Itoa(int(args.ID))}, "tf": {args.Timeframe},
				"offset": {strconv.Itoa(args.Offset)}, "limit": {strconv.Itoa(int(pageLimit(int64(args.Limit), 20, 200)))}}
			setQuery(query, "exchange", args.Exchange)
			setQuery(query, "market", args.Market)
			if args.StartMS > 0 {
				query.Set("start", strconv.FormatInt(args.StartMS, 10))
			}
			if args.EndMS > 0 {
				query.Set("end", strconv.FormatInt(args.EndMS, 10))
			}
			return mcp.CallFiber(ctx, s.getSymbolGaps, mcp.FiberCall{Query: query})
		})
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
	dataArgs := &DataToolsArgs{Action: args.Action, Exchange: args.Exchange, Market: args.Market, Pairs: args.Pairs,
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
