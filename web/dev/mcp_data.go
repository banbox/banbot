package dev

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	wdata "github.com/banbox/banbot/web/workspace/data"
)

// seriesSchemaIn adds the instrument whose K-line table is described: bars are stored per bar family, so the
// physical projection depends on the instrument (omitted: the default family).
type seriesSchemaIn struct {
	wdata.Selector
	SID int32 `json:"sid,omitempty" validate:"gte=0" jsonschema:"Symbol ID whose bar table is described; omit for the default bar family"`
}

type seriesQueryIn struct {
	wdata.Selector
	SID     int32 `json:"sid" validate:"gt=0"`
	StartMS int64 `json:"start_ms" validate:"gt=0"`
	EndMS   int64 `json:"end_ms" validate:"gt=0"`
	AfterMS int64 `json:"after_ms,omitempty" validate:"gte=0" jsonschema:"Continuation cursor: next_cursor of the previous page"`
	Limit   int   `json:"limit,omitempty"`
}

func (in *seriesQueryIn) Validate() error {
	return workspaceError(wdata.ValidateQuery(in.args()))
}

func (in *seriesQueryIn) args() wdata.QueryArgs {
	return wdata.QueryArgs{Selector: in.Selector, SID: in.SID, StartMS: in.StartMS, EndMS: in.EndMS, AfterMS: in.AfterMS, Limit: int64(in.Limit)}
}

type seriesDownloadIn struct {
	Key     string   `json:"idempotency_key" validate:"required,max=128"`
	Market  string   `json:"market,omitempty" jsonschema:"Market label of this runtime; required when it has several markets"`
	Pairs   []string `json:"pairs" validate:"required,min=1,max=100"`
	Periods []string `json:"periods" validate:"required,min=1,max=10"`
	StartMS int64    `json:"start_ms" validate:"gt=0"`
	EndMS   int64    `json:"end_ms" validate:"gtfield=StartMS"`
}

func (in *seriesDownloadIn) Validate() error {
	for _, pair := range in.Pairs {
		if strings.TrimSpace(pair) == "" {
			return op.Invalid("pairs", "pair names cannot be empty")
		}
	}
	for _, period := range in.Periods {
		if err := wdata.ValidateTimeframe(period); err != nil {
			return workspaceError(err)
		}
	}
	return nil
}

// mcpDownloadArgs is a K-line download of the data tools; REST series downloads reuse it.
type mcpDownloadArgs = seriesDownloadIn

// opsNamed picks the operations called names out of ops, in the order given.
func opsNamed(ops []op.Op, names ...string) []op.Op {
	out := make([]op.Op, 0, len(names))
	for _, name := range names {
		if i := slices.IndexFunc(ops, func(o op.Op) bool { return o.Meta().Name == name }); i >= 0 {
			out = append(out, ops[i])
		}
	}
	return out
}

// seriesMCPOps are the data tools of the research MCP server beyond the shared read operations.
func (s *DevServer) seriesMCPOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, seriesSchemaIn, any]{
			Meta: op.Meta{Name: "get_series_schema", Level: op.Read, Idempotent: true, MaxBytes: 8 << 20,
				Summary: "Read the registered series schema, or the physical K-line projection of the bar table of instrument sid (default bar family when omitted)"},
			Handle: func(ctx context.Context, s *DevServer, in seriesSchemaIn) (any, error) {
				out, err := wdata.SeriesSchema(ctx, s.Data, in.Selector, in.SID)
				return out, workspaceError(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, seriesQueryIn, *base.SeriesResult]{
			Meta: op.Meta{Name: "query_series", Level: op.Read, Idempotent: true, MaxBytes: 8 << 20,
				Paging:  &op.Paging{Max: wdata.QueryMaxLimit, Default: wdata.QueryDefaultLimit},
				Summary: "Read one page of raw DataSeries values, including custom fields and nulls"},
			Handle: func(ctx context.Context, s *DevServer, in seriesQueryIn) (*base.SeriesResult, error) {
				op.AnnotateSource(ctx, func(source *mcp.Source) { source.StartMS, source.EndMS = &in.StartMS, &in.EndMS })
				result, next, err := wdata.QuerySeries(ctx, s.Data, in.args())
				if err != nil {
					return nil, workspaceError(err)
				}
				if next > 0 {
					op.AnnotateSource(ctx, func(source *mcp.Source) { source.NextCursor = next })
				}
				return result, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, seriesDownloadIn, any]{
			Meta: op.Meta{Name: "submit_data_download", Level: op.Run, MaxBytes: 8 << 20,
				Summary: "Queue an idempotent K-line download and return its research task ID"},
			Handle: func(ctx context.Context, s *DevServer, in seriesDownloadIn) (any, error) {
				return s.mcpDownload(ctx, in, op.SourceFrom(ctx))
			},
		}.Bind(s),
	}
}

func (s *DevServer) registerMCPData(r *mcp.Registry) {
	op.MCP(r, opsNamed(s.symbolOps(), "list_symbols")...)
	op.MCP(r, s.seriesMCPOps()[:2]...)
	op.MCP(r, opsNamed(s.dataOps(), "get_data_coverage")...)
	op.MCP(r, s.seriesMCPOps()[2])
}

func (s *DevServer) mcpDownload(ctx context.Context, args mcpDownloadArgs, source *mcp.Source) (any, error) {
	submission, err := newMCPSubmission(mcpDownloadMode, args.Key, args)
	if err != nil {
		return nil, err
	}
	_, conn, openErr := s.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	tx, err := submission.begin(ctx, conn.DB)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	task, err := submission.lookup(ctx, tx)
	if err != nil {
		return nil, err
	}
	if task == nil {
		// a replayed submission needs no market: only a new download selects one
		if _, marketErr := s.market(strings.TrimSpace(args.Market), "data download"); marketErr != nil {
			return nil, mcpError("validation", "market", marketErr.Message())
		}
		dataArgs := &DataToolsArgs{Action: "download", Force: true, Market: strings.TrimSpace(args.Market),
			Pairs: args.Pairs, Periods: args.Periods, StartMs: args.StartMS, EndMs: args.EndMS}
		result, startErr := s.startDataTool(ctx, dataArgs, func(params ormu.AddTaskParams) (*ormu.Task, *taskExecution, error) {
			return s.insertMaintenanceTask(ctx, tx, params, func(id int64) error { return submission.finish(ctx, tx, id) })
		})
		if startErr != nil {
			return nil, mcpResearchTaskError(startErr, "submission", "download")
		}
		if result.code != http.StatusOK {
			if result.code == http.StatusConflict {
				return nil, &mcp.ToolError{Code: mcp.CodeInProgress, Stage: "submission", Field: "download", Reason: result.message, Retryable: true, RetryAfterMS: 1000}
			}
			return nil, mcpError("submission", "download", result.message)
		}
		task = result.task
	}
	// A deduplicated lookup leaves its transaction open.
	_ = tx.Rollback()
	setMCPTaskSource(source, task)
	return s.mcpLoadTaskView(ctx, task)
}
