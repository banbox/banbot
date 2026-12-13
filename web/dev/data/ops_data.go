package data

import (
	"context"
	"net/http"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// seriesRangesIn selects a page of stored series coverage.
type seriesRangesIn struct {
	op.PageIn
	Source    string `json:"source,omitempty" query:"source" jsonschema:"Series source. Use kline for all K-line tables."`
	Table     string `json:"table,omitempty" query:"table" jsonschema:"Exact storage table name."`
	TimeFrame string `json:"timeframe,omitempty" query:"tf" jsonschema:"Timeframe."`
	Sid       int32  `json:"sid,omitempty" query:"sid" jsonschema:"Symbol ID. A positive ID selects one symbol."`
	HasData   string `json:"has_data,omitempty" query:"has_data" jsonschema:"Use all or omit for either state. Use true or 1 for data and false or 0 for gaps."`
}

type strategyCatalogOut struct {
	Data common.StrategyCatalogData `json:"data"`
}

// DataOps are the read operations over stored data and the strategy catalog.
func (s *Handlers) DataOps() []op.Op {
	return []op.Op{
		common.Bind(s, op.Meta{Name: "get_strategy_catalog", Path: "/strategy_catalog", Level: op.Read, Idempotent: true,
			Summary: "List strategy definitions and backtest modes"},
			func(context.Context, struct{}) (strategyCatalogOut, error) {
				return strategyCatalogOut{Data: common.StrategyCatalog()}, nil
			}),
		common.Bind(s, op.Meta{Name: "get_data_coverage", Path: "/series_ranges", Level: op.Read, Idempotent: true,
			Summary: "Read stored time-series coverage summaries for a venue, source, or symbol", Paging: &op.Paging{Max: 500, Default: 100}},
			func(ctx context.Context, in seriesRangesIn) (SeriesRangesOut, error) {
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return SeriesRangesOut{}, err
				}
				rows, total, err := s.dataCoverage(ctx, &dataCoverageArgs{Source: in.Source, Table: in.Table, TimeFrame: in.TimeFrame,
					Sid: in.Sid, HasData: in.HasData, Offset: int(offset), Limit: in.Limit})
				return SeriesRangesOut{Page: offsetPage(rows, offset, total), Total: total}, err
			}),
		base.PaletteOp(s, "/palette", s.searchPalette),
	}
}

// dataToolsIn starts one data maintenance task: download, export, import, purge or correct.
type dataToolsIn struct {
	Action string `json:"action" validate:"required,oneof=download export import purge correct"`
	Folder string `json:"folder,omitempty" jsonschema:"export and import: folder of the data directory"`
	// Market is the label of the runtime market; it may be empty when the runtime has one market.
	Market      string   `json:"market,omitempty"`
	Pairs       []string `json:"pairs,omitempty"`
	Periods     []string `json:"periods,omitempty"`
	StartMs     int64    `json:"startMs,omitempty"`
	EndMs       int64    `json:"endMs,omitempty"`
	Force       bool     `json:"force,omitempty" jsonschema:"Run without the confirmation step; a first call without it fails with a conflict that describes the plan"`
	Concurrency int      `json:"concurrency,omitempty"`
	Config      string   `json:"config,omitempty"`
}

// dataToolsOut names the task center entry of the started task, when one exists.
type dataToolsOut struct {
	TaskID *int64 `json:"task_id,omitempty"`
}

func (in dataToolsIn) args() *DataToolsArgs {
	return &DataToolsArgs{Action: in.Action, Folder: in.Folder, Market: in.Market, Pairs: in.Pairs, Periods: in.Periods,
		StartMs: in.StartMs, EndMs: in.EndMs, Force: in.Force, Concurrency: in.Concurrency, Config: in.Config}
}

// RunDataToolOp is the run_data_tool operation: start a data maintenance task.
func (s *Handlers) RunDataToolOp() op.Op {
	return common.Bind(s, common.RouteMeta("run_data_tool", "/data_tools", "Start a data download, export, import, purge or correction task", op.Edit),
		func(ctx context.Context, in dataToolsIn) (dataToolsOut, error) {
			result, err := s.StartDataTool(ctx, in.args(), nil)
			if err != nil {
				return dataToolsOut{}, err
			}
			switch result.code {
			case 0, http.StatusOK:
			case http.StatusUnauthorized:
				// the plan needs the caller's confirmation: repeat with force
				return dataToolsOut{}, &op.APIError{Code: mcp.CodeConflict, Stage: "confirmation", Field: "force", Reason: result.message}
			default:
				return dataToolsOut{}, &op.APIError{Code: mcp.CodeOfStatus(result.code), Stage: "data_tools", Reason: result.message, Status: result.code}
			}
			if result.task != nil {
				return dataToolsOut{TaskID: &result.task.ID}, nil
			}
			return dataToolsOut{}, nil
		})
}
