package data

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"
	"net/http"

	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	wdata "github.com/banbox/banbot/web/workspace/data"
	wsymbols "github.com/banbox/banbot/web/workspace/symbols"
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
		devapi.Bind(s, op.Meta{Name: "get_strategy_catalog", Path: "/strategy_catalog", Level: op.Read, Idempotent: true,
			Summary: "List strategy definitions and backtest modes"},
			func(context.Context, struct{}) (strategyCatalogOut, error) {
				return strategyCatalogOut{Data: common.StrategyCatalog()}, nil
			}),
		devapi.Bind(s, op.Meta{Name: "get_data_coverage", Path: "/series_ranges", Level: op.Read, Idempotent: true,
			Summary: "Read stored time-series coverage summaries for a venue, source, or symbol", Paging: &op.Paging{Max: 500, Default: 100}},
			func(ctx context.Context, in seriesRangesIn) (SeriesRangesOut, error) {
				return wsymbols.CoveragePage(ctx, s.Data, ormSeries.ListSeriesRangeSummariesArgs{Source: in.Source, Table: in.Table,
					TimeFrame: in.TimeFrame, Sid: in.Sid, Limit: in.Limit}, in.HasData, in.Cursor)
			}),
		base.PaletteOp(s, "/palette", s.searchPalette),
	}
}

// dataToolsOut names the task center entry of the started task, when one exists.
type dataToolsOut struct {
	TaskID *int64 `json:"task_id,omitempty"`
}

// RunDataToolOp is the run_data_tool operation: start a data maintenance task.
func (s *Handlers) RunDataToolOp() op.Op {
	return devapi.Bind(s, devapi.RouteMeta("run_data_tool", "/data_tools", "Start a data download, export, import, purge or correction task", op.Edit),
		func(ctx context.Context, in wdata.ToolsIn) (dataToolsOut, error) {
			result, err := wdata.StartTool(ctx, s, in.Args(), nil)
			if err != nil {
				return dataToolsOut{}, err
			}
			switch result.Code {
			case 0, http.StatusOK:
			case http.StatusUnauthorized:
				// the plan needs the caller's confirmation: repeat with force
				return dataToolsOut{}, &op.APIError{Code: mcp.CodeConflict, Stage: "confirmation", Field: "force", Reason: result.Message}
			default:
				return dataToolsOut{}, &op.APIError{Code: mcp.CodeOfStatus(result.Code), Stage: "data_tools", Reason: result.Message, Status: result.Code}
			}
			if result.Task != nil {
				return dataToolsOut{TaskID: &result.Task.ID}, nil
			}
			return dataToolsOut{}, nil
		})
}
