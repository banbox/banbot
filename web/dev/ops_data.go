package dev

import (
	"context"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
)

// seriesRangesIn selects a page of stored series coverage.
type seriesRangesIn struct {
	Source    string `json:"source,omitempty" query:"source" jsonschema:"Series source. Use kline for all K-line tables."`
	Table     string `json:"table,omitempty" query:"table" jsonschema:"Exact storage table name."`
	TimeFrame string `json:"timeframe,omitempty" query:"tf" jsonschema:"Timeframe."`
	Sid       int32  `json:"sid,omitempty" query:"sid" jsonschema:"Symbol ID. A positive ID selects one symbol."`
	HasData   string `json:"has_data,omitempty" query:"has_data" jsonschema:"Use all or omit for either state. Use true or 1 for data and false or 0 for gaps."`
	Offset    int    `json:"offset,omitempty" query:"offset" validate:"gte=0" jsonschema:"Number of rows to skip."`
	Limit     int    `json:"limit,omitempty" query:"limit" jsonschema:"Page size, 1 to 500; default 100."`
}

type strategyCatalogOut struct {
	Data strategyCatalogData `json:"data"`
}

// dataOps are the read operations over stored data and the strategy catalog.
func (s *DevServer) dataOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, struct{}, strategyCatalogOut]{
			Meta: op.Meta{Name: "get_strategy_catalog", Path: "/strategy_catalog", Level: op.Read, Idempotent: true,
				Summary: "List strategy definitions and backtest modes"},
			Handle: func(context.Context, *DevServer, struct{}) (strategyCatalogOut, error) {
				return strategyCatalogOut{Data: strategyCatalog()}, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, seriesRangesIn, *seriesRangesOut]{
			Meta: op.Meta{Name: "list_series_ranges", Path: "/series_ranges", Level: op.Read, Idempotent: true,
				Summary: "List stored time-series coverage", Paging: &op.Paging{Max: 500, Default: 100}},
			Handle: func(ctx context.Context, s *DevServer, in seriesRangesIn) (*seriesRangesOut, error) {
				return s.dataCoverage(ctx, &dataCoverageArgs{Source: in.Source, Table: in.Table, TimeFrame: in.TimeFrame,
					Sid: in.Sid, HasData: in.HasData, Offset: in.Offset, Limit: in.Limit})
			},
		}.Bind(s),
		base.PaletteOp(s, "/palette", s.searchPalette),
	}
}

// diagnosticOps are the data diagnostics reads. They sit behind the local same-origin guard.
func (s *DevServer) diagnosticOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, struct{}, dataSourceCapabilitiesOut]{
			Meta: op.Meta{Name: "get_data_source_capabilities", Path: "/data_source_capabilities", Level: op.Read, Idempotent: true,
				Summary: "List the data sources, their timeframes and whether they can be downloaded"},
			Handle: func(_ context.Context, s *DevServer, _ struct{}) (dataSourceCapabilitiesOut, error) {
				return s.dataSourceCapabilities()
			},
		}.Bind(s),
		op.Operation[*DevServer, diagnosticSeriesArgs, *diagnosticSeriesResult]{
			Meta: op.Meta{Name: "get_data_series_diagnostics", Path: "/data_series_diagnostics", Level: op.Read, Idempotent: true,
				Summary: "Read the schema, coverage and a page of values of one stored series"},
			Handle: func(ctx context.Context, s *DevServer, in diagnosticSeriesArgs) (*diagnosticSeriesResult, error) {
				return s.dataSeriesDiagnostics(ctx, in)
			},
		}.Bind(s),
	}
}
