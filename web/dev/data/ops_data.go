package data

import (
	"context"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/dev/common"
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

// dataOps are the read operations over stored data and the strategy catalog.
func (s *Handlers) dataOps() []op.Op {
	return []op.Op{
		common.Bind(s, op.Meta{Name: "get_strategy_catalog", Path: "/strategy_catalog", Level: op.Read, Idempotent: true,
			Summary: "List strategy definitions and backtest modes"},
			func(context.Context, struct{}) (strategyCatalogOut, error) {
				return strategyCatalogOut{Data: common.StrategyCatalog()}, nil
			}),
		common.Bind(s, op.Meta{Name: "get_data_coverage", Path: "/series_ranges", Level: op.Read, Idempotent: true,
			Summary: "Read stored time-series coverage summaries for a venue, source, or symbol", Paging: &op.Paging{Max: 500, Default: 100}},
			func(ctx context.Context, in seriesRangesIn) (seriesRangesOut, error) {
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return seriesRangesOut{}, err
				}
				rows, total, err := s.dataCoverage(ctx, &dataCoverageArgs{Source: in.Source, Table: in.Table, TimeFrame: in.TimeFrame,
					Sid: in.Sid, HasData: in.HasData, Offset: int(offset), Limit: in.Limit})
				return seriesRangesOut{Page: offsetPage(rows, offset, total), Total: total}, err
			}),
		base.PaletteOp(s, "/palette", s.searchPalette),
	}
}
