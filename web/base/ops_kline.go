package base

import (
	"context"
	"fmt"
	"strings"

	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/web/op"

	utils2 "github.com/banbox/banexg/utils"
)

// KlineMaxBars bounds the range one get_kline tool call may cover.
const KlineMaxBars = 1500

// IndicatorMaxRows bounds the candles one indicator call may carry.
const IndicatorMaxRows = 20000

// HistIn is the input of the K-line history route (the Web chart).
type HistIn struct {
	InstrumentRef
	TimeFrame string `json:"timeframe" query:"timeframe" validate:"required,tf"`
	FromMS    int64  `json:"from_ms" query:"from" validate:"required,gt=0"`
	ToMS      int64  `json:"to_ms" query:"to" validate:"required"`
}

// Validate checks the range order.
func (in *HistIn) Validate() error {
	if in.ToMS <= in.FromMS {
		return op.Invalid("to_ms", "from_ms must be before to_ms")
	}
	return nil
}

// HistOut is the adjusted K-line rows with the adjustment factors applied.
type HistOut struct {
	Adjs []*orm.AdjInfo `json:"adjs"`
	Data [][]float64    `json:"data"`
}

// KlineIn is the get_kline tool input: a bounded history range of one symbol.
type KlineIn struct {
	Market    string `json:"market,omitempty" validate:"max=64" jsonschema:"Market label of this runtime; omit to look the symbol up in every market"`
	Symbol    string `json:"symbol" validate:"required,symbol" jsonschema:"Symbol such as BTC/USDT:USDT"`
	TimeFrame string `json:"timeframe" validate:"required,tf" jsonschema:"Timeframe such as 1m, 1h, 1d"`
	FromMS    int64  `json:"from_ms" validate:"required,gt=0"`
	ToMS      int64  `json:"to_ms" validate:"required"`
}

// Validate bounds the range by bar count.
func (in *KlineIn) Validate() error {
	if in.ToMS <= in.FromMS {
		return op.Invalid("from_ms", "expected a positive from_ms before to_ms")
	}
	secs, err := utils2.TFToSecSafe(in.TimeFrame)
	if err != nil || secs <= 0 {
		return op.Invalid("timeframe", "unsupported timeframe")
	}
	if (in.ToMS-in.FromMS)/(int64(secs)*1000) > KlineMaxBars {
		return op.Invalid("to_ms", fmt.Sprintf("range covers more than %d bars; split it into pages", KlineMaxBars))
	}
	return nil
}

// SymbolsIn selects the markets listed.
type SymbolsIn struct {
	Market string `json:"market,omitempty" query:"market"`
}

// SymbolRow is one listed instrument.
type SymbolRow struct {
	SID       int32  `json:"sid"`
	Symbol    string `json:"symbol"`
	ShortName string `json:"short_name"`
	Scope     string `json:"scope"`
	Asset     string `json:"asset"`
	Kind      string `json:"kind"`
	Market    string `json:"market"`
	Venue     string `json:"venue"`
}

// SymbolsOut is the symbol list of a runtime.
type SymbolsOut struct {
	Data []SymbolRow `json:"data"`
}

// DataSourcesOut is the registered data sources and their status.
type DataSourcesOut struct {
	Data []*datasource.DataSourceStatus `json:"data"`
}

// SeriesIn selects a page of one stored series.
type SeriesIn struct {
	Source    string `json:"source" query:"source" validate:"required"`
	SID       int32  `json:"sid" query:"sid" validate:"required"`
	TimeFrame string `json:"timeframe,omitempty" query:"timeframe"`
	Fields    string `json:"fields,omitempty" query:"fields" jsonschema:"Comma separated field names; omit for every field"`
	StartMS   int64  `json:"start_ms,omitempty" query:"start"`
	EndMS     int64  `json:"end_ms,omitempty" query:"end"`
	Limit     int    `json:"limit,omitempty" query:"limit"`
}

// IndicatorCatalogOut lists the cloud indicators.
type IndicatorCatalogOut struct {
	Data []map[string]any `json:"data"`
}

// CalcIndIn carries the candles an indicator is computed over.
type CalcIndIn struct {
	Name   string         `json:"name" validate:"required,max=64" jsonschema:"Indicator name from get_indicator_catalog"`
	Kline  [][]float64    `json:"kline" validate:"required,min=1,max=20000,dive,min=6,max=16" jsonschema:"Rows of [time_ms, open, high, low, close, volume], at most 20000"`
	Params []float64      `json:"params,omitempty" validate:"max=32"`
	Kwargs map[string]any `json:"kwargs,omitempty" jsonschema:"Accepted for the chart client; ignored"`
}

// CalcIndOut is the computed indicator.
type CalcIndOut struct {
	Code int `json:"code"`
	Data any `json:"data"`
}

// readHist reads the adjusted rows of one instrument; the chart route and the get_kline tool share it.
func readHist(_ context.Context, d *data.RuntimeDeps, in HistIn) (HistOut, error) {
	h := klineHandlers{deps: d}
	if err := h.validate(); err != nil {
		return HistOut{}, err
	}
	exs, err := ResolveInstrument(h.deps.Symbols, in.InstrumentRef)
	if err != nil {
		return HistOut{}, err
	}
	exchange, err := h.exchange(exs)
	if err != nil {
		return HistOut{}, err
	}
	query, release, err := h.queries(exs)
	if err != nil {
		return HistOut{}, err
	}
	defer release()
	adjs, rows, err := download.On(query).AutoFetchSeries(exchange, exs, in.TimeFrame, in.FromMS, in.ToMS, 0, true, nil)
	if err != nil {
		return HistOut{}, err
	}
	dataRows, err := ArrSeriesRows(rows)
	if err != nil {
		return HistOut{}, err
	}
	return HistOut{Adjs: adjs, Data: dataRows}, nil
}

// klineOps returns the operations that read through one runtime's data deps.
func klineOps(deps *data.RuntimeDeps) []op.Op {
	ops := []op.Op{
		op.Operation[*data.RuntimeDeps, HistIn, HistOut]{
			Meta:   op.Meta{Name: "kline_hist", Summary: "Read adjusted K-line rows of one symbol for the chart", Path: "/hist", Level: op.Read, Idempotent: true},
			Handle: readHist,
		}.Bind(deps),
		op.Operation[*data.RuntimeDeps, SymbolsIn, SymbolsOut]{
			Meta: op.Meta{Name: "list_kline_symbols", Summary: "List the instruments of the runtime's markets", Path: "/symbols", Level: op.Read, Idempotent: true},
			Handle: func(_ context.Context, d *data.RuntimeDeps, in SymbolsIn) (SymbolsOut, error) {
				if d.Symbols == nil || d.Core == nil {
					return SymbolsOut{}, fmt.Errorf("runtime symbols and core are required")
				}
				list, err := listInstruments(d.Symbols, strings.TrimSpace(in.Market))
				if err != nil {
					return SymbolsOut{}, err
				}
				out := SymbolsOut{Data: make([]SymbolRow, 0, len(list))}
				for _, exs := range list {
					out.Data = append(out.Data, SymbolRow{SID: exs.ID, Symbol: exs.Symbol, ShortName: exs.ToShort(), Scope: exs.Scope,
						Asset: exs.Asset, Kind: exs.Kind, Market: MarketLabel(d.Symbols, exs), Venue: d.Symbols.VenueOf(exs)})
				}
				return out, nil
			},
		}.Bind(deps),
		op.Operation[*data.RuntimeDeps, struct{}, DataSourcesOut]{
			Meta: op.Meta{Name: "list_data_sources", Summary: "List registered data sources and their status", Path: "/data_sources", Level: op.Read, Idempotent: true},
			Handle: func(_ context.Context, d *data.RuntimeDeps, _ struct{}) (DataSourcesOut, error) {
				if d.Catalog == nil {
					return DataSourcesOut{}, fmt.Errorf("runtime data-source catalog is required")
				}
				return DataSourcesOut{Data: d.Catalog.ListDataSourceStatus()}, nil
			},
		}.Bind(deps),
		op.Operation[*data.RuntimeDeps, SeriesIn, *SeriesResult]{
			Meta: op.Meta{Name: "get_series", Summary: "Read a page of one stored time series with its custom fields and nulls", Path: "/series", Level: op.Read, Idempotent: true,
				Paging: &op.Paging{Max: 1000, Default: 100}},
			Handle: func(ctx context.Context, d *data.RuntimeDeps, in SeriesIn) (*SeriesResult, error) {
				return QuerySeries(ctx, d, SeriesArgs{Source: in.Source, SID: in.SID, TimeFrame: in.TimeFrame, Fields: in.Fields,
					StartMS: in.StartMS, EndMS: in.EndMS, Limit: in.Limit})
			},
		}.Bind(deps),
	}
	return ops
}

// KlineSeriesOps are the series reads every runtime serves: the data-source list and the series page.
func KlineSeriesOps(deps *data.RuntimeDeps) []op.Op {
	var out []op.Op
	for _, o := range klineOps(deps) {
		if name := o.Meta().Name; name == "list_data_sources" || name == "get_series" {
			out = append(out, o)
		}
	}
	return out
}

// KlineOps are the read-only K-line routes of a runtime, with the pure indicator routes.
func KlineOps(deps *data.RuntimeDeps) []op.Op {
	return append(klineOps(deps), IndicatorOps()...)
}

// IndicatorOps are the pure indicator operations; they need no runtime.
func IndicatorOps() []op.Op {
	return []op.Op{
		op.Operation[struct{}, struct{}, IndicatorCatalogOut]{
			Meta: op.Meta{Name: "get_indicator_catalog", Summary: "List the cloud indicators that calc_indicator can compute", Path: "/all_inds", Level: op.Read, Idempotent: true},
			Handle: func(context.Context, struct{}, struct{}) (IndicatorCatalogOut, error) {
				return IndicatorCatalogOut{Data: IndicatorCatalog()}, nil
			},
		}.Bind(struct{}{}),
		op.Operation[struct{}, CalcIndIn, CalcIndOut]{
			Meta: op.Meta{Name: "calc_indicator", Method: "POST", Path: "/calc_ind", Level: op.Read, Idempotent: true,
				Summary: "Compute one technical indicator over the supplied candles without touching stored data. Use it to check an indicator's values before writing a strategy"},
			Handle: func(_ context.Context, _ struct{}, in CalcIndIn) (CalcIndOut, error) {
				res, err := CalcInd(in.Name, in.Kline, in.Params)
				if err != nil {
					return CalcIndOut{}, err
				}
				return CalcIndOut{Code: 200, Data: res}, nil
			},
		}.Bind(struct{}{}),
	}
}

// KlineToolOp is the get_kline MCP tool: the history route bounded to KlineMaxBars.
// It is MCP only (no Path); the Web chart reads kline_hist without the bound.
func KlineToolOp(deps *data.RuntimeDeps) op.Op {
	return op.Operation[*data.RuntimeDeps, KlineIn, HistOut]{
		Meta: op.Meta{Name: "get_kline", Level: op.Read, Idempotent: true,
			Summary: "Read adjusted K-line candles of one symbol. Use it to see price context around an order, signal or gap; keep the range within 1500 bars"},
		Handle: func(ctx context.Context, d *data.RuntimeDeps, in KlineIn) (HistOut, error) {
			return readHist(ctx, d, HistIn{InstrumentRef: InstrumentRef{Market: strings.TrimSpace(in.Market), Symbol: in.Symbol},
				TimeFrame: in.TimeFrame, FromMS: in.FromMS, ToMS: in.ToMS})
		},
	}.Bind(deps)
}
