package data

import (
	"context"
	"fmt"
	"slices"
	"time"

	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/web/workspace/fail"

	bdata "github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
)

// Bar alignment requires Unix millisecond timestamps with at least 12 digits.
const MinAlignedBarTimeMS = 100_000_000_000

// SourceCapability describes one data source of the runtime.
type SourceCapability struct {
	Name       string            `json:"name"`
	Timeframe  string            `json:"timeframe"`
	Timeframes []string          `json:"timeframes"`
	Tables     map[string]string `json:"tables,omitempty"`
	Flexible   bool              `json:"flexible"`
	Visibility string            `json:"visibility"`
	Download   bool              `json:"download"`
	Storage    string            `json:"storage"`
}

// SourceCapabilitiesOut is the capabilities reply.
type SourceCapabilitiesOut struct {
	Data []SourceCapability `json:"data"`
}

// SourceCapabilities lists the data sources of the runtime with their timeframes and download support.
func SourceCapabilities(deps *bdata.RuntimeDeps) (SourceCapabilitiesOut, error) {
	if deps == nil || deps.Catalog == nil {
		return SourceCapabilitiesOut{}, fail.Unavailable("data catalog is unavailable")
	}
	names := deps.Catalog.ListDataSources()
	if !slices.Contains(names, orm.SeriesSourceKline) {
		names = append([]string{orm.SeriesSourceKline}, names...)
	}
	items := make([]SourceCapability, 0, len(names))
	for _, name := range names {
		visibility := "bar_close"
		frame := "1h"
		flexible := name == orm.SeriesSourceKline
		var frames []string
		var tables map[string]string
		if !flexible {
			source := deps.Catalog.GetDataSource(name)
			if source == nil || source.Info() == nil {
				continue
			}
			frame = source.Info().TimeFrame
			switch {
			case name == orm.SeriesSourceOpenInterest:
				frames = orm.OpenInterestTimeFrames()
			case orm.IsPriceKlineSource(name):
				frames = orm.PriceKlineTimeFrames()
			default:
				frames = []string{frame}
			}
			_, multi := source.(datasource.TimeFrameSeriesSource)
			flexible = len(frames) == 1 && multi
			tables = make(map[string]string, len(frames))
			for _, tf := range frames {
				if info, _, err := base.ResolveDiagnosticSeries(deps.Catalog, name, tf, nil); err == nil {
					tables[tf] = info.Binding.Table
				}
			}
			if frame == "event" {
				visibility = "observation"
			}
		}
		if frames == nil {
			frames = []string{"1m", "5m", "15m", "1h", "1d"}
		}
		storage := "timescale"
		if deps.Storage.IsQuestDB() {
			storage = "questdb"
		}
		items = append(items, SourceCapability{
			Name: name, Timeframe: frame, Timeframes: frames, Tables: tables, Flexible: flexible,
			Visibility: visibility, Download: DownloadAvailable(deps, name), Storage: storage,
		})
	}
	return SourceCapabilitiesOut{Data: items}, nil
}

// SeriesArgs selects one stored series and a window of it.
type SeriesArgs struct {
	Source    string `json:"source" query:"source" validate:"required"`
	Timeframe string `json:"timeframe,omitempty" query:"timeframe"`
	SID       int32  `json:"sid,omitempty" query:"sid"`
	Start     int64  `json:"start,omitempty" query:"start"`
	End       int64  `json:"end,omitempty" query:"end"`
	Limit     int    `json:"limit,omitempty" query:"limit"`
	Fields    string `json:"fields,omitempty" query:"fields"`
}

// ValidateSeriesArgs bounds the selector, the window and the projection of a diagnostics read.
func ValidateSeriesArgs(args SeriesArgs) error {
	if validateSeriesArgs(args) != nil {
		return fail.Invalid("arguments", "invalid source, timeframe, SID, window or projection")
	}
	return nil
}

// SeriesResult is the diagnostics of one series: schema, coverage and a page of values.
type SeriesResult struct {
	Schema            *base.DiagnosticSeriesSchema `json:"schema"`
	Coverage          *base.DiagnosticCoverage     `json:"coverage,omitempty"`
	CoverageError     bool                         `json:"coverage_error,omitempty"`
	ValuesError       bool                         `json:"values_error,omitempty"`
	Fields            []string                     `json:"fields,omitempty"`
	DownloadAvailable bool                         `json:"download_available,omitempty"`
	Symbol            string                       `json:"symbol,omitempty"`
	Data              []SeriesRow                  `json:"data"`
}

// SeriesRow is one value row of a diagnostics read.
type SeriesRow struct {
	TimeMS int64          `json:"time_ms"`
	EndMS  int64          `json:"end_ms"`
	Closed bool           `json:"closed"`
	Values map[string]any `json:"values"`
}

// SeriesDiagnostics reads the schema, coverage and a page of values of one stored series.
func SeriesDiagnostics(parent context.Context, deps *bdata.RuntimeDeps, args SeriesArgs) (*SeriesResult, error) {
	if deps == nil || deps.Catalog == nil || deps.Symbols == nil || deps.Storage == nil {
		return nil, fail.Unavailable("data runtime is unavailable")
	}
	var symbol *orm.Instrument
	if args.SID > 0 {
		symbol = deps.Symbols.BySID(args.SID)
		if symbol == nil {
			return nil, fail.NotFound("sid", "symbol is not registered")
		}
	}
	// K-lines are described and read from the bar table of the instrument's family.
	info, stored, err := base.ResolveDiagnosticSeries(deps.Catalog, args.Source, args.Timeframe, symbol)
	if err != nil {
		return nil, fail.Invalid("source", "source or timeframe is not available")
	}
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	schema, err := base.ReadDiagnosticSeriesSchema(ctx, deps.Storage, info, stored, symbol)
	if err != nil {
		return nil, fail.Unavailable("series schema could not be read")
	}
	result := SeriesResult{Schema: schema, Data: []SeriesRow{}}
	if symbol == nil {
		return &result, nil
	}
	result.Symbol = symbol.Symbol
	// a download runs on the data venue of the instrument's market; an instrument outside every market has none
	if market := deps.Symbols.MarketOf(symbol); market != nil {
		scoped := deps.ForMarket(market)
		result.DownloadAvailable = scoped.Exchange != nil && DownloadAvailable(scoped, info.Name) &&
			DownloadSupportsSymbol(scoped.Exchange, info.Name, symbol)
	}
	fields, err := base.DiagnosticValueFields(schema, args.Fields)
	if err != nil {
		return nil, fail.Invalid("fields", err.Error())
	}
	result.Fields = fields
	result.Coverage, err = base.ReadDiagnosticCoverage(ctx, deps.Storage, info, stored, args.SID, args.Start, args.End)
	result.CoverageError = err != nil
	if result.CoverageError {
		result.Coverage = nil
	}
	limit := args.Limit
	if limit == 0 {
		limit = 100
	}
	rows, err := base.ReadDiagnosticSeriesValues(ctx, deps, info, symbol, fields, args.Start, args.End, limit)
	result.ValuesError = err != nil
	for _, row := range rows {
		result.Data = append(result.Data, SeriesRow{row.TimeMS, row.EndMS, row.Closed, row.Values})
	}
	return &result, nil
}

func validateSeriesArgs(args SeriesArgs) error {
	if args.Source == "" || len(args.Source) > 128 || len(args.Timeframe) > 24 || len(args.Fields) > 4096 {
		return fmt.Errorf("invalid series selector")
	}
	if args.SID < 0 || args.Limit < 0 || args.Limit > 1000 {
		return fmt.Errorf("invalid SID or limit")
	}
	if args.SID > 0 && (args.Start <= 0 || args.End <= args.Start || args.End > 253402300799999 ||
		args.End-args.Start > 366*24*time.Hour.Milliseconds()) {
		return fmt.Errorf("invalid series window")
	}
	if args.SID > 0 && args.Source == orm.SeriesSourceKline && args.Start < MinAlignedBarTimeMS {
		return fmt.Errorf("invalid K-line timestamp")
	}
	return nil
}
