package dev

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// Bar alignment requires Unix millisecond timestamps with at least 12 digits.
const minAlignedBarTimeMS = 100_000_000_000

type dataSourceCapability struct {
	Name       string            `json:"name"`
	Timeframe  string            `json:"timeframe"`
	Timeframes []string          `json:"timeframes"`
	Tables     map[string]string `json:"tables,omitempty"`
	Flexible   bool              `json:"flexible"`
	Visibility string            `json:"visibility"`
	Download   bool              `json:"download"`
	Storage    string            `json:"storage"`
}

type dataSourceCapabilitiesOut struct {
	Data []dataSourceCapability `json:"data"`
}

func unavailable(reason string) error {
	return &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Reason: reason}
}

func (s *DevServer) dataSourceCapabilities() (dataSourceCapabilitiesOut, error) {
	if s.Data == nil || s.Data.Catalog == nil {
		return dataSourceCapabilitiesOut{}, unavailable("data catalog is unavailable")
	}
	names := s.Data.Catalog.ListDataSources()
	if !slices.Contains(names, orm.SeriesSourceKline) {
		names = append([]string{orm.SeriesSourceKline}, names...)
	}
	items := make([]dataSourceCapability, 0, len(names))
	for _, name := range names {
		visibility := "bar_close"
		frame := "1h"
		flexible := name == orm.SeriesSourceKline
		var frames []string
		var tables map[string]string
		if !flexible {
			source := s.Data.Catalog.GetDataSource(name)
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
			_, multi := source.(data.TimeFrameSeriesSource)
			flexible = len(frames) == 1 && multi
			tables = make(map[string]string, len(frames))
			for _, tf := range frames {
				if info, _, err := base.ResolveDiagnosticSeries(s.Data.Catalog, name, tf, nil); err == nil {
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
		if s.Data.Storage.IsQuestDB() {
			storage = "questdb"
		}
		items = append(items, dataSourceCapability{
			Name: name, Timeframe: frame, Timeframes: frames, Tables: tables, Flexible: flexible,
			Visibility: visibility, Download: seriesDownloadAvailable(s.Data, name), Storage: storage,
		})
	}
	return dataSourceCapabilitiesOut{Data: items}, nil
}

type diagnosticSeriesArgs struct {
	Source    string `json:"source" query:"source" validate:"required"`
	Timeframe string `json:"timeframe,omitempty" query:"timeframe"`
	SID       int32  `json:"sid,omitempty" query:"sid"`
	Start     int64  `json:"start,omitempty" query:"start"`
	End       int64  `json:"end,omitempty" query:"end"`
	Limit     int    `json:"limit,omitempty" query:"limit"`
	Fields    string `json:"fields,omitempty" query:"fields"`
}

// Validate bounds the selector, the window and the projection of a diagnostics read.
func (a *diagnosticSeriesArgs) Validate() error {
	if validateDiagnosticSeriesArgs(*a) != nil {
		return op.Invalid("arguments", "invalid source, timeframe, SID, window or projection")
	}
	return nil
}

type diagnosticSeriesResult struct {
	Schema            *base.DiagnosticSeriesSchema `json:"schema"`
	Coverage          *base.DiagnosticCoverage     `json:"coverage,omitempty"`
	CoverageError     bool                         `json:"coverage_error,omitempty"`
	ValuesError       bool                         `json:"values_error,omitempty"`
	Fields            []string                     `json:"fields,omitempty"`
	DownloadAvailable bool                         `json:"download_available,omitempty"`
	Symbol            string                       `json:"symbol,omitempty"`
	Data              []diagnosticSeriesRow        `json:"data"`
}

type diagnosticSeriesRow struct {
	TimeMS int64          `json:"time_ms"`
	EndMS  int64          `json:"end_ms"`
	Closed bool           `json:"closed"`
	Values map[string]any `json:"values"`
}

func (s *DevServer) dataSeriesDiagnostics(parent context.Context, args diagnosticSeriesArgs) (*diagnosticSeriesResult, error) {
	deps := s.Data
	if deps == nil || deps.Catalog == nil || deps.Symbols == nil || deps.Storage == nil {
		return nil, unavailable("data runtime is unavailable")
	}
	var symbol *orm.Instrument
	if args.SID > 0 {
		symbol = deps.Symbols.BySID(args.SID)
		if symbol == nil {
			return nil, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "sid", Reason: "symbol is not registered"}
		}
	}
	// K-lines are described and read from the bar table of the instrument's family.
	info, stored, err := base.ResolveDiagnosticSeries(deps.Catalog, args.Source, args.Timeframe, symbol)
	if err != nil {
		return nil, op.Invalid("source", "source or timeframe is not available")
	}
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	schema, err := base.ReadDiagnosticSeriesSchema(ctx, deps.Storage, info, stored, symbol)
	if err != nil {
		return nil, unavailable("series schema could not be read")
	}
	result := diagnosticSeriesResult{Schema: schema, Data: []diagnosticSeriesRow{}}
	if symbol == nil {
		return &result, nil
	}
	result.Symbol = symbol.Symbol
	// a download runs on the data venue of the instrument's market; an instrument outside every market has none
	if market := deps.Symbols.MarketOf(symbol); market != nil {
		scoped := deps.ForMarket(market)
		result.DownloadAvailable = scoped.Exchange != nil && seriesDownloadAvailable(scoped, info.Name) &&
			seriesDownloadSupportsSymbol(scoped.Exchange, info.Name, symbol)
	}
	fields, err := base.DiagnosticValueFields(schema, args.Fields)
	if err != nil {
		return nil, op.Invalid("fields", err.Error())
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
		result.Data = append(result.Data, diagnosticSeriesRow{row.TimeMS, row.EndMS, row.Closed, row.Values})
	}
	return &result, nil
}

func validateDiagnosticSeriesArgs(args diagnosticSeriesArgs) error {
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
	if args.SID > 0 && args.Source == orm.SeriesSourceKline && args.Start < minAlignedBarTimeMS {
		return fmt.Errorf("invalid K-line timestamp")
	}
	return nil
}

// The production dev listener requires Basic Auth off loopback. Apply an
// origin check as well so a different site cannot use the local browser's
// credentials or the password-free loopback listener.
func sameOriginDataDiagnostic(next fiber.Handler) fiber.Handler {
	return func(c *fiber.Ctx) error {
		host := string(c.Request().Header.Host())
		if c.Locals(devWebAuthUserKey{}) != "banbot" && !localDiagnosticHost(host) {
			return fiber.ErrUnauthorized
		}
		c.Set(fiber.HeaderCacheControl, "no-store")
		if !sameOriginDevRequest(c) {
			return fiber.ErrForbidden
		}
		return next(c)
	}
}

// diagnosticGuard is sameOriginDataDiagnostic as route middleware.
func diagnosticGuard() fiber.Handler {
	return sameOriginDataDiagnostic(func(c *fiber.Ctx) error { return c.Next() })
}

type devWebAuthUserKey struct{}

func localDiagnosticHost(host string) bool {
	name, _, err := net.SplitHostPort(host)
	if err != nil {
		name = strings.Trim(host, "[]")
	}
	return strings.EqualFold(name, "localhost") || net.ParseIP(name).IsLoopback()
}
