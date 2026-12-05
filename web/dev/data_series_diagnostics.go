package dev

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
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

func (s *DevServer) getDataSourceCapabilities(c *fiber.Ctx) error {
	if s.Data == nil || s.Data.Catalog == nil {
		return fiber.NewError(fiber.StatusServiceUnavailable, "data catalog is unavailable")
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
				if info, _, err := base.ResolveDiagnosticSeries(s.Data.Catalog, name, tf); err == nil {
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
	return c.JSON(fiber.Map{"data": items})
}

type diagnosticSeriesArgs struct {
	Source    string `query:"source"`
	Timeframe string `query:"timeframe"`
	SID       int32  `query:"sid"`
	Start     int64  `query:"start"`
	End       int64  `query:"end"`
	Limit     int    `query:"limit"`
	Fields    string `query:"fields"`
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

func (s *DevServer) getDataSeriesDiagnostics(c *fiber.Ctx) error {
	var args diagnosticSeriesArgs
	if err := c.QueryParser(&args); err != nil || validateDiagnosticSeriesArgs(args) != nil {
		return fiber.NewError(fiber.StatusBadRequest, "invalid source, timeframe, SID, window or projection")
	}
	deps := s.Data
	if deps == nil || deps.Catalog == nil || deps.Symbols == nil || deps.Storage == nil {
		return fiber.NewError(fiber.StatusServiceUnavailable, "data runtime is unavailable")
	}
	info, stored, err := base.ResolveDiagnosticSeries(deps.Catalog, args.Source, args.Timeframe)
	if err != nil {
		return fiber.NewError(fiber.StatusBadRequest, "source or timeframe is not available")
	}
	var symbol *orm.ExSymbol
	if args.SID > 0 {
		symbol = deps.Symbols.GetSymbolByID(args.SID)
		if symbol == nil {
			return fiber.NewError(fiber.StatusNotFound, "symbol is not registered")
		}
	}
	ctx, cancel := context.WithTimeout(c.UserContext(), 8*time.Second)
	defer cancel()
	schema, err := base.ReadDiagnosticSeriesSchema(ctx, deps.Storage, info, stored)
	if err != nil {
		return fiber.NewError(fiber.StatusServiceUnavailable, "series schema could not be read")
	}
	result := diagnosticSeriesResult{Schema: schema, Data: []diagnosticSeriesRow{}}
	if symbol == nil {
		return c.JSON(result)
	}
	result.Symbol = symbol.Symbol
	exchange, market, identityErr := deps.ResolveIdentity()
	result.DownloadAvailable = identityErr == nil && symbol.Exchange == exchange && symbol.Market == market &&
		seriesDownloadAvailable(deps, info.Name) && seriesDownloadSupportsSymbol(deps.Exchange, info.Name, symbol)
	fields, err := base.DiagnosticValueFields(schema, args.Fields)
	if err != nil {
		return fiber.NewError(fiber.StatusBadRequest, err.Error())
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
	return c.JSON(result)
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
		if c.Get("Sec-Fetch-Site") == "cross-site" {
			return fiber.ErrForbidden
		}
		if origin := c.Get(fiber.HeaderOrigin); origin != "" {
			parsed, err := url.Parse(origin)
			if err != nil || parsed.User != nil || parsed.Path != "" ||
				(parsed.Scheme != "http" && parsed.Scheme != "https") || !strings.EqualFold(parsed.Host, host) {
				return fiber.ErrForbidden
			}
		}
		c.Set(fiber.HeaderCacheControl, "no-store")
		return next(c)
	}
}

type devWebAuthUserKey struct{}

func localDiagnosticHost(host string) bool {
	name, _, err := net.SplitHostPort(host)
	if err != nil {
		name = strings.Trim(host, "[]")
	}
	return strings.EqualFold(name, "localhost") || net.ParseIP(name).IsLoopback()
}
