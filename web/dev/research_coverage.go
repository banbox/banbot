package dev

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
)

type backtestCoverage struct {
	SID       int32      `json:"sid,omitempty"`
	Pair      string     `json:"pair"`
	Exchange  string     `json:"exchange"`
	Market    string     `json:"market"`
	Timeframe string     `json:"timeframe"`
	StartMS   int64      `json:"start_ms"`
	EndMS     int64      `json:"end_ms"`
	Gaps      [][2]int64 `json:"gaps,omitempty"`
	Unchecked bool       `json:"unchecked,omitempty"`
}

func (s *DevServer) inspectBacktestCoverage(ctx context.Context, spec *config.RunSpec, report *BacktestInspection) {
	if !slices.Contains(report.Engines, config.EngineTimeSeries) {
		return
	}
	cfg := backtestTaskConfig(spec)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, complete := s.backtestCoverage(ctx, cfg, spec)
	report.DataCoverage, report.DataChecked = rows, complete
	if complete {
		report.Warnings = slices.DeleteFunc(report.Warnings, func(issue PreflightIssue) bool {
			return issue.Code == "data_not_checked"
		})
	}
}

func (s *DevServer) backtestCoverage(ctx context.Context, cfg *config.Config, spec *config.RunSpec) ([]backtestCoverage, bool) {
	if cfg.TimeRange == nil || cfg.TimeRange.StartMS >= cfg.TimeRange.EndMS || cfg.Exchange == nil {
		return nil, false
	}
	deps, cleanup, err := s.dataFor(ctx, cfg.Exchange.Name, cfg.MarketType)
	if err != nil {
		return nil, false
	}
	defer cleanup()
	if deps.Symbols == nil || deps.Storage == nil || deps.Storage.ValidateConfig(cfg.Database, s.DataDir()) != nil {
		return nil, false
	}
	sess, conn, err := dataConnFor(ctx, deps)
	if err != nil {
		return nil, false
	}
	defer conn.Release()

	complete := !slices.Contains(spec.Engines(), config.EngineFactor) && cfg.HistoricalCoverage == nil && len(cfg.PairFilters) == 0 &&
		(cfg.PairMgr == nil || !cfg.PairMgr.ForceFilters)
	start, end := cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	var rows []backtestCoverage
	type coverageKey struct{ pair, frame string }
	seen := make(map[coverageKey]bool)
	tables := make(map[string]string)
	type symbolRanges struct {
		symbol *orm.ExSymbol
		ranges []*orm.SRange
		err    error
	}
	byPair := make(map[string]symbolRanges)
	for _, policy := range spec.Config().RunPolicy {
		if policy.Engine != config.EngineTimeSeries {
			continue
		}
		pairs, frames := policy.Pairs, policy.RunTimeframes
		if len(pairs) == 0 {
			pairs = cfg.Pairs
		}
		if len(frames) == 0 {
			frames = cfg.RunTimeframes
		}
		if len(pairs) == 0 || len(frames) == 0 {
			complete = false
		}
		for _, pair := range pairs {
			if strings.ContainsAny(pair, "*?") {
				complete = false
				continue
			}
			if ctx.Err() != nil {
				return rows, false
			}
			data, cached := byPair[pair]
			if !cached {
				data.symbol = deps.Symbols.GetExSymbol2(cfg.Exchange.Name, cfg.MarketType, pair)
				if data.symbol != nil {
					data.ranges, data.err = sess.ListSRangesBySid(ctx, data.symbol.ID)
				}
				byPair[pair] = data
			}
			for _, frame := range frames {
				key := coverageKey{pair, frame}
				if seen[key] {
					continue
				}
				seen[key] = true
				if len(rows) == 200 || ctx.Err() != nil {
					return rows, false
				}
				table, cached := tables[frame]
				if !cached {
					storageFrame, err := orm.PhysicalKlineStorageTimeframe(frame)
					if err == nil {
						table = "kline_" + storageFrame
					}
					tables[frame] = table
				}
				row := backtestCoverage{Pair: pair, Exchange: cfg.Exchange.Name, Market: cfg.MarketType,
					Timeframe: frame, StartMS: start, EndMS: end, Unchecked: data.symbol == nil || data.err != nil || table == ""}
				if data.symbol != nil {
					row.SID = data.symbol.ID
				}
				if row.Unchecked {
					complete = false
				} else {
					row.Gaps = coverageGaps(data.ranges, table, start, end)
				}
				rows = append(rows, row)
			}
		}
	}
	return rows, complete && len(rows) > 0
}

func coverageGaps(ranges []*orm.SRange, table string, start, end int64) [][2]int64 {
	var covered [][2]int64
	for _, r := range ranges {
		if r.Table == table && r.Timeframe == strings.TrimPrefix(table, "kline_") && r.HasData && r.StartMs < end && r.StopMs > start {
			covered = append(covered, [2]int64{max(start, r.StartMs), min(end, r.StopMs)})
		}
	}
	slices.SortFunc(covered, func(a, b [2]int64) int {
		if a[0] < b[0] {
			return -1
		}
		if a[0] > b[0] {
			return 1
		}
		return 0
	})
	var gaps [][2]int64
	for _, r := range covered {
		if r[0] > start {
			gaps = append(gaps, [2]int64{start, r[0]})
		}
		start = max(start, r[1])
	}
	if start < end {
		gaps = append(gaps, [2]int64{start, end})
	}
	return gaps
}
