package research

import (
	"context"
	"math"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/web/workspace/report"

	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/banbox/banbot/web/workspace/fail"
)

// BenchmarkInput is a finished backtest to compare with buy-and-hold: its window, its configuration snapshot
// and the benchmark symbol (empty: the first pair of the configuration).
type BenchmarkInput struct {
	StartMS, EndMS int64
	Snapshot       string
	Symbol         string
}

// Benchmark reads the daily closes of a benchmark symbol over the report window and returns the buy-and-hold
// curve in percent.
func Benchmark(parent context.Context, deps *data.RuntimeDeps, dataDir string, in BenchmarkInput) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	start, end := in.StartMS, in.EndMS
	const maxDays = 12000
	if start <= 0 || end <= start || end-start > maxDays*int64(24*time.Hour/time.Millisecond) {
		return nil, fail.WithStatus(400, "benchmark requires a completed report with a supported time window")
	}
	spec, _, parseErr := config.ParseStored([]byte(in.Snapshot), "task.yml", config.EnvDisabled())
	if parseErr != nil || len(spec.View().Markets) == 0 {
		return nil, fail.WithStatus(400, "benchmark requires markets in the config snapshot")
	}
	cfg := spec.View()
	symbolName := in.Symbol
	if symbolName == "" {
		for _, policy := range cfg.TimeSeriesPolicies() {
			if len(policy.Pairs) > 0 {
				symbolName = policy.Pairs[0]
				break
			}
		}
		if symbolName == "" && len(cfg.Pairs) > 0 {
			symbolName = cfg.Pairs[0]
		}
	}
	if deps == nil || deps.Storage == nil || deps.Storage.ValidateConfig(cfg.Database, dataDir) != nil {
		return nil, fail.WithStatus(400, "report database does not match the local data runtime")
	}
	if deps.Symbols == nil {
		return nil, fail.WithStatus(503, "symbol registry is unavailable")
	}
	// the benchmark symbol resolves in the report's markets, as far as this runtime has them
	var labels []string
	for _, label := range cfg.MarketLabels() {
		if wdata.Markets(deps).Get(label) != nil {
			labels = append(labels, label)
		}
	}
	if len(labels) == 0 {
		return nil, fail.WithStatus(400, "the report markets are not markets of the local data runtime")
	}
	market, canonical, findErr := deps.Symbols.FindMarket(symbolName, labels, cfg.BaseCurrency)
	var symbol *orm.Instrument
	if findErr == nil {
		symbol, _ = deps.Symbols.ResolveIn(market, canonical)
	}
	if symbol == nil {
		return nil, fail.WithStatus(400, "select a local benchmark symbol of the report markets")
	}
	scoped := deps.ForMarket(market)
	sess, dbConn, dbErr := wdata.Conn(ctx, scoped)
	if dbErr != nil {
		return nil, dbErr
	}
	defer dbConn.Release()
	query := sess.WithKlineRuntimeOptions(scoped.KlineOptions()).WithReadContext(ctx)
	rows, readErr := series.On(query).Read(parent, series.ReadRequest{Ins: symbol, TimeFrame: "1d", Fields: []string{"close"}, StartMS: start, EndMS: end, Limit: maxDays, WithUnfinished: false})
	if readErr != nil {
		return nil, readErr
	}
	points := HoldBenchmark(rows, start, end)
	if len(points) < 2 {
		return nil, fail.WithStatus(404, "benchmark needs two valid daily closes inside the report window")
	}
	return map[string]any{"data": map[string]any{"symbol": symbol.Symbol, "market": market.Label, "venue": market.DataVenueID(), "points": points}}, nil
}

// HoldBenchmark turns closed daily bars into the percent return of holding from the first valid close.
func HoldBenchmark(rows []*orm.DataSeries, start, end int64) [][2]float64 {
	points := make([][2]float64, 0, len(rows))
	var basePrice float64
	last := start
	for _, row := range rows {
		if row == nil || row.TimeMS < start || row.EndMS > end || row.EndMS <= last || !row.Closed {
			continue
		}
		close, ok := row.FloatValueDefault("close")
		if !ok || close <= 0 || math.IsNaN(close) || math.IsInf(close, 0) {
			continue
		}
		if basePrice == 0 {
			basePrice = close
		}
		value := (close/basePrice - 1) * 100
		if !math.IsInf(value, 0) {
			points = append(points, [2]float64{float64(row.EndMS), value})
			last = row.EndMS
		}
	}
	return points
}

// BacktestBenchmark compares a completed backtest with buy-and-hold of symbol over the report window.
func BacktestBenchmark(ctx context.Context, reports *report.Service, deps *data.RuntimeDeps, dataDir string, taskID int64, symbol string) (map[string]any, error) {
	task, snapshot, err := reports.Snapshot(ctx, taskID, true)
	if err != nil {
		return nil, err
	}
	if task.Status != ormu.BtStatusDone {
		return nil, &fail.Error{Kind: fail.KindInvalid, Status: 400, Reason: "benchmark requires a completed report with a supported time window"}
	}
	return Benchmark(ctx, deps, dataDir, BenchmarkInput{StartMS: task.StartAt, EndMS: task.StopAt, Snapshot: snapshot, Symbol: symbol})
}
