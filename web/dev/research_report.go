package dev

import (
	"context"
	"encoding/json"
	"math"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
)

func withResearchRuntime(info string, elapsed time.Duration) string {
	fields := map[string]any{}
	if info != "" && (json.Unmarshal([]byte(info), &fields) != nil || fields == nil) {
		fields = map[string]any{"info": info}
	}
	fields["binaryVersion"] = core.Version
	fields["runDurationMS"] = elapsed.Milliseconds()
	raw, err := json.Marshal(fields)
	if err != nil {
		return info
	}
	return string(raw)
}

type benchmarkArgs struct {
	TaskID int64  `json:"task_id" query:"task_id" validate:"gt=0"`
	Symbol string `json:"symbol,omitempty" query:"symbol"`
}

func (s *DevServer) getResearchCurve(ctx context.Context, args btTaskID) (*report.Curve, error) {
	curve, err := s.reports().Curve(ctx, args.TaskID)
	return curve, reportErr(err)
}

func (s *DevServer) getBacktestBenchmark(ctx context.Context, args benchmarkArgs) (map[string]any, error) {
	out, err := s.getBacktestBenchmarkCore(ctx, args)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *DevServer) getBacktestBenchmarkCore(parent context.Context, args benchmarkArgs) (fiber.Map, error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	qu, conn, err := s.Conn()
	if err != nil {
		return nil, err
	}
	task, taskErr := getBacktestTask(ctx, qu, args.TaskID)
	conn.Close()
	if taskErr != nil {
		return nil, taskErr
	}
	start, end := task.StartAt, task.StopAt
	const maxDays = 12000
	if task.Status != ormu.BtStatusDone || start <= 0 || end <= start || end-start > maxDays*int64(24*time.Hour/time.Millisecond) {
		return nil, fiber.NewError(fiber.StatusBadRequest, "benchmark requires a completed report with a supported time window")
	}
	snapshot, snapshotErr := s.backtestSnapshot(task)
	if snapshotErr != nil {
		return nil, snapshotErr
	}
	cfg, parseErr := config.ParseUnifiedYAML([]byte(snapshot), "task.yml")
	if parseErr != nil || len(cfg.Root.Markets) == 0 {
		return nil, fiber.NewError(fiber.StatusBadRequest, "benchmark requires markets in the config snapshot")
	}
	if args.Symbol == "" {
		for _, policy := range cfg.RunPolicy {
			if policy.Engine == config.EngineTimeSeries && len(policy.Pairs) > 0 {
				args.Symbol = policy.Pairs[0]
				break
			}
		}
		if args.Symbol == "" && len(cfg.Root.Pairs) > 0 {
			args.Symbol = cfg.Root.Pairs[0]
		}
	}
	if s.Data == nil || s.Data.Storage == nil || s.Data.Storage.ValidateConfig(cfg.Root.Database, s.DataDir()) != nil {
		return nil, fiber.NewError(fiber.StatusBadRequest, "report database does not match the local data runtime")
	}
	if s.Data.Symbols == nil {
		return nil, fiber.NewError(fiber.StatusServiceUnavailable, "symbol registry is unavailable")
	}
	// the benchmark symbol resolves in the report's markets, as far as this runtime has them
	var labels []string
	for _, label := range cfg.Root.MarketLabels() {
		if s.markets().Get(label) != nil {
			labels = append(labels, label)
		}
	}
	if len(labels) == 0 {
		return nil, fiber.NewError(fiber.StatusBadRequest, "the report markets are not markets of the local data runtime")
	}
	market, canonical, findErr := s.Data.Symbols.FindMarket(args.Symbol, labels, cfg.Root.BaseCurrency)
	var symbol *orm.Instrument
	if findErr == nil {
		symbol, _ = s.Data.Symbols.ResolveIn(market, canonical)
	}
	if symbol == nil {
		return nil, fiber.NewError(fiber.StatusBadRequest, "select a local benchmark symbol of the report markets")
	}
	deps := s.Data.ForMarket(market)
	sess, dbConn, dbErr := dataConnFor(ctx, deps)
	if dbErr != nil {
		return nil, dbErr
	}
	defer dbConn.Release()
	query := sess.WithKlineRuntimeOptions(deps.KlineOptions()).WithReadContext(ctx)
	rows, readErr := query.Read(parent, orm.ReadRequest{Ins: symbol, TimeFrame: "1d", Fields: []string{"close"}, StartMS: start, EndMS: end, Limit: maxDays, WithUnfinished: false})
	if readErr != nil {
		return nil, readErr
	}
	points := holdBenchmark(rows, start, end)
	if len(points) < 2 {
		return nil, fiber.NewError(fiber.StatusNotFound, "benchmark needs two valid daily closes inside the report window")
	}
	return fiber.Map{"data": fiber.Map{"symbol": symbol.Symbol, "market": market.Label, "venue": market.DataVenueID(), "points": points}}, nil
}

func holdBenchmark(rows []*orm.DataSeries, start, end int64) [][2]float64 {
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
