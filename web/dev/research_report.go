package dev

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
)

func researchConfigFingerprint(snapshot string) any {
	var fields map[string]any
	if yaml.Unmarshal([]byte(snapshot), &fields) != nil || len(fields) == 0 {
		return nil
	}
	raw, err := yaml.Marshal(fields)
	if err != nil {
		return nil
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
}

func researchInputFingerprint(task *ormu.Task, inputs map[string]any) any {
	if inputs["configFingerprint"] == nil || inputs["strategyVersion"] == nil ||
		inputs["timeWindow"] == nil {
		return nil
	}
	raw, err := json.Marshal([]any{"banbot-research-input-v1", inputs["configFingerprint"], inputs["strategyVersion"],
		inputs["binaryVersion"], task.StartAt, task.StopAt, task.Pairs, task.Periods, btSeparate(task)})
	if err != nil {
		return nil
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
}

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

func (s *DevServer) researchRunInfo(task *ormu.Task) map[string]any {
	row := s.btCompareRow(task)
	var runtime struct {
		RunDurationMS *int64
	}
	_ = json.Unmarshal([]byte(task.Info), &runtime)
	return map[string]any{"inputs": row.Inputs, "totalFee": row.Metrics["totFee"], "durationMS": runtime.RunDurationMS}
}

type benchmarkArgs struct {
	TaskID int64  `query:"task_id" validate:"gt=0"`
	Symbol string `query:"symbol"`
}

func (s *DevServer) getResearchCurve(c *fiber.Ctx) error {
	var args btTaskID
	if err := base.VerifyArg(c, &args, base.ArgQuery); err != nil {
		return err
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return connErr
	}
	task, taskErr := getBacktestTask(c.UserContext(), qu, args.TaskID)
	conn.Close()
	if taskErr != nil {
		return taskErr
	}
	if task.Status != ormu.BtStatusDone || btSeparate(task) {
		return c.JSON(fiber.Map{"data": nil})
	}
	dirs, err := s.taskReportDirs(task)
	if err != nil {
		return err
	}
	if len(dirs) == 0 {
		return c.JSON(fiber.Map{"data": nil})
	}
	root, err := os.OpenRoot(firstReportDir(dirs, "detail.json"))
	if os.IsNotExist(err) {
		return c.JSON(fiber.Map{"data": nil})
	}
	if err != nil {
		return err
	}
	defer root.Close()
	file, err := root.Open("detail.json")
	if os.IsNotExist(err) {
		return c.JSON(fiber.Map{"data": nil})
	}
	if err != nil {
		return err
	}
	defer file.Close()
	var curve struct {
		Plots struct {
			Labels []string  `json:"labels"`
			Real   []float64 `json:"real"`
		} `json:"plots"`
		DailyEquity [][2]float64 `json:"dailyEquity"`
	}
	if err := json.NewDecoder(file).Decode(&curve); err != nil {
		return err
	}
	return c.JSON(fiber.Map{"data": curve})
}

func (s *DevServer) getBacktestBenchmark(c *fiber.Ctx) error {
	var args benchmarkArgs
	if err := base.VerifyArg(c, &args, base.ArgQuery); err != nil {
		return err
	}
	out, err := s.getBacktestBenchmarkCore(c.UserContext(), args)
	if err != nil {
		return err
	}
	return c.JSON(out)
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
