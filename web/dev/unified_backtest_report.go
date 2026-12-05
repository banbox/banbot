package dev

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

// The aggregate is published by the ordinary backtest command after cleanup.
// Its strategy results are preserved without fabricating legacy TS metrics.
type unifiedBacktestReport struct {
	Version int
	Status  string
	Errors  []string `json:",omitempty"`
	Results []runner.Result
}

func webBacktestArgs(spec *config.RunSpec, taskPath string, separate bool) string {
	outPath := taskPath
	if slices.Contains(spec.Engines(), config.EngineFactor) {
		// The task root owns config/logs; unified entry reserves a fresh run
		// directory below it instead of allocating an unrelated sibling.
		outPath += "/run"
	}
	args := fmt.Sprintf("-out %s -prg uiPrg -no-default -config %s/config.yml", outPath, taskPath)
	if separate {
		args = "-separate " + args
	}
	return args
}

func readUnifiedBacktestReport(base string) (*unifiedBacktestReport, string, error) {
	for _, dir := range []string{base, filepath.Join(base, "run")} {
		raw, err := os.ReadFile(filepath.Join(dir, "run.json"))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		report, err := decodeUnifiedBacktestReport(raw)
		return report, dir, err
	}
	return nil, "", nil
}

func decodeUnifiedBacktestReport(raw []byte) (*unifiedBacktestReport, error) {
	var report unifiedBacktestReport
	if err := json.Unmarshal(raw, &report); err != nil {
		return nil, fmt.Errorf("unified backtest artifact: %w", err)
	}
	if report.Version != 1 || (report.Status != "complete" && report.Status != "incomplete") {
		return nil, fmt.Errorf("unsupported unified backtest artifact version/status")
	}
	return &report, nil
}

func collectUnifiedBtTask(rootDir, relPath string) (*ormu.Task, error) {
	base, err := resolveReportRoot(rootDir, relPath)
	if err != nil {
		return nil, err
	}
	report, reportDir, err := readUnifiedBacktestReport(base)
	if err != nil || report == nil {
		return nil, err
	}
	spec, specErr := config.LoadRunSpec(&config.CmdArgs{Configs: []string{filepath.Join(reportDir, "config.yml")}, NoDefault: true}, false)
	if specErr != nil {
		return nil, specErr
	}
	cfg := backtestTaskConfig(spec)
	status := int64(ormu.BtStatusDone)
	if report.Status != "complete" || len(report.Errors) > 0 || len(report.Results) == 0 {
		status = ormu.BtStatusFail
	}
	for _, result := range report.Results {
		if result.Unresolved > 0 {
			status = ormu.BtStatusFail
		}
	}
	reportPath, err := filepath.Rel(rootDir, reportDir)
	if err != nil {
		return nil, err
	}
	info, err := json.Marshal(map[string]any{"unified": true, "reportPaths": []string{filepath.ToSlash(reportPath)}, "run": report})
	if err != nil {
		return nil, err
	}
	fileInfo, err := os.Stat(filepath.Join(reportDir, "run.json"))
	if err != nil {
		return nil, err
	}
	start, stop := int64(0), int64(0)
	if cfg.TimeRange != nil {
		start, stop = cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	}
	return &ormu.Task{Mode: "backtest", Path: relPath, Strats: strings.Join(cfg.Strats(), ","), Periods: strings.Join(cfg.RunTimeFrames(), ","), Pairs: cfg.ShowPairs(),
		CreateAt: fileInfo.ModTime().UnixMilli(), StartAt: start, StopAt: stop, Status: status, Progress: 1, Info: string(info)}, nil
}

const factorTimelinePageSize = 50
const factorTimelinePanelLimit = 5000

type factorTimelineDecision struct {
	Line        int    `json:"line"`
	Time        int64  `json:"time"`
	PortfolioID string `json:"portfolioId"`
	snapshotID  string
}

type factorTimeline struct {
	Decisions      []factorTimelineDecision `json:"decisions"`
	More           bool                     `json:"more"`
	Partial        bool                     `json:"partial"`
	Resolved       json.RawMessage          `json:"resolved,omitempty"`
	Decision       json.RawMessage          `json:"decision,omitempty"`
	Acceptance     json.RawMessage          `json:"acceptance,omitempty"`
	Panel          []factorPanelRow         `json:"panel,omitempty"`
	Ambiguous      bool                     `json:"ambiguous,omitempty"`
	PanelTruncated bool                     `json:"panelTruncated,omitempty"`
}

type factorPanelRow struct {
	SID      int32
	Column   string
	Value    json.RawMessage
	Validity string
}

type factorEventHeader struct {
	Kind, PortfolioID, SnapshotID string
	DecisionTime                  int64
	Spec                          *struct {
		StrategyID, AccountID, SnapshotID string
	}
	Portfolio *struct {
		ID   string `json:"id"`
		Spec struct {
			StrategyID, AccountID, SnapshotID string
		} `json:"spec"`
	}
}

func (e factorEventHeader) target(line int, result runner.Result) (factorTimelineDecision, bool) {
	id := e.PortfolioID
	spec := e.Spec
	if e.Portfolio != nil {
		id, spec = e.Portfolio.ID, &e.Portfolio.Spec
	}
	if id == "" || spec == nil || spec.StrategyID != result.StrategyID || spec.AccountID != result.AccountID {
		return factorTimelineDecision{}, false
	}
	return factorTimelineDecision{Line: line, Time: e.DecisionTime, PortfolioID: id, snapshotID: spec.SnapshotID}, true
}

// JSONOutput writes complete rows, but an interrupted copy may have a broken
// tail or missing lines. Keep the readable records and signal the gap.
func scanFactorEvents(ctx context.Context, reader io.Reader, visit func(int, []byte, factorEventHeader)) (bool, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64<<10), 16<<20)
	partial := false
	for line := 1; scanner.Scan(); line++ {
		if err := ctx.Err(); err != nil {
			return partial, err
		}
		raw := scanner.Bytes()
		var event factorEventHeader
		if err := json.Unmarshal(raw, &event); err != nil {
			partial = true
			continue
		}
		visit(line, raw, event)
	}
	return partial, scanner.Err()
}

func readFactorTimeline(ctx context.Context, events io.ReadSeeker, result runner.Result, offset, selected int, sharedPanel bool) (factorTimeline, error) {
	report := factorTimeline{Decisions: []factorTimelineDecision{}}
	var decision factorTimelineDecision
	count := 0
	partial, err := scanFactorEvents(ctx, events, func(line int, raw []byte, event factorEventHeader) {
		switch event.Kind {
		case "decision", "allocation-decision":
			target, ok := event.target(line, result)
			if !ok {
				return
			}
			if count >= offset && len(report.Decisions) < factorTimelinePageSize {
				report.Decisions = append(report.Decisions, target)
			} else if count >= offset {
				report.More = true
			}
			count++
			if line == selected {
				decision = target
				report.Decision = slices.Clone(raw)
			}
		case "target-accepted", "allocation-accepted", "execution":
			id := event.PortfolioID
			if event.Portfolio != nil {
				id = event.Portfolio.ID
			}
			if id != "" && id == decision.PortfolioID {
				report.Acceptance = slices.Clone(raw)
			}
		}
	})
	if err != nil {
		return report, err
	}
	report.Partial = partial
	if decision.snapshotID == "" {
		return report, nil
	}
	if _, err := events.Seek(0, io.SeekStart); err != nil {
		return report, err
	}
	type panelKey struct {
		sid    int32
		column string
	}
	seen := map[panelKey]factorPanelRow{}
	_, err = scanFactorEvents(ctx, events, func(_ int, raw []byte, event factorEventHeader) {
		if event.Kind != "" || event.SnapshotID != decision.snapshotID || event.DecisionTime != decision.Time {
			return
		}
		var row factorPanelRow
		if err := json.Unmarshal(raw, &row); err != nil || row.SID <= 0 || row.Column == "" || row.Value == nil {
			report.Partial = true
			return
		}
		// Panel rows carry snapshot identity, but lack a strategy or plan ID.
		// A run containing multiple plans cannot vouch for this snapshot's columns.
		if sharedPanel {
			report.Ambiguous = true
			return
		}
		key := panelKey{row.SID, row.Column}
		if previous, ok := seen[key]; ok {
			report.Ambiguous = report.Ambiguous || string(previous.Value) != string(row.Value) || previous.Validity != row.Validity
			return
		}
		if len(report.Panel) == factorTimelinePanelLimit {
			report.PanelTruncated = true
			return
		}
		seen[key] = row
		report.Panel = append(report.Panel, row)
	})
	if report.Ambiguous {
		report.Panel = nil
	}
	return report, err
}

func (s *DevServer) regFactorReportAPI(api fiber.Router) {
	api.Get("/bt_factor_timeline", s.getFactorTimeline)
}

func (s *DevServer) getFactorTimeline(c *fiber.Ctx) error {
	var args struct {
		TaskID int64 `query:"task_id" validate:"required,gt=0"`
		Result int   `query:"result" validate:"min=0"`
		Offset int   `query:"offset" validate:"min=0"`
		Line   int   `query:"line" validate:"min=0"`
	}
	if err := base.VerifyArg(c, &args, base.ArgQuery); err != nil {
		return err
	}
	ctx := c.UserContext()
	queries, conn, connErr := s.Conn()
	if connErr != nil {
		return connErr
	}
	task, err := queries.GetTask(ctx, args.TaskID)
	conn.Close()
	if errors.Is(err, sql.ErrNoRows) {
		return fiber.ErrNotFound
	}
	if err != nil {
		return err
	}
	if task.Mode != "backtest" {
		return fiber.ErrNotFound
	}
	if task.Status != ormu.BtStatusDone && task.Status != ormu.BtStatusFail {
		return fiber.ErrNotFound
	}
	taskDir, err := s.taskBaseDir(task)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(s.BacktestDir())
	if err != nil {
		return err
	}
	defer root.Close()
	backtestDir, err := filepath.Abs(s.BacktestDir())
	if err != nil {
		return err
	}
	relative, err := filepath.Rel(backtestDir, taskDir)
	if err != nil {
		return err
	}
	for _, dir := range []string{relative, filepath.Join(relative, "run")} {
		raw, err := root.ReadFile(filepath.Join(dir, "run.json"))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		run, err := decodeUnifiedBacktestReport(raw)
		if err != nil {
			return err
		}
		if args.Result >= len(run.Results) || run.Results[args.Result].Engine != config.EngineFactor {
			return fiber.ErrNotFound
		}
		events, err := root.Open(filepath.Join(dir, "events.jsonl"))
		if os.IsNotExist(err) {
			return c.JSON(factorTimeline{Decisions: []factorTimelineDecision{}, Partial: true})
		}
		if err != nil {
			return err
		}
		defer events.Close()
		info, err := events.Stat()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fiber.ErrNotFound
		}
		result := run.Results[args.Result]
		sharedPanel := slices.ContainsFunc(run.Results, func(other runner.Result) bool {
			return other.Engine == config.EngineFactor && other.Manifest.FactorPlanHash != result.Manifest.FactorPlanHash
		})
		report, err := readFactorTimeline(ctx, events, result, args.Offset, args.Line, sharedPanel)
		if err != nil {
			return err
		}
		report.Resolved = readFactorResolved(root, dir, result)
		return c.JSON(report)
	}
	return fiber.ErrNotFound
}

func readFactorResolved(root *os.Root, dir string, result runner.Result) json.RawMessage {
	raw, err := root.ReadFile(filepath.Join(dir, "resolved.json"))
	if err != nil {
		return nil
	}
	var resolved struct {
		Version    int
		Strategies []json.RawMessage
	}
	if json.Unmarshal(raw, &resolved) != nil || resolved.Version != 1 {
		return nil
	}
	for _, strategy := range resolved.Strategies {
		var identity struct {
			Strategy struct{ Value string } `json:"strategy_id"`
			Account  struct{ Value string } `json:"account_id"`
		}
		if json.Unmarshal(strategy, &identity) == nil && identity.Strategy.Value == result.StrategyID && identity.Account.Value == result.AccountID {
			return strategy
		}
	}
	return nil
}
