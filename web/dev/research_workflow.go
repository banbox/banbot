package dev

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
)

func (s *DevServer) SetResearchRoot(root string) error {
	if root == "" {
		return nil
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	real, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return err
	}
	info, err := os.Stat(real)
	if err != nil || !info.IsDir() {
		return fmt.Errorf("research root must be a directory")
	}
	s.researchRoot = real
	return nil
}

func (s *DevServer) researchPath(dir string, create bool) (string, error) {
	denied := mcpError("validation", "run_dir", "run must be the strategy project's parent or inside the configured research root")
	if dir == "" || hasParentPathComponent(dir) {
		return "", denied
	}
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return "", denied
	}
	var real string
	if create {
		parent, err := filepath.EvalSymlinks(filepath.Dir(absolute))
		if err != nil {
			return "", denied
		}
		real = filepath.Join(parent, filepath.Base(absolute))
		if _, err := os.Lstat(real); !os.IsNotExist(err) {
			return "", denied
		}
	} else {
		real, err = filepath.EvalSymlinks(absolute)
		if err != nil {
			return "", denied
		}
	}
	if s.researchRoot != "" && real != s.researchRoot && pathWithin(real, s.researchRoot) {
		return real, nil
	}
	project, err := s.getRootDir()
	if err == nil {
		project, err = filepath.EvalSymlinks(project)
	}
	if err == nil && filepath.Base(project) == "workspace" && real == filepath.Dir(project) {
		return real, nil
	}
	return "", denied
}

func (s *DevServer) researchWorkspace(dir string) error {
	project, err := s.getRootDir()
	if err == nil {
		project, err = filepath.EvalSymlinks(project)
	}
	data, dataErr := filepath.EvalSymlinks(s.DataDir())
	if err != nil || dataErr != nil || project != filepath.Join(dir, "workspace") || data != filepath.Join(project, "data") {
		return mcpError("validation", "run_dir", "connect MCP to this run's workspace and workspace/data")
	}
	return nil
}

type researchBacktests struct{ server *DevServer }

func (b researchBacktests) Preflight(ctx context.Context, input research.BacktestInput, frozen bool) (json.RawMessage, error) {
	report, err := b.server.backtestPreflightInspection(ctx, &preflightArgs{Configs: input.Configs, Paths: input.Paths})
	if err != nil {
		return nil, err
	}
	if frozen && (!report.DataChecked || len(report.Warnings) > 0) {
		return nil, fmt.Errorf("frozen revalidation requires checked coverage without warnings")
	}
	report.EffectiveConfig = ""
	return json.Marshal(map[string]any{"data": report})
}

func (b researchBacktests) Submit(ctx context.Context, input research.BacktestInput, key string) (int64, error) {
	payload := &runBacktestArgs{Configs: input.Configs, Paths: input.Paths}
	submission, err := newMCPSubmission("backtest", key, payload)
	if err != nil {
		return 0, err
	}
	task, err := b.server.submitBacktest(ctx, payload, submission)
	if err != nil {
		return 0, err
	}
	return task.ID, nil
}

func (b researchBacktests) Task(ctx context.Context, id int64) (research.BacktestTask, error) {
	view, err := b.server.mcpGetTask(ctx, mcpTaskStatusArgs{TaskID: id}, &mcp.Source{})
	var task research.BacktestTask
	if err != nil {
		return task, err
	}
	raw, err := json.Marshal(view)
	if err != nil {
		return task, err
	}
	err = json.Unmarshal(raw, &task)
	return task, err
}

func (b researchBacktests) Summary(ctx context.Context, id int64) (json.RawMessage, error) {
	report, err := b.server.backtestSummary(ctx, &backtestTaskArgs{TaskID: id, Research: true})
	if err != nil {
		return nil, err
	}
	detail := report["detail"]
	if report["result_source"] != "detail.json" || detail == nil {
		return nil, fmt.Errorf("research evidence requires time-series detail.json")
	}
	return json.Marshal(map[string]any{
		"data":   map[string]any{"detail": detail},
		"source": map[string]any{"task_id": id, "version": core.Version},
	})
}

func (s *DevServer) ResearchBackend() research.BacktestBackend { return researchBacktests{s} }

// StartResearchBacktests attaches the existing persistent scheduler to a foreground CLI session.
func (s *DevServer) StartResearchBacktests() error {
	if err := s.RecoverTaskExecutions(); err != nil {
		return err
	}
	s.startBtTaskScheduler()
	return nil
}

func (s *DevServer) ResearchBarSource() research.BarSource {
	return func(ctx context.Context, key research.BarKey, step int64) (*research.ExecutionBar, error) {
		if key.SID <= 0 || key.SID > math.MaxInt32 || s.Data == nil {
			return nil, fmt.Errorf("research data source is unavailable")
		}
		query, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		result, err := base.QuerySeries(query, s.Data, base.SeriesArgs{
			Source: orm.SeriesSourceKline, SID: int32(key.SID), TimeFrame: key.Timeframe, Fields: "low,high",
			StartMS: key.OpenMS, EndMS: key.OpenMS + step, Limit: 1,
		})
		if ctxErr := query.Err(); ctxErr != nil {
			return nil, fmt.Errorf("query execution bar for SID %d at %d (%s): %w", key.SID, key.OpenMS, key.Timeframe, ctxErr)
		}
		if err != nil {
			return nil, err
		}
		if len(result.Data) == 0 || result.Data[0].TimeMS != key.OpenMS || !result.Data[0].Closed {
			return nil, nil
		}
		low, lowOK := result.Data[0].Values["low"].(float64)
		high, highOK := result.Data[0].Values["high"].(float64)
		if !lowOK || !highOK {
			return nil, fmt.Errorf("research K-line row has invalid price fields")
		}
		return &research.ExecutionBar{BarKey: key, Low: low, High: high}, nil
	}
}
