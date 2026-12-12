package dev

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/mcp"
	wresearch "github.com/banbox/banbot/web/workspace/research"
)

// SetResearchRoot allows research runs below root in addition to the run that owns this server's workspace.
func (s *DevServer) SetResearchRoot(root string) error {
	real, err := wresearch.ResolveRoot(root)
	if err != nil {
		return err
	}
	if real != "" {
		s.researchRoot = real
	}
	return nil
}

// researchSpace decides which run directories this server may open.
func (s *DevServer) researchSpace() wresearch.Space {
	return wresearch.Space{Root: s.researchRoot, Project: s.getRootDir, DataDir: s.DataDir}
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

func (s *DevServer) ResearchBarSource() research.BarSource { return wresearch.BarSource(s.Data) }
