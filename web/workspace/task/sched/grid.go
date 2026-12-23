package sched

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
)

// FieldConfigs names the failures caused by the submitted configuration files.
const FieldConfigs = "configs"

// GridRequest is a parameter grid of backtests over inline configuration files.
type GridRequest struct {
	Configs  map[string]string
	Paths    []string
	Separate bool
	Grid     map[string][]float64
}

func badRequest(field, reason string) *fail.Error {
	return &fail.Error{Kind: fail.KindInvalid, Field: field, Reason: reason, Status: http.StatusBadRequest}
}

// SubmitGrid queues one backtest per combination of the grid in one batch. Failures caused by the
// configuration files are *fail.Error with Field FieldConfigs, so a caller can redact them.
func (s *Scheduler) SubmitGrid(ctx context.Context, req GridRequest) (string, []int64, error) {
	rows, err := report.ExpandGrid(req.Grid)
	if err != nil {
		return "", nil, badRequest("grid", err.Error())
	}
	tempDir, paths, err := s.deps.PrepareConfigs(req.Configs, req.Paths)
	if err != nil {
		return "", nil, badRequest(FieldConfigs, err.Error())
	}
	defer os.RemoveAll(tempDir)
	_, _, raw, err := s.deps.LoadSpec(paths)
	if err != nil {
		return "", nil, badRequest(FieldConfigs, err.Error())
	}
	overridePath := filepath.Join(tempDir, "grid.yml")
	batchID := rand.Text()
	submissions := make([]Rerun, 0, len(rows))
	for i, row := range rows {
		candidate, err := report.GridYAML(raw, row)
		if err != nil {
			return "", nil, badRequest("grid", err.Error())
		}
		if err := os.WriteFile(overridePath, candidate, 0600); err != nil {
			return "", nil, err
		}
		spec, cfg, effective, err := s.deps.LoadSpec([]string{overridePath})
		if err != nil {
			return "", nil, badRequest(FieldConfigs, fmt.Sprintf("grid combination %d: %v", i+1, err))
		}
		submissions = append(submissions, Rerun{Spec: spec, Cfg: cfg, Raw: effective, Separate: req.Separate,
			Batch: report.BatchInfo{BatchID: batchID, BatchSize: len(rows), BatchParams: row}})
	}
	tasks, err := s.SubmitReruns(ctx, submissions)
	if err != nil {
		return "", nil, err
	}
	ids := make([]int64, len(tasks))
	for i, task := range tasks {
		ids[i] = task.ID
	}
	return batchID, ids, nil
}

// SubmitSnapshot queues a new backtest from the configuration snapshot a task ran with.
func (s *Scheduler) SubmitSnapshot(ctx context.Context, task *ormu.Task, snapshot string) (*ormu.Task, error) {
	tempDir, err := os.MkdirTemp("", "banbot-web-rerun-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tempDir)
	path := filepath.Join(tempDir, "config.yml")
	full, err := s.WithSecrets([]byte(snapshot))
	if err != nil {
		return nil, badRequest(FieldConfigs, err.Error())
	}
	if err := os.WriteFile(path, full, 0600); err != nil {
		return nil, err
	}
	spec, cfg, _, err := s.deps.LoadSpec([]string{path})
	if err != nil {
		return nil, badRequest(FieldConfigs, err.Error())
	}
	added, err := s.SubmitReruns(ctx, []Rerun{{Spec: spec, Cfg: cfg, Raw: full, Separate: report.Separate(task), Original: task.Args}})
	if err != nil {
		return nil, err
	}
	return added[0], nil
}
