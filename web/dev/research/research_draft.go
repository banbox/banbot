package research

import (
	"context"
	"errors"
	"github.com/banbox/banbot/web/workspace/devapi"
	"slices"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/workspace/optimize"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/gofiber/fiber/v2"
)

// finishedBacktest loads a done backtest with its stored configuration snapshot.
func (s *Handlers) finishedBacktest(ctx context.Context, id int64) (*ormu.Task, string, error) {
	task, err := s.Reports().BacktestTask(ctx, id)
	if err != nil {
		return nil, "", devapi.ReportErr(err)
	}
	if task.Status != ormu.BtStatusDone {
		return nil, "", fiber.NewError(fiber.StatusConflict, "backtest is not complete")
	}
	snapshot, err := s.bt.BacktestSnapshot(task)
	return task, snapshot, err
}

func (s *Handlers) getBacktestOptimizeDraft(ctx context.Context, args backtest.BtTaskID) (wresearch.DraftOut, error) {
	task, snapshot, err := s.finishedBacktest(ctx, args.TaskID)
	if err != nil {
		return wresearch.DraftOut{}, err
	}
	out, err := wresearch.BacktestDraft(task, snapshot, s.Reports().CompareRow(task).Inputs)
	return out, devapi.WorkspaceError(err)
}

func (s *Handlers) restoreOptimizeDraft(ctx context.Context, id int64, req *optimize.Request) error {
	if id < 1 {
		return fiber.NewError(fiber.StatusBadRequest, "an optimization draft requires a source backtest and one inline config")
	}
	task, snapshot, err := s.finishedBacktest(ctx, id)
	if err != nil {
		return err
	}
	return devapi.WorkspaceError(wresearch.RestoreBacktestDraft(task, snapshot, req.Configs, req.Paths))
}

func (s *Handlers) getDataBacktestDraft(_ context.Context, args wresearch.DataDraftArgs) (wresearch.DraftOut, error) {
	out, err := wresearch.DataDraftDeps{
		DataDir: s.DataDir(), Env: s.RequestEnv, Symbols: s.Symbols(), ProjectPath: s.ProjectPath, Secrets: &s.DraftSecrets,
		OpPath: func(file string) error { _, err := s.Project().OpPath(s.DataDir(), file, false); return err },
	}.DataDraft(args)
	return out, devapi.WorkspaceError(err)
}

func (s *Handlers) getOptimizeTrialDraft(ctx context.Context, in optimize.TrialIn) (wresearch.TrialDraftOut, error) {
	if !common.OptimizeTrialValid(in.Trial) {
		return wresearch.TrialDraftOut{}, fiber.NewError(fiber.StatusBadRequest, "invalid trial id")
	}
	task, err := s.GetOptimizeTask(ctx, in.ID)
	if err != nil {
		return wresearch.TrialDraftOut{}, err
	}
	results, err := s.OptimizeTrials(ctx, in.ID, true)
	if err != nil {
		return wresearch.TrialDraftOut{}, err
	}
	index := slices.IndexFunc(results.Trials, func(trial opt.WorkbenchTrial) bool { return trial.ID == in.Trial })
	if index < 0 {
		return wresearch.TrialDraftOut{}, fiber.NewError(fiber.StatusNotFound, "optimization trial not found")
	}
	raw, err := s.OptimizeSnapshot(task)
	if err != nil {
		return wresearch.TrialDraftOut{}, err
	}
	out, err := wresearch.TrialDraftFrom(&s.DraftSecrets, task, raw, results.Trials[index], common.ConfigDataSource)
	return out, devapi.WorkspaceError(err)
}

// draftSubmitError hides the details of a failed submission of a stored draft.
func draftSubmitError(err error) error {
	var failure *fiber.Error
	if errors.As(err, &failure) && failure.Code < 500 {
		return fiber.NewError(failure.Code, "optimization draft failed validation")
	}
	return fiber.NewError(fiber.StatusInternalServerError, "could not submit optimization draft")
}
