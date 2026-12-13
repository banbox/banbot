package research

import (
	"context"
	"os"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/banbox/banbot/web/workspace/runcfg"
	exgutils "github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
)

func (s *Handlers) getBacktestOptimizeDraft(ctx context.Context, args backtest.BtTaskID) (draftOut, error) {
	task, snapshot, err := s.optimizeDraftSnapshot(ctx, args.TaskID)
	if err != nil {
		return draftOut{}, err
	}
	draft, start, end, err := wresearch.OptimizeDraft(snapshot, task.StartAt, task.StopAt, task.Config != "")
	if err != nil {
		return draftOut{}, fiber.NewError(fiber.StatusUnprocessableEntity, err.Error())
	}
	draft, _, err = wresearch.RedactOptimize(draft)
	if err != nil {
		return draftOut{}, fiber.NewError(fiber.StatusUnprocessableEntity, "saved backtest configuration is invalid")
	}
	inputs := s.Reports().CompareRow(task).Inputs
	source := wresearch.DraftSource{
		TaskID: task.ID, StartMS: start, EndMS: end,
		DataSource: wresearch.Evidence(inputs["dataSource"]), StrategyVersion: wresearch.Evidence(inputs["strategyVersion"]),
		ConfigFingerprint: inputs["configFingerprint"], InputFingerprint: inputs["inputFingerprint"],
	}
	return draftOut{Config: string(draft), Source: source}, nil
}

func (s *Handlers) optimizeDraftSnapshot(ctx context.Context, id int64) (*ormu.Task, string, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, "", connErr
	}
	task, err := backtest.GetBacktestTask(ctx, qu, id)
	conn.Close()
	if err != nil {
		return nil, "", err
	}
	if task.Status != ormu.BtStatusDone {
		return nil, "", fiber.NewError(fiber.StatusConflict, "backtest is not complete")
	}
	snapshot, err := s.bt.BacktestSnapshot(task)
	return task, snapshot, err
}

func (s *Handlers) restoreOptimizeDraft(ctx context.Context, id int64, req *OptimizeRequest) error {
	if id < 1 {
		return fiber.NewError(fiber.StatusBadRequest, "an optimization draft requires a source backtest and one inline config")
	}
	task, snapshot, err := s.optimizeDraftSnapshot(ctx, id)
	if err != nil {
		return err
	}
	raw, _, _, err := wresearch.OptimizeDraft(snapshot, task.StartAt, task.StopAt, task.Config != "")
	if err != nil {
		return fiber.NewError(fiber.StatusUnprocessableEntity, err.Error())
	}
	return backtest.HttpFailure(wresearch.RestoreOptimize(req.Configs, req.Paths, raw))
}

type dataDraftArgs struct {
	Configs   map[string]string `json:"configs"`
	Paths     []string          `json:"paths"`
	SID       int32             `json:"sid" validate:"gt=0"`
	Timeframe string            `json:"timeframe" validate:"required"`
	StartMS   int64             `json:"start_ms" validate:"gt=0"`
	EndMS     int64             `json:"end_ms" validate:"gt=0"`
}

func (s *Handlers) getDataBacktestDraft(ctx context.Context, args dataDraftArgs) (draftOut, error) {
	if len(args.Configs) == 0 && len(args.Paths) == 0 {
		return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "a data draft requires configuration inputs")
	}
	if len(args.Configs) == 0 {
		paths, err := wresearch.DraftConfigPaths(args.Paths, func(path string) (string, error) {
			file, err := s.ProjectPath(path)
			if err == nil {
				_, err = s.Project().OpPath(s.DataDir(), file, false)
			}
			return file, err
		})
		if err != nil {
			return draftOut{}, backtest.HttpFailure(err)
		}
		args.Paths = paths
	}
	if args.StartMS >= args.EndMS {
		return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "start must precede end")
	}
	if seconds, err := exgutils.TFToSecSafe(args.Timeframe); err != nil || seconds <= 0 {
		return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "invalid K-line timeframe")
	}
	symbols := s.Symbols()
	if symbols == nil {
		return draftOut{}, fiber.NewError(fiber.StatusServiceUnavailable, "symbol registry is unavailable")
	}
	// the sid names the instrument; its market is the one the draft policies are narrowed to
	symbol := symbols.BySID(args.SID)
	market := symbols.MarketOf(symbol)
	if symbol == nil || market == nil {
		return draftOut{}, fiber.NewError(fiber.StatusNotFound, "symbol not found in the markets of this runtime")
	}
	if len(args.Paths) == 0 {
		args.Paths = backtest.DefaultConfigPaths(args.Configs)
	}
	dir, paths, prepareErr := runcfg.Prepare(s.ProjectPath, args.Configs, args.Paths)
	if prepareErr != nil {
		return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "could not read data draft configuration")
	}
	defer os.RemoveAll(dir)
	spec, specErr := config.LoadSpec(&config.LoadOptions{Configs: paths, NoDefault: true, DataDir: s.DataDir()}, false)
	if specErr != nil {
		return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "invalid data draft configuration")
	}
	raw, yamlErr := spec.EffectiveYAML(false)
	if yamlErr != nil {
		return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "could not resolve data draft configuration")
	}
	draft, draftErr := wresearch.DataDraft(raw, wresearch.DataDraftWindow{Timeframe: args.Timeframe, StartMS: args.StartMS, EndMS: args.EndMS}, symbol.Symbol, market.Label)
	if draftErr != nil {
		return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "invalid data draft configuration: a time-series strategy is required")
	}
	draft, _, draftErr = s.DraftSecrets.Redact(draft)
	if draftErr != nil {
		return draftOut{}, backtest.HttpFailure(draftErr)
	}
	source := wresearch.DraftSource{SID: args.SID, Pair: symbol.Symbol, Timeframe: args.Timeframe,
		StartMS: args.StartMS, EndMS: args.EndMS, DataSource: map[string]any{
			"market": market.Label, "venue": market.DataVenueID(), "series": "kline",
			"namespace": wresearch.Evidence(spec.View().Data)["namespace"],
		}}
	return draftOut{Config: string(draft), Source: source}, nil
}

func (s *Handlers) getOptimizeTrialDraft(ctx context.Context, in optTrialIn) (trialDraftOut, error) {
	id, trialID := in.ID, in.Trial
	if !common.OptimizeTrialValid(trialID) {
		return trialDraftOut{}, fiber.NewError(fiber.StatusBadRequest, "invalid trial id")
	}
	task, err := s.GetOptimizeTask(ctx, id)
	if err != nil {
		return trialDraftOut{}, err
	}
	results, err := s.OptimizeTrials(ctx, id, true)
	if err != nil {
		return trialDraftOut{}, err
	}
	index := slices.IndexFunc(results.Trials, func(trial opt.WorkbenchTrial) bool { return trial.ID == trialID })
	if index < 0 {
		return trialDraftOut{}, fiber.NewError(fiber.StatusNotFound, "optimization trial not found")
	}
	raw, err := s.OptimizeSnapshot(task)
	if err != nil {
		return trialDraftOut{}, err
	}
	trial := results.Trials[index]
	draft, err := wresearch.TrialDraft(raw, trial)
	if err != nil {
		return trialDraftOut{}, fiber.NewError(fiber.StatusUnprocessableEntity, "invalid optimization trial draft configuration")
	}
	draft, fingerprint, err := s.DraftSecrets.Redact(draft)
	if err != nil {
		return trialDraftOut{}, backtest.HttpFailure(err)
	}
	source := wresearch.DraftSource{TaskID: task.ID, TrialID: trial.ID, StartMS: trial.StartMS, EndMS: trial.EndMS,
		ConfigFingerprint: fingerprint}
	if spec, _, err := config.ParseStored(raw, "config.yml"); err == nil {
		cfg := spec.View()
		data := common.ConfigDataSource(cfg, wresearch.Evidence(cfg.Data)["namespace"])
		source.DataSource = data
	}
	return trialDraftOut{draftOut: draftOut{Config: string(draft), Source: source}, Legacy: trial.ReplayPolicy == ""}, nil
}
