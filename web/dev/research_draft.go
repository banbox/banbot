package dev

import (
	"context"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"os"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	exgutils "github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
)

type researchDraftSource struct {
	TaskID            int64  `json:"task_id,omitempty"`
	TrialID           string `json:"trial_id,omitempty"`
	SID               int32  `json:"sid,omitempty"`
	Pair              string `json:"pair,omitempty"`
	Timeframe         string `json:"timeframe,omitempty"`
	StartMS           int64  `json:"start_ms"`
	EndMS             int64  `json:"end_ms"`
	DataSource        any    `json:"data_source,omitempty"`
	StrategyVersion   any    `json:"strategy_version,omitempty"`
	ConfigFingerprint any    `json:"config_fingerprint,omitempty"`
	InputFingerprint  any    `json:"input_fingerprint,omitempty"`
}

func (s *DevServer) getBacktestOptimizeDraft(ctx context.Context, args btTaskID) (draftOut, error) {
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
	inputs := s.reports().CompareRow(task).Inputs
	source := researchDraftSource{
		TaskID: task.ID, StartMS: start, EndMS: end,
		DataSource: wresearch.Evidence(inputs["dataSource"]), StrategyVersion: wresearch.Evidence(inputs["strategyVersion"]),
		ConfigFingerprint: inputs["configFingerprint"], InputFingerprint: inputs["inputFingerprint"],
	}
	return draftOut{Config: string(draft), Source: source}, nil
}

func (s *DevServer) optimizeDraftSnapshot(ctx context.Context, id int64) (*ormu.Task, string, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, "", connErr
	}
	task, err := getBacktestTask(ctx, qu, id)
	conn.Close()
	if err != nil {
		return nil, "", err
	}
	if task.Status != ormu.BtStatusDone {
		return nil, "", fiber.NewError(fiber.StatusConflict, "backtest is not complete")
	}
	snapshot, err := s.backtestSnapshot(task)
	return task, snapshot, err
}

func (s *DevServer) restoreOptimizeDraft(ctx context.Context, id int64, req *OptimizeRequest) error {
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
	return httpFailure(wresearch.RestoreOptimize(req.Configs, req.Paths, raw))
}

type dataDraftArgs struct {
	Configs   map[string]string `json:"configs"`
	Paths     []string          `json:"paths"`
	SID       int32             `json:"sid" validate:"gt=0"`
	Timeframe string            `json:"timeframe" validate:"required"`
	StartMS   int64             `json:"start_ms" validate:"gt=0"`
	EndMS     int64             `json:"end_ms" validate:"gt=0"`
}

func (s *DevServer) getDataBacktestDraft(ctx context.Context, args dataDraftArgs) (draftOut, error) {
	if len(args.Configs) == 0 && len(args.Paths) == 0 {
		return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "a data draft requires configuration inputs")
	}
	if len(args.Configs) == 0 {
		var available []string
		for _, path := range args.Paths {
			if path != "@config.yml" && path != "@config.local.yml" {
				return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "unsupported workspace configuration path")
			}
			file, err := s.parsePath(path)
			if err != nil {
				return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "invalid workspace configuration path")
			}
			if _, err := s.editorFileOpPath(s.DataDir(), file, false); err != nil {
				return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "invalid workspace configuration path")
			}
			info, err := os.Lstat(file)
			if os.IsNotExist(err) && path == "@config.local.yml" {
				continue
			}
			if err != nil || !info.Mode().IsRegular() {
				return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "invalid workspace configuration file")
			}
			available = append(available, path)
		}
		if len(available) == 0 {
			return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "a data draft requires configuration inputs")
		}
		args.Paths = available
	}
	if args.StartMS >= args.EndMS {
		return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "start must precede end")
	}
	if seconds, err := exgutils.TFToSecSafe(args.Timeframe); err != nil || seconds <= 0 {
		return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "invalid K-line timeframe")
	}
	symbols := s.symbols()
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
		args.Paths = defaultConfigPaths(args.Configs)
	}
	dir, paths, prepareErr := s.prepareBacktestConfigFiles(args.Configs, args.Paths)
	if prepareErr != nil {
		return draftOut{}, fiber.NewError(fiber.StatusBadRequest, "could not read data draft configuration")
	}
	defer os.RemoveAll(dir)
	spec, specErr := config.LoadRunSpec(&config.CmdArgs{Configs: paths, NoDefault: true, DataDir: s.DataDir()}, false)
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
	draft, _, draftErr = s.draftSecrets.Redact(draft)
	if draftErr != nil {
		return draftOut{}, httpFailure(draftErr)
	}
	source := researchDraftSource{SID: args.SID, Pair: symbol.Symbol, Timeframe: args.Timeframe,
		StartMS: args.StartMS, EndMS: args.EndMS, DataSource: map[string]any{
			"market": market.Label, "venue": market.DataVenueID(), "series": "kline",
			"namespace": wresearch.Evidence(spec.Config().Data)["namespace"],
		}}
	return draftOut{Config: string(draft), Source: source}, nil
}

func (s *DevServer) getOptimizeTrialDraft(ctx context.Context, in optTrialIn) (trialDraftOut, error) {
	id, trialID := in.ID, in.Trial
	if !optimizeTrialValid(trialID) {
		return trialDraftOut{}, fiber.NewError(fiber.StatusBadRequest, "invalid trial id")
	}
	task, err := s.getOptimizeTask(ctx, id)
	if err != nil {
		return trialDraftOut{}, err
	}
	results, err := s.getOptimizeTrials(ctx, id, true)
	if err != nil {
		return trialDraftOut{}, err
	}
	index := slices.IndexFunc(results.Trials, func(trial opt.WorkbenchTrial) bool { return trial.ID == trialID })
	if index < 0 {
		return trialDraftOut{}, fiber.NewError(fiber.StatusNotFound, "optimization trial not found")
	}
	raw, err := s.optimizeSnapshot(task)
	if err != nil {
		return trialDraftOut{}, err
	}
	trial := results.Trials[index]
	draft, err := wresearch.TrialDraft(raw, trial)
	if err != nil {
		return trialDraftOut{}, fiber.NewError(fiber.StatusUnprocessableEntity, "invalid optimization trial draft configuration")
	}
	draft, fingerprint, err := s.draftSecrets.Redact(draft)
	if err != nil {
		return trialDraftOut{}, httpFailure(err)
	}
	source := researchDraftSource{TaskID: task.ID, TrialID: trial.ID, StartMS: trial.StartMS, EndMS: trial.EndMS,
		ConfigFingerprint: fingerprint}
	if cfg, err := config.ParseUnifiedYAML(raw, "config.yml"); err == nil {
		data := configDataSource(cfg.Root, wresearch.Evidence(cfg.Data)["namespace"])
		source.DataSource = data
	}
	return trialDraftOut{draftOut: draftOut{Config: string(draft), Source: source}, Legacy: trial.ReplayPolicy == ""}, nil
}
