package dev

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/web/base"
	exgutils "github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
)

type dataDraftArgs struct {
	preflightArgs
	SID       int32  `json:"sid" validate:"gt=0"`
	Exchange  string `json:"exchange" validate:"required"`
	Market    string `json:"market" validate:"required"`
	Timeframe string `json:"timeframe" validate:"required"`
	StartMS   int64  `json:"start_ms" validate:"gt=0"`
	EndMS     int64  `json:"end_ms" validate:"gt=0"`
}

func (s *DevServer) getDataBacktestDraft(c *fiber.Ctx) error {
	var args dataDraftArgs
	if err := base.VerifyArg(c, &args, base.ArgBody); err != nil {
		return err
	}
	if args.StartMS >= args.EndMS {
		return fiber.NewError(fiber.StatusBadRequest, "start must precede end")
	}
	if seconds, err := exgutils.TFToSecSafe(args.Timeframe); err != nil || seconds <= 0 {
		return fiber.NewError(fiber.StatusBadRequest, "invalid K-line timeframe")
	}
	ctx, cancel := context.WithTimeout(c.UserContext(), 5*time.Second)
	defer cancel()
	deps, cleanup, err := s.dataFor(ctx, args.Exchange, args.Market)
	if err != nil {
		return err
	}
	defer cleanup()
	if deps.Symbols == nil {
		return fiber.NewError(fiber.StatusServiceUnavailable, "symbol registry is unavailable")
	}
	symbol := deps.Symbols.GetSymbolByID(args.SID)
	if symbol == nil || symbol.Exchange != args.Exchange || symbol.Market != args.Market {
		return fiber.NewError(fiber.StatusNotFound, "symbol not found for this exchange and market")
	}
	if len(args.Paths) == 0 {
		args.Paths = defaultConfigPaths(args.Configs)
	}
	dir, paths, prepareErr := s.prepareBacktestConfigFiles(args.Configs, args.Paths)
	if prepareErr != nil {
		return prepareErr
	}
	defer os.RemoveAll(dir)
	spec, specErr := config.LoadRunSpec(&config.CmdArgs{Configs: paths, NoDefault: true, DataDir: s.DataDir()}, false)
	if specErr != nil {
		return fiber.NewError(fiber.StatusBadRequest, specErr.Error())
	}
	raw, yamlErr := spec.EffectiveYAML(false)
	if yamlErr != nil {
		return yamlErr
	}
	draft, draftErr := makeDataBacktestDraft(raw, &args, symbol.Symbol)
	if draftErr != nil {
		return fiber.NewError(fiber.StatusBadRequest, draftErr.Error())
	}
	return c.JSON(fiber.Map{"data": fiber.Map{"config": string(draft)}})
}

func setResearchWindow(fields map[string]any, start, end int64) {
	delete(fields, "timerange")
	fields["time_start"] = time.UnixMilli(start).UTC().Format(time.RFC3339Nano)
	fields["time_end"] = time.UnixMilli(end).UTC().Format(time.RFC3339Nano)
}

func makeDataBacktestDraft(raw []byte, args *dataDraftArgs, pair string) ([]byte, error) {
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	policies, _ := fields["run_policy"].([]any)
	var selected []any
	for _, value := range policies {
		policy, _ := value.(map[string]any)
		engine, _ := policy["engine"].(string)
		if policy == nil || (engine != "" && engine != config.EngineTimeSeries) {
			continue
		}
		policy["pairs"] = []string{pair}
		policy["run_timeframes"] = []string{args.Timeframe}
		delete(policy, "filters")
		selected = append(selected, policy)
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("configure a time-series strategy before starting a K-line backtest")
	}
	exchange, _ := fields["exchange"].(map[string]any)
	if exchange == nil || exchange["name"] != args.Exchange {
		fields["exchange"] = map[string]any{"name": args.Exchange}
	}
	fields["market_type"] = args.Market
	fields["run_policy"] = selected
	fields["pairs"] = []string{pair}
	fields["run_timeframes"] = []string{args.Timeframe}
	delete(fields, "pairlists")
	delete(fields, "pairmgr")
	delete(fields, "historical_coverage")
	setResearchWindow(fields, args.StartMS, args.EndMS)
	return yaml.Marshal(fields)
}

func (s *DevServer) getOptimizeTrialDraft(c *fiber.Ctx) error {
	id, err := optimizeID(c.Query("id"))
	if err != nil {
		return err
	}
	trialID := c.Query("trial")
	if !optimizeTrialID.MatchString(trialID) {
		return fiber.NewError(fiber.StatusBadRequest, "invalid trial id")
	}
	task, err := s.getOptimizeTask(c.UserContext(), id)
	if err != nil {
		return err
	}
	results, err := s.getOptimizeTrials(c.UserContext(), id, true)
	if err != nil {
		return err
	}
	index := slices.IndexFunc(results.Trials, func(trial opt.WorkbenchTrial) bool { return trial.ID == trialID })
	if index < 0 {
		return fiber.NewError(fiber.StatusNotFound, "optimization trial not found")
	}
	dir, err := s.optimizeDir(task)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	raw, err := root.ReadFile("config.yml")
	if err != nil {
		return err
	}
	trial := results.Trials[index]
	config, err := makeTrialBacktestDraft(raw, trial)
	if err != nil {
		return fiber.NewError(fiber.StatusUnprocessableEntity, err.Error())
	}
	return c.JSON(fiber.Map{"data": fiber.Map{"config": string(config), "legacy": trial.ReplayPolicy == ""}})
}

func makeTrialBacktestDraft(raw []byte, trial opt.WorkbenchTrial) ([]byte, error) {
	if trial.StartMS <= 0 || trial.StartMS >= trial.EndMS {
		return nil, fmt.Errorf("trial time window is unavailable")
	}
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	var policy map[string]any
	if trial.ReplayPolicy != "" && trial.ReplayPairs != nil {
		if err := yaml.Unmarshal([]byte(trial.ReplayPolicy), &policy); err != nil || policy == nil {
			return nil, fmt.Errorf("trial policy snapshot is invalid")
		}
		fields["pairs"] = *trial.ReplayPairs
	} else {
		var err error
		policy, err = legacyTrialPolicy(fields, trial)
		if err != nil {
			return nil, err
		}
	}
	fields["run_policy"] = []any{policy}
	setResearchWindow(fields, trial.StartMS, trial.EndMS)
	return yaml.Marshal(fields)
}

func legacyTrialPolicy(fields map[string]any, trial opt.WorkbenchTrial) (map[string]any, error) {
	group, key, _ := strings.Cut(trial.Group, " · ")
	parts := strings.SplitN(key, "/", 3)
	policies, _ := fields["run_policy"].([]any)
	index, err := strconv.Atoi(group)
	if err != nil || index < 1 || index > len(policies) || len(parts) != 3 {
		return nil, fmt.Errorf("trial policy could not be identified in the optimization snapshot")
	}
	policy, _ := policies[index-1].(map[string]any)
	name, direction, _ := strings.Cut(parts[0], ":")
	if policy == nil || policy["name"] != name {
		return nil, fmt.Errorf("trial strategy does not match the optimization snapshot")
	}
	switch direction {
	case "l":
		policy["dirt"] = "long"
	case "s":
		policy["dirt"] = "short"
	default:
		delete(policy, "dirt")
	}
	if parts[1] != "" {
		policy["run_timeframes"] = strings.Split(parts[1], "|")
	}
	if parts[2] != "" {
		policy["pairs"] = strings.Split(parts[2], "|")
	}
	params, _ := policy["params"].(map[string]any)
	if params == nil {
		params = make(map[string]any)
	}
	for key, value := range trial.Params {
		params[key] = value
	}
	policy["params"] = params
	return policy, nil
}
