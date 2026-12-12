package dev

import (
	"context"
	"crypto/sha256"
	"fmt"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/banbox/banbot/web/workspace/runcfg"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	exgutils "github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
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
	draft, _, err = redactOptimizeDraft(draft)
	if err != nil {
		return draftOut{}, fiber.NewError(fiber.StatusUnprocessableEntity, "saved backtest configuration is invalid")
	}
	inputs := s.reports().CompareRow(task).Inputs
	source := researchDraftSource{
		TaskID: task.ID, StartMS: start, EndMS: end,
		DataSource: optimizeDraftEvidence(inputs["dataSource"]), StrategyVersion: optimizeDraftEvidence(inputs["strategyVersion"]),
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

const optimizeDraftRedaction = "<redacted:"

func optimizeDraftEvidence(input any) map[string]string {
	out := make(map[string]string)
	add := func(key, value string) {
		node := yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}
		if value != "" && !sensitiveOptimizeField(&node, "", key) {
			out[key] = value
		}
	}
	switch fields := input.(type) {
	case map[string]any:
		for key, value := range fields {
			if value, ok := value.(string); ok {
				add(key, value)
			}
		}
	case map[string]string:
		for key, value := range fields {
			add(key, value)
		}
	}
	return out
}

type optimizeDraftSecret struct {
	path  string
	value yaml.Node
}

func redactOptimizeDraft(raw []byte) ([]byte, map[string]optimizeDraftSecret, error) {
	return redactResearchDraft(raw, optimizeDraftRedaction, sensitiveOptimizeField)
}

func redactResearchDraft(raw []byte, prefix string, sensitive func(*yaml.Node, string, string) bool) ([]byte, map[string]optimizeDraftSecret, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, nil, err
	}
	secrets := make(map[string]optimizeDraftSecret)
	err := walkOptimizeDraft(&doc, "", "", func(node *yaml.Node, path, key string) (bool, error) {
		if !sensitive(node, path, key) {
			return false, nil
		}
		digest := sha256.Sum256([]byte(path))
		marker := fmt.Sprintf("%s%x>", prefix, digest[:8])
		secrets[marker] = optimizeDraftSecret{path, *node}
		*node = yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: marker}
		return true, nil
	})
	if err != nil {
		return nil, nil, err
	}
	draft, err := yaml.Marshal(&doc)
	return draft, secrets, err
}

func sensitiveOptimizeField(node *yaml.Node, path, key string) bool {
	if node.Tag == "!!null" {
		return false
	}
	lower := strings.ToLower(key)
	if strings.Contains(lower, "secret") || strings.Contains(lower, "password") ||
		strings.Contains(lower, "passphrase") || strings.Contains(lower, "token") {
		return true
	}
	switch strings.ReplaceAll(strings.ReplaceAll(lower, "_", ""), "-", "") {
	case "pwd", "pwdhash", "apikey", "privatekey", "accesskey", "authorization", "sidregistryurl":
		return true
	}
	if path == `["mail"]` || path == `["database"]["url"]` ||
		(strings.Contains(path, `["rpc_channels"]`) && (lower == "url" || lower == "webhook")) {
		return true
	}
	if node.Kind != yaml.ScalarNode || node.Tag != "!!str" {
		return false
	}
	endpoint, err := url.Parse(node.Value)
	return err == nil && endpoint.Host != "" &&
		(endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "")
}

func walkOptimizeDraft(node *yaml.Node, path, key string, visit func(*yaml.Node, string, string) (bool, error)) error {
	stop, err := visit(node, path, key)
	if stop || err != nil {
		return err
	}
	switch node.Kind {
	case yaml.DocumentNode:
		return walkOptimizeDraft(node.Content[0], path, key, visit)
	case yaml.MappingNode:
		for i := 0; i < len(node.Content); i += 2 {
			childKey := node.Content[i].Value
			if err := walkOptimizeDraft(node.Content[i+1], path+"["+strconv.Quote(childKey)+"]", childKey, visit); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		for i, child := range node.Content {
			if err := walkOptimizeDraft(child, path+"["+strconv.Itoa(i)+"]", "", visit); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *DevServer) restoreOptimizeDraft(ctx context.Context, id int64, req *OptimizeRequest) error {
	const path = "@config.yml"
	if id < 1 || len(req.Configs) != 1 || req.Configs[path] == "" ||
		(len(req.Paths) != 0 && !slices.Equal(req.Paths, []string{path})) {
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
	_, secrets, err := redactOptimizeDraft(raw)
	if err != nil {
		return fiber.NewError(fiber.StatusUnprocessableEntity, "saved backtest configuration is invalid")
	}
	// Resolve aliases and merges before matching markers to source locations.
	var fields map[string]any
	if err := yaml.Unmarshal([]byte(req.Configs[path]), &fields); err != nil || len(fields) == 0 {
		return fiber.NewError(fiber.StatusBadRequest, "invalid optimization draft YAML")
	}
	var doc yaml.Node
	if err := doc.Encode(fields); err != nil {
		return fiber.NewError(fiber.StatusBadRequest, "invalid optimization draft YAML")
	}
	err = walkOptimizeDraft(&doc, "", "", func(node *yaml.Node, path, _ string) (bool, error) {
		if node.Kind != yaml.ScalarNode || !strings.HasPrefix(node.Value, optimizeDraftRedaction) {
			return false, nil
		}
		secret, ok := secrets[node.Value]
		if !ok || secret.path != path {
			return false, fiber.NewError(fiber.StatusBadRequest, "a credential placeholder has an invalid location")
		}
		*node = secret.value
		return true, nil
	})
	if err != nil {
		return err
	}
	restored, err := yaml.Marshal(&doc)
	if err != nil {
		return fiber.NewError(fiber.StatusBadRequest, "invalid optimization draft YAML")
	}
	req.Configs[path] = string(restored)
	return nil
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
			if _, err := s.project().OpPath(s.DataDir(), file, false); err != nil {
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
	dir, paths, prepareErr := runcfg.Prepare(s.parsePath, args.Configs, args.Paths)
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
	draft, _, draftErr = s.draftSecrets.redact(draft)
	if draftErr != nil {
		return draftOut{}, draftErr
	}
	source := researchDraftSource{SID: args.SID, Pair: symbol.Symbol, Timeframe: args.Timeframe,
		StartMS: args.StartMS, EndMS: args.EndMS, DataSource: map[string]any{
			"market": market.Label, "venue": market.DataVenueID(), "series": "kline",
			"namespace": optimizeDraftEvidence(spec.Config().Data)["namespace"],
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
	draft, fingerprint, err := s.draftSecrets.redact(draft)
	if err != nil {
		return trialDraftOut{}, err
	}
	source := researchDraftSource{TaskID: task.ID, TrialID: trial.ID, StartMS: trial.StartMS, EndMS: trial.EndMS,
		ConfigFingerprint: fingerprint}
	if cfg, err := config.ParseUnifiedYAML(raw, "config.yml"); err == nil {
		data := configDataSource(cfg.Root, optimizeDraftEvidence(cfg.Data)["namespace"])
		source.DataSource = data
	}
	return trialDraftOut{draftOut: draftOut{Config: string(draft), Source: source}, Legacy: trial.ReplayPolicy == ""}, nil
}

// makeTrialBacktestDraft is the replay draft of one optimization trial.
func makeTrialBacktestDraft(raw []byte, trial opt.WorkbenchTrial) ([]byte, error) {
	return wresearch.TrialDraft(raw, trial)
}
