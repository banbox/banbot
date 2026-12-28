package entry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/banbox/banbot/internal/fsroot"
	"io"
	"net/url"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	faccount "github.com/banbox/banbot/factor/account"
	fcore "github.com/banbox/banbot/factor/core"
	finput "github.com/banbox/banbot/factor/input"
	finputs "github.com/banbox/banbot/factor/inputs"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	runtimectx "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg/utils"
	"github.com/go-viper/mapstructure/v2"
)

func decodeFactorFields(fields map[string]any, target any) error {
	decoder, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{
		Result: target, ErrorUnused: true,
		MatchName: func(key, field string) bool { return strings.EqualFold(strings.ReplaceAll(key, "_", ""), field) },
		DecodeHook: func(from, to reflect.Type, value any) (any, error) {
			if to == reflect.TypeOf(json.RawMessage{}) {
				return json.Marshal(value)
			}
			if from != nil && (from.Kind() == reflect.Float32 || from.Kind() == reflect.Float64) && to.Kind() >= reflect.Int && to.Kind() <= reflect.Int64 {
				return nil, fmt.Errorf("integer configuration field cannot accept a floating point value")
			}
			if to == reflect.TypeOf((*float64)(nil)) && value != nil {
				v := reflect.ValueOf(value)
				switch v.Kind() {
				case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
					f := float64(v.Int())
					return &f, nil
				case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
					f := float64(v.Uint())
					return &f, nil
				case reflect.Float32, reflect.Float64:
					f := v.Float()
					return &f, nil
				}
			}
			if to == reflect.TypeOf(dnum.Dec{}) {
				switch n := value.(type) {
				case string:
					return dnum.NewFromString(n)
				case float64:
					return dnum.NewFromFloat(n), nil
				case int:
					return dnum.NewFromInt(int64(n)), nil
				}
			}
			return value, nil
		},
	})
	if err != nil {
		return err
	}
	return decoder.Decode(fields)
}

// wallClockPeriodsPerYear is the default annualisation of a label before the instruments are known: bars of
// intervalMS around the clock. Once the traded instruments resolve, calendarLabelPeriods replaces it with the
// count their trading calendars give.
func wallClockPeriodsPerYear(intervalMS int64) float64 {
	periods, _ := calendar.PeriodsPerYear(0, intervalMS)
	return periods
}

// calendarLabelPeriods re-annualises the labels still carrying the wall-clock default (wallClockPeriodsPerYear of
// their horizon) with the trading calendars of the instruments, so a session market is not counted as if it
// traded around the clock. A label whose PeriodsPerYear was set explicitly is left alone.
func calendarLabelPeriods(labels []research.LabelSpec, endMS int64, cals []*calendar.Calendar) {
	for i := range labels {
		if labels[i].Horizon <= 0 || labels[i].PeriodsPerYear != wallClockPeriodsPerYear(labels[i].Horizon) {
			continue
		}
		if periods, ok := calendar.PeriodsPerYear(endMS, labels[i].Horizon, cals...); ok {
			labels[i].PeriodsPerYear = periods
		}
	}
}

// buildFactorConfigs derives ordinary defaults once from the single policy
// list. Each runner receives a private config and account budget.
func buildFactorConfigs(spec *config.Spec, mode runner.Mode) ([]runner.Config, error) {
	return buildFactorConfigsWithArchiveInspection(spec, mode, true)
}

func buildFactorConfigsWithArchiveInspection(spec *config.Spec, mode runner.Mode, inspectArchive bool) ([]runner.Config, error) {
	u := spec.View()
	var result []runner.Config
	identities := map[string]bool{}
	for index, policy := range u.Policies {
		if policy.Engine != config.EngineFactor {
			continue
		}
		c, err := buildOneFactorConfig(spec, u, mode, inspectArchive, index, policy, identities)
		if err != nil {
			return nil, err
		}
		result = append(result, c)
	}
	if len(result) == 0 {
		return nil, ErrNoFactorPolicy
	}
	return result, nil
}

// buildOneFactorConfig runs the plan -> assemble stages for one factor policy.
func buildOneFactorConfig(spec *config.Spec, u *config.Config, mode runner.Mode, inspectArchive bool, index int, policy *config.RunPolicyConfig, identities map[string]bool) (runner.Config, error) {
	var zero runner.Config
	c := newFactorBaseConfig(u, policy, mode)
	var err error
	files, err := factorFileRoot(spec)
	if err != nil {
		return zero, err
	}
	c.Files = fsroot.GrantOf(files)
	timeframe, err := applyFactorTimeframe(u, policy, &c)
	if err != nil {
		return zero, err
	}
	if err := applyFactorPolicySettings(policy, &c); err != nil {
		return zero, err
	}
	if path, ok := policy.Factor["archive"].(string); ok && path != "" {
		c.Chunks = []finput.Chunk{{Path: path}}
	}
	c.Mode = mode
	if err := applyFactorExpressions(index, policy, timeframe, &c); err != nil {
		return zero, err
	}
	if err := applyFactorIdentity(u, policy, identities, &c); err != nil {
		return zero, err
	}
	if err := applyFactorDataAndExecution(spec, u, index, policy, &c); err != nil {
		return zero, err
	}
	if err := inspectFactorStorage(spec, mode, inspectArchive, policy, &c); err != nil {
		return zero, err
	}
	if err := validateFactorConfig(mode, policy, &c); err != nil {
		return zero, err
	}
	return c, nil
}

// factorFileRoot is the file root of the factor runs of a spec: the data directory and the directories of the
// configuration files (a relative archive path of a file is taken from its directory), so a configuration cannot
// name archive or artifact paths elsewhere. A run without a data directory is the operator's command line, whose
// paths are trusted.
func factorFileRoot(spec *config.Spec) (*fsroot.Root, error) {
	dir := spec.DataDir()
	if dir == "" {
		return fsroot.Unconfined(), nil
	}
	dirs := []string{dir}
	for _, origin := range spec.Origins() {
		if origin.Kind == "file" && origin.Source != "" {
			dirs = append(dirs, filepath.Dir(origin.Source))
		}
	}
	slices.Sort(dirs[1:])
	return fsroot.Open(dirs...)
}

// newFactorBaseConfig builds the default runner config of a policy before any override applies.
func newFactorBaseConfig(u *config.Config, policy *config.RunPolicyConfig, mode runner.Mode) runner.Config {
	c := runner.Config{
		Mode: mode,
		AccountConfig: runner.AccountConfig{
			InitialNAV: 10000,
		},
		DecisionConfig: runner.DecisionConfig{
			LatencyMS:  1,
			ExpiryMS:   60000,
			Definition: policy.Name,
			Factor:     research.DefaultMomentumVolConfig(),
		},
		OutputConfig: runner.OutputConfig{
			MaxRecords: defaultFactorMaxRecords,
			MaxPending: 64,
		},
	}
	if c.Definition == "MomentumVol" {
		c.Definition = "momentum-vol"
	}
	c.Manifest = research.ManifestSpec{CodeRevision: core.Version, Currency: "USD", Portfolio: research.PortfolioDefinition{K: 10, LongNotional: .5, ShortNotional: .5, Mode: fportfolio.Full}}
	if u.BaseCurrency != "" {
		c.Manifest.Currency = u.BaseCurrency
	}
	if nav := u.WalletAmounts[c.Manifest.Currency]; nav > 0 {
		c.InitialNAV = nav
	}
	return c
}

// applyFactorTimeframe derives the decision timeframe, default label and strategy/account ids.
func applyFactorTimeframe(u *config.Config, policy *config.RunPolicyConfig, c *runner.Config) (string, error) {
	timeframe := "1h"
	frames := policy.RunTimeframes
	if len(frames) == 0 {
		frames = u.RunTimeframes
	}
	if len(frames) > 1 {
		return "", fmt.Errorf("factor %s: one decision timeframe is required", policy.Name)
	}
	if len(frames) == 1 {
		timeframe = frames[0]
	}
	seconds, err := utils.TFToSecSafe(timeframe)
	if err != nil || seconds <= 0 {
		return "", fmt.Errorf("factor %s: invalid decision timeframe", policy.Name)
	}
	c.DecisionInterval, c.Factor.TimeFrame = int64(seconds)*1000, timeframe
	c.Manifest.Labels = []research.LabelSpec{{Name: timeframe, Kind: research.ExecutableReturn, Horizon: c.DecisionInterval, PeriodsPerYear: wallClockPeriodsPerYear(c.DecisionInterval)}}
	c.StrategyID, c.AccountID = policy.StrategyID, policyAccount(u, policy)
	if c.StrategyID == "" {
		c.StrategyID = policy.Name
	}
	if c.AccountID == "" {
		c.AccountID = "default"
	}
	return timeframe, nil
}

// applyFactorPolicySettings applies params, factor fields, universe, portfolio, decision and research sections in order.
func applyFactorPolicySettings(policy *config.RunPolicyConfig, c *runner.Config) error {
	if err := applyFactorParams(policy, c); err != nil {
		return err
	}
	fields := make(map[string]any)
	for key, value := range policy.Factor {
		switch key {
		case "archive", "portfolio", "decision", "research", "universe", "rolling_universe":
		default:
			fields[key] = value
		}
	}
	if err := decodeFactorFields(fields, c); err != nil {
		return fmt.Errorf("factor %s: %w", policy.Name, err)
	}
	if err := applyFactorUniverse(policy, c); err != nil {
		return err
	}
	if err := applyFactorPortfolio(policy, c); err != nil {
		return err
	}
	if err := applyFactorDecision(policy, c); err != nil {
		return err
	}
	return applyFactorResearch(policy, c)
}

func applyFactorParams(policy *config.RunPolicyConfig, c *runner.Config) error {
	for key, value := range policy.Params {
		switch key {
		case "window":
			if value != float64(int(value)) {
				return fmt.Errorf("factor window must be an integer")
			}
			c.Factor.Window = int(value)
		case "k":
			if value != float64(int(value)) {
				return fmt.Errorf("factor k must be an integer")
			}
			c.Manifest.Portfolio.K = int(value)
		case "swapPerBars", "holdBars":
			return fmt.Errorf("factor %s: %s has ambiguous semantics; use portfolio.rebalance or holding/transition", policy.Name, key)
		default:
		}
	}
	return nil
}

func applyFactorUniverse(policy *config.RunPolicyConfig, c *runner.Config) error {
	if policy.Factor["universe"] != nil && policy.Factor["rolling_universe"] != nil {
		return fmt.Errorf("factor %s: universe and rolling_universe cannot both be set", policy.Name)
	}
	for _, uKey := range []string{"universe", "rolling_universe"} {
		if rawUniv, ok := policy.Factor[uKey].(map[string]any); ok {
			var rc finputs.RollingUniverseConfig
			if err := decodeFactorFields(rawUniv, &rc); err != nil {
				return fmt.Errorf("factor %s %s: %w", policy.Name, uKey, err)
			}
			c.RollingUniverse = &rc
		}
	}
	return nil
}

func applyFactorPortfolio(policy *config.RunPolicyConfig, c *runner.Config) error {
	portfolio, ok := policy.Factor["portfolio"].(map[string]any)
	if !ok {
		return nil
	}
	if portfolio["universe"] != nil && portfolio["rolling_universe"] != nil {
		return fmt.Errorf("factor %s: portfolio.universe and portfolio.rolling_universe cannot both be set", policy.Name)
	}
	portfolioCopy := make(map[string]any, len(portfolio))
	for k, v := range portfolio {
		if k == "rolling_universe" {
			portfolioCopy["universe"] = v
		} else {
			portfolioCopy[k] = v
		}
	}
	if err := decodeFactorFields(portfolioCopy, &c.Manifest.Portfolio); err != nil {
		return err
	}
	return c.Manifest.Portfolio.ValidatePolicy()
}

func applyFactorDecision(policy *config.RunPolicyConfig, c *runner.Config) error {
	decision, ok := policy.Factor["decision"].(map[string]any)
	if !ok {
		return nil
	}
	if enabled, _ := decision["source_event_decisions"].(bool); enabled {
		source, _ := decision["source"].(string)
		clockFrame, _ := decision["timeframe"].(string)
		if source == "" || clockFrame == "" {
			return fmt.Errorf("factor %s: source-event decisions require explicit decision.source and decision.timeframe", policy.Name)
		}
		c.Factor.Source, c.Factor.TimeFrame = source, clockFrame
	} else if decision["source"] != nil || decision["timeframe"] != nil {
		return fmt.Errorf("factor %s: decision.source/timeframe require source_event_decisions", policy.Name)
	}
	for key, value := range decision {
		if key == "source" || key == "timeframe" {
			continue
		}
		mapped := map[string]string{"interval_ms": "DecisionInterval", "delay_ms": "DecisionDelayMS", "latency_ms": "LatencyMS", "expiry_ms": "ExpiryMS", "max_pending": "MaxPending", "source_event_decisions": "SourceEventDecisions"}[key]
		if mapped == "" {
			return fmt.Errorf("unknown factor decision key %s", key)
		}
		if err := decodeFactorFields(map[string]any{mapped: value}, c); err != nil {
			return err
		}
	}
	return nil
}

func applyFactorResearch(policy *config.RunPolicyConfig, c *runner.Config) error {
	researchFields, ok := policy.Factor["research"].(map[string]any)
	if !ok {
		return nil
	}
	for key, value := range researchFields {
		switch key {
		case "labels":
			if err := decodeFactorFields(map[string]any{"Labels": value}, &c.Manifest); err != nil {
				return err
			}
		case "label_wait_ms":
			if err := decodeFactorFields(map[string]any{"LabelWaitMS": value}, c); err != nil {
				return err
			}
		case "quantiles":
			if err := decodeFactorFields(map[string]any{"ResearchQuantiles": value}, c); err != nil {
				return fmt.Errorf("factor research.quantiles: %w", err)
			}
		case "lags":
			if err := decodeFactorFields(map[string]any{"ResearchLags": value}, c); err != nil {
				return fmt.Errorf("factor research.lags: %w", err)
			}
			c.ResearchLags = runner.NormalizeLags(c.ResearchLags)
		case "group":
			c.ResearchGroup = nil
			if err := decodeFactorFields(map[string]any{"ResearchGroup": value}, c); err != nil {
				return fmt.Errorf("factor research.group: %w", err)
			}
		case "panel":
			mode, isString := value.(string)
			if !isString {
				return fmt.Errorf("factor research.panel must be the string all or none, got %v", value)
			}
			switch strings.ToLower(strings.TrimSpace(mode)) {
			case "", "all":
				c.Panel = ""
			case "none":
				c.Panel = "none"
			default:
				return fmt.Errorf("factor research.panel must be all or none, got %v", value)
			}
		default:
			return fmt.Errorf("unknown factor research key %s", key)
		}
	}
	return nil
}

// applyFactorExpressions reconciles inline expressions with the decision timeframe and compiles them.
func applyFactorExpressions(index int, policy *config.RunPolicyConfig, timeframe string, c *runner.Config) error {
	if c.Expressions == nil {
		return nil
	}
	// policy.name identifies a strategy; only factor.definition selects a Go builder.
	explicitDefinition := false
	for key := range policy.Factor {
		explicitDefinition = explicitDefinition || strings.EqualFold(key, "definition")
	}
	if !explicitDefinition {
		c.Definition = ""
	}
	if c.Expressions.TimeFrame == "" {
		c.Expressions.TimeFrame = timeframe
	}
	if c.Expressions.TimeFrame != timeframe {
		return fmt.Errorf("run_policy[%d].factor.expressions.timeframe must match run_timeframes", index)
	}
	if _, _, err := runner.CompileDefinition(*c); err != nil {
		return fmt.Errorf("run_policy[%d].factor: %w", index, err)
	}
	return nil
}

// applyFactorIdentity finalises parameters, ids, capital weight and checks the account/strategy identity is unique.
func applyFactorIdentity(u *config.Config, policy *config.RunPolicyConfig, identities map[string]bool, c *runner.Config) error {
	if c.Manifest.Parameters == nil {
		c.Manifest.Parameters = make(map[string]float64)
	}
	for key, value := range policy.Params {
		c.Manifest.Parameters[key] = value
	}
	if policy.StrategyID != "" {
		c.StrategyID = policy.StrategyID
	}
	if policy.Account != "" {
		c.AccountID = policy.Account
	}
	identity := c.AccountID + "/" + c.StrategyID
	if identities[identity] {
		return fmt.Errorf("factor %s: repeated definitions require distinct id values", policy.Name)
	}
	identities[identity] = true
	if policy.CapitalWeight != nil {
		c.AccountInitialNAV = c.InitialNAV
		c.InitialNAV *= policyCapitalWeight(u, policy, c.AccountID)
	}
	return nil
}

// applyFactorDataAndExecution resolves archive paths and applies account execution and data section overrides.
func applyFactorDataAndExecution(spec *config.Spec, u *config.Config, index int, policy *config.RunPolicyConfig, c *runner.Config) error {
	for chunkIndex := range c.Chunks {
		field := fmt.Sprintf("run_policy[%d].chunks[%d].path", index, chunkIndex)
		if _, ok := policy.Factor["archive"]; ok {
			field = fmt.Sprintf("run_policy[%d].archive", index)
		}
		if !filepath.IsAbs(c.Chunks[chunkIndex].Path) {
			path, err := spec.ResolvePath(field)
			if err != nil {
				return err
			}
			c.Chunks[chunkIndex].Path = path
		}
	}
	if err := applyAccountExecutionConfig(spec, c.AccountID, &c.Execution); err != nil {
		return err
	}
	if funding, ok := accountExecutionFields(u, c.AccountID)["funding_policy"].(string); ok {
		c.Manifest.Costs.FundingPolicy = funding
	}
	if maxRecords, ok := u.Data["max_records"]; ok {
		if err := decodeFactorFields(map[string]any{"MaxRecords": maxRecords}, c); err != nil {
			return err
		}
	}
	if archive, ok := u.Data["archive"].(string); ok && len(c.Chunks) == 0 {
		path, err := spec.ResolvePath("data.archive")
		if err != nil {
			return err
		}
		c.Chunks = []finput.Chunk{{Path: path}}
		_ = archive
	}
	for key := range u.Data {
		if len(c.Chunks) > 0 && key != "max_records" && key != "archive" && key != "pit_policy" {
			return fmt.Errorf("data.%s: archive driver cannot apply a storage subscription override", key)
		}
	}
	if pit, ok := u.Data["pit_policy"].(string); ok && len(c.Chunks) > 0 && pit != "available-at" && pit != "strict" {
		return fmt.Errorf("data.pit_policy: unsupported archive visibility policy %q", pit)
	}
	// the archive is opened for inspection below and by the run: confine it before anything reads it
	for i := range c.Chunks {
		path, err := fsroot.RootOf(c.Files).Resolve(c.Chunks[i].Path)
		if err != nil {
			return fmt.Errorf("factor archive %q: %w", c.Chunks[i].Path, err)
		}
		c.Chunks[i].Path = path
		c.Chunks[i].Files = c.Files
	}
	return nil
}

// inspectFactorStorage picks the funding source and inspects the archive or storage subscription.
func inspectFactorStorage(spec *config.Spec, mode runner.Mode, inspectArchive bool, policy *config.RunPolicyConfig, c *runner.Config) error {
	explicitFundingSource := false
	for key := range policy.Factor {
		if strings.EqualFold(strings.ReplaceAll(key, "_", ""), "fundingsource") {
			explicitFundingSource = true
			break
		}
	}
	if mode != runner.Trade && len(c.Chunks) == 0 && (c.Manifest.Costs.FundingPolicy == "required-stream" || c.Manifest.Costs.FundingPolicy == "storage") && c.FundingSource == "" && !explicitFundingSource {
		c.FundingSource = orm.SeriesSourceFundingRate
	}
	if mode != runner.Trade && len(c.Chunks) > 0 && inspectArchive {
		return deriveArchiveIdentity(c)
	} else if mode != runner.Trade && len(c.Chunks) == 0 {
		return preflightFactorStorageConfig(spec, c)
	}
	return nil
}

// validateFactorConfig applies the live or static runner validation to the assembled config.
func validateFactorConfig(mode runner.Mode, policy *config.RunPolicyConfig, c *runner.Config) error {
	if mode != runner.Trade {
		if err := runner.ValidateStaticConfig(*c); err != nil {
			return fmt.Errorf("factor %s: %w", policy.Name, err)
		}
		return nil
	}
	// Live drafts have a different label/capital contract. Reuse live
	// rejection of replay-only capabilities before the assembly.
	replayOnly := c.SourceEventDecisions || c.OptionExpirySource != "" || c.TerminalSettlementSource != "" || c.Execution.PaperFillModel != ""
	for _, instrument := range c.Execution.Instruments {
		replayOnly = replayOnly || instrument.IsOption() || instrument.Option != nil || instrument.IsSpot()
	}
	if replayOnly {
		if err := runner.ValidateLiveConfig(*c); err != nil {
			return fmt.Errorf("factor %s: %w", policy.Name, err)
		}
	}
	_, _, err := runner.CompileDefinition(*c)
	return err
}

func policyAccount(u *config.Config, policy *config.RunPolicyConfig) string {
	if policy.Account != "" {
		return policy.Account
	}
	if u.Accounts["default"] != nil {
		return "default"
	}
	var names []string
	for name, account := range u.Accounts {
		if account != nil && !account.NoTrade {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	if len(names) > 0 {
		return names[0]
	}
	return "default"
}

// Shared tasks validate explicit allocations before assembly. An exclusive
// strategy retains the account's full capital and its existing sizing, also when it writes a capital_weight
// without `engine`.
func policyCapitalWeight(u *config.Config, policy *config.RunPolicyConfig, account string) float64 {
	if policy.CapitalWeight != nil {
		return *policy.CapitalWeight
	}
	weight, ok, err := policy.ConfiguredCapitalWeight()
	if !ok || err != nil {
		return 1
	}
	sharing := 0
	for _, other := range u.Policies {
		if mixedLivePolicyAccount(u, other, account) {
			sharing++
		}
	}
	if sharing < 2 {
		return 1
	}
	return weight
}

func deriveArchiveIdentity(c *runner.Config) error {
	if len(c.Chunks) == 0 {
		return errors.New("factor: archive/chunks or a configured historical input is required")
	}
	if c.MaxRecords <= 0 {
		return errors.New("factor: max_records must be positive")
	}
	if c.Snapshot.SourceVersions != nil && c.Snapshot.Schemas != nil && c.Snapshot.SIDMap != nil {
		for index := range c.Chunks {
			if c.Chunks[index].From == 0 || c.Chunks[index].To == 0 {
				if err := inspectArchiveChunk(c, index, nil, nil); err != nil {
					return err
				}
			}
		}
		return deriveArchivePrice(c)
	}
	sids := map[int32]bool{}
	schemas := map[string]map[string]string{}
	if c.Snapshot.SIDMap == nil {
		c.Snapshot.SIDMap = map[int32]string{}
	}
	if c.Snapshot.SourceVersions == nil {
		c.Snapshot.SourceVersions = map[string]string{}
	}
	if c.Snapshot.Schemas == nil {
		c.Snapshot.Schemas = map[string]string{}
	}
	for index := range c.Chunks {
		if err := inspectArchiveChunk(c, index, sids, schemas); err != nil {
			return err
		}
	}
	var ids []int32
	for sid := range sids {
		ids = append(ids, sid)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var tracked []int32
	for sid := range c.Snapshot.SIDMap {
		tracked = append(tracked, sid)
	}
	sort.Slice(tracked, func(i, j int) bool { return tracked[i] < tracked[j] })
	if c.Snapshot.Universe.Version == "" {
		c.Snapshot.Universe = fcore.Universe{Version: "archive-static", Investable: ids, Reference: ids, Tradable: ids, Evaluation: ids, Tracked: tracked, Static: true}
	}
	for source, fields := range schemas {
		if c.Snapshot.Schemas[source] == "" {
			raw, _ := json.Marshal(fields)
			digest := sha256.Sum256(raw)
			c.Snapshot.Schemas[source] = hex.EncodeToString(digest[:])
		}
	}
	if c.Snapshot.VisibilityPolicy == "" {
		c.Snapshot.VisibilityPolicy = "available-at"
	}
	if c.Snapshot.AdjustmentVersion == "" {
		c.Snapshot.AdjustmentVersion = "raw"
	}
	return deriveArchivePrice(c)
}

func deriveArchivePrice(c *runner.Config) error {
	if c.Prices.Source == "" {
		if _, ok := c.Snapshot.Schemas["tick"]; ok {
			c.Prices = runner.PriceStream{Source: "tick", TimeFrame: "event", Field: "price"}
		} else if c.Expressions != nil {
			if _, ok := c.Snapshot.Schemas["kline"]; !ok {
				return errors.New("factor: expressions require explicit prices when archive has no tick/kline price stream")
			}
			c.Prices = runner.PriceStream{Source: "kline", TimeFrame: c.Expressions.TimeFrame, Field: "close"}
		} else {
			c.Prices = runner.PriceStream{Source: c.Factor.Source, TimeFrame: c.Factor.TimeFrame, Field: c.Factor.Field}
		}
	}
	if c.Manifest.Costs.FundingPolicy == "" {
		if _, ok := c.Snapshot.Schemas["funding"]; ok {
			c.FundingSource = "funding"
			c.Manifest.Costs.FundingPolicy = "required-stream"
		} else {
			return errors.New("factor: execution.funding_policy must explicitly declare explicit-zero when no funding source is present")
		}
	}
	return nil
}

func inspectArchiveChunk(c *runner.Config, index int, sids map[int32]bool, schemas map[string]map[string]string) error {
	var inputs []fcore.ScopedInputSpec
	if sids != nil {
		plan, _, err := runner.CompileDefinition(*c)
		if err != nil {
			return err
		}
		inputs = runner.ResearchInputs(*c, plan)
	}
	store, err := finput.OpenChunkStore(c.Chunks[index], c.MaxRecords)
	if err != nil {
		return err
	}
	rows, err := store.Records()
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return errors.New("factor: empty archive")
	}
	from, to := rows[0].EventTime, rows[0].EventTime
	for _, row := range rows {
		from = min(from, row.EventTime)
		to = max(to, row.EventTime)
		if sids != nil {
			if c.Snapshot.SIDMap[row.Series.Sid] == "" {
				if row.Series.Ins != nil && row.Series.Ins.Symbol != "" {
					c.Snapshot.SIDMap[row.Series.Sid] = row.Series.Ins.Symbol
				} else {
					c.Snapshot.SIDMap[row.Series.Sid] = fmt.Sprintf("sid:%d", row.Series.Sid)
				}
			}
			for _, input := range inputs {
				if input.AllAssets && input.Source == row.Series.Source && input.TimeFrame == row.Series.TimeFrame {
					sids[row.Series.Sid] = true
					break
				}
			}
			if version := c.Snapshot.SourceVersions[row.Series.Source]; version != "" && version != row.SourceVersion {
				return fmt.Errorf("factor: source version changes require explicit PIT schema: %s", row.Series.Source)
			}
			c.Snapshot.SourceVersions[row.Series.Source] = row.SourceVersion
			if schemas[row.Series.Source] == nil {
				schemas[row.Series.Source] = map[string]string{}
			}
			for field, value := range row.Series.Values {
				if value != nil {
					typeName := fmt.Sprintf("%T", value)
					if previous := schemas[row.Series.Source][field]; previous != "" && previous != typeName {
						return fmt.Errorf("factor: archive field type changes require an explicit schema version: %s.%s", row.Series.Source, field)
					}
					schemas[row.Series.Source][field] = typeName
				}
			}
		}
	}
	if c.Chunks[index].From == 0 {
		c.Chunks[index].From = from
	}
	if c.Chunks[index].To == 0 {
		c.Chunks[index].To = to
	}
	return nil
}

// defaultFactorMaxRecords bounds the rows a replay may retain; the storage input
// derives its page budget from half of it (page = budget / streams), so a small
// bound means thousands of tiny database pages per run. 500000 keeps replay
// memory near 650 MB at ~20 symbols while cutting page reads ~5x.
const defaultFactorMaxRecords = 500000

type synchronizedWriter struct {
	mu     sync.Mutex
	writer io.Writer
}

func (w *synchronizedWriter) Write(body []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writer.Write(body)
}

func runFactorConfigs(ctx context.Context, root *Root, configs []runner.Config, factory FactorSinkFactory, writer io.Writer) (results []runner.Result, resultErr error) {
	configs = slices.Clone(configs)
	for i, c := range configs {
		if err := runner.ValidateReplayConfig(c, factory == nil && c.Mode == runner.Events); err != nil {
			return nil, err
		}
		prepared, err := runner.PreparePortfolioConfig(c)
		if err != nil {
			return nil, err
		}
		configs[i] = prepared
	}
	process := root.NewProcess()
	start := int64(0)
	if len(configs) > 0 && len(configs[0].Chunks) > 0 {
		start = configs[0].Chunks[0].From
	}
	task, err := process.NewRuntime(runtimectx.Options{Context: ctx, Mode: core.RunModeBackTest, StartAt: start, NetDisable: true})
	if err != nil {
		process.Close()
		return nil, err
	}
	defer func() {
		task.Shutdown()
		process.Close()
		resultErr = errors.Join(resultErr, process.CloseError())
	}()
	ctx = task.Context()
	sinks := make([]runner.Sink, len(configs))
	outputs := make([]runner.Output, len(configs))
	var cleanups []func() error
	defer func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			resultErr = errors.Join(resultErr, cleanups[i]())
		}
	}()
	writer = &synchronizedWriter{writer: writer}
	if factory == nil && len(configs) > 0 && configs[0].Mode == runner.Events {
		var cleanup func() error
		var err error
		sinks, cleanup, err = runner.NewPaperSinksWithAccounts(ctx, configs, process.BorrowAccount)
		if err != nil {
			return nil, err
		}
		cleanups = append(cleanups, cleanup)
	}
	for i, c := range configs {
		if c.Mode == runner.Events || c.Mode == runner.Trade {
			if factory == nil {
				if sinks[i] == nil {
					return nil, errors.New("factor: account execution factory unavailable")
				}
			} else {
				sink, cleanup, err := factory(ctx, c, true)
				if err != nil {
					return nil, err
				}
				sinks[i] = sink
				if cleanup != nil {
					cleanups = append(cleanups, cleanup)
				}
			}
		}
		outputs[i] = &runner.JSONOutput{Writer: writer, SIDs: c.Snapshot.Universe.Evaluation, NoPanel: c.Panel == "none", StrategyID: c.StrategyID}
	}
	for index := range configs {
		if configs[index].ComputationContext.DataNamespace == "" {
			configs[index].ComputationContext.DataNamespace = "archive"
		}
		configs[index].ComputationContext.ClockDomain = task.ID
		configs[index].ComputationContext.SamplingIdentity = "publication-replay"
	}
	if err := task.InstallFactorReplay(configs, sinks, outputs); err != nil {
		return nil, err
	}
	results, resultErr = task.FactorState.Run(ctx)
	if resultErr == nil {
		resultErr = archiveFactorAccounts(ctx, configs, sinks)
	}
	return results, resultErr
}

func archiveFactorAccounts(ctx context.Context, configs []runner.Config, sinks []runner.Sink) error {
	seen := map[*account.SharedAccount]bool{}
	for i, sink := range sinks {
		account, ok := sink.(*faccount.AccountSink)
		if !ok || configs[i].ArtifactPath == "" || seen[account.Account.Service()] {
			continue
		}
		seen[account.Account.Service()] = true
		path, err := filepath.Abs(filepath.Join(filepath.Dir(configs[i].ArtifactPath), "account-"+url.PathEscape(account.AccountID)))
		if err != nil {
			return err
		}
		if _, err := account.Account.ArchiveCommittedEvents(ctx, path, 0, 512); err != nil {
			return err
		}
	}
	return nil
}
