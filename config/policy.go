package config

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banexg/errs"
	"gopkg.in/yaml.v3"
)

// Engines a run_policy entry can name. A policy without an explicit engine runs on the time-series engine.
const (
	EngineTimeSeries = "time_series"
	EngineFactor     = "factor"
)

// policyEngineKeys are the run_policy keys that only mean something when the policy names its engine.
var policyEngineKeys = []string{"engine", "id", "account", "capital_weight", "factor"}

// hasPolicyEngine reports whether the raw policy names a known engine. Only an explicit engine opts a strategy
// into identity/budget semantics; versionless policies keep their open More map, including same-name keys.
func hasPolicyEngine(fields map[string]any) bool {
	name, ok := fields["engine"].(string)
	return ok && KnownEngine(name)
}

// KnownEngines lists the engine names a run_policy may name, sorted.
func KnownEngines() []string {
	names := engineNames.Keys()
	slices.Sort(names)
	return names
}

// checkPolicyEngine validates the reserved `engine` key of a raw run_policy entry: when present it must be a
// string naming a known engine (built-in or registered). A typo is a configuration error, never a strategy
// parameter: strategy parameters of that name cannot be written in a run_policy entry.
func checkPolicyEngine(index int, fields map[string]any) error {
	value, exists := fields["engine"]
	if !exists {
		return nil
	}
	field := fmt.Sprintf("run_policy[%d].engine", index)
	name, ok := value.(string)
	if !ok {
		return NewIssue(CodePolicyEngine, field, "run_policy[%d].engine must be one of %s, got %v", index, strings.Join(KnownEngines(), ", "), value)
	}
	if name == "" || KnownEngine(name) {
		return nil // an empty engine is an unset one (EngineKind); an unexpanded ${VAR} is reported by the env check
	}
	hint := ""
	if near := closestKey(name, KnownEngines()); near != "" {
		hint = fmt.Sprintf(" (did you mean %q?)", near)
	}
	return NewIssue(CodePolicyEngine, field, "run_policy[%d]: unsupported engine %q%s; known engines: %s", index, name, hint, strings.Join(KnownEngines(), ", "))
}

// engineNames are the engines a run_policy may name: the two built-in ones and every engine installed with
// RegisterEngineName (entry.RegisterEngine does it). config cannot see the engine implementations, only names.
var engineNames = registry.New[string, struct{}]("engine names")

func init() {
	engineNames.MustRegister(EngineTimeSeries, struct{}{})
	engineNames.MustRegister(EngineFactor, struct{}{})
}

// RegisterEngineName lets run_policy entries select the engine `name`; it fails for an empty or known name.
func RegisterEngineName(name string) error {
	if strings.TrimSpace(name) == "" {
		return errors.New("engine name is required")
	}
	return engineNames.Register(name, struct{}{})
}

// UnregisterEngineName removes a name installed by RegisterEngineName; the built-in engines stay.
func UnregisterEngineName(name string) error {
	if name == EngineTimeSeries || name == EngineFactor {
		return fmt.Errorf("built-in engine %q cannot be unregistered", name)
	}
	return engineNames.Unregister(name)
}

// KnownEngine reports whether run_policy may name the engine.
func KnownEngine(name string) bool {
	_, ok := engineNames.Lookup(name)
	return ok
}

// EngineKind is the engine that runs the policy; an unset engine is the time-series engine.
func (p *RunPolicyConfig) EngineKind() string {
	if p == nil || p.Engine == "" {
		return EngineTimeSeries
	}
	return p.Engine
}

// IsEngine reports whether the policy runs on engine.
func (p *RunPolicyConfig) IsEngine(engine string) bool { return p.EngineKind() == engine }

// PoliciesOf lists the policies that run on engine, in configuration order.
func (c *Config) PoliciesOf(engine string) []*RunPolicyConfig {
	if c == nil {
		return nil
	}
	var res []*RunPolicyConfig
	for _, policy := range c.Policies {
		if policy != nil && policy.IsEngine(engine) {
			res = append(res, policy)
		}
	}
	return res
}

// TimeSeriesPolicies lists the policies of the time-series engine.
func (c *Config) TimeSeriesPolicies() []*RunPolicyConfig { return c.PoliciesOf(EngineTimeSeries) }

// Engines lists the distinct engines the policies run on, sorted.
func (c *Config) Engines() []string {
	var engines []string
	if c != nil {
		for _, policy := range c.Policies {
			if policy != nil {
				engines = append(engines, policy.EngineKind())
			}
		}
	}
	slices.Sort(engines)
	return slices.Compact(engines)
}

// MarshalYAML writes the policy flat. A policy that names its engine (or carries factor keys) is written as a
// map so the factor keys sit beside the strategy fields, and so is one that holds engine keys without `engine`;
// every other policy keeps the plain struct layout.
func (p *RunPolicyConfig) MarshalYAML() (any, error) {
	if p == nil {
		return nil, fmt.Errorf("policy configuration is required")
	}
	type plain RunPolicyConfig // same fields, no methods
	view := *p
	// The engine keys a policy without `engine` keeps in More have the names of typed fields, which yaml.v3 refuses
	// (with a panic) for an inlined map: they are written back beside the fields.
	held := make(map[string]any)
	for _, key := range policyEngineKeys {
		if value, ok := p.More[key]; ok {
			held[key] = value
		}
	}
	if len(held) > 0 {
		view.More = maps.Clone(p.More)
		for key := range held {
			delete(view.More, key)
		}
	}
	if p.Engine == "" || (p.Engine == EngineTimeSeries && !p.ExplicitEngine && p.StrategyID == "" && p.Account == "" && p.CapitalWeight == nil && len(p.Factor) == 0) {
		view.Engine = ""
		if len(held) == 0 {
			return (*plain)(&view), nil
		}
	}
	raw, err := yaml.Marshal((*plain)(&view))
	if err != nil {
		return nil, err
	}
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	for key, value := range p.Factor {
		if _, exists := fields[key]; !exists {
			fields[key] = value
		}
	}
	maps.Copy(fields, held)
	return fields, nil
}

// ConfiguredCapitalWeight is the capital_weight the policy writes, with or without `engine`; ok is false when it
// writes none.
func (p *RunPolicyConfig) ConfiguredCapitalWeight() (weight float64, ok bool, err error) {
	if p.CapitalWeight != nil {
		weight = *p.CapitalWeight
	} else {
		value, written := p.More["capital_weight"]
		if !written {
			return 0, false, nil
		}
		if weight, err = strconv.ParseFloat(fmt.Sprint(value), 64); err != nil {
			weight = math.NaN()
		}
	}
	if !(weight >= 0 && weight <= 1) {
		return 0, false, NewIssue(CodeCapitalWeightInvalid, "run_policy.capital_weight",
			"run_policy %q: capital_weight must be a number between 0 and 1", p.Name)
	}
	return weight, true, nil
}

// decodePolicy builds one policy from its merged YAML mapping. factor keys of an explicit factor policy are
// moved into Factor; the engine keys of a versionless policy stay in its open More map.
func decodePolicy(raw map[string]any) (*RunPolicyConfig, error) {
	fields := cloneStringMap(raw)
	policy := &RunPolicyConfig{Engine: EngineTimeSeries}
	explicit := hasPolicyEngine(fields)
	var held map[string]any
	if explicit {
		policy.ExplicitEngine = true
		policy.Factor = factorFields(fields)
		for key := range policy.Factor {
			delete(fields, key)
		}
		delete(fields, "factor")
	} else {
		held = make(map[string]any)
		for _, key := range policyEngineKeys {
			if value, ok := fields[key]; ok {
				held[key] = value
				delete(fields, key)
			}
		}
	}
	if err := decodeInto(fields, policy); err != nil {
		return nil, err
	}
	if !explicit {
		policy.Engine = EngineTimeSeries
		if len(held) > 0 {
			if policy.More == nil {
				policy.More = make(map[string]any)
			}
			for key, value := range held {
				policy.More[key] = value
			}
		}
	}
	return policy, nil
}

// validate checks the semantic rules a loaded Config must satisfy that need no registry: the advanced
// data/execution sections, the account execution overrides and the policy list.
func (c *Config) validate() error {
	if err := c.validateSections(); err != nil {
		return err
	}
	if err := c.validateIntrabarAdverseTF(); err != nil {
		return err
	}
	return c.validatePolicies()
}

// validateSections checks the advanced data/execution sections and the account execution overrides.
func (c *Config) validateSections() error {
	if err := validateAdvanced("data", c.Data); err != nil {
		return err
	}
	if err := validateAdvanced("execution", c.Execution); err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(c.AccountExecution)) {
		if c.Accounts[name] == nil {
			return NewIssue(CodeAccountUnknown, "accounts."+name, "account execution override %q refers to an unknown account", name)
		}
		if err := validateAdvanced("accounts."+name, c.AccountExecution[name]); err != nil {
			return err
		}
	}
	return nil
}

// validatePolicies checks the run_policy list: names, engines, factor overrides, ids, capital_weight budgets
// and the accounts every policy resolves to.
func (c *Config) validatePolicies() error {
	groups := make(map[string][]*RunPolicyConfig)
	ids := make(map[string]bool)
	for i, policy := range c.Policies {
		if policy == nil || strings.TrimSpace(policy.Name) == "" {
			return NewIssue(CodePolicyNameRequired, fmt.Sprintf("run_policy[%d].name", i), "run_policy[%d] requires a strategy name", i)
		}
		engine := policy.EngineKind()
		if !KnownEngine(engine) {
			return NewIssue(CodePolicyEngine, fmt.Sprintf("run_policy[%d].engine", i), "run_policy[%d]: unsupported engine %q", i, policy.Engine)
		}
		if err := validateAdvanced(fmt.Sprintf("run_policy[%d]", i), policy.Factor); err != nil {
			return err
		}
		if policy.ExplicitEngine {
			for _, key := range policyEngineKeys {
				if _, exists := policy.More[key]; exists {
					return NewIssue(CodePolicyKeyConflict, fmt.Sprintf("run_policy[%d].%s", i, key), "run_policy[%d].More.%s conflicts with an engine field", i, key)
				}
			}
		}
		if engine != EngineFactor && policy.Factor != nil {
			return NewIssue(CodePolicyFactorOverride, fmt.Sprintf("run_policy[%d].engine", i), "run_policy[%d]: factor overrides require engine: factor", i)
		}
		if policy.StrategyID != "" {
			if ids[policy.StrategyID] {
				return NewIssue(CodeStrategyIDDuplicate, fmt.Sprintf("run_policy[%d].id", i), "duplicate strategy id %q", policy.StrategyID)
			}
			ids[policy.StrategyID] = true
		}
		if w := policy.CapitalWeight; w != nil && (math.IsNaN(*w) || math.IsInf(*w, 0) || *w < 0 || *w > 1) {
			return NewIssue(CodeCapitalWeightInvalid, fmt.Sprintf("run_policy[%d].capital_weight", i), "run_policy[%d].capital_weight must be finite and between 0 and 1", i)
		}
		accounts, err := c.PolicyAccounts(policy)
		if err != nil {
			if issue := (*Issue)(nil); errors.As(err, &issue) {
				return NewIssue(issue.Code, fmt.Sprintf("run_policy[%d].account", i), "run_policy[%d]: %s", i, issue.Message)
			}
			return fmt.Errorf("run_policy[%d]: %w", i, err)
		}
		for _, account := range accounts {
			groups[account] = append(groups[account], policy)
		}
	}
	for account, policies := range groups {
		if err := checkCapitalWeights(account, policies); err != nil {
			return err
		}
	}
	return nil
}

// checkCapitalWeights applies to the policies of one account, at load, every capital_weight rule a start applies, so
// that a configuration is refused when it is checked and not when the bot starts.
//
// With a factor policy or a weight on a policy that names its engine, several policies all need a weight. Time-series
// strategies without `engine` may be weighted in part: the others share what the weights leave. A lone strategy
// without `engine` keeps all the capital whatever it writes. A time-series strategy cannot have weight 0, and the
// weights may not exceed 1 together.
func checkCapitalWeights(account string, policies []*RunPolicyConfig) error {
	factor, declared, written := false, false, false
	for _, policy := range policies {
		factor = factor || policy.EngineKind() == EngineFactor
		declared = declared || policy.CapitalWeight != nil
		_, ok := policy.More["capital_weight"]
		written = written || ok
	}
	strict := factor || declared
	// Pure time-series strategies without weights keep legacy stake sizing, even when there are many.
	if !strict && (!written || len(policies) < 2) {
		return nil
	}
	sum, bare := new(big.Rat), 0
	for _, policy := range policies {
		weight, ok, err := policy.ConfiguredCapitalWeight()
		if err != nil {
			return err
		}
		if !ok {
			bare++
			continue
		}
		if weight == 0 && policy.IsEngine(EngineTimeSeries) { // a time-series strategy needs capital to start
			return NewIssue(CodeCapitalWeightInvalid, "run_policy.capital_weight",
				"run_policy %q: capital_weight 0 leaves the strategy no capital; remove the strategy or give it a share", policy.Name)
		}
		exact, _ := new(big.Rat).SetString(strconv.FormatFloat(weight, 'f', -1, 64))
		sum.Add(sum, exact)
	}
	if strict && bare > 0 && len(policies) > 1 {
		return NewIssue(CodeCapitalWeightMissing, "run_policy.capital_weight", "account %q: all participating strategies require explicit capital_weight", account)
	}
	if full := sum.Cmp(big.NewRat(1, 1)); full > 0 || full == 0 && bare > 0 {
		return NewIssue(CodeCapitalWeightSum, "run_policy.capital_weight",
			"account %q: capital_weight leaves no capital for every strategy (the sum may not exceed 1)", account)
	}
	return nil
}

// PolicyAccounts resolves the accounts a policy trades on: its own `account`, else every tradable account
// (the same in every environment). Without accounts it is the default account.
func (c *Config) PolicyAccounts(policy *RunPolicyConfig) ([]string, error) {
	if policy.Account != "" {
		account := c.Accounts[policy.Account]
		if account == nil || account.NoTrade {
			return nil, NewIssue(CodeAccountNotTradable, "accounts."+policy.Account, "account %q is missing or not tradable", policy.Account)
		}
		return []string{policy.Account}, nil
	}
	var accounts []string
	for name, account := range c.Accounts {
		if account != nil && !account.NoTrade {
			accounts = append(accounts, name)
		}
	}
	slices.Sort(accounts)
	if len(accounts) == 0 {
		return []string{DefAcc}, nil
	} // Credential validation is outside the pure configuration.
	return accounts, nil
}

// validateTimeSeriesPolicies rejects a policy of the time-series engine that is nil or smuggles a factor engine
// through its open map instead of declaring `engine: factor`.
func validateTimeSeriesPolicies(policies []*RunPolicyConfig) *errs.Error {
	for i, policy := range policies {
		if policy == nil {
			return errs.NewMsg(core.ErrBadConfig, "nil run_policy[%d]", i)
		}
		if engine, ok := policy.More["engine"]; ok && engine == EngineFactor {
			return errs.NewMsg(core.ErrBadConfig, "run_policy[%d]: a factor policy must declare `engine: factor` as its own field", i)
		}
	}
	return nil
}

// CheckTimeSeriesOnly refuses a configuration that uses anything the time-series tools (optimizer, in-process
// hyper-parameter search) cannot honor: factor-engine policies, data/execution overrides, and the
// capital_weight / account / id budget fields.
func (c *Config) CheckTimeSeriesOnly() (res *errs.Error) {
	defer func() { res = c.scrubErr(res) }()
	if err := c.validate(); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	if len(c.Data) != 0 || len(c.Execution) != 0 || len(c.AccountExecution) != 0 {
		return errs.NewMsg(core.ErrBadConfig, "advanced data/execution overrides require the factor engine")
	}
	for _, policy := range c.Policies {
		if !policy.IsEngine(EngineTimeSeries) {
			return errs.NewMsg(core.ErrBadConfig, "engine %q cannot run as time_series", policy.Engine)
		}
		if policy.CapitalWeight != nil || policy.Account != "" || policy.StrategyID != "" {
			return errs.NewMsg(core.ErrBadConfig, "capital_weight/account/id require the unified runtime assembly")
		}
	}
	return nil
}
