package config

import (
	"bytes"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// UpgradeSchemaVersion is the version of the UpgradeReport JSON shape.
const UpgradeSchemaVersion = 2

// UpgradeApplied is one rewrite the upgrader performed: From is the old key path, To the new path or value.
type UpgradeApplied struct {
	Rule string `json:"rule"`
	From string `json:"from"`
	To   string `json:"to"`
}

// UpgradeRemoved is a key the upgrader dropped because the current configuration has no equivalent.
type UpgradeRemoved struct {
	Key    string `json:"key"`
	Reason string `json:"reason"`
}

// UpgradeReview is a decision the upgrader could not make mechanically; the output is valid but may differ from the
// old intent.
type UpgradeReview struct {
	Key    string `json:"key"`
	Reason string `json:"reason"`
}

// UpgradeNote is a statement about the output the caller should know (what a rule added and how to undo it); it
// asks for no decision.
type UpgradeNote struct {
	Key     string `json:"key"`
	Message string `json:"message"`
}

// UpgradeReport is the stable JSON contract of `tool config-upgrade --json`. It never carries values of the
// configuration (credentials included): only key paths, venue ids, currency codes and reasons.
type UpgradeReport struct {
	SchemaVersion int              `json:"schema_version"`
	Changed       bool             `json:"changed"`
	Valid         bool             `json:"valid"`
	Applied       []UpgradeApplied `json:"applied"`
	Removed       []UpgradeRemoved `json:"removed"`
	Review        []UpgradeReview  `json:"review"`
	Notes         []UpgradeNote    `json:"notes"`
}

// Rule ids of the upgrader, in execution order.
const (
	RuleEnvBacktest      = "env-backtest-to-dry-run"
	RuleExchangeName     = "exchange-name-to-venue"
	RuleExchangeItems    = "exchange-items-to-venues"
	RuleMarketType       = "market-type-to-type"
	RuleContractType     = "contract-type-to-kind"
	RuleExtraMarkets     = "extra-markets-to-markets"
	RuleStakeCurrency    = "stake-currency-to-base-quote"
	RuleAccountVenue     = "account-credentials-to-venue"
	RulePairParams       = "pair-params-colon-shorthand"
	RuleTimeframes       = "timeframes-to-run-timeframes"
	RuleBtCompat         = "bt-compat-preset"
	upgradeCryptoLabel   = "crypto"
	upgradeSweepMaxRound = 8
)

// upgradeLegacyMarketKeys are the root keys the `markets` section and `base_currency` replaced.
var upgradeLegacyMarketKeys = []string{"exchange", "market_type", "contract_type", "extra_markets", "stake_currency"}

// upgradeCryptoVenues are the crypto venues older builds supported; they map to the `crypto` market label.
var upgradeCryptoVenues = map[string]bool{
	"binance": true, "bitget": true, "bybit": true, "gate": true, "hyperliquid": true,
	"okx": true, "kucoin": true, "htx": true, "mexc": true, "kraken": true, "coinbase": true,
}

var upgradeMarketTypes = map[string]bool{"spot": true, "margin": true, "linear": true, "inverse": true, "option": true}

var upgradeContractKinds = map[string]string{"swap": "perp", "future": "future"}

// upgradeAccountKeys are the known non-venue keys under accounts.<name>, old and new shapes together. Any other
// mapping whose keys are only prod/test is an old venue credential block.
var upgradeAccountKeys = map[string]bool{
	"no_trade": true, "stake_rate": true, "max_stake_amt": true, "leverage": true, "max_pair": true,
	"max_open_orders": true, "rpc_channels": true, "api_server": true, "venue": true, "prod": true, "test": true,
	"margin_mode": true,
}

// UpgradeRemovedKeys lists keys earlier builds accepted and the current schema rejects, with the reason reported.
// A path may use `[]` for list elements. Keys the schema no longer knows but this table does not list are still
// removed by the unknown-key sweep, with a generic reason.
var UpgradeRemovedKeys = map[string]string{
	"low_cost_action":                       "the minimum order size comes from the instrument rule set",
	"api_server.enforce_legacy_write_roles": "write roles are always enforced",
	"database.retention":                    "nothing read it; the database keeps all data (delete data with the db tools)",
	"api_server.verbosity":                  "the API server never read it",
	"bt_in_live":                            "the live backtest comparison does not exist",
	"kline_source":                          "nothing read it; data sources come from the markets",
	"watch_jobs":                            "nothing read it",
	"account_pull_secs":                     "balances and equity come from the account owner; nothing read it",
	"odbook_ttl":                            "nothing read it; limit prices come from order_mode, limit_vol_secs and near_limit_bps",
	"put_limit_secs":                        "nothing read it; limit prices come from order_mode, limit_vol_secs and near_limit_bps",
	"margin_add_rate":                       "v1 never tops up margin; nothing read it",
	"bt_legacy_wallet_price":                "wallet valuation no longer depends on it",
	"llm_models.*.timeout_rate":             "nothing read it",
	"llm_models.*.prompt_price":             "nothing read it",
	"llm_models.*.completion_price":         "nothing read it",
	"llm_models.*.cache_price":              "nothing read it",
}

type upgradeRun struct {
	root   *yaml.Node
	report *UpgradeReport

	hasLegacyMarket bool
	anchor          int
	venue           string
	venueSeen       bool
	exchangeSeen    bool
	typ             string
	typeNode        *yaml.Node
	contract        string
	contractSeen    bool
	extras          []string
	quotes          []string
	quoteNode       *yaml.Node
	venues          *yaml.Node
	headComments    []string
	opts            UpgradeOptions
}

func (r *upgradeRun) applied(rule, from, to string) {
	r.report.Applied = append(r.report.Applied, UpgradeApplied{Rule: rule, From: from, To: to})
}
func (r *upgradeRun) removed(key, reason string) {
	r.report.Removed = append(r.report.Removed, UpgradeRemoved{Key: key, Reason: reason})
}
func (r *upgradeRun) review(key, reason string) {
	r.report.Review = append(r.report.Review, UpgradeReview{Key: key, Reason: reason})
}
func (r *upgradeRun) note(key, message string) {
	r.report.Notes = append(r.report.Notes, UpgradeNote{Key: key, Message: message})
}

type upgradeRule struct {
	id    string
	apply func(*upgradeRun)
}

// UpgradeRuleIDs returns the rule ids in execution order.
func UpgradeRuleIDs() []string {
	ids := make([]string, 0, len(upgradeRules))
	for _, rule := range upgradeRules {
		ids = append(ids, rule.id)
	}
	return ids
}

var upgradeRules = []upgradeRule{
	{RuleEnvBacktest, ruleUpgradeEnv},
	{RuleExchangeName, ruleUpgradeExchangeName},
	{RuleExchangeItems, ruleUpgradeExchangeItems},
	{RuleMarketType, ruleUpgradeMarketType},
	{RuleContractType, ruleUpgradeContractType},
	{RuleExtraMarkets, ruleUpgradeExtraMarkets},
	{RuleStakeCurrency, ruleUpgradeStakeCurrency},
	{RuleAccountVenue, ruleUpgradeAccountVenue},
	{RulePairParams, ruleUpgradePairParams},
	{RuleTimeframes, ruleUpgradeTimeframes},
}

// UpgradeConfig rewrites an old configuration YAML (v0.9.x and earlier shapes) to the current shape. The input
// is never modified. The report lists what was applied, removed and left for review; a configuration that is
// already current comes back byte-identical with Changed=false, so the call is idempotent.
//
// env is the policy of the validity check that fills the report ("still invalid after the upgrade"): the
// rewritten document keeps every ${VAR} as written, and the check reads variables only as env allows (a
// variable it cannot read counts as set to a placeholder). A host upgrading a user's configuration passes
// EnvDisabled() so the check never reads the host's environment.
func UpgradeConfig(legacy []byte, env EnvPolicy) ([]byte, *UpgradeReport, error) {
	return UpgradeConfigWith(legacy, env, UpgradeOptions{BtCompat: UpgradeCompatNever})
}

// Values of UpgradeOptions.BtCompat.
const (
	// UpgradeCompatAuto adds `bt_compat: v0.9` to an old configuration that carries backtest settings (the default).
	UpgradeCompatAuto = "auto"
	// UpgradeCompatNever never adds it: the converted backtest runs with the current defaults.
	UpgradeCompatNever = "never"
	// UpgradeCompatAlways adds it to every configuration that does not set it, old or not.
	UpgradeCompatAlways = "always"
)

// UpgradeOptions tunes UpgradeConfigWith. The zero value is UpgradeCompatAuto.
type UpgradeOptions struct {
	BtCompat string
}

// backtestRootKeys are the root keys that make a configuration a backtest configuration.
var backtestRootKeys = []string{"timerange", "time_start", "time_end", "wallet_amounts"}

// UpgradeConfigWith is UpgradeConfig with options. With UpgradeCompatAuto an old configuration that carries
// backtest settings gets `bt_compat: v0.9`, the old-engine equivalence preset, so that a converted backtest
// reproduces the results of the old configuration; the report lists the rule and a note says how to drop it for
// the current defaults. A configuration that sets bt_compat or any bt_legacy_* key itself is left alone.
func UpgradeConfigWith(legacy []byte, env EnvPolicy, opts UpgradeOptions) ([]byte, *UpgradeReport, error) {
	report := &UpgradeReport{SchemaVersion: UpgradeSchemaVersion,
		Applied: []UpgradeApplied{}, Removed: []UpgradeRemoved{}, Review: []UpgradeReview{}, Notes: []UpgradeNote{}}
	var doc yaml.Node
	if err := yaml.Unmarshal(legacy, &doc); err != nil {
		return nil, nil, fmt.Errorf("parse yaml: %w", err)
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 {
		report.Valid = len(upgradeIssues(legacy, env)) == 0
		return legacy, report, nil
	}
	root := doc.Content[0]
	if !isYamlMap(root) {
		return nil, nil, errors.New("config root must be a mapping")
	}
	r := &upgradeRun{root: root, report: report, anchor: -1, opts: opts}
	r.scanLegacy()
	for _, rule := range upgradeRules {
		rule.apply(r)
	}
	r.assemble()
	r.dropRemovedKeys()
	r.addBtCompat()
	out, err := encodeYamlNode(&doc)
	if err != nil {
		return nil, nil, err
	}
	out, err = r.sweepUnknown(&doc, out, env)
	if err != nil {
		return nil, nil, err
	}
	issues := upgradeIssues(out, env)
	report.Valid = len(issues) == 0
	for _, issue := range issues {
		r.review(issue.Field, "still invalid after the upgrade ("+issue.Code+"): "+issue.Message)
	}
	if len(report.Applied) == 0 && len(report.Removed) == 0 {
		return legacy, report, nil
	}
	report.Changed = true
	return out, report, nil
}

func encodeYamlNode(doc *yaml.Node) ([]byte, error) {
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(doc); err != nil {
		return nil, fmt.Errorf("encode yaml: %w", err)
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// upgradeIssues loads the configuration the way `tool validate-config` does (strict load, then the market and
// policy rules on a copy) and returns the problems found; nil means the configuration is valid.
//
// The upgrade is an offline rewrite: a ${VAR} reference stays in the output as written, and a variable the
// machine running the upgrade does not define is no problem of the configuration, so the check substitutes a
// placeholder default for it.
func upgradeIssues(raw []byte, env EnvPolicy) []Issue {
	spec, err := ParseSpec(defaultMissingEnvRefs(raw), "upgrade.yml", validationEnv(env))
	if err != nil {
		if issues := IssuesOf(err); len(issues) > 0 {
			return issues
		}
		return []Issue{*NewIssue(CodeConfigInvalid, "", "the configuration could not be loaded")}
	}
	cfg := spec.View()
	needMarkets := len(cfg.Markets) > 0
	for _, policy := range cfg.Policies {
		if policy != nil && policy.IsEngine(EngineTimeSeries) {
			needMarkets = true
		}
	}
	if !needMarkets {
		return nil
	}
	if err := cfg.Clone().NormalizeRuntime(); err != nil {
		return IssueOf(err, CodeConfigInvalid, spec.SecretValues())
	}
	return nil
}

var envRefPattern = regexp.MustCompile(`(^|[^$])\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// defaultMissingEnvRefs rewrites every ${NAME} to ${NAME:-x}, for validation only: a variable the policy
// cannot read takes the placeholder.
func defaultMissingEnvRefs(raw []byte) []byte {
	return envRefPattern.ReplaceAllFunc(raw, func(m []byte) []byte {
		sub := envRefPattern.FindSubmatch(m)
		return []byte(string(sub[1]) + "${" + string(sub[2]) + ":-x}")
	})
}

// validationEnv is the policy of the validity check: env itself when it expands, else a policy that reads
// nothing (every reference takes its placeholder).
func validationEnv(env EnvPolicy) EnvPolicy {
	if env.Enabled() {
		return env
	}
	return EnvLookup(func(string) (string, bool) { return "", false })
}

func (r *upgradeRun) scanLegacy() {
	for _, key := range upgradeLegacyMarketKeys {
		if i := yamlIndex(r.root, key); i >= 0 {
			r.hasLegacyMarket = true
			if r.anchor < 0 || i < r.anchor {
				r.anchor = i
			}
		}
	}
	if r.hasLegacyMarket && yamlIndex(r.root, "markets") >= 0 {
		r.review("markets", "markets already exists but legacy market keys remain; they were not rewritten, merge by hand")
		r.hasLegacyMarket = false
	}
}

func (r *upgradeRun) takeKey(key string) *yaml.Node {
	k, v := yamlRemove(r.root, key)
	if k == nil {
		return nil
	}
	if k.HeadComment != "" {
		r.headComments = append(r.headComments, k.HeadComment)
	}
	if v.HeadComment != "" {
		r.headComments = append(r.headComments, v.HeadComment)
	}
	if k.LineComment != "" && v.LineComment == "" {
		v.LineComment = k.LineComment
	}
	return v
}

func ruleUpgradeEnv(r *upgradeRun) {
	v := yamlGet(r.root, "env")
	if s, ok := yamlScalar(v); ok && s == "backtest" {
		v.Value = "dry_run"
		r.applied(RuleEnvBacktest, "env", "env: dry_run")
	}
}

func ruleUpgradeExchangeName(r *upgradeRun) {
	if !r.hasLegacyMarket {
		return
	}
	v := yamlGet(r.root, "exchange")
	if v == nil {
		return
	}
	r.exchangeSeen = true
	if !isYamlMap(v) {
		r.review("exchange", "exchange is not a mapping, its name cannot be read")
		r.takeKey("exchange")
		return
	}
	if name := yamlGet(v, "name"); name != nil {
		s, ok := yamlScalar(name)
		if !ok || s == "" {
			r.review("exchange.name", "exchange.name is not a non-empty scalar")
		} else {
			r.venue, r.venueSeen = s, true
			yamlRemove(v, "name")
			r.applied(RuleExchangeName, "exchange.name", "markets.<label>.venue: "+s)
		}
	}
}

func ruleUpgradeExchangeItems(r *upgradeRun) {
	if !r.hasLegacyMarket || !r.exchangeSeen {
		return
	}
	ex := yamlGet(r.root, "exchange")
	if !isYamlMap(ex) {
		return
	}
	for i := 0; i+1 < len(ex.Content); i += 2 {
		id, val := ex.Content[i].Value, ex.Content[i+1]
		if r.venues == nil {
			r.venues = newYamlMap()
		}
		if yamlIndex(r.venues, id) >= 0 {
			r.review("venues."+id, "duplicate venue entry inside exchange")
			continue
		}
		r.venues.Content = append(r.venues.Content, ex.Content[i], val)
		r.applied(RuleExchangeItems, "exchange."+id, "venues."+id)
	}
	ex.Content = nil
	r.takeKey("exchange")
}

func ruleUpgradeMarketType(r *upgradeRun) {
	if !r.hasLegacyMarket {
		return
	}
	v := r.takeKey("market_type")
	if v == nil {
		return
	}
	s, ok := yamlScalar(v)
	switch {
	case !ok:
		r.review("market_type", "market_type is not a scalar")
	case upgradeMarketTypes[s]:
		r.typ, r.typeNode = s, v
		r.applied(RuleMarketType, "market_type", "markets.<label>.type: "+s)
	case s == "":
	default:
		r.review("market_type", fmt.Sprintf("market_type %q is not one of spot/margin/linear/inverse/option; type was not written", s))
	}
}

func ruleUpgradeContractType(r *upgradeRun) {
	if !r.hasLegacyMarket {
		return
	}
	v := r.takeKey("contract_type")
	if v == nil {
		return
	}
	s, _ := yamlScalar(v)
	switch {
	case s == "":
	case upgradeContractKinds[s] == "":
		r.review("contract_type", fmt.Sprintf("contract_type %q is not swap/future; kind was not written", s))
	default:
		r.contract, r.contractSeen = s, true
	}
	if r.typ == "spot" || r.typ == "margin" || r.typ == "option" {
		r.removed("contract_type", "only linear/inverse markets take kind from contract_type; "+r.typ+" has no equivalent")
		r.contractSeen = false
	} else if r.contractSeen {
		r.applied(RuleContractType, "contract_type", "markets.<label>.kind: "+upgradeContractKinds[s])
	}
}

func ruleUpgradeExtraMarkets(r *upgradeRun) {
	if !r.hasLegacyMarket {
		return
	}
	v := r.takeKey("extra_markets")
	if v == nil {
		return
	}
	list, ok := yamlStringList(v)
	if !ok {
		r.review("extra_markets", "extra_markets has a non-scalar element; not expanded")
		return
	}
	seen := map[string]bool{r.typ: true}
	for _, m := range list {
		m = strings.ToLower(strings.TrimSpace(m))
		if m == "" || seen[m] {
			continue
		}
		if !upgradeMarketTypes[m] {
			r.review("extra_markets", fmt.Sprintf("extra market type %q is unknown; not expanded", m))
			continue
		}
		seen[m] = true
		r.extras = append(r.extras, m)
	}
}

func ruleUpgradeStakeCurrency(r *upgradeRun) {
	if !r.hasLegacyMarket {
		return
	}
	v := r.takeKey("stake_currency")
	if v == nil {
		return
	}
	list, ok := yamlStringList(v)
	if !ok {
		r.review("stake_currency", "stake_currency has a non-scalar element; not converted")
		return
	}
	if len(list) == 0 {
		return
	}
	r.quotes, r.quoteNode = list, v
	r.applied(RuleStakeCurrency, "stake_currency", "base_currency: "+list[0]+"; markets.<label>.quote: "+strings.Join(list, ", "))
	if len(list) > 1 {
		r.review("stake_currency", fmt.Sprintf("stake_currency has %d currencies: only the first (%s) became base_currency and all became quote; "+
			"add the others to pegged_currencies when they trade 1:1 with the base currency, otherwise they need FX rates; "+
			"stake_amount/stake_pct are now base_currency amounts", len(list), list[0]))
	}
}

// addBtCompat appends `bt_compat: v0.9` to an old backtest configuration (see UpgradeConfigWith).
func (r *upgradeRun) addBtCompat() {
	mode := r.opts.BtCompat
	if mode == UpgradeCompatNever {
		return
	}
	if yamlIndex(r.root, "bt_compat") >= 0 {
		return
	}
	for _, key := range yamlKeys(r.root) {
		if strings.HasPrefix(key, "bt_legacy_") {
			return
		}
	}
	if mode != UpgradeCompatAlways {
		old := r.hasLegacyMarket || len(r.report.Applied) > 0 || len(r.report.Removed) > 0
		backtest := false
		for _, key := range backtestRootKeys {
			backtest = backtest || yamlIndex(r.root, key) >= 0
		}
		if !old || !backtest {
			return
		}
	}
	k, v := newYamlStr("bt_compat"), newYamlStr("v0.9")
	k.HeadComment = "old-engine equivalence preset: the backtest reproduces v0.9.7; delete this key for the current defaults"
	r.root.Content = append(r.root.Content, k, v)
	r.applied(RuleBtCompat, "(old backtest behaviour)", "bt_compat: v0.9")
	r.note("bt_compat", "bt_compat: v0.9 switches on bt_legacy_exit_price, bt_legacy_open_equity, bt_legacy_stability, bt_legacy_tf_score and "+
		"bt_legacy_date_groups so the converted backtest reproduces the results of the old configuration; remove the key to get the "+
		"current defaults (exit prices rounded to the tick, ledger equity curve, corrected stability score, fixed pools keep all pairs, "+
		"dateGrps by exit time)")
}

// dropRemovedKeys deletes the keys listed in UpgradeRemovedKeys.
func (r *upgradeRun) dropRemovedKeys() {
	paths := make([]string, 0, len(UpgradeRemovedKeys))
	for path := range UpgradeRemovedKeys {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	for _, path := range paths {
		for _, hit := range removeYamlPath(r.root, strings.Split(path, ".")) {
			r.removed(hit, UpgradeRemovedKeys[path])
		}
	}
}

// removeYamlPath deletes every node matching the path (a segment ending in `[]` walks all list elements, a `*`
// segment all entries of a map) and returns the concrete paths removed.
func removeYamlPath(node *yaml.Node, segs []string) []string {
	if len(segs) == 0 || !isYamlMap(node) {
		return nil
	}
	seg := segs[0]
	isList := strings.HasSuffix(seg, "[]")
	key := strings.TrimSuffix(seg, "[]")
	if len(segs) == 1 && !isList {
		if k, _ := yamlRemove(node, key); k != nil {
			return []string{key}
		}
		return nil
	}
	var out []string
	if seg == "*" {
		for i := 0; i+1 < len(node.Content); i += 2 {
			name := node.Content[i].Value
			for _, hit := range removeYamlPath(node.Content[i+1], segs[1:]) {
				out = append(out, name+"."+hit)
			}
		}
		return out
	}
	child := yamlGet(node, key)
	if isList {
		if child == nil || child.Kind != yaml.SequenceNode {
			return nil
		}
		for i, item := range child.Content {
			for _, hit := range removeYamlPath(item, segs[1:]) {
				out = append(out, key+"["+strconv.Itoa(i)+"]."+hit)
			}
		}
		return out
	}
	for _, hit := range removeYamlPath(child, segs[1:]) {
		out = append(out, key+"."+hit)
	}
	return out
}

var unknownKeyWarning = regexp.MustCompile(`(\S+) is not a configuration key`)

// sweepUnknown drops every key the current schema does not declare, found by the lenient parse the stored
// snapshots use, so removals stay in step with the schema without a second key list.
func (r *upgradeRun) sweepUnknown(doc *yaml.Node, out []byte, env EnvPolicy) ([]byte, error) {
	for range upgradeSweepMaxRound {
		_, warnings, perr := ParseStored(defaultMissingEnvRefs(out), "upgrade.yml", validationEnv(env))
		if perr != nil {
			return out, nil
		}
		var paths []string
		for _, warning := range warnings {
			if m := unknownKeyWarning.FindStringSubmatch(warning); m != nil {
				paths = append(paths, m[1])
			}
		}
		removedAny := false
		for _, path := range paths {
			if deleteYamlIndexedPath(doc.Content[0], path) {
				r.removed(path, "not a key of the current configuration schema; removed (if it was a misspelling, add the intended key)")
				removedAny = true
			}
		}
		if !removedAny {
			return out, nil
		}
		next, err := encodeYamlNode(doc)
		if err != nil {
			return nil, err
		}
		out = next
	}
	return out, nil
}

// deleteYamlIndexedPath removes `a.b[2].c` style paths; it reports whether a key was removed.
func deleteYamlIndexedPath(root *yaml.Node, path string) bool {
	var segs []string
	for _, part := range strings.Split(path, ".") {
		name, rest, _ := strings.Cut(part, "[")
		segs = append(segs, name)
		if rest != "" {
			segs = append(segs, "["+rest)
		}
	}
	node := root
	for i, seg := range segs {
		last := i == len(segs)-1
		switch {
		case strings.HasPrefix(seg, "["):
			idx, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(seg, "["), "]"))
			if err != nil || node == nil || node.Kind != yaml.SequenceNode || idx < 0 || idx >= len(node.Content) {
				return false
			}
			node = node.Content[idx]
		case last:
			k, _ := yamlRemove(node, seg)
			return k != nil
		default:
			node = yamlGet(node, seg)
		}
	}
	return false
}

// assemble builds markets / venues / base_currency from the state the rules collected and inserts them where the
// first legacy key stood.
func (r *upgradeRun) assemble() {
	if !r.hasLegacyMarket {
		return
	}
	label := upgradeCryptoLabel
	switch {
	case !r.venueSeen:
		r.review("markets", "the old configuration has no exchange.name: treated as an overlay, markets.crypto carries no venue and relies on the base configuration")
	case !upgradeCryptoVenues[r.venue]:
		label = r.venue
		r.review("markets."+label, fmt.Sprintf("venue %q is not a known crypto venue: the market label is the venue id and a rule profile must be set by hand", r.venue))
	}
	if r.venueSeen && r.typ == "" {
		r.review("markets."+label+".type", "the old configuration has no market_type: the venue default applies to type, confirm it matches the intent")
	}
	kind := ""
	if r.contractSeen {
		kind = upgradeContractKinds[r.contract]
	} else if r.typ == "linear" || r.typ == "inverse" {
		kind = "perp" // contract markets without contract_type defaulted to swap
		r.applied(RuleContractType, "contract_type", "markets.<label>.kind: perp (contract markets defaulted to swap)")
	}
	markets := newYamlMap()
	markets.Content = append(markets.Content, newYamlStr(label), r.marketEntry(r.venue, r.typ, kind, true))
	if len(r.extras) > 0 {
		if label != upgradeCryptoLabel {
			r.review("extra_markets", "the primary market is not crypto, so labels/profiles of the extra markets are unknown; extra_markets was not expanded")
		} else {
			for _, m := range r.extras {
				ek := ""
				if m == "linear" || m == "inverse" {
					ek = kind
					if ek == "" {
						ek = "perp"
					}
				}
				name := upgradeCryptoLabel + "_" + m
				markets.Content = append(markets.Content, newYamlStr(name), r.marketEntry(r.venue, m, ek, false))
				r.applied(RuleExtraMarkets, "extra_markets", "markets."+name)
			}
			r.review("markets", "extra_markets became markets.crypto_<type> entries (extra contract types reuse contract_type); review the market of `pairs` (`label@symbol`) and run_policy[].markets")
		}
	}
	mk := newYamlStr("markets")
	mk.HeadComment = strings.Join(r.headComments, "\n")
	pos := r.anchor
	yamlInsertAt(r.root, pos, mk, markets)
	pos += 2
	if r.venues != nil && len(r.venues.Content) > 0 {
		if existing := yamlGet(r.root, "venues"); isYamlMap(existing) {
			for i := 0; i+1 < len(r.venues.Content); i += 2 {
				id := r.venues.Content[i].Value
				if yamlIndex(existing, id) >= 0 {
					r.review("venues."+id, "venues."+id+" already exists; the exchange options of the same venue were not merged")
					continue
				}
				existing.Content = append(existing.Content, r.venues.Content[i], r.venues.Content[i+1])
			}
		} else {
			yamlInsertAt(r.root, pos, newYamlStr("venues"), r.venues)
			pos += 2
		}
	}
	switch {
	case yamlIndex(r.root, "base_currency") >= 0:
	case len(r.quotes) > 0:
		bv := newYamlStr(r.quotes[0])
		if r.quoteNode != nil {
			bv.LineComment = r.quoteNode.LineComment
		}
		yamlInsertAt(r.root, pos, newYamlStr("base_currency"), bv)
	case r.venueSeen:
		r.review("base_currency", "the old configuration has no stake_currency, so base_currency (the currency of stake amounts, wallets and equity) is unknown: set it by hand")
	}
}

func (r *upgradeRun) marketEntry(venue, typ, kind string, primary bool) *yaml.Node {
	m := newYamlMap()
	if !primary {
		yamlPut(m, "profile", newYamlStr(upgradeCryptoLabel))
	}
	if r.venueSeen {
		yamlPut(m, "venue", newYamlStr(venue))
	}
	if typ != "" {
		tv := newYamlStr(typ)
		if primary && r.typeNode != nil {
			tv.LineComment = r.typeNode.LineComment
		}
		yamlPut(m, "type", tv)
	}
	if kind != "" {
		yamlPut(m, "kind", newYamlStr(kind))
	}
	if len(r.quotes) > 0 {
		yamlPut(m, "quote", newYamlFlowSeq(r.quotes))
	}
	if len(m.Content) == 0 {
		m.Style = yaml.FlowStyle
	}
	return m
}

func ruleUpgradeAccountVenue(r *upgradeRun) {
	accounts := yamlGet(r.root, "accounts")
	if !isYamlMap(accounts) {
		return
	}
	for i := 0; i+1 < len(accounts.Content); i += 2 {
		name, acc := accounts.Content[i].Value, accounts.Content[i+1]
		if !isYamlMap(acc) {
			continue
		}
		var cands []int
		for j := 0; j+1 < len(acc.Content); j += 2 {
			if isUpgradeVenueBlock(acc.Content[j].Value, acc.Content[j+1]) {
				cands = append(cands, j)
			}
		}
		path := "accounts." + name
		switch {
		case len(cands) == 0:
			continue
		case len(cands) > 1:
			ids := make([]string, 0, len(cands))
			for _, j := range cands {
				ids = append(ids, acc.Content[j].Value)
			}
			r.review(path, fmt.Sprintf("the account nests credentials of several venues (%s): an account binds one venue, split it into one account per venue", strings.Join(ids, ", ")))
			continue
		}
		j := cands[0]
		venue := acc.Content[j].Value
		if yamlIndex(acc, "venue") >= 0 || yamlIndex(acc, "prod") >= 0 || yamlIndex(acc, "test") >= 0 {
			r.review(path, "the account already has venue/prod/test, which conflicts with the nested venue "+venue+"; not rewritten")
			continue
		}
		block := acc.Content[j+1]
		repl := []*yaml.Node{newYamlStr("venue"), newYamlStr(venue)}
		yamlCarryComments(acc.Content[j], repl[0])
		repl = append(repl, block.Content...)
		acc.Content = append(acc.Content[:j], append(repl, acc.Content[j+2:]...)...)
		r.applied(RuleAccountVenue, path+"."+venue, path+".venue: "+venue)
		switch {
		case !r.venueSeen && yamlIndex(r.root, "markets") < 0:
			r.review(path+".venue", "no exchange.name in the configuration, so account venue "+venue+" cannot be checked against the market venue")
		case r.venueSeen && r.venue != venue:
			r.review(path+".venue", fmt.Sprintf("account venue %q differs from exchange.name %q: the account venue must be the trading venue of a market", venue, r.venue))
		}
	}
}

func isUpgradeVenueBlock(key string, v *yaml.Node) bool {
	if upgradeAccountKeys[key] || !isYamlMap(v) || len(v.Content) == 0 {
		return false
	}
	for _, k := range yamlKeys(v) {
		if k != "prod" && k != "test" {
			return false
		}
	}
	return true
}

var pairParamShorthand = regexp.MustCompile(`^([A-Za-z_][\w.-]*):(-?\d+(?:\.\d+)?)$`)

// ruleUpgradePairParams repairs the template typo of old releases, `pair_params: {SYM: {atr:14}}`, which YAML reads
// as one key `atr:14` without a value; the intended mapping is `{atr: 14}`.
func ruleUpgradePairParams(r *upgradeRun) {
	policies := yamlGet(r.root, "run_policy")
	if policies == nil || policies.Kind != yaml.SequenceNode {
		return
	}
	for i, policy := range policies.Content {
		pairs := yamlGet(policy, "pair_params")
		for j := 0; isYamlMap(pairs) && j+1 < len(pairs.Content); j += 2 {
			params := pairs.Content[j+1]
			for k := 0; isYamlMap(params) && k+1 < len(params.Content); k += 2 {
				key, val := params.Content[k], params.Content[k+1]
				m := pairParamShorthand.FindStringSubmatch(key.Value)
				if m == nil || (val.Kind == yaml.ScalarNode && val.Tag != "!!null" && val.Value != "") {
					continue
				}
				key.Value = m[1]
				params.Content[k+1] = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: m[2]}
				if strings.Contains(m[2], ".") {
					params.Content[k+1].Tag = "!!float"
				}
				r.applied(RulePairParams, "run_policy["+strconv.Itoa(i)+"].pair_params."+pairs.Content[j].Value+"."+key.Value+":"+m[2],
					"run_policy["+strconv.Itoa(i)+"].pair_params."+pairs.Content[j].Value+"."+m[1]+": "+m[2])
			}
		}
	}
}

// ruleUpgradeTimeframes turns the comma separated `timeframes` string of the root and of every run_policy entry
// into the `run_timeframes` list. When run_timeframes is set too the old key never applied and is dropped.
func ruleUpgradeTimeframes(r *upgradeRun) {
	convert := func(m *yaml.Node, path string) {
		i := yamlIndex(m, "timeframes")
		if i < 0 {
			return
		}
		text, ok := yamlScalar(m.Content[i+1])
		if !ok {
			r.review(path+"timeframes", "timeframes is not a comma separated string; use run_timeframes")
			return
		}
		list := SplitTimeFrames(text)
		if yamlIndex(m, "run_timeframes") >= 0 {
			yamlRemove(m, "timeframes")
			r.removed(path+"timeframes", "run_timeframes is set, so the legacy comma separated timeframes never applied")
			return
		}
		keyNode := m.Content[i]
		keyNode.Value = "run_timeframes"
		seq := newYamlFlowSeq(list)
		seq.LineComment = m.Content[i+1].LineComment
		m.Content[i+1] = seq
		r.applied(RuleTimeframes, path+"timeframes", path+"run_timeframes: ["+strings.Join(list, ", ")+"]")
	}
	convert(r.root, "")
	if policies := yamlGet(r.root, "run_policy"); policies != nil && policies.Kind == yaml.SequenceNode {
		for i, policy := range policies.Content {
			convert(policy, "run_policy["+strconv.Itoa(i)+"].")
		}
	}
}
