package config

import (
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"
)

// The advanced sections (data, execution, the account execution overrides and the factor keys of a policy) are
// open maps, not Go structs: engine adapters validate source capabilities and strategy DAGs. What the loader
// itself checks is declared here as data: which keys each section accepts (advancedSections) and what a value
// must look like (advancedRules). The same tables produce the JSON Schema and the reference documentation.

// advKind is the value shape a key requires.
type advKind int

const (
	advAny      advKind = iota // any non-null value
	advString                  // nonempty string
	advEnum                    // string from Enum
	advPosInt                  // integer > 0
	advNonNeg                  // integer >= 0
	advIntRange                // integer in [Lo, Hi]
	advNumber                  // finite number in [Lo, Hi] (nil bound = open)
	advDecimal                 // nonnegative decimal (string or number)
	advBool
	advList     // list of anything
	advStrList  // list of nonempty strings
	advPosInts  // list of positive integers
	advMap      // mapping (recursed into its own section)
	advDuration // Go duration string
	advRemoved  // removed key: always an error carrying Msg
)

// advRule is the declaration of one advanced key.
type advRule struct {
	Kind     advKind
	Enum     []string
	Lo, Hi   *float64
	LoOpen   bool   // Lo is exclusive
	HiOpen   bool   // Hi is exclusive
	Msg      string // advEnum: format of the error (field, value); advRemoved: the message
	Positive bool   // advNumber: strictly positive
}

func f64(v float64) *float64 { return &v }

func advancedRules() map[string]advRule {
	rules := map[string]advRule{
		"order_mode":      {Kind: advEnum, Enum: []string{"local", "exchange_first"}, Msg: "%s must be local or exchange_first"},
		"protection_mode": {Kind: advEnum, Enum: []string{"software", "native_preferred"}, Msg: "%s must be software or native_preferred"},
		"ts_facade": {Kind: advRemoved, Msg: "%s was removed: the shared order facade no longer exists and the embedded production " +
			"time-series robot always uses the Hub order manager; delete this key"},
		"schedule":             {Kind: advEnum, Enum: []string{"daily", "weekly", "monthly"}, Msg: "%s has unsupported schedule %v"},
		"unfilled_slot_policy": {Kind: advEnum, Enum: []string{"cash", "rescale"}, Msg: "%s must be cash or rescale"},
		"top_n":                {Kind: advIntRange, Lo: f64(1), Hi: f64(10000)},
		"lookback_days":        {Kind: advIntRange, Lo: f64(1), Hi: f64(10000)},
		"lookback_bars":        {Kind: advIntRange, Lo: f64(1), Hi: f64(10000)},
		"reconstitute_days":    {Kind: advIntRange, Lo: f64(1), Hi: f64(10000)},
		"reconstitute_bars":    {Kind: advIntRange, Lo: f64(1), Hi: f64(10000)},
		"min_listing_days":     {Kind: advIntRange, Lo: f64(-1), Hi: f64(10000)},
		"min_age_bars":         {Kind: advIntRange, Lo: f64(-1), Hi: f64(10000)},
		"always_include":       {Kind: advStrList},
		"exclude_groups":       {Kind: advStrList},
		"risk_window":          {Kind: advIntRange, Lo: f64(2), Hi: f64(10000)},
		"shrinkage":            {Kind: advNumber, Lo: f64(0), Hi: f64(1)},
		"risk_aversion":        {Kind: advNumber, Lo: f64(0), LoOpen: true},
		"page_bytes":           {Kind: advNonNeg},
		"every_bars":           {Kind: advPosInt}, "exit_steps": {Kind: advPosInt}, "period_bars": {Kind: advPosInt}, "entry_window_bars": {Kind: advPosInt},
		"long_k": {Kind: advNonNeg}, "short_k": {Kind: advNonNeg}, "retain_rank": {Kind: advNonNeg}, "dropout": {Kind: advNonNeg},
		"min_bars": {Kind: advNonNeg}, "max_bars": {Kind: advNonNeg}, "cooldown_bars": {Kind: advNonNeg}, "phase": {Kind: advNonNeg},
		"anchor": {Kind: advNonNeg}, "min_samples": {Kind: advNonNeg}, "min_pairs": {Kind: advNonNeg},
		"duration": {Kind: advDuration}, "min_duration": {Kind: advDuration}, "max_duration": {Kind: advDuration},
		"page_rows": {Kind: advPosInt}, "prefetch_rows": {Kind: advPosInt}, "prefetch_concurrency": {Kind: advPosInt}, "max_records": {Kind: advPosInt},
		"max_pending": {Kind: advPosInt}, "k": {Kind: advPosInt}, "interval_ms": {Kind: advPosInt}, "expiry_ms": {Kind: advPosInt},
		"horizon": {Kind: advPosInt}, "schema_version": {Kind: advPosInt}, "max_age_ms": {Kind: advPosInt},
		"from": {Kind: advNonNeg}, "to": {Kind: advNonNeg}, "delay_ms": {Kind: advNonNeg}, "latency_ms": {Kind: advNonNeg},
		"label_wait_ms": {Kind: advNonNeg}, "grid_time": {Kind: advNonNeg}, "decision_time": {Kind: advNonNeg}, "replay_time": {Kind: advNonNeg},
		"initial_nav": {Kind: advNumber, Lo: f64(0)}, "long_notional": {Kind: advNumber, Lo: f64(0)}, "short_notional": {Kind: advNumber, Lo: f64(0)},
		"asset_cap": {Kind: advNumber, Lo: f64(0)}, "fee_rate": {Kind: advNumber, Lo: f64(0)}, "slippage_rate": {Kind: advNumber, Lo: f64(0)},
		"funding_apr": {Kind: advNumber, Lo: f64(0)}, "periods_per_year": {Kind: advNumber, Lo: f64(0)},
		"drift_threshold": {Kind: advNumber, Lo: f64(0), Hi: f64(1), HiOpen: true}, "stop_loss_pct": {Kind: advNumber, Lo: f64(0), Hi: f64(1), HiOpen: true},
		"trailing_stop_pct": {Kind: advNumber, Lo: f64(0), Hi: f64(1), HiOpen: true},
		"long_min_score":    {Kind: advNumber}, "short_max_score": {Kind: advNumber},
		// 0 = default; pit_min_universe_ratio < 0 disables the PIT reduction (and must not exceed 1),
		// pit_delist_penalty_bps < 0 switches the delist penalty off
		"pit_min_universe_ratio": {Kind: advNumber, Hi: f64(1)}, "pit_delist_penalty_bps": {Kind: advNumber},
		"margin_rate": {Kind: advDecimal}, "max_account_margin": {Kind: advDecimal}, "max_virtual_gross": {Kind: advDecimal}, "strategy_gross_limit": {Kind: advDecimal},
		"static": {Kind: advBool}, "static_universe": {Kind: advBool}, "overlapping": {Kind: advBool}, "source_event_decisions": {Kind: advBool},
		"columns": {Kind: advStrList}, "lags": {Kind: advPosInts}, "quantiles": {Kind: advIntRange, Lo: f64(2), Hi: f64(50)},
		// the stock-selection funnel (factor/screen)
		"steps": {Kind: advList}, "rank": {Kind: advMap}, "top": {Kind: advIntRange, Lo: f64(1), Hi: f64(10000)}, "detail": {Kind: advBool},
		"expr": {Kind: advString}, "order": {Kind: advEnum, Enum: []string{"asc", "desc"}, Msg: "%s must be asc or desc"},
		// one execution.instruments entry (execution/ledger.Instrument)
		"quantity_step": {Kind: advDecimal}, "contract_size": {Kind: advDecimal}, "price_tick": {Kind: advDecimal}, "min_notional": {Kind: advDecimal},
		"money_scale": {Kind: advNonNeg}, "min_steps": {Kind: advNonNeg},
	}

	for _, key := range strings.Fields("archive store history sender_lease_dir hub_socket path namespace live_provider funding_policy pit_policy " +
		"source timeframe field version adjustment_version visibility_policy currency code_revision factor_plan_hash universe_version " +
		"execution_mode latency_assumption name kind builder definition sampling option_expiry_source terminal_settlement_source " +
		"paper_fill_model group volatility_column beta_column id valuation settlement_currency") {
		rules[key] = advRule{Kind: advString}
	}
	for _, key := range strings.Fields("chunks labels snapshots investable reference tradable evaluation tracked") {
		rules[key] = advRule{Kind: advList}
	}
	for _, key := range strings.Fields("snapshot combo portfolio decision research manifest prices universe rolling_universe screen costs accounts weights " +
		"parameters schemas source_versions sid_map instruments expressions bindings params lets outputs combine policy_params " +
		"rebalance selection holding transition allocation by_asset option bond") {
		rules[key] = advRule{Kind: advMap}
	}
	return rules
}

// advSection is one nesting level of the advanced configuration: a path matcher and the keys it accepts.
// Sections are matched in order; the first match wins (so `.snapshot.universe` precedes `.universe`).
// Modes/Methods are the enums of the `mode` / `method` keys that differ per section.
type advSection struct {
	Name    string
	Match   func(path string) bool
	Keys    []string
	Modes   []string
	Methods []string
}

var (
	accountExecutionKeys = strings.Fields("ts_facade mode store history sender_lease_dir hub_socket live_provider funding_policy protection_mode order_mode near_limit_bps paper_fill_model instruments margin_rate max_account_margin max_virtual_gross strategy_gross_limit")
	factorPolicyKeys     = strings.Fields("archive chunks snapshot combo portfolio decision research manifest prices funding_source initial_nav max_records definition expressions option_expiry_source terminal_settlement_source pit_min_universe_ratio pit_delist_penalty_bps universe rolling_universe screen")

	// instrumentKeys are the keys of one `instruments.<sid>` entry: the fields of execution/ledger.Instrument
	// (entry.TestInstrumentConfigKeysMatchLedger keeps the two in step).
	instrumentKeys = strings.Fields("id version valuation option bond settlement_currency quantity_step contract_size price_tick money_scale min_steps min_notional expiry_ms calendar")

	defaultModes     = strings.Fields("research weights events paper live trade backtest")
	universeModes    = strings.Fields("rolling_liquid_top liquid_top members index_members static")
	comboMethods     = strings.Fields("equal fixed history-ic history-rank-ic history-icir history-rank-icir history-ewma")
	allocationMethod = strings.Fields("equal score fixed-notional inverse-volatility vol-target erc risk-parity hrp min-variance mean-variance")
)

// isInstrumentPath matches one entry of an `instruments` map (execution.instruments.<sid>,
// accounts.<name>.instruments.<sid> or execution.accounts.<name>.instruments.<sid>), the declaration of one
// ledger instrument. The key of the map is the SID, not a field name.
func isInstrumentPath(p string) bool {
	parts := strings.Split(p, ".")
	n := len(parts)
	if n < 3 || parts[n-2] != "instruments" {
		return false
	}
	switch parts[0] {
	case "execution":
		return n == 3 || n == 5 && parts[1] == "accounts"
	case "accounts":
		return n == 4
	}
	return false
}

func has(suffix string) func(string) bool {
	return func(path string) bool { return strings.HasSuffix(path, suffix) }
}

func contains(part string) func(string) bool {
	return func(path string) bool { return strings.Contains(path, part) }
}

func advancedSections() []advSection {
	return []advSection{
		{Name: "data", Match: func(p string) bool { return p == "data" }, Keys: strings.Fields("namespace page_rows prefetch_rows prefetch_concurrency page_bytes archive max_records pit_policy")},
		{Name: "execution", Match: func(p string) bool { return p == "execution" }, Keys: append(slices.Clone(accountExecutionKeys), "accounts"), Modes: defaultModes},
		{Name: "account", Match: func(p string) bool {
			return strings.HasPrefix(p, "execution.accounts.") && strings.Count(p, ".") == 2 ||
				strings.HasPrefix(p, "accounts.") && strings.Count(p, ".") == 1
		}, Keys: accountExecutionKeys, Modes: defaultModes},
		{Name: "instrument", Match: isInstrumentPath, Keys: instrumentKeys},
		{Name: "factor", Match: func(p string) bool {
			return strings.HasSuffix(p, ".factor") || strings.HasPrefix(p, "run_policy[") && strings.HasSuffix(p, "]") && !strings.Contains(p, ".")
		}, Keys: factorPolicyKeys},
		{Name: "expressions", Match: has(".expressions"), Keys: strings.Fields("schema_version timeframe bindings params lets outputs combine")},
		{Name: "binding", Match: contains(".expressions.bindings."), Keys: strings.Fields("source timeframe sampling max_age_ms")},
		{Name: "decision", Match: has(".decision"), Keys: strings.Fields("interval_ms delay_ms latency_ms expiry_ms max_pending source_event_decisions source timeframe")},
		{Name: "prices", Match: has(".prices"), Keys: strings.Fields("source timeframe field")},
		{Name: "combo", Match: func(p string) bool {
			return strings.HasSuffix(p, ".combo") || strings.HasSuffix(p, ".expressions.combine")
		},
			Keys: strings.Fields("method columns weights min_samples min_pairs min_confidence decay direction fallback label"), Methods: comboMethods},
		{Name: "portfolio", Match: has(".portfolio"), Keys: strings.Fields("builder k long_notional short_notional long_min_score short_max_score unfilled_slot_policy asset_cap drift_threshold mode policy policy_params rebalance selection holding transition allocation universe rolling_universe"), Modes: []string{"full", "patch"}},
		{Name: "rebalance", Match: has(".rebalance"), Keys: strings.Fields("every_bars anchor phase duration calendar calendar_version timezone drift_threshold")},
		{Name: "selection", Match: has(".selection"), Keys: strings.Fields("long_k short_k long_quantile short_quantile long_min_score short_max_score unfilled_slot_policy retain_rank dropout group_quota missing_scores")},
		{Name: "holding", Match: has(".holding"), Keys: strings.Fields("min_bars max_bars min_duration max_duration stop_loss_pct trailing_stop_pct by_asset adopt cooldown_bars")},
		{Name: "holding_asset", Match: contains(".holding.by_asset."), Keys: strings.Fields("min_bars max_bars min_duration max_duration stop_loss_pct trailing_stop_pct")},
		{Name: "transition", Match: has(".transition"), Keys: strings.Fields("mode exit_steps basis period_bars startup sizing on_reselect ratio final_threshold alpha entry_window_bars by_asset"), Modes: strings.Fields("direct linear-exit cohort geometric target-step")},
		{Name: "transition_asset", Match: contains(".transition.by_asset."), Keys: strings.Fields("exit_steps ratio")},
		{Name: "allocation", Match: has(".allocation"), Keys: strings.Fields("method volatility_column beta_column risk_window shrinkage risk_aversion reserve_ratio fixed_notional vol_target asset_cap group_caps turnover_limit drift_threshold net_cap beta_cap"), Methods: allocationMethod},
		{Name: "research", Match: has(".research"), Keys: strings.Fields("labels label_wait_ms panel quantiles lags group")},
		{Name: "research_group", Match: has(".research.group"), Keys: strings.Fields("source field")},
		{Name: "snapshot", Match: has(".snapshot"), Keys: strings.Fields("grid_time decision_time replay_time universe sid_map schemas source_versions adjustment_version visibility_policy")},
		{Name: "snapshot_universe", Match: has(".snapshot.universe"), Keys: strings.Fields("version investable reference tradable evaluation tracked static")},
		{Name: "screen", Match: has(".screen"), Keys: strings.Fields("steps rank top detail")},
		{Name: "screen_step", Match: contains(".screen.steps["), Keys: strings.Fields("name expr")},
		{Name: "screen_rank", Match: has(".screen.rank"), Keys: strings.Fields("expr order")},
		{Name: "universe", Match: func(p string) bool {
			return strings.HasSuffix(p, ".universe") || strings.HasSuffix(p, ".rolling_universe")
		},
			Keys: strings.Fields("mode top_n lookback_days lookback_bars min_listing_days min_age_bars reconstitute_days reconstitute_bars schedule always_include group exclude_groups"), Modes: universeModes},
		{Name: "manifest", Match: has(".manifest"), Keys: strings.Fields("currency code_revision factor_plan_hash universe_version visibility_policy execution_mode latency_assumption static_universe combo portfolio labels parameters costs snapshots")},
		{Name: "costs", Match: has(".costs"), Keys: strings.Fields("fee_rate slippage_rate funding_policy funding_apr")},
		{Name: "chunk", Match: contains(".chunks["), Keys: strings.Fields("path from to")},
		{Name: "label", Match: contains(".labels["), Keys: strings.Fields("name kind horizon overlapping periods_per_year")},
	}
}

// advancedSectionOf is the first section whose matcher accepts path.
func advancedSectionOf(path string) (advSection, bool) {
	for _, section := range advancedSections() {
		if section.Match(path) {
			return section, true
		}
	}
	return advSection{}, false
}

// validateAdvanced checks one advanced mapping against its section: every key must be declared, no value may be
// null, and each value must satisfy its rule. A path no section matches is an open, adapter validated map.
func validateAdvanced(path string, fields map[string]any) error {
	section, ok := advancedSectionOf(path)
	if !ok {
		return nil // Explicitly open source/SID/parameter maps are adapter validated.
	}
	rules := advancedRules()
	for _, key := range slices.Sorted(maps.Keys(fields)) { // sorted: the same field is reported on every run
		value := fields[key]
		field := path + "." + key
		if !slices.Contains(section.Keys, key) {
			return ruleErrorf(CodeAdvancedUnknownField, "%s: unknown advanced field", field)
		}
		if value == nil {
			return ruleErrorf(CodeAdvancedInvalid, "%s cannot be null", field)
		}
		rule := rules[key]
		if key == "group" && section.Name == "research" {
			rule = advRule{Kind: advMap}
		} else if key == "mode" {
			rule = advRule{Kind: advEnum, Enum: section.Modes, Msg: "%s has unsupported mode %v"}
		} else if key == "method" {
			rule = advRule{Kind: advEnum, Enum: section.Methods, Msg: "%s has unsupported combo method %v"}
			if section.Name == "allocation" {
				rule.Msg = "%s has unsupported allocation method %v"
			}
		}
		if err := rule.check(key, field, value); err != nil {
			return err
		}
		if key == "instruments" && (section.Name == "execution" || section.Name == "account") {
			if err := validateInstruments(field, value); err != nil {
				return err
			}
			continue
		}
		if nested, ok := value.(map[string]any); ok {
			if key == "accounts" || key == "by_asset" {
				for account, item := range nested {
					overrides, ok := item.(map[string]any)
					if !ok {
						return ruleErrorf(CodeAdvancedInvalid, "%s.%s must be a mapping", field, account)
					}
					if err := validateAdvanced(field+"."+account, overrides); err != nil {
						return err
					}
				}
			} else if err := validateAdvanced(field, nested); err != nil {
				return err
			}
		}
		if list, ok := value.([]any); ok && (key == "chunks" || key == "labels" || key == "steps") {
			for i, item := range list {
				nested, ok := item.(map[string]any)
				if !ok {
					return ruleErrorf(CodeAdvancedInvalid, "%s[%d] must be a mapping", field, i)
				}
				if err := validateAdvanced(fmt.Sprintf("%s[%d]", field, i), nested); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// validateInstruments checks an `instruments` map: every key is a positive SID (YAML may give it as a number or
// a string) and every entry a mapping of ledger instrument fields.
func validateInstruments(field string, value any) error {
	iter := reflect.ValueOf(value).MapRange()
	entries := map[string]any{}
	for iter.Next() {
		entries[fmt.Sprint(iter.Key().Interface())] = iter.Value().Interface()
	}
	for _, key := range slices.Sorted(maps.Keys(entries)) {
		path := field + "." + key
		if sid, err := strconv.ParseInt(key, 10, 32); err != nil || sid <= 0 {
			return ruleErrorf(CodeAdvancedInvalid, "%s: the key of an instrument is its positive SID, got %q", field, key)
		}
		entry, ok := stringKeyed(entries[key])
		if !ok {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a mapping", path)
		}
		if err := validateAdvanced(path, entry); err != nil {
			return err
		}
	}
	return nil
}

// stringKeyed returns a mapping with string keys: the mapping itself, or a copy of one keyed by other scalars.
func stringKeyed(value any) (map[string]any, bool) {
	if m, ok := value.(map[string]any); ok {
		return m, true
	}
	if value == nil || reflect.TypeOf(value).Kind() != reflect.Map {
		return nil, false
	}
	out := map[string]any{}
	iter := reflect.ValueOf(value).MapRange()
	for iter.Next() {
		out[fmt.Sprint(iter.Key().Interface())] = iter.Value().Interface()
	}
	return out, true
}

// check validates value against the rule; key is the bare key (some messages depend on it).
func (r advRule) check(key, field string, value any) error {
	switch r.Kind {
	case advRemoved:
		return ruleErrorf(CodeAdvancedInvalid, r.Msg, field)
	case advString:
		if text, ok := value.(string); !ok || strings.TrimSpace(text) == "" {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a nonempty string", field)
		}
	case advEnum:
		return r.checkEnum(key, field, value)
	case advPosInt:
		if !nonnegativeInteger(value) || numeric(value) <= 0 {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a positive integer", field)
		}
	case advNonNeg:
		return checkNonNegInt(key, field, value)
	case advIntRange:
		if !signedIntegerInRange(value, *r.Lo, *r.Hi) {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be an integer in [%v, %v]", field, *r.Lo, *r.Hi)
		}
	case advNumber:
		return r.checkNumber(key, field, value)
	case advDecimal:
		return checkDecimal(field, value)
	case advBool:
		if _, ok := value.(bool); !ok {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a boolean", field)
		}
	case advList:
		if reflect.TypeOf(value).Kind() != reflect.Slice {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a list", field)
		}
	case advStrList:
		return checkStringList(key, field, value)
	case advPosInts:
		return checkPosIntList(field, value)
	case advMap:
		if reflect.TypeOf(value).Kind() != reflect.Map {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a mapping", field)
		}
	case advDuration:
		if _, err := ParseDurationOverride(value); err != nil {
			return ruleErrorf(CodeAdvancedInvalid, "%s: %w", field, err)
		}
	}
	return nil
}

func (r advRule) checkEnum(key, field string, value any) error {
	text, ok := value.(string)
	if key == "schedule" && ok {
		text = strings.ToLower(strings.TrimSpace(text))
	}
	if !ok || !slices.Contains(r.Enum, text) {
		if strings.Count(r.Msg, "%") == 1 {
			return ruleErrorf(CodeAdvancedInvalid, r.Msg, field)
		}
		return ruleErrorf(CodeAdvancedInvalid, r.Msg, field, value)
	}
	return nil
}

func checkNonNegInt(key, field string, value any) error {
	if !nonnegativeInteger(value) {
		return ruleErrorf(CodeAdvancedInvalid, "%s must be a nonnegative integer", field)
	}
	if key == "page_bytes" {
		item := reflect.ValueOf(value)
		if item.Kind() >= reflect.Uint && item.Kind() <= reflect.Uint64 && item.Uint() > math.MaxInt64 {
			return ruleErrorf(CodeAdvancedInvalid, "%s exceeds int64", field)
		}
	}
	return nil
}

func checkDecimal(field string, value any) error {
	switch value.(type) {
	case string, int, int64, uint64, float64:
	default:
		return ruleErrorf(CodeAdvancedInvalid, "%s must be a decimal", field)
	}
	number, err := decimal.NewFromString(fmt.Sprint(value))
	if err != nil || number.IsNegative() {
		return ruleErrorf(CodeAdvancedInvalid, "%s must be a nonnegative decimal", field)
	}
	return nil
}

func checkStringList(key, field string, value any) error {
	if reflect.TypeOf(value).Kind() != reflect.Slice {
		return ruleErrorf(CodeAdvancedInvalid, "%s must be a list", field)
	}
	list := reflect.ValueOf(value)
	for i := 0; i < list.Len(); i++ {
		text, ok := list.Index(i).Interface().(string)
		if !ok || (key == "always_include" && strings.TrimSpace(text) == "") || text == "" {
			return ruleErrorf(CodeAdvancedInvalid, "%s[%d] must be a nonempty string", field, i)
		}
	}
	return nil
}

func (r advRule) checkNumber(key, field string, value any) error {
	number := numeric(value)
	switch key {
	case "shrinkage":
		if math.IsNaN(number) || math.IsInf(number, 0) || number < 0 || number > 1 {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a finite number in [0, 1]", field)
		}
	case "risk_aversion":
		if math.IsNaN(number) || math.IsInf(number, 0) || number <= 0 {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a finite positive number", field)
		}
	case "drift_threshold", "stop_loss_pct", "trailing_stop_pct":
		if math.IsNaN(number) || math.IsInf(number, 0) || number < 0 || number >= 1 {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a finite number in [0, 1)", field)
		}
	case "long_min_score", "short_max_score":
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a finite number", field)
		}
	case "pit_min_universe_ratio", "pit_delist_penalty_bps":
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a finite number", field)
		}
		if key == "pit_min_universe_ratio" && number > 1 {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be <= 1", field)
		}
	default:
		if math.IsNaN(number) || math.IsInf(number, 0) || number < 0 {
			return ruleErrorf(CodeAdvancedInvalid, "%s must be a finite nonnegative number", field)
		}
	}
	return nil
}

func numeric(value any) float64 {
	item := reflect.ValueOf(value)
	if !item.IsValid() {
		return math.NaN()
	}
	switch item.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return float64(item.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return float64(item.Uint())
	case reflect.Float32, reflect.Float64:
		return item.Float()
	}
	return math.NaN()
}
func nonnegativeInteger(value any) bool {
	if value == nil {
		return false
	}
	switch reflect.TypeOf(value).Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return numeric(value) >= 0
	}
	return false
}

func signedIntegerInRange(value any, lo, hi float64) bool {
	if value == nil {
		return false
	}
	switch reflect.TypeOf(value).Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n := numeric(value)
		return n >= lo && n <= hi
	}
	return false
}

// ParseDurationOverride accepts explicit duration strings for adapters that
// use Go durations; integer *_ms configuration fields remain strict integers.
func ParseDurationOverride(value any) (time.Duration, error) {
	text, ok := value.(string)
	if !ok {
		return 0, fmt.Errorf("duration must be a string")
	}
	duration, err := time.ParseDuration(text)
	if err != nil || duration < 0 {
		return 0, fmt.Errorf("invalid nonnegative duration %q", text)
	}
	return duration, nil
}

func checkPosIntList(field string, value any) error {
	if kind := reflect.TypeOf(value).Kind(); kind != reflect.Slice {
		return ruleErrorf(CodeAdvancedInvalid, "%s must be a list of positive integers", field)
	}
	list := reflect.ValueOf(value)
	for i := range list.Len() {
		item := list.Index(i).Interface()
		if !nonnegativeInteger(item) || numeric(item) <= 0 {
			return ruleErrorf(CodeAdvancedInvalid, "%s[%d] must be a positive integer", field, i)
		}
	}
	return nil
}
