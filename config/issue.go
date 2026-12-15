package config

import (
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/banbox/banbot/pkg/textx"
)

// Severity of an Issue.
const (
	SeverityError   = "error"
	SeverityWarning = "warning"
)

// Stable Issue codes of the configuration validation layers. A code names one rule and never changes meaning;
// Field is the configuration path the rule rejected (`markets.binance_linear.venue`, `run_policy[0].name`).
const (
	CodeConfigNotYAML        = "config_not_yaml"
	CodeYAMLSyntax           = "yaml_syntax"
	CodeConfigInvalid        = "config_invalid"
	CodeDataDirRequired      = "datadir_required"
	CodeDatabaseRequired     = "database_required" // the command needs stored data and the configuration has no database section
	CodeUnknownKey           = "unknown_key"
	CodeInvalidValue         = "invalid_value"
	CodeRequired             = "required"
	CodeEnumInvalid          = "enum_invalid"
	CodeBelowMin             = "below_min"
	CodeAboveMax             = "above_max"
	CodeNotANumber           = "not_a_number"
	CodeAdvancedUnknownField = "advanced_unknown_field"
	CodeAdvancedInvalid      = "advanced_invalid"
	CodeAccountUnknown       = "account_unknown"
	CodeAccountNotTradable   = "account_not_tradable"
	CodePolicyNameRequired   = "policy_name_required"
	CodePolicyEngine         = "policy_engine_unsupported"
	CodePolicyFactorOverride = "policy_factor_override"
	CodePolicyKeyConflict    = "policy_key_conflict"
	CodeStrategyIDDuplicate  = "strategy_id_duplicate"
	CodeCapitalWeightInvalid = "capital_weight_invalid"
	CodeCapitalWeightMissing = "capital_weight_missing"
	CodeCapitalWeightSum     = "capital_weight_sum"
	CodePolicyRollUnknown    = "policy_roll_unknown"
	CodeMarketsRequired      = "markets_required"
	CodeMarketLabelInvalid   = "market_label_invalid"
	CodeMarketVenueRequired  = "market_venue_required"
	CodeMarketVenueConflict  = "market_venue_conflict"
	CodeVenueUnknown         = "venue_unknown"
	CodeVenueNoKlines        = "venue_no_klines"
	CodeVenueNoTrading       = "venue_no_trading"
	CodeProfileRequired      = "profile_required"
	CodeProfileUnknown       = "profile_unknown"
	CodeMarketTypeUnknown    = "market_type_unknown"
	CodeMarketAdjustUnknown  = "market_adjust_unknown"
	CodeMarketFilterUnknown  = "market_filter_unknown"
	CodeMarketUnknown        = "market_unknown"
	CodeBaseCurrencyRequired = "base_currency_required"
	// CodeBaseCurrencyAmbiguous: base_currency is omitted and cannot be told from the markets (several quotes in a
	// market, or a coin-margined market).
	CodeBaseCurrencyAmbiguous = "base_currency_ambiguous"
	CodeAccountVenue          = "account_venue_invalid"
	CodeTimeInvalid           = "time_invalid"
	CodeTimeRangeRequired     = "time_range_required"
	CodeEnvVarMissing         = "env_var_missing"
	CodeEnvVarInvalid         = "env_var_invalid"
	CodeEnvExpandDisabled     = "env_expand_disabled"
	CodeEnvLiteralNotRunnable = "env_literal_not_runnable"
	CodeSecretInUserConfig    = "secret_in_user_config"
	// Live-run rules (`tool validate-config --for live`).
	CodeLivePlanInvalid       = "live_plan_invalid"
	CodeAccountCredentials    = "account_credentials_missing"
	CodeVenueNoTestnet        = "venue_no_testnet"
	CodeAPIServerInvalid      = "api_server_invalid"
	CodeRoleUnknown           = "role_unknown"
	CodeRPCChannelTypeUnknown = "rpc_channel_type_unknown"
	CodeRPCChannelUnknown     = "rpc_channel_unknown"
	CodeRPCChannelNameMissing = "rpc_channel_name_required"
	// Account binding (Config.BindAccount): one account drives one trading venue session.
	CodeAccountMarketType    = "account_market_type_invalid"
	CodeAccountSession       = "account_session_ambiguous"
	CodeMarketWithoutAccount = "market_without_account"
)

// Issue is one machine-readable configuration problem. Message never carries a secret: it names the field and
// the rule, not the rejected value of a credential.
type Issue struct {
	Code     string `json:"code"`
	Field    string `json:"field"`
	Message  string `json:"message"`
	Severity string `json:"severity"`
}

func (i *Issue) Error() string {
	if i == nil {
		return ""
	}
	return i.Message
}

// NewIssue builds an error-severity Issue whose message is redacted.
func NewIssue(code, field, format string, args ...any) *Issue {
	return &Issue{Code: code, Field: field, Message: RedactText(fmt.Sprintf(format, args...)), Severity: SeverityError}
}

// IssueList is an error carrying every problem one validation pass found.
type IssueList struct{ Issues []Issue }

func (l *IssueList) Error() string {
	parts := make([]string, len(l.Issues))
	for i := range l.Issues {
		parts[i] = l.Issues[i].Message
	}
	return strings.Join(parts, "; ")
}

// IssuesOf extracts the typed issues of err (a single Issue, an IssueList, or either wrapped); nil when err
// carries none.
func IssuesOf(err error) []Issue {
	var list *IssueList
	if errors.As(err, &list) && list != nil {
		return append([]Issue(nil), list.Issues...)
	}
	var one *Issue
	if errors.As(err, &one) && one != nil {
		return []Issue{*one}
	}
	return nil
}

// RedactText masks the credential parts of connection strings (`scheme://user:pass@host`, `password=...`)
// inside a message, token by token.
func RedactText(msg string) string {
	fields := strings.Fields(msg)
	if len(fields) == 0 {
		return msg
	}
	for _, token := range fields {
		if masked := textx.MaskDBUrl(token); masked != token {
			msg = strings.ReplaceAll(msg, token, masked)
		}
	}
	return msg
}

// secretPath reports whether a configuration path holds credentials.
func secretPath(path string) bool {
	p := strings.ToLower(path)
	switch {
	case strings.HasPrefix(p, "accounts.") && (strings.Contains(p, ".prod") || strings.Contains(p, ".test")),
		strings.HasPrefix(p, "venues."), strings.HasPrefix(p, "database.url"), strings.HasPrefix(p, "mail"),
		strings.HasPrefix(p, "llm_models"), strings.HasPrefix(p, "api_server"), strings.HasPrefix(p, "signal_push"),
		strings.HasPrefix(p, "rpc_channels"):
		return true
	}
	return strings.Contains(p, ".options.") || strings.Contains(p, "secret") || strings.Contains(p, "password") ||
		strings.Contains(p, "token")
}

// SecretValues lists the credential strings the configuration carries (database url, account keys, venue
// options, notification secrets) so a free-form error message can be scrubbed of them.
func (s *Spec) SecretValues() []string {
	if s == nil {
		return nil
	}
	seen := make(map[string]bool)
	var walk func(path string, v any)
	walk = func(path string, v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, child := range x {
				walk(joinField(path, k), child)
			}
		case []any:
			for i, child := range x {
				walk(fmt.Sprintf("%s[%d]", path, i), child)
			}
		case string:
			if len(x) >= 3 && secretPath(path) {
				seen[x] = true
			}
		}
	}
	walk("", s.effective)
	for _, v := range s.scrub.values { // whatever ${VAR} expansion put into any field
		if len(v) >= envShortValue {
			seen[v] = true
		}
	}
	out := make([]string, 0, len(seen))
	for v := range seen {
		out = append(out, v)
	}
	// longest first so a secret that contains another one is masked whole
	sort.Slice(out, func(i, j int) bool { return len(out[i]) > len(out[j]) || len(out[i]) == len(out[j]) && out[i] < out[j] })
	return out
}

func joinField(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

// Scrub masks connection-string credentials and every listed secret value in msg.
func Scrub(msg string, secrets []string) string {
	for _, secret := range secrets {
		msg = strings.ReplaceAll(msg, secret, "***")
	}
	return RedactText(msg)
}

var leadingField = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_-]*(?:(?:\.[A-Za-z0-9_*<>-]+)|(?:\[\d+\]))*)(?:[: ]|$)`)

// fieldOf returns the configuration path a rule message starts with (`markets.x.roll.rule: ...`), or "".
func fieldOf(msg string) string {
	m := leadingField.FindStringSubmatch(msg)
	if m == nil {
		return ""
	}
	if strings.ContainsAny(m[1], ".[") {
		return m[1]
	}
	switch m[1] {
	case "markets", "venues", "accounts", "base_currency", "margin_mode", "run_policy", "database", "data", "execution":
		return m[1]
	}
	return ""
}

// invalidf is fmt.Errorf for a configuration rule that has no stable code of its own: the Issue carries the
// generic config_invalid code and the field path the message starts with.
func invalidf(format string, args ...any) error {
	msg := fmt.Errorf(format, args...).Error()
	return NewIssue(CodeConfigInvalid, fieldOf(msg), "%s", msg)
}

// IssueOf is the typed form of any configuration error: its own issues when it carries them, otherwise one
// issue with the given fallback code whose message is scrubbed of connection-string credentials and secrets.
func IssueOf(err error, fallbackCode string, secrets []string) []Issue {
	if issues := IssuesOf(err); len(issues) > 0 {
		for i := range issues {
			issues[i].Message = Scrub(issues[i].Message, secrets)
		}
		return issues
	}
	if err == nil {
		return nil
	}
	msg := err.Error()
	var be interface{ Message() string }
	if errors.As(err, &be) {
		msg = be.Message()
	}
	return []Issue{{Code: fallbackCode, Field: fieldOf(msg), Message: Scrub(msg, secrets), Severity: SeverityError}}
}

// ruleErrorf is invalidf with an explicit stable code.
func ruleErrorf(code, format string, args ...any) error {
	msg := fmt.Errorf(format, args...).Error()
	return NewIssue(code, fieldOf(msg), "%s", msg)
}

var yamlLine = regexp.MustCompile(`line (\d+)`)

// yamlIssue is the syntax problem of one YAML source. The parser's own text can quote input values, so only the
// file name and the line number are kept.
func yamlIssue(err error, path string) *Issue {
	where := filepath.Base(path)
	if m := yamlLine.FindStringSubmatch(err.Error()); m != nil {
		where += ":" + m[1]
	}
	return NewIssue(CodeYAMLSyntax, "", "%s: invalid YAML syntax", where)
}

var decodeField = regexp.MustCompile(`'([A-Za-z0-9_.\[\]-]+)' (expected type|has invalid keys|has unset fields|source data must be)`)

// decodeIssues turns a mapstructure error into one Issue per bad field; the decoder text is not copied (it can
// quote values), only the field and the rule.
func decodeIssues(err error) error {
	var multi interface{ WrappedErrors() []error }
	var parts []string
	if errors.As(err, &multi) {
		for _, item := range multi.WrappedErrors() {
			parts = append(parts, item.Error())
		}
	} else {
		parts = strings.Split(err.Error(), "\n")
	}
	var issues []Issue
	for _, part := range parts {
		field := ""
		if m := decodeField.FindStringSubmatch(part); m != nil {
			field = m[1]
		} else if len(parts) > 1 {
			continue // the header and blank lines of a multi-error
		}
		msg := "the value has the wrong type"
		switch {
		case field != "" && !secretPath(field):
			msg = strings.TrimSpace(part) // decoder text names the field and the expected type
		case field != "":
			msg = field + " has the wrong type"
		}
		issues = append(issues, *NewIssue(CodeInvalidValue, field, "%s", msg))
	}
	if len(issues) == 0 {
		issues = []Issue{*NewIssue(CodeInvalidValue, "", "the configuration has a value of the wrong type")}
	}
	return &IssueList{Issues: issues}
}

// sourceName shortens a configuration source (a file path) to its file name; labels such as CLI stay as they are.
func sourceName(source string) string {
	if strings.ContainsAny(source, `/\`) {
		return filepath.Base(source)
	}
	return source
}

// layerIssue prefixes the rule errors of one configuration source with its path; a rule that has no stable code
// of its own becomes config_invalid.
func layerIssue(err error, path string) error {
	issues := IssuesOf(err)
	if len(issues) == 0 {
		return NewIssue(CodeConfigInvalid, fieldOf(err.Error()), "%s: %s", path, err.Error())
	}
	for i := range issues {
		issues[i].Message = path + ": " + issues[i].Message
	}
	return &IssueList{Issues: issues}
}
