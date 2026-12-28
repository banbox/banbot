package mcp

// What an AI client can do with a live robot, judged from the configuration alone. The rules are those the robot
// applies (web/live/safeguard.InitApprovals, web/approval.Service.Rule and web/approval.Violation); runtime state
// such as the kill switch, pauses and open script permissions is not read.

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/credential"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
)

const accessSchemaVersion = 1

// The kinds of environment an account runs in.
const (
	kindPaper   = "paper"
	kindTestnet = "testnet"
	kindReal    = "real"
)

type accessReport struct {
	SchemaVersion int               `json:"schema_version"`
	DataDir       string            `json:"data_dir"`
	Env           string            `json:"env"`
	Kind          string            `json:"kind"` // paper, testnet or real
	Server        accessServer      `json:"server"`
	Users         []accessUser      `json:"users"`
	Keys          []accessKey       `json:"keys"`
	Approvals     accessApprovals   `json:"approvals"`
	Accounts      []accessAccount   `json:"accounts"`
	Expect        string            `json:"expect,omitempty"`
	ExpectOK      *bool             `json:"expect_ok,omitempty"`
	Problems      []accessProblem   `json:"problems"`
	Live          *accessLiveResult `json:"live,omitempty"`
}

type accessServer struct {
	APIEnabled       bool   `json:"api_enabled"`
	Address          string `json:"address,omitempty"`
	MCPEnabled       bool   `json:"mcp_enabled"`
	MCPLevel         string `json:"mcp_level"`
	PasswordSet      bool   `json:"dashboard_password_set"`
	AllowRealAccount bool   `json:"allow_real_account"`
}

type accessUser struct {
	Name     string            `json:"name"`
	Password bool              `json:"password_set"`
	Weak     string            `json:"weak_password,omitempty"` // why the password is weak
	Roles    map[string]string `json:"roles"`
	MCPLevel string            `json:"mcp_level"`
}

// accessKey describes a paired API key; it never holds the key or its digest.
type accessKey struct {
	ID      string    `json:"id"`
	Label   string    `json:"label,omitempty"`
	Level   string    `json:"level"`
	Scope   []string  `json:"scope,omitempty"`
	Owner   string    `json:"owner,omitempty"`
	Expires time.Time `json:"expires"`
	Status  string    `json:"status"` // active, expired or revoked
}

type accessApprovals struct {
	Enabled bool   `json:"enabled"`
	Node    string `json:"node,omitempty"`
	Blocked bool   `json:"blocked"`
}

type accessAccount struct {
	Account       string            `json:"account"`
	ApprovalsOn   bool              `json:"approvals_active"` // the robot would accept requests of this account
	Notification  accessNotify      `json:"notification"`
	Principals    []accessPrincipal `json:"principals"`
	ScriptActions []string          `json:"script_actions"`
}

type accessNotify struct {
	EnvNotifies   bool     `json:"env_notifies"`
	Channels      []string `json:"channels"`
	CanReachHuman bool     `json:"can_reach_human"` // a notification reaches someone without watching the dashboard
}

type accessPrincipal struct {
	Principal string         `json:"principal"` // agent:* stands for a key paired from now on
	Level     string         `json:"level"`     // the highest level the principal can have here
	Rule      *accessRule    `json:"rule,omitempty"`
	Allowed   []string       `json:"allowed_actions"`
	Refused   []accessReason `json:"refused_actions"`
}

type accessReason struct {
	Action string `json:"action"`
	Why    string `json:"why"`
}

type accessRule struct {
	Principal        string             `json:"principal"`
	Pairs            []string           `json:"pairs"`
	Strategies       []string           `json:"strategies"`
	MaxOrder         map[string]float64 `json:"max_order"`
	MaxCumulative    map[string]float64 `json:"max_cumulative"`
	MaxCalls         int                `json:"max_calls"`
	MaxInFlight      int                `json:"max_in_flight"`
	DailyMaxCalls    int                `json:"daily_max_calls,omitempty"`
	DailyMaxNotional map[string]float64 `json:"daily_max_notional,omitempty"`
	ValidUntil       string             `json:"valid_until,omitempty"`
	ReduceOnly       bool               `json:"reduce_only,omitempty"`
}

type accessProblem struct {
	Severity string `json:"severity"` // error: something cannot work; warning: it works but is weak
	Account  string `json:"account,omitempty"`
	Message  string `json:"message"`
	weak     bool   // a weak login password
}

// accessSource is what the report is judged from.
type accessSource struct {
	spec    *config.Spec
	cfg     *config.Config // normalized
	dataDir string
}

// loadAccess loads the configuration the way `trade` does and normalizes it.
func loadAccess(load config.LoadOptions) (*accessSource, error) {
	live := entry.LiveLoadOptions(load)
	spec, err := config.LoadSpec(&live, false)
	if err != nil {
		return nil, fmt.Errorf("cannot load the configuration: %s", err.Short())
	}
	cfg := spec.View().Clone()
	if err := cfg.NormalizeRuntime(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %s", err.Short())
	}
	if cfg.APIServer == nil {
		cfg.APIServer = &config.APIServerConfig{}
	}
	return &accessSource{spec: spec, cfg: cfg, dataDir: config.ResolveDataDir(load.DataDir)}, nil
}

func envKind(env string) string {
	switch env {
	case core.RunEnvProd:
		return kindReal
	case core.RunEnvTest:
		return kindTestnet
	}
	return kindPaper
}

// tradableAccounts are the account names a live run of cfg trades, sorted.
func tradableAccounts(cfg *config.Config) []string {
	var names []string
	for name, acc := range cfg.Accounts {
		if acc != nil && !acc.NoTrade {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return []string{config.DefAcc}
	}
	slices.Sort(names)
	return names
}

// apiUsers are the logins of the dashboard, as web/live/access.ApiUsers builds them.
func apiUsers(cfg *config.Config) []*config.UserConfig {
	var users []*config.UserConfig
	for _, name := range slices.Sorted(maps.Keys(cfg.Accounts)) {
		if a := cfg.Accounts[name]; a != nil && !a.NoTrade && a.APIServer != nil {
			users = append(users, &config.UserConfig{Username: name, Password: a.APIServer.Pwd,
				PasswordHash: a.APIServer.PasswordHash, AccRoles: map[string]string{name: a.APIServer.Role}})
		}
	}
	if cfg.APIServer != nil {
		for _, u := range cfg.APIServer.Users {
			if u != nil {
				users = append(users, u)
			}
		}
	}
	return users
}

func hasPassword(u *config.UserConfig) bool { return u.Password != "" || u.PasswordHash != "" }

func isAdmin(u *config.UserConfig, account string) bool {
	return strings.EqualFold(u.AccRoles[account], "admin")
}

func levelOf(name string) mcp.Level {
	switch name {
	case "operate":
		return mcp.Operate
	case "trade":
		return mcp.Trade
	}
	return mcp.Read
}

func levelName(l mcp.Level) string {
	switch l {
	case mcp.Operate:
		return "operate"
	case mcp.Trade:
		return "trade"
	}
	return "read"
}

// creatorLevel is the highest level a person can give a key of account: the best administrator with a password,
// capped by the server level. ok is false when nobody can create a key.
func creatorLevel(cfg *config.Config, account string) (level mcp.Level, ok bool) {
	server := levelOf(cfg.APIServer.MCP.Level)
	for _, u := range apiUsers(cfg) {
		if isAdmin(u, account) && hasPassword(u) {
			level, ok = max(level, min(server, levelOf(u.MCPLevel))), true
		}
	}
	return level, ok
}

// liveKeys reads the paired keys of the data directory without creating anything.
func liveKeys(dataDir string) ([]pairing.View, error) {
	path := connect.StorePath(dataDir)
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	store, err := pairing.OpenStore(path, pairing.Policy{})
	if err != nil {
		return nil, err
	}
	all, err := store.List()
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(all, func(v pairing.View) bool { return v.Audience != pairing.AudienceLive }), nil
}

// approvalBlocked reports the runtime block of approvals: the config key or the marker file.
func approvalBlocked(cfg *config.Config, dataDir, account string, tradable int) bool {
	dir := dataDir
	if tradable > 1 {
		dir = filepath.Join(dataDir, "approvals", account)
	}
	_, err := os.Stat(filepath.Join(dir, "mcp-approvals.block"))
	return cfg.APIServer.MCP.Approvals.Blocked || err == nil
}

// approvalRules are the rules a robot would load for account, and why it loads none (nil: approvals run).
func approvalRules(cfg *config.Config, account string, now time.Time) (config.LiveMCPApprovalConfig, []string) {
	api := cfg.APIServer
	policy := api.MCP.Approvals
	var why []string
	if !api.MCP.Enable {
		why = append(why, "api_server.mcp.enable is false: set it to true")
	}
	if !policy.Enable {
		why = append(why, "api_server.mcp.approvals.enable is false, so every write request is refused: set it to true")
	}
	if !approval.ValidNode(policy.Node) {
		why = append(why, "api_server.mcp.approvals.node is empty or invalid, so approvals never start: set a short stable id (letters, digits, _ or -)")
	}
	if envKind(cfg.Env) == kindPaper {
		return policy, why
	}
	if !api.MCP.AllowRealAccount {
		why = append(why, fmt.Sprintf("env: %s is not paper trading and api_server.mcp.allow_real_account is false, so approvals stay off", cfg.Env))
	}
	var rules []config.LiveMCPApprovalRule
	for i, rule := range policy.Rules {
		if rule.Account != account {
			continue
		}
		if err := rule.ValidateReal(now); err != nil {
			why = append(why, fmt.Sprintf("approval rule %d is not loaded on a %s account: %v", i+1, envKind(cfg.Env), err))
			continue
		}
		rules = append(rules, rule)
	}
	if len(rules) == 0 {
		why = append(why, "no approval rule of this account meets the real-account limits, so approvals stay off")
	} else {
		// a skipped rule does not stop the others
		why = slices.DeleteFunc(why, func(s string) bool { return strings.HasPrefix(s, "approval rule ") })
	}
	policy.Rules = rules
	return policy, why
}

// approvalNotifies reports whether this environment sends approval_notify at all: web/approval.Service.Notify
// sends it only for a real (non dry_run) account.
func approvalNotifies(kind string) bool { return kind != kindPaper }

// approvalChannels names the enabled notification channels that carry approval_notify for account.
func approvalChannels(cfg *config.Config, account string) []string {
	items := map[string]map[string]any{}
	maps.Copy(items, cfg.RPCChannels)
	if acc := cfg.Accounts[account]; acc != nil {
		for _, raw := range acc.RPCChannels {
			name, _ := raw["name"].(string)
			merged := maps.Clone(cfg.RPCChannels[name])
			if merged == nil {
				continue
			}
			maps.Copy(merged, raw)
			merged["accounts"] = []any{account}
			items[name+"_"+account] = merged
		}
	}
	names := []string{}
	for name, item := range items {
		if off, _ := item["disable"].(bool); off {
			continue
		}
		if kind, _ := item["type"].(string); kind == "mail" && (cfg.Mail == nil || !cfg.Mail.Enable) {
			continue
		}
		if types := stringList(item["msg_types"]); len(types) > 0 && !slices.Contains(types, notify.MsgTypeApprovalNotify) {
			continue
		}
		if accounts := stringList(item["accounts"]); len(accounts) > 0 && !slices.Contains(accounts, account) {
			continue
		}
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func stringList(v any) []string {
	var out []string
	switch list := v.(type) {
	case []string:
		return list
	case []any:
		for _, item := range list {
			out = append(out, fmt.Sprint(item))
		}
	}
	return out
}

// accountPairNames are the pairs the policies of account name, as exact symbols where the configuration says.
func accountPairNames(cfg *config.Config, account string) []string {
	var out []string
	for _, p := range cfg.AccountPairs(account) {
		full, err := canonicalPair(cfg, account, p.Symbol)
		if err != nil {
			full = p.Symbol
		}
		out = append(out, full)
	}
	return out
}

// accountStrategies are the runtime names of the time-series policies that trade on account.
func accountStrategies(cfg *config.Config, account string) []string {
	var out []string
	for _, p := range cfg.TimeSeriesPolicies() {
		if accounts, err := cfg.PolicyAccounts(p); err == nil && slices.Contains(accounts, account) {
			out = append(out, p.ID())
		}
	}
	return out
}

// canonicalPair is the exact symbol the robot uses for name on account: rules match pairs as exact strings.
func canonicalPair(cfg *config.Config, account, name string) (string, error) {
	label, symbol := cfg.SplitPairName(name)
	if strings.Contains(symbol, ":") {
		return symbol, nil
	}
	var labels []string
	if binding, issue := cfg.BindAccount(account); issue == nil {
		labels = binding.Labels
	}
	if label != "" {
		labels = []string{label}
	} else if len(labels) == 0 {
		labels = cfg.MarketLabels()
	}
	var found []string
	for _, l := range labels {
		m := cfg.Markets[l]
		if m == nil {
			continue
		}
		base, quote, _ := strings.Cut(symbol, "/")
		quotes := []string{quote}
		if quote == "" {
			quotes = m.Quote
		}
		if len(quotes) == 0 {
			quotes = []string{""}
		}
		for _, q := range quotes {
			full := symbol
			if q != "" {
				switch m.Type {
				case "linear":
					full = base + "/" + q + ":" + q
				case "inverse":
					full = base + "/" + q + ":" + base
				case "spot", "margin":
					full = base + "/" + q
				}
			}
			if !slices.Contains(found, full) {
				found = append(found, full)
			}
		}
	}
	switch len(found) {
	case 0:
		return symbol, nil
	case 1:
		return found[0], nil
	}
	return "", fmt.Errorf("pair %q is ambiguous (%s): write the full symbol", name, strings.Join(found, " or "))
}

// pairQuote is the currency a close of pair is capped in.
func pairQuote(cfg *config.Config, account, pair string) string {
	if _, quote, _, _ := core.SplitSymbol(pair); quote != "" {
		return quote
	}
	for _, l := range cfg.MarketLabels() {
		if m := cfg.Markets[l]; m != nil && len(m.Quote) == 1 {
			return m.Quote[0]
		}
	}
	return ""
}

// notionalCurrencies are the currencies an action's caps must name: entries count in "legal", closes in the
// quote currency of the pair.
func notionalCurrencies(cfg *config.Config, account, action string, pairs []string) []string {
	switch action {
	case "force_enter":
		return []string{"legal"}
	case "close_order", "close_all_orders":
		var out []string
		for _, pair := range pairs {
			if q := pairQuote(cfg, account, pair); q != "" && !slices.Contains(out, q) {
				out = append(out, q)
			}
		}
		return out
	}
	return nil
}

var entryLevelActions = []string{"pause_entries", "resume_entries", "set_job_params", "enable_job", "disable_job"}

// ruleRefusal says why the rule does not let action through, "" when it does.
func ruleRefusal(cfg *config.Config, account, action string, rule *config.LiveMCPApprovalRule, now time.Time) string {
	if !rule.ActiveAt(now) {
		return "the rule is outside its valid_from/valid_until window"
	}
	if rule.ReduceOnly && !slices.Contains(config.ApprovalReducingActions, action) {
		return "the rule is reduce_only"
	}
	if action == "pause_entries" || action == "resume_entries" ||
		action == config.ActionScriptPreAuth || action == config.ActionScriptChange {
		return ""
	}
	if len(rule.Pairs) == 0 {
		return "the rule names no pairs"
	}
	if len(rule.Strategies) == 0 {
		return "the rule names no strategies"
	}
	if slices.Contains(entryLevelActions, action) {
		return ""
	}
	for _, c := range notionalCurrencies(cfg, account, action, rule.Pairs) {
		if !approval.PositiveFinite(rule.MaxOrder[c]) || !approval.PositiveFinite(rule.MaxCumulative[c]) {
			return fmt.Sprintf("the rule has no max_order and max_cumulative for %q", c)
		}
	}
	return ""
}

// judgePrincipal lists what principal may ask for on account. level is the highest level it can have here.
func judgePrincipal(cfg *config.Config, account, principal string, level mcp.Level, policy config.LiveMCPApprovalConfig,
	offWhy []string, blocked bool, now time.Time) accessPrincipal {
	p := accessPrincipal{Principal: principal, Level: levelName(level), Allowed: []string{}, Refused: []accessReason{}}
	var named *config.LiveMCPApprovalRule
	for _, action := range config.ApprovalActions {
		rule := approval.ConfiguredRule(policy, account, principal, action)
		why := ""
		switch {
		case len(offWhy) > 0:
			why = "approvals are not running"
		case blocked:
			why = "approvals are blocked (approvals.blocked or the mcp-approvals.block file)"
		case approval.ActionLevel(action) > level:
			why = fmt.Sprintf("needs level %s, this principal has %s", levelName(approval.ActionLevel(action)), levelName(level))
		case rule == nil:
			why = "no single rule of this account (naming it, or agent:*) lists the action with max_calls 1-600 and max_in_flight 1-8"
		default:
			why = ruleRefusal(cfg, account, action, rule, now)
		}
		if rule != nil && named == nil {
			named = rule
		}
		if why == "" {
			p.Allowed = append(p.Allowed, action)
		} else if rule != nil || action == "force_enter" || action == "close_order" {
			p.Refused = append(p.Refused, accessReason{action, why})
		}
	}
	if named != nil {
		p.Rule = &accessRule{Principal: named.Principal, Pairs: named.Pairs, Strategies: named.Strategies,
			MaxOrder: named.MaxOrder, MaxCumulative: named.MaxCumulative, MaxCalls: named.MaxCalls, MaxInFlight: named.MaxInFlight,
			DailyMaxCalls: named.DailyMaxCalls, DailyMaxNotional: named.DailyMaxNotional, ValidUntil: named.ValidUntil,
			ReduceOnly: named.ReduceOnly}
	}
	return p
}

// addProblem records a problem once.
func (r *accessReport) addProblem(severity, account, format string, args ...any) {
	p := accessProblem{Severity: severity, Account: account, Message: fmt.Sprintf(format, args...)}
	if !slices.Contains(r.Problems, p) {
		r.Problems = append(r.Problems, p)
	}
}

// judgeServer reports what stops the API server and its MCP endpoint, and what would stop `trade` itself.
func (r *accessReport) judgeServer(src *accessSource) {
	api := src.cfg.APIServer
	if api.Enable {
		r.Server.Address = fmt.Sprintf("%s:%d", api.BindIPAddr, api.Port)
	} else {
		r.addProblem("error", "", "api_server.enable is false: the robot serves no dashboard and no MCP endpoint; set it to true")
	}
	if api.Enable && strings.TrimSpace(api.JWTSecretKey) == "" {
		r.addProblem("error", "", "api_server.jwt_secret_key is empty: the API server refuses to start")
	} else if api.Enable && len(api.JWTSecretKey) < config.MinJWTSecretLen {
		r.addProblem("warning", "", "api_server.jwt_secret_key is shorter than %d characters: anyone who knows it can sign in and approve; use a random value", config.MinJWTSecretLen)
	}
	if !api.MCP.Enable {
		r.addProblem("error", "", "api_server.mcp.enable is false: no AI client can connect; set it to true")
	}
	for _, issue := range entry.InspectLiveRunSpec(src.spec, entry.InspectOptions{}).Problems {
		if issue.Severity != config.SeverityWarning {
			r.addProblem("error", "", "`trade` would refuse to start: %s", config.Scrub(issue.Message, src.spec.SecretValues()))
		}
	}
}

// judgeLogins lists the dashboard users and the paired keys, and returns the keys.
func (r *accessReport) judgeLogins(src *accessSource) []pairing.View {
	for _, u := range apiUsers(src.cfg) {
		user := accessUser{Name: u.Username, Password: hasPassword(u), Roles: maps.Clone(u.AccRoles), MCPLevel: levelName(levelOf(u.MCPLevel))}
		if user.Password {
			user.Weak = credential.WeakPassword(u.Username, u.Password, u.PasswordHash)
		}
		r.Users = append(r.Users, user)
		r.Server.PasswordSet = r.Server.PasswordSet || user.Password
		if user.Weak != "" {
			r.addWeakPassword(src.cfg, u, user.Weak)
		}
	}
	if !r.Server.PasswordSet {
		r.addProblem("error", "", "no dashboard user has a password (api_server.users[].pwd_hash): nobody can sign in, pair a client or approve")
	}
	keys, err := liveKeys(src.dataDir)
	if err != nil {
		r.addProblem("warning", "", "the paired keys cannot be read: %v", err)
	}
	for _, k := range keys {
		status := "active"
		if k.Revoked {
			status = "revoked"
		} else if k.Expired {
			status = "expired"
		}
		r.Keys = append(r.Keys, accessKey{k.ID, k.Label, k.Level, k.Scope, k.Owner, k.Expires, status})
	}
	return keys
}

// loginKey is the configuration key that defines the login u.
func loginKey(cfg *config.Config, u *config.UserConfig) string {
	if a := cfg.Accounts[u.Username]; a != nil && a.APIServer != nil && a.APIServer.Pwd == u.Password && a.APIServer.PasswordHash == u.PasswordHash {
		return "accounts." + u.Username + ".api_server"
	}
	return "api_server.users[user=" + u.Username + "]"
}

// passwordFix is how to replace the weak password of the login defined at key.
func passwordFix(key, user string) string {
	return fmt.Sprintf("set %s.pwd_hash to a bcrypt hash of a new password of %d or more characters (`htpasswd -nBC 12 %s`, copy the text after the colon), or remove pwd_hash and set pwd to it",
		key, credential.MinPasswordLen, shellArg(user))
}

// bindAddress is the address the dashboard listens on: a disabled server with none set gets 127.0.0.1 from setup.
func bindAddress(api *config.APIServerConfig) string {
	if api.BindIPAddr == "" && !api.Enable {
		return "127.0.0.1"
	}
	return api.BindIPAddr
}

// addWeakPassword reports a weak login: an error when the dashboard listens beyond this machine.
func (r *accessReport) addWeakPassword(cfg *config.Config, u *config.UserConfig, reason string) {
	severity, where := "warning", ""
	if bind := bindAddress(cfg.APIServer); !base.IsLoopbackHost(bind) {
		severity, where = "error", fmt.Sprintf(" while the dashboard listens beyond this machine (api_server.bind_ip %q)", bind)
	}
	p := accessProblem{Severity: severity, Message: fmt.Sprintf("the password of user %q %s%s: anyone who guesses it can approve AI requests; %s",
		u.Username, reason, where, passwordFix(loginKey(cfg, u), u.Username)), weak: true}
	if !slices.Contains(r.Problems, p) {
		r.Problems = append(r.Problems, p)
	}
}

// escalateWeakPasswords makes a weak password an error when trade is expected of an account that is not paper.
func (r *accessReport) escalateWeakPasswords(want string) {
	if want != "trade" || r.Kind == kindPaper {
		return
	}
	for i := range r.Problems {
		if r.Problems[i].weak {
			r.Problems[i].Severity = "error"
		}
	}
}

// keyLevel is the level a paired key has on account: the lowest of its own, its creator's and the server's, read
// when the creator no longer administers the account.
func keyLevel(cfg *config.Config, account string, k pairing.View) mcp.Level {
	for _, u := range apiUsers(cfg) {
		if u.Username == k.Owner && isAdmin(u, account) {
			return min(levelOf(k.Level), levelOf(u.MCPLevel), levelOf(cfg.APIServer.MCP.Level))
		}
	}
	return mcp.Read
}

// judgeRuleNames warns about rules of account naming a pair or strategy the account does not run.
func (r *accessReport) judgeRuleNames(cfg *config.Config, account string) {
	known, configured := accountStrategies(cfg, account), accountPairNames(cfg, account)
	for i, rule := range cfg.APIServer.MCP.Approvals.Rules {
		if rule.Account != account {
			continue
		}
		for _, s := range rule.Strategies {
			if len(known) > 0 && !slices.Contains(known, s) {
				r.addProblem("warning", account, "approval rule %d names strategy %q, but this account runs %s (names match exactly)", i+1, s, strings.Join(known, ", "))
			}
		}
		for _, pair := range rule.Pairs {
			if len(configured) > 0 && !slices.Contains(configured, pair) {
				r.addProblem("warning", account, "approval rule %d names pair %q, not among the configured pairs %s (pairs match exactly)", i+1, pair, strings.Join(configured, ", "))
			}
		}
	}
}

func (r *accessReport) judgeNotification(cfg *config.Config, account string, approvalsOn bool) accessNotify {
	n := accessNotify{EnvNotifies: approvalNotifies(r.Kind), Channels: approvalChannels(cfg, account)}
	n.CanReachHuman = approvalsOn && n.EnvNotifies && len(n.Channels) > 0
	if !n.EnvNotifies {
		r.addProblem("warning", account, "paper trading sends no approval notification: keep the dashboard approvals page (/dash/approvals) open; a request expires after 2 minutes")
	} else if len(n.Channels) == 0 {
		r.addProblem("warning", account, "no enabled rpc_channels item carries approval_notify for this account: nobody is told a request is waiting (it expires after 2 minutes)")
	}
	return n
}

func (r *accessReport) judgeAccount(src *accessSource, name string, tradable int, keys []pairing.View, now time.Time) accessAccount {
	cfg, api := src.cfg, src.cfg.APIServer
	a := accessAccount{Account: name, Principals: []accessPrincipal{}, ScriptActions: []string{}}
	policy, offWhy := approvalRules(cfg, name, now)
	blocked := approvalBlocked(cfg, src.dataDir, name, tradable)
	a.ApprovalsOn = len(offWhy) == 0 && !blocked
	for _, why := range offWhy {
		if !strings.HasPrefix(why, "api_server.mcp.enable") { // reported for the whole server
			r.addProblem("error", name, "%s", why)
		}
	}
	if blocked {
		r.addProblem("error", name, "approvals are blocked: remove approvals.blocked and the mcp-approvals.block file in the data directory")
	}
	a.Notification = r.judgeNotification(cfg, name, a.ApprovalsOn)
	level, canPair := creatorLevel(cfg, name)
	if !canPair {
		r.addProblem("error", name, "no user with the admin role on account %q has a password: nobody can pair a key or approve; set api_server.users[].acc_roles.%s: admin", name, name)
	} else if level < levelOf(api.MCP.Level) {
		r.addProblem("warning", name, "no administrator of this account may create a key above level %s: set api_server.users[].mcp_level", levelName(level))
	}
	group := judgePrincipal(cfg, name, config.PairedKeysPrincipal, level, policy, offWhy, blocked, now)
	if !canPair {
		group.Allowed = []string{}
	}
	a.Principals = append(a.Principals, group)
	for _, k := range keys {
		if k.Revoked || k.Expired || len(k.Scope) > 0 && !slices.Contains(k.Scope, name) {
			continue
		}
		a.Principals = append(a.Principals, judgePrincipal(cfg, name, config.PairedPrincipal(k.ID), keyLevel(cfg, name, k), policy, offWhy, blocked, now))
	}
	for _, p := range a.Principals {
		for _, action := range p.Allowed {
			if (action == config.ActionScriptPreAuth || action == config.ActionScriptChange) && !slices.Contains(a.ScriptActions, action) {
				a.ScriptActions = append(a.ScriptActions, action)
			}
		}
	}
	r.judgeRuleNames(cfg, name)
	if a.ApprovalsOn && !slices.ContainsFunc(a.Principals, func(p accessPrincipal) bool { return len(p.Allowed) > 0 }) {
		r.addProblem("error", name, "no approval rule lets any AI client act on this account: add one naming %s (or one key) under api_server.mcp.approvals.rules", config.PairedKeysPrincipal)
	}
	return a
}

// buildAccessReport judges src. account limits the report ("" = every tradable account).
func buildAccessReport(src *accessSource, account string, now time.Time) (*accessReport, error) {
	cfg, api := src.cfg, src.cfg.APIServer
	tradable := tradableAccounts(cfg)
	accounts := tradable
	if account != "" {
		if !slices.Contains(tradable, account) {
			return nil, fmt.Errorf("account %q is not a tradable account of this configuration (%s)", account, strings.Join(tradable, ", "))
		}
		accounts = []string{account}
	}
	r := &accessReport{SchemaVersion: accessSchemaVersion, DataDir: src.dataDir, Env: cfg.Env, Kind: envKind(cfg.Env),
		Server: accessServer{APIEnabled: api.Enable, MCPEnabled: api.MCP.Enable, MCPLevel: levelName(levelOf(api.MCP.Level)),
			AllowRealAccount: api.MCP.AllowRealAccount},
		Users: []accessUser{}, Keys: []accessKey{}, Accounts: []accessAccount{}, Problems: []accessProblem{},
		Approvals: accessApprovals{Enabled: api.MCP.Approvals.Enable, Node: api.MCP.Approvals.Node, Blocked: api.MCP.Approvals.Blocked}}
	r.judgeServer(src)
	keys := r.judgeLogins(src)
	for _, name := range accounts {
		r.Accounts = append(r.Accounts, r.judgeAccount(src, name, len(tradable), keys, now))
	}
	return r, nil
}

// expectation reports whether an AI client can do what the intent names: read, operate or trade.
func (r *accessReport) expectation(want string) bool {
	r.escalateWeakPasswords(want)
	if !r.Server.APIEnabled || !r.Server.MCPEnabled || slices.ContainsFunc(r.Problems, func(p accessProblem) bool {
		return p.weak && p.Severity == "error" || strings.HasPrefix(p.Message, "`trade` would refuse") || strings.HasPrefix(p.Message, "api_server.jwt_secret_key is empty")
	}) {
		return false
	}
	for _, a := range r.Accounts {
		canPair := slices.ContainsFunc(r.Users, func(u accessUser) bool { return u.Password && strings.EqualFold(u.Roles[a.Account], "admin") })
		if want == "read" {
			if canPair || len(a.Principals) > 1 {
				continue
			}
			return false
		}
		if !slices.ContainsFunc(a.Principals, func(p accessPrincipal) bool {
			return slices.ContainsFunc(p.Allowed, func(action string) bool {
				return approval.ActionLevel(action) == levelOf(want)
			})
		}) {
			return false
		}
	}
	return len(r.Accounts) > 0
}
