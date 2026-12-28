package mcp

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/credential"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

// The caps setup writes, as multiples of the stake of one order.
const (
	closeCapFactor  = 2 // a close is priced at today's value, which may exceed the entry
	hourlyOrders    = 3
	ruleMaxCalls    = 6
	ruleMaxInFlight = 1
	realDailyCalls  = 10
	realDailyOrders = 5
	realRuleDays    = 7
	defaultNode     = "main"
	jwtSecretBytes  = 36
)

var keyIDPattern = regexp.MustCompile(`^tk_[0-9a-f]{8}$`)

type setupOptions struct {
	workspaceFlags
	account, client, key, user  string
	pairs, strategies           []string
	maxOrder                    float64
	exitOnly, replace, allowNow bool
	allowWeak                   bool
	apply, dryRun               bool
}

// setupPlan is what setup would write.
type setupPlan struct {
	load      config.LoadOptions
	path      string // config.local.yml
	before    []byte
	after     []byte
	account   string
	principal string
	level     mcp.Level
	user      string
	stake     float64
	quotes    []string
	rule      config.LiveMCPApprovalRule
	ruleKept  bool
	notes     []string
	blocked   []string // why --apply is refused
	existed   bool
}

func round2(v float64) float64 { return math.Round(v*100) / 100 }

// orderStake is the amount of one order of account as configured (strat.TradeStrat.GetStakeAmount without
// strategy and performance multipliers).
func orderStake(cfg *config.Config, account, quote string) (float64, error) {
	amount := cfg.StakeAmount
	acc := cfg.Accounts[account]
	if cfg.StakePct > 0 {
		currency := cfg.BaseCurrency
		if currency == "" {
			currency = quote
		}
		capital, _ := cfg.AccountCapital(account, currency)
		amount = capital * cfg.StakePct / 100
	}
	limit := cfg.MaxStakeAmt
	if acc != nil {
		if acc.StakeRate > 0 {
			amount *= acc.StakeRate
		}
		limit = acc.MaxStakeAmt
	}
	if limit > 0 && (limit < amount || amount == 0 && cfg.StakePct > 0) {
		amount = limit
	}
	if amount <= 0 {
		return 0, fmt.Errorf("the stake of account %q cannot be derived from the configuration (stake_pct needs wallet_amounts or max_stake_amt): pass --max-order", account)
	}
	return round2(amount), nil
}

func capRule(principal, account string, pairs, strategies, quotes []string, stake float64, exitOnly, real bool, now time.Time) config.LiveMCPApprovalRule {
	rule := config.LiveMCPApprovalRule{Principal: principal, Account: account,
		Actions: []string{"force_enter", "close_order"}, Pairs: pairs, Strategies: strategies,
		MaxOrder: map[string]float64{}, MaxCumulative: map[string]float64{}, MaxCalls: ruleMaxCalls, MaxInFlight: ruleMaxInFlight}
	if real {
		rule.DailyMaxCalls, rule.DailyMaxNotional = realDailyCalls, map[string]float64{}
		rule.ValidUntil = now.UTC().Add(realRuleDays * 24 * time.Hour).Truncate(time.Second).Format(time.RFC3339)
	}
	add := func(currency string, order float64) {
		rule.MaxOrder[currency] = round2(order)
		rule.MaxCumulative[currency] = round2(order * hourlyOrders)
		if real {
			rule.DailyMaxNotional[currency] = round2(order * realDailyOrders)
		}
	}
	if exitOnly {
		rule.Actions = []string{"close_order"}
	} else {
		add("legal", stake)
	}
	for _, q := range quotes {
		add(q, stake*closeCapFactor)
	}
	return rule
}

// sameRule compares two rules; the expiry of a rule that is still valid on a real account is not a difference.
func sameRule(have, want config.LiveMCPApprovalRule, real bool, now time.Time) bool {
	if real && have.ValidateReal(now) == nil {
		have.ValidUntil, want.ValidUntil = "", ""
	}
	return reflect.DeepEqual(have, want)
}

func randomSecret() (string, error) {
	raw := make([]byte, jwtSecretBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// loadCandidate loads the workspace with local in place of config.local.yml.
func loadCandidate(load config.LoadOptions, local []byte) (*accessSource, error) {
	tmp, err := os.CreateTemp("", "mcp-setup-*.yml")
	if err != nil {
		return nil, err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(local)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, err
	}
	var paths config.ArrString
	if base := filepath.Join(load.DataDir, config.DefaultFileNames[0]); fileExists(base) {
		paths = append(paths, base)
	}
	paths = append(append(paths, tmp.Name()), load.Configs...)
	load.Configs, load.NoDefault = paths, true
	return loadAccess(load)
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func (o *setupOptions) plan(now time.Time) (*setupPlan, error) {
	load, err := o.load()
	if err != nil {
		return nil, err
	}
	src, err := loadAccess(load)
	if err != nil {
		return nil, err
	}
	cfg, api := src.cfg, src.cfg.APIServer
	p := &setupPlan{load: load, path: filepath.Join(load.DataDir, config.DefaultFileNames[1]), level: mcp.Trade}
	if o.exitOnly {
		p.level = mcp.Operate
	}
	tradable := tradableAccounts(cfg)
	p.account = o.account
	if p.account == "" {
		if len(tradable) != 1 {
			return nil, fmt.Errorf("--account is required: the configuration trades %s", strings.Join(tradable, ", "))
		}
		p.account = tradable[0]
	} else if !slices.Contains(tradable, p.account) {
		return nil, fmt.Errorf("account %q is not a tradable account of this configuration (%s)", p.account, strings.Join(tradable, ", "))
	}

	kind := envKind(cfg.Env)
	real := kind != kindPaper
	if kind == kindReal && !o.allowNow {
		return nil, fmt.Errorf("account %q trades real money (env: prod): an AI client gets no access by default; use env: dry_run for paper trading, or pass --allow-real", p.account)
	}
	if real && !api.MCP.AllowRealAccount {
		return nil, fmt.Errorf("account %q runs env: %s and api_server.mcp.allow_real_account is not set: the robot keeps approvals off, and setup never sets it; set it yourself to accept that risk", p.account, cfg.Env)
	}

	if len(o.pairs) == 0 {
		return nil, fmt.Errorf("--pairs is required: name every pair the AI client may act on (there is no wildcard)")
	}
	var pairs []string
	for _, name := range o.pairs {
		if name = strings.TrimSpace(name); name == "" || strings.ContainsAny(name, "*? ") {
			return nil, fmt.Errorf("--pairs takes exact pair names, got %q", name)
		}
		full, err := canonicalPair(cfg, p.account, name)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(pairs, full) {
			pairs = append(pairs, full)
		}
		if q := pairQuote(cfg, p.account, full); q == "" {
			return nil, fmt.Errorf("cannot tell the currency of pair %q: write it as BASE/QUOTE", name)
		} else if !slices.Contains(p.quotes, q) {
			p.quotes = append(p.quotes, q)
		}
	}
	if configured := accountPairNames(cfg, p.account); len(configured) > 0 {
		for _, pair := range pairs {
			if !slices.Contains(configured, pair) {
				p.notes = append(p.notes, fmt.Sprintf("pair %s is not among the configured pairs %s: a request only works for a pair the robot runs", pair, strings.Join(configured, ", ")))
			}
		}
	}
	strategies := slices.Clone(o.strategies)
	if len(strategies) == 0 {
		strategies = accountStrategies(cfg, p.account)
	}
	if len(strategies) == 0 {
		return nil, fmt.Errorf("account %q runs no time-series strategy: add one to run_policy or pass --strategies", p.account)
	}

	p.principal = config.PairedKeysPrincipal
	if o.key != "" {
		if !keyIDPattern.MatchString(o.key) {
			return nil, fmt.Errorf("--key takes a key id like tk_1a2b3c4d")
		}
		keys, err := liveKeys(src.dataDir)
		if err != nil {
			return nil, err
		}
		i := slices.IndexFunc(keys, func(v pairing.View) bool { return v.ID == o.key })
		if i < 0 || keys[i].Revoked || keys[i].Expired {
			return nil, fmt.Errorf("--key %s is not a usable key of this data directory (see `bot mcp status`)", o.key)
		}
		p.principal = config.PairedPrincipal(o.key)
	}

	if o.maxOrder < 0 || math.IsNaN(o.maxOrder) || math.IsInf(o.maxOrder, 0) {
		return nil, fmt.Errorf("--max-order must be positive")
	}
	p.stake = round2(o.maxOrder)
	if p.stake == 0 {
		if p.stake, err = orderStake(cfg, p.account, p.quotes[0]); err != nil {
			return nil, err
		}
	}
	p.rule = capRule(p.principal, p.account, pairs, strategies, p.quotes, p.stake, o.exitOnly, real, now)
	if real {
		if err := p.rule.ValidateReal(now); err != nil {
			return nil, fmt.Errorf("the rule would not be accepted on this account: %w", err)
		}
	}
	if err := o.changes(src, p, real, now); err != nil {
		return nil, err
	}
	return p, o.checkPasswords(src, p)
}

// checkPasswords blocks the plan while a login that could create keys or approve on the account has a weak
// password. Only a paper robot whose dashboard listens on loopback may accept one, with --allow-weak-password.
func (o *setupOptions) checkPasswords(src *accessSource, p *setupPlan) error {
	cfg := src.cfg
	var admins, unusable []*config.UserConfig
	for _, u := range apiUsers(cfg) {
		switch {
		case !isAdmin(u, p.account):
		case hasPassword(u):
			admins = append(admins, u)
		default:
			unusable = append(unusable, u)
		}
	}
	// an entry without a password cannot sign in: it only matters when no other administrator can
	if len(admins) == 0 {
		admins = unusable
	}
	paths, loadErr := config.ConfigFilePaths(&p.load)
	if loadErr != nil {
		return fmt.Errorf("%s", loadErr.Short())
	}
	bind := bindAddress(cfg.APIServer)
	paper, loopback := envKind(cfg.Env) == kindPaper, base.IsLoopbackHost(bind)
	for _, u := range admins {
		reason := credential.WeakPassword(u.Username, u.Password, u.PasswordHash)
		if reason == "" {
			continue
		}
		key := loginKey(cfg, u)
		where := definingFile(paths, strings.Split(strings.Split(key, "[")[0], ".")...)
		message := fmt.Sprintf("the password of user %q, an administrator of account %s, %s; %s", u.Username, p.account, reason, passwordFix(key, u.Username))
		if where != "" {
			message += " (in " + where + ")"
		}
		if o.allowWeak && paper && loopback {
			p.notes = append(p.notes, fmt.Sprintf("weak password accepted by --allow-weak-password (env dry_run, dashboard bound to %s): %s", bind, message))
			continue
		}
		p.blocked = append(p.blocked, message)
	}
	switch {
	case len(p.blocked) == 0:
	case paper && loopback:
		p.notes = append(p.notes, fmt.Sprintf("on this paper robot, bound to %s, --allow-weak-password accepts the weak password", bind))
	case o.allowWeak:
		p.notes = append(p.notes, fmt.Sprintf("--allow-weak-password has no effect here (env %s, api_server.bind_ip %q): it needs env dry_run and a loopback bind", cfg.Env, bind))
	}
	return nil
}

// definingFile is the last of paths that sets the key, "" when none does.
func definingFile(paths []string, key ...string) string {
	for _, path := range slices.Backward(paths) {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		if doc, err := parseDocument(raw); err == nil && layeredNode([]*yaml.Node{doc}, key...) != nil {
			return path
		}
	}
	return ""
}

func (o *setupOptions) changes(src *accessSource, p *setupPlan, real bool, now time.Time) error {
	cfg, api := src.cfg, src.cfg.APIServer
	layerPaths, loadErr := config.ConfigFilePaths(&p.load)
	if loadErr != nil {
		return fmt.Errorf("%s", loadErr.Short())
	}
	var layers []*yaml.Node
	for _, path := range layerPaths {
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		doc, err := parseDocument(raw)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		layers = append(layers, doc)
	}
	var changes []configChange
	var failure error
	set := func(value any, path ...string) {
		node, ok := value.(*yaml.Node)
		if !ok {
			var err error
			if node, err = yamlNode(value); err != nil {
				failure = err
				return
			}
		}
		changes = append(changes, configChange{path, node})
	}

	if !api.Enable {
		set(true, "api_server", "enable")
		if api.BindIPAddr == "" {
			set("127.0.0.1", "api_server", "bind_ip")
		}
		if api.Port == 0 {
			set(8001, "api_server", "port")
		}
	}
	if len(api.JWTSecretKey) < config.MinJWTSecretLen {
		secret, err := randomSecret()
		if err != nil {
			return err
		}
		set(secret, "api_server", "jwt_secret_key")
		p.notes = append(p.notes, "api_server.jwt_secret_key gets a new random value: dashboard logins made before must sign in again")
	}
	if !api.MCP.Enable {
		set(true, "api_server", "mcp", "enable")
	}
	if levelOf(api.MCP.Level) < p.level {
		set(levelName(p.level), "api_server", "mcp", "level")
	}
	if !api.MCP.Approvals.Enable {
		set(true, "api_server", "mcp", "approvals", "enable")
		if n := len(api.MCP.Approvals.Rules); n > 0 {
			p.notes = append(p.notes, fmt.Sprintf("turning approvals on also activates the %d existing approval rule(s)", n))
		}
	}
	if !approval.ValidNode(api.MCP.Approvals.Node) {
		set(defaultNode, "api_server", "mcp", "approvals", "node")
	}
	if api.MCP.Approvals.Blocked {
		p.notes = append(p.notes, "api_server.mcp.approvals.blocked is true and stays so: remove it to accept requests")
	}

	rules, err := o.ruleChange(api, layers, p, real, now)
	if err != nil {
		return err
	}
	if rules != nil {
		set(rules, "api_server", "mcp", "approvals", "rules")
	}

	if err := o.userLevel(cfg, layers, p, set); err != nil {
		return err
	}
	if failure != nil {
		return failure
	}

	before, err := os.ReadFile(p.path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	p.existed, p.before = err == nil, before
	if p.after, err = patchConfig(before, changes); err != nil {
		return err
	}
	if len(changes) == 0 {
		return nil
	}
	return p.verify()
}

// verify reloads the workspace with the patch: a later --config file may override it.
func (p *setupPlan) verify() error {
	next, err := loadCandidate(p.load, p.after)
	if err != nil {
		return fmt.Errorf("the patched configuration does not load: %w", err)
	}
	got := next.cfg.APIServer
	if !got.Enable || !got.MCP.Enable || !got.MCP.Approvals.Enable || levelOf(got.MCP.Level) < p.level ||
		!slices.ContainsFunc(got.MCP.Approvals.Rules, func(r config.LiveMCPApprovalRule) bool {
			return r.Account == p.account && r.Principal == p.principal
		}) {
		return fmt.Errorf("a --config file overrides config.local.yml for api_server: edit that file, or leave it out")
	}
	return nil
}

// ruleChange is the new approvals.rules list, nil when the rule of the account and principal stays as it is:
// exactly one rule per account and principal applies.
func (o *setupOptions) ruleChange(api *config.APIServerConfig, layers []*yaml.Node, p *setupPlan, real bool, now time.Time) (*yaml.Node, error) {
	var same []int
	for i, rule := range api.MCP.Approvals.Rules {
		if rule.Account == p.account && rule.Principal == p.principal {
			same = append(same, i)
		}
	}
	switch {
	case len(same) > 1:
		return nil, fmt.Errorf("account %q already has %d rules for %s, so none of them applies: keep one", p.account, len(same), p.principal)
	case len(same) == 1 && sameRule(api.MCP.Approvals.Rules[same[0]], p.rule, real, now):
		p.ruleKept = true
		return nil, nil
	case len(same) == 1 && !o.replace:
		p.ruleKept = true
		p.rule = api.MCP.Approvals.Rules[same[0]]
		p.notes = append(p.notes, fmt.Sprintf("account %s already has a different rule for %s and it is kept; pass --replace-rule to write the one of these flags", p.account, p.principal))
		return nil, nil
	}
	node, err := yamlNode(p.rule)
	if err != nil {
		return nil, err
	}
	rules := &yaml.Node{Kind: yaml.SequenceNode}
	if list := layeredNode(layers, "api_server", "mcp", "approvals", "rules"); list != nil && list.Kind == yaml.SequenceNode {
		rules.Content = slices.Clone(list.Content)
	}
	switch {
	case len(same) == 0:
		rules.Content = append(rules.Content, node)
	case same[0] < len(rules.Content):
		rules.Content[same[0]] = node
	default:
		return nil, fmt.Errorf("the existing rule cannot be located in the YAML files: edit it by hand")
	}
	return rules, nil
}

// userLevel raises the mcp_level of the one administrator who creates keys, when nobody may create one high enough.
func (o *setupOptions) userLevel(cfg *config.Config, layers []*yaml.Node, p *setupPlan, set func(any, ...string)) error {
	var admins []*config.UserConfig
	if cfg.APIServer != nil {
		for _, u := range cfg.APIServer.Users {
			if u != nil && isAdmin(u, p.account) && hasPassword(u) {
				admins = append(admins, u)
			}
		}
	}
	var chosen *config.UserConfig
	if o.user != "" {
		i := slices.IndexFunc(admins, func(u *config.UserConfig) bool { return u.Username == o.user })
		if i < 0 {
			return fmt.Errorf("--user %s is not an api_server.users entry with a password and the admin role on account %q", o.user, p.account)
		}
		chosen = admins[i]
	} else {
		if i := slices.IndexFunc(admins, func(u *config.UserConfig) bool { return levelOf(u.MCPLevel) >= p.level }); i >= 0 {
			p.user = admins[i].Username
			return nil
		}
		if len(admins) > 1 {
			return fmt.Errorf("several administrators of account %q could create the key: pass --user", p.account)
		}
		if len(admins) == 1 {
			chosen = admins[0]
		}
	}
	if chosen == nil {
		p.notes = append(p.notes, fmt.Sprintf("no api_server.users entry with a password is admin of account %q: add one with mcp_level: %s and acc_roles: {%s: admin}; setup creates no logins or passwords", p.account, levelName(p.level), p.account))
		return nil
	}
	p.user = chosen.Username
	if levelOf(chosen.MCPLevel) >= p.level {
		return nil
	}
	list := layeredNode(layers, "api_server", "users")
	if list == nil || list.Kind != yaml.SequenceNode {
		return fmt.Errorf("api_server.users cannot be located in the YAML files: set mcp_level: %s on user %s by hand", levelName(p.level), chosen.Username)
	}
	users := &yaml.Node{Kind: yaml.SequenceNode}
	found := false
	for _, item := range list.Content {
		if name := mappingValue(item, "user"); name != nil && name.Value == chosen.Username {
			copied := *item
			copied.Content = slices.Clone(item.Content)
			node, err := yamlNode(levelName(p.level))
			if err != nil {
				return err
			}
			copied.Style = 0
			level := false
			for i := 0; i+1 < len(copied.Content); i += 2 {
				if copied.Content[i].Value == "mcp_level" {
					copied.Content[i+1], level = node, true
				}
			}
			if !level {
				copied.Content = append(copied.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "mcp_level"}, node)
			}
			item, found = &copied, true
		}
		users.Content = append(users.Content, item)
	}
	if !found {
		return fmt.Errorf("user %s cannot be located in the YAML files: set mcp_level: %s by hand", chosen.Username, levelName(p.level))
	}
	set(users, "api_server", "users")
	return nil
}

// keyLifetime is how long a key of the level lasts by default.
func keyLifetime(level mcp.Level) time.Duration {
	ttl, _ := pairing.DefaultPolicy().TTL(levelToPairingLevel(level), 0)
	return ttl
}

func levelToPairingLevel(level mcp.Level) pairing.Level {
	l, _ := pairing.ParseLevel(levelName(level))
	return l
}

func dashboardURL(cfg *config.Config) string {
	host := cfg.APIServer.BindIPAddr
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return fmt.Sprintf("http://%s:%d", host, cfg.APIServer.Port)
}

func shellArg(s string) string {
	if s != "" && !strings.ContainsAny(s, " '\"$\\&;|<>()*?!#~`") {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func (o *setupOptions) run(out io.Writer) error {
	now := time.Now()
	p, err := o.plan(now)
	if err != nil {
		return err
	}
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	level := levelName(p.level)
	line("Account %s, principal %s, level %s, actions %s", p.account, p.principal, level, strings.Join(p.rule.Actions, ", "))
	quote := strings.Join(p.quotes, "/")
	if p.ruleKept {
		line("Caps: those of the existing rule")
	} else {
		line("Caps from stake S=%g (stake_amount x account stake_rate, capped by max_stake_amt; stake_pct uses the configured wallet; --max-order replaces S):", p.stake)
		line("  entry per order S, close per order %dS (%s), per hour %d orders of each, %d requests per hour, %d in flight", closeCapFactor, quote, hourlyOrders, ruleMaxCalls, ruleMaxInFlight)
		if p.rule.ValidUntil != "" {
			line("  per day %d requests and %d orders, rule valid until %s", realDailyCalls, realDailyOrders, p.rule.ValidUntil)
		}
	}
	for _, note := range p.notes {
		line("Note: %s", note)
	}
	for _, why := range p.blocked {
		line("BLOCKED: %s", why)
	}
	blocked := len(p.blocked) > 0
	apply := o.apply && !blocked
	changed := string(p.before) != string(p.after)
	if !changed {
		line("\nNo change: %s already has everything.", p.path)
	} else {
		line("\nChanges to %s (secrets redacted):\n%s", p.path, configDiff(p.before, p.after))
	}
	if changed && apply {
		if p.existed {
			backup, err := writeBackup(p.path, p.before, now.Format("20060102-150405"))
			if err != nil {
				return err
			}
			line("Backup of the original: %s", backup)
		}
		var expected []byte
		if p.existed {
			expected = p.before
			if expected == nil {
				expected = []byte{}
			}
		}
		if err := config.WriteConfigAtomic(p.path, expected, p.after); err != nil {
			return fmt.Errorf("cannot write %s: %s", p.path, err.Short())
		}
		line("Written.")
	} else if changed && blocked {
		line("Nothing was written: the plan is BLOCKED (see above).")
	} else if changed {
		line("Nothing was written: add --apply to write it.")
	}

	after, err := loadCandidate(p.load, p.after)
	if err != nil {
		return err
	}
	report, err := buildAccessReport(after, p.account, now)
	if err != nil {
		return err
	}
	ok := report.expectation(level)
	report.Expect, report.ExpectOK = level, &ok
	line("")
	if changed && !apply {
		line("=== What an AI client could do after --apply ===")
	} else {
		line("=== What an AI client can do ===")
	}
	if err := printAccess(&b, report); err != nil {
		return err
	}

	flags := " --datadir " + shellArg(p.load.DataDir)
	for _, c := range o.configs {
		flags += " --config " + shellArg(c)
	}
	url := dashboardURL(after.cfg)
	client := o.client
	if client == "" {
		client = "auto"
	}
	line("\nNext steps:")
	n := 0
	step := func(format string, args ...any) {
		n++
		line("  %d. "+format, append([]any{n}, args...)...)
	}
	switch {
	case blocked:
		step("fix the BLOCKED password, then run this command again with --apply")
	case changed && !apply:
		step("write the changes: run this command again with --apply")
	}
	step("start the robot, or restart it if it runs: bot trade%s", flags)
	if o.key == "" {
		who := p.user
		if who == "" {
			who = "an administrator of the account"
		}
		step("open %s, sign in as %s, open the Connect AI page, choose level %s and create a code", url, who, level)
		step("bot mcp connect <code> --client %s --from %s --apply, then restart the AI client (the key expires after %g hours)", client, url, keyLifetime(p.level).Hours())
	}
	step("check the running robot: bot mcp status%s --expect %s --url %s", flags, level, url)
	step("approve requests at %s/dash/approvals within 2 minutes", url)
	if _, err := io.WriteString(out, b.String()); err != nil {
		return err
	}
	if o.apply && (blocked || !ok) {
		return cmdkit.QueryExit{Code: 2}
	}
	return nil
}

func newMCPSetupCommand() *cobra.Command {
	o := &setupOptions{}
	cmd := &cobra.Command{
		Use: "setup", Short: "write the smallest configuration that lets an AI client ask for trades", Args: cobra.NoArgs,
		Long: "Enable the robot's MCP endpoint and approvals with one approval rule: the named pairs only, entries and\n" +
			"closes only, caps derived from the stake, no script permissions. Every request still needs a person to\n" +
			"approve it. Without --apply it only prints the change. A real account needs --allow-real and\n" +
			"api_server.mcp.allow_real_account in the configuration; setup never sets that itself.\n" +
			"--apply is refused while an administrator of the account has a weak password.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if o.apply && cmd.Flags().Changed("dry-run") && o.dryRun {
				return fmt.Errorf("--apply and --dry-run cannot be combined")
			}
			if _, ok := pairing.NormalizeClient(o.client); o.client != "" && o.client != "auto" && !ok {
				return fmt.Errorf("unsupported --client %q", o.client)
			}
			return o.run(cmd.OutOrStdout())
		},
	}
	o.bind(cmd)
	f := cmd.Flags()
	f.StringVar(&o.account, "account", "", "account the AI client may act on (default: the only one)")
	f.StringSliceVar(&o.pairs, "pairs", nil, "exact pairs the AI client may act on, comma separated (required)")
	f.StringSliceVar(&o.strategies, "strategies", nil, "strategies it may act on (default: those run on the account)")
	f.StringVar(&o.client, "client", "auto", "AI client named in the next steps: claude-code, codex, cursor, claude-desktop, vscode, gemini-cli, windsurf, generic or auto")
	f.StringVar(&o.key, "key", "", "name one paired key (tk_...) instead of every key")
	f.StringVar(&o.user, "user", "", "dashboard user who creates the key, when several administer the account")
	f.BoolVar(&o.exitOnly, "exit-only", false, "allow closing orders only (level operate)")
	f.Float64Var(&o.maxOrder, "max-order", 0, "entry amount cap per order (default: the configured stake)")
	f.BoolVar(&o.replace, "replace-rule", false, "replace an existing rule of the same account and principal")
	f.BoolVar(&o.allowNow, "allow-real", false, "accept a real-money account (needs api_server.mcp.allow_real_account)")
	f.BoolVar(&o.allowWeak, "allow-weak-password", false, "apply despite a weak administrator password: env dry_run with a loopback bind only")
	f.BoolVar(&o.apply, "apply", false, "write the change (a backup of the original is kept)")
	f.BoolVar(&o.dryRun, "dry-run", true, "only print the change, which is the default without --apply")
	return cmd
}
