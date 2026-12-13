package deploy

import (
	"context"
	"crypto/rand"
	"fmt"
	"maps"
	"net"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/workspace/fail"
	"golang.org/x/crypto/bcrypt"
	"gopkg.in/yaml.v3"
)

const (
	// PreviewTTL is how long a preview can still be started.
	PreviewTTL = 15 * time.Minute
	// configLimit bounds the generated deployment configuration.
	configLimit = 512 * 1024
	maxPreviews = 32
)

// AccountName is the shape of a deployable account name.
var AccountName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

// Check is one preflight finding of a deployment: status is pass, fail or warn.
type Check struct {
	Area   string `json:"area"`
	Code   string `json:"code"`
	Status string `json:"status"`
}

// Request describes the paper deployment to build and check.
type Request struct {
	Source   string `json:"source"`
	Strategy string `json:"strategy"`
	Revision string `json:"revision"`
	TaskID   int64  `json:"task_id"`
	Trial    string `json:"trial"`
	Account  string `json:"account"`
	Port     int    `json:"port"`
}

// Preview is a built and checked deployment configuration (redacted), startable by its ID.
type Preview struct {
	ID       string  `json:"id"`
	Config   string  `json:"config"`
	Checks   []Check `json:"checks"`
	CanStart bool    `json:"can_start"`
}

// Draft is a stored preview with everything needed to start it.
type Draft struct {
	Preview
	created  time.Time
	request  Request
	revision string
	raw      []byte
	spec     *config.RunSpec
}

// Options lists what a paper deployment can use.
type Options struct {
	Strategies    []string `json:"strategies"`
	Revision      string   `json:"revision"`
	PaperAccounts []string `json:"paper_accounts"`
	LiveAccounts  []string `json:"live_accounts"`
}

// LiveReview is the configuration diff and checks of moving a paper deployment to a live account.
type LiveReview struct {
	Diff   string  `json:"diff"`
	Checks []Check `json:"checks"`
}

// Paper is the managed paper deployment service: previews, checks and the run manager. Enabled is false
// unless the server started with a password on a loopback address.
type Paper struct {
	Enabled bool
	// Base is the workspace configuration the deployments derive from.
	Base *config.RunSpec
	// Inspect runs the data, account and process checks of a built deployment.
	Inspect func(context.Context, *config.RunSpec, string) []Check
	// Research loads the research configuration of a backtest or trial source; web/dev supplies it.
	Research func(context.Context, Request) (*config.UnifiedConfig, error)
	DataDir  func() string
	// StrategyDir is the directory of the strategy project the child processes run from.
	StrategyDir func() string
	Runs        Manager

	mu       sync.Mutex
	checking bool
	previews map[string]*Draft
}

// Ready reports whether paper deployment is available.
func (d *Paper) Ready() bool { return d.Enabled && d.Base != nil && d.Inspect != nil }

func (d *Paper) beginCheck() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.checking {
		return false
	}
	d.checking = true
	return true
}

func (d *Paper) endCheck() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.checking = false
}

func (d *Paper) save(draft *Draft) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for id, item := range d.previews {
		if time.Since(item.created) >= PreviewTTL {
			delete(d.previews, id)
		}
	}
	if len(d.previews) >= maxPreviews {
		return false
	}
	if d.previews == nil {
		d.previews = make(map[string]*Draft)
	}
	d.previews[draft.ID] = draft
	return true
}

func (d *Paper) draft(id string) *Draft {
	d.mu.Lock()
	defer d.mu.Unlock()
	draft := d.previews[id]
	if draft == nil || time.Since(draft.created) >= PreviewTTL {
		return nil
	}
	return draft
}

func newCheck(area, code string, ok bool) Check {
	status := "fail"
	if ok {
		status = "pass"
	}
	return Check{area, code, status}
}

func Failed(checks []Check) bool {
	return len(checks) == 0 || slices.ContainsFunc(checks, func(check Check) bool { return check.Status == "fail" })
}

func BinaryRevision() (string, error) {
	path, err := os.Executable()
	if err != nil {
		return "", err
	}
	return FileRevision(path)
}

func (d *Paper) checkedRevision() (string, error) {
	current, err := BinaryRevision()
	if err != nil || d.Runs.Revision == "" {
		return "", fail.New(503, "deploy_revision_unavailable")
	}
	if current != d.Runs.Revision {
		return "", fail.New(409, "deploy_revision_changed")
	}
	return current, nil
}

func paperAccount(name string, account *config.AccountConfig) bool {
	if !AccountName.MatchString(name) || account == nil || account.NoTrade || account.APIServer == nil ||
		account.APIServer.Pwd != "" || account.HasCredentials() {
		return false
	}
	cost, err := bcrypt.Cost([]byte(account.APIServer.PasswordHash))
	return err == nil && cost <= 16
}

// ListOptions lists the strategies, paper and live accounts and the binary revision a deployment can use.
func (d *Paper) ListOptions() (Options, error) {
	revision, err := d.checkedRevision()
	if err != nil {
		return Options{}, err
	}
	base := d.Base.Config().Root
	paper, live := []string{}, []string{}
	for _, name := range slices.Sorted(maps.Keys(base.Accounts)) {
		account := base.Accounts[name]
		if paperAccount(name, account) {
			paper = append(paper, name)
		} else if AccountName.MatchString(name) && account != nil && !account.NoTrade {
			live = append(live, name)
		}
	}
	return Options{
		Strategies: append([]string{}, slices.Sorted(maps.Keys(strat.SnapshotStrategyFactories()))...),
		Revision:   revision, PaperAccounts: paper, LiveAccounts: live,
	}, nil
}

// Build builds and checks the deployment configuration of request and stores it for Start.
func (d *Paper) Build(ctx context.Context, request Request) (Preview, error) {
	if request.Port < 1024 || request.Port > 65535 || !AccountName.MatchString(request.Account) ||
		(request.Source != "strategy" && request.Source != "backtest" && request.Source != "trial") {
		return Preview{}, fail.New(400, "bad request")
	}
	if !d.beginCheck() {
		return Preview{}, fail.New(429, "too many requests")
	}
	defer d.endCheck()
	base := d.Base.Config()
	account := base.Root.Accounts[request.Account]
	if !paperAccount(request.Account, account) {
		return Preview{}, fail.New(403, "deploy_paper_account_required")
	}
	revision, err := d.checkedRevision()
	if err != nil {
		return Preview{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	source := base
	if request.Source == "strategy" {
		if request.Revision != revision {
			return Preview{}, fail.New(409, "deploy_revision_changed")
		}
		source, err = selectStrategy(base, request.Strategy)
	} else {
		source, err = d.Research(ctx, request)
	}
	if err != nil {
		return Preview{}, fail.New(422, "deploy_source_unavailable")
	}
	draft := &Draft{
		Preview: Preview{ID: strings.ToLower(rand.Text())},
		created: time.Now(), request: request, revision: revision,
	}
	fields, err := managedConfig(d.Base, base, source, draft)
	if err == nil {
		draft.raw, err = marshalConfig(fields)
	}
	if err == nil && len(draft.raw) <= configLimit {
		spec, loadErr := config.LoadRunSpec(&config.CmdArgs{
			NoDefault: true, ConfigData: string(draft.raw), DataDir: d.DataDir(),
		}, false)
		if loadErr != nil {
			err = fmt.Errorf("invalid deployment configuration")
		} else {
			draft.spec = spec
		}
	} else if err == nil {
		err = fmt.Errorf("deployment configuration exceeds size limit")
	}
	draft.Checks = append(draft.Checks, newCheck("config", "deploy_configuration", err == nil))
	if err == nil {
		visible, redactErr := draft.spec.EffectiveYAML(true)
		if redactErr != nil {
			return Preview{}, fail.New(422, "deploy_source_unavailable")
		}
		draft.Config = string(visible)
		draft.Checks = append(draft.Checks, PortCheck(request.Port))
		draft.Checks = append(draft.Checks, d.Inspect(ctx, draft.spec, request.Account)...)
	}
	if request.Source != "strategy" {
		draft.Checks = append(draft.Checks, Check{"config", "deploy_current_binary", "warn"})
	}
	draft.CanStart = !Failed(draft.Checks)
	if draft.spec != nil && !d.save(draft) {
		return Preview{}, fail.New(429, "too many requests")
	}
	return draft.Preview, nil
}

func marshalConfig(fields map[string]any) ([]byte, error) {
	var document yaml.Node
	if err := document.Encode(fields); err != nil {
		return nil, err
	}
	var quoteDollars func(*yaml.Node)
	quoteDollars = func(node *yaml.Node) {
		if node.Kind == yaml.ScalarNode && node.Tag == "!!str" && strings.Contains(node.Value, "$") {
			node.Style = yaml.DoubleQuotedStyle
		}
		for _, child := range node.Content {
			quoteDollars(child)
		}
	}
	quoteDollars(&document)
	raw, err := yaml.Marshal(&document)
	if err != nil {
		return nil, err
	}
	// LoadRunSpec expands the YAML before parsing it. Preserve literal
	// values from the already-resolved workspace, including bcrypt hashes.
	return []byte(strings.ReplaceAll(string(raw), "$", `\u0024`)), nil
}

func selectStrategy(base *config.UnifiedConfig, name string) (*config.UnifiedConfig, error) {
	if strat.SnapshotStrategyFactories()[name] == nil {
		return nil, fmt.Errorf("strategy is unavailable")
	}
	source := *base
	source.RunPolicy = nil
	for _, policy := range base.RunPolicy {
		if policy.Engine == config.EngineTimeSeries && policy.Name == name {
			source.RunPolicy = append(source.RunPolicy, policy)
		}
	}
	if len(source.RunPolicy) == 0 {
		source.RunPolicy = []*config.PolicyV2{{Engine: config.EngineTimeSeries, RunPolicyConfig: &config.RunPolicyConfig{Name: name}}}
	}
	return &source, nil
}

func managedConfig(spec *config.RunSpec, base, source *config.UnifiedConfig, draft *Draft) (map[string]any, error) {
	root := base.Root
	// A managed paper robot trades one linear market through the Hub; research and deployment must agree on it.
	label, market := SoleMarket(root)
	if market == nil || root.Database == nil || !reflect.DeepEqual(source.Root.Markets, root.Markets) ||
		len(source.RunPolicy) == 0 || len(source.RunPolicy) > 16 {
		return nil, fmt.Errorf("research and deployment market must match")
	}
	original, err := yaml.Marshal(root)
	if err != nil {
		return nil, err
	}
	var workspace map[string]any
	if err := yaml.Unmarshal(original, &workspace); err != nil {
		return nil, err
	}
	fields := make(map[string]any)
	for _, key := range strings.Fields("database spider_addr leverage limit_vol_secs stop_enter_bars concur_num order_type prefire stake_amount stake_pct max_stake_amt open_vol_rate max_open_orders max_simul_open wallet_amounts draw_balance_over base_currency fatal_stop fatal_stop_hours show_lang_code display_timezone") {
		if value, ok := workspace[key]; ok {
			fields[key] = value
		}
	}
	// Credentials, private exchange settings, notifications, and research-time
	// overrides never enter the managed robot. Copy the configured market fees
	// used by Hub paper simulation.
	clean := market.Clone()
	clean.Options = nil
	fields["markets"] = map[string]*config.MarketConfig{label: clean}
	venues := make(map[string]any)
	for _, venue := range []string{market.DataVenue(), market.TradeVenue()} {
		if fees, exists := root.Venues[venue]["fees"]; exists {
			venues[venue] = map[string]any{"fees": fees}
		}
	}
	if len(venues) > 0 {
		fields["venues"] = venues
	}
	fields["name"] = "deploy-" + draft.ID
	fields["env"] = "dry_run"
	// The shared RunSpec loader requires a time boundary for time-series
	// policies. Use the preview instant independently of the research window.
	fields["time_start"] = draft.created.UTC().Format(time.RFC3339)
	fields["config_version"] = 2
	fields["pairs"] = source.Root.Pairs
	fields["run_timeframes"] = source.Root.RunTimeframes
	fields["execution"], err = execution(spec, base, draft.request.Account)
	if err != nil {
		return nil, err
	}
	account := *root.Accounts[draft.request.Account]
	account.APIServer = &config.AccPwdRole{PasswordHash: account.APIServer.PasswordHash, Role: "read"}
	account.RPCChannels = nil
	fields["accounts"] = map[string]*config.AccountConfig{draft.request.Account: &account}
	fields["api_server"] = config.APIServerConfig{
		Enable: true, BindIPAddr: "127.0.0.1", Port: draft.request.Port,
		JWTSecretKey: rand.Text() + rand.Text(), EnforceLegacyWriteRoles: true,
	}
	policies := make([]*config.PolicyV2, 0, len(source.RunPolicy))
	factories := strat.SnapshotStrategyFactories()
	for _, policy := range source.RunPolicy {
		if policy.Engine != config.EngineTimeSeries || factories[policy.Name] == nil {
			return nil, fmt.Errorf("only registered time-series policies are supported")
		}
		copy := *policy
		copy.Account = draft.request.Account
		policies = append(policies, &copy)
	}
	fields["run_policy"] = policies
	return fields, nil
}

func execution(spec *config.RunSpec, base *config.UnifiedConfig, account string) (map[string]any, error) {
	result := make(map[string]any)
	for _, key := range strings.Fields("funding_policy margin_rate max_account_margin max_virtual_gross strategy_gross_limit instruments order_mode near_limit_bps protection_mode store sender_lease_dir hub_socket") {
		field := "execution." + key
		value, exists := base.Execution[key]
		if override, ok := base.AccountExecution[account][key]; ok {
			field = "accounts." + account + "." + key
			value, exists = override, true
		}
		if !exists {
			continue
		}
		if config.IsAdvancedPathField(field) {
			resolved, err := spec.ResolvePath(field)
			if err != nil {
				return nil, err
			}
			value = resolved
		}
		result[key] = value
	}
	if _, ok := result["hub_socket"]; !ok {
		return nil, fmt.Errorf("explicit Hub socket required")
	}
	result["live_provider"] = "hub"
	return result, nil
}

func PortCheck(port int) Check {
	listener, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err == nil {
		listener.Close()
	}
	return newCheck("config", "deploy_dashboard_port", err == nil)
}

// ReviewLive returns the configuration diff and checks of moving the previewed paper deployment to a live account.
func (d *Paper) ReviewLive(previewID, account, env string) (LiveReview, error) {
	if !AccountName.MatchString(account) || (env != "prod" && env != "test") {
		return LiveReview{}, fail.New(400, "bad request")
	}
	draft := d.draft(previewID)
	if draft == nil {
		return LiveReview{}, fail.New(409, "deploy_preflight_required")
	}
	base := d.Base.Config()
	target := base.Root.Accounts[account]
	if target == nil || target.NoTrade || account == draft.request.Account || paperAccount(account, target) {
		return LiveReview{}, fail.New(403, "deploy_live_account_required")
	}
	// the broker of the deployment's market; the target account must be able to trade there
	var exchange string
	if _, market := SoleMarket(base.Root); market != nil {
		exchange = market.TradeVenue()
	}
	var hasCredentials bool
	if exchange != "" && target.TradesOn(exchange) {
		key := target.Prod
		if env == "test" {
			key = target.Test
		}
		hasCredentials = !key.Empty() && config.CheckCredentials(exchange, key) == nil
	}
	targetExecution, err := execution(d.Base, base, account)
	configured := err == nil && targetExecution["funding_policy"] == "required-stream"
	for _, path := range []string{"store", "sender_lease_dir", "instruments"} {
		configured = configured && targetExecution[path] != nil
	}
	diff, err := liveDiff(draft, account, env, exchange, hasCredentials, targetExecution)
	if err != nil {
		return LiveReview{}, fail.New(500, "internal error")
	}
	checks := []Check{
		newCheck("config", "deploy_live_environment", env == "prod"),
		newCheck("config", "deploy_live_execution", configured),
		newCheck("account", "deploy_target_credentials", hasCredentials),
		{"data", "deploy_live_feed_review", "warn"},
		{"account", "deploy_live_permission_review", "warn"},
		{"account", "deploy_live_audit_review", "warn"},
	}
	return LiveReview{Diff: diff, Checks: checks}, nil
}

func liveDiff(draft *Draft, account, env, exchange string, hasCredentials bool, targetExecution map[string]any) (string, error) {
	paperConfig := draft.spec.Config()
	projection := func(live bool) ([]byte, error) {
		selected, environment := draft.request.Account, "dry_run"
		accountSettings := map[string]any{"api_server": map[string]string{"role": "read", "pwd_hash": "<redacted>"}}
		execution := make(map[string]any)
		declared := paperConfig.Execution
		if live {
			selected, environment, declared = account, env, targetExecution
			accountSettings = map[string]any{}
			if hasCredentials {
				accountSettings["venue"] = exchange
				accountSettings[env] = map[string]string{"api_key": "<redacted>", "api_secret": "<redacted>"}
			}
		}
		for key, value := range declared {
			switch key {
			case "hub_socket", "store", "sender_lease_dir":
				execution[key] = "<configured path>"
			default:
				execution[key] = value
			}
		}
		if live {
			execution["funding_policy"] = "required-stream"
			execution["live_provider"] = "hub"
		}
		policies := make([]any, 0, len(paperConfig.RunPolicy))
		for _, policy := range paperConfig.RunPolicy {
			policies = append(policies, map[string]string{"name": policy.Name, "account": selected})
		}
		fields := map[string]any{
			"env": environment, "accounts": map[string]any{selected: accountSettings},
			"execution": execution, "run_policy": policies,
			"api_server": map[string]any{"enable": !live},
		}
		return yaml.Marshal(fields)
	}
	paper, err := projection(false)
	if err != nil {
		return "", err
	}
	target, err := projection(true)
	if err != nil {
		return "", err
	}
	prefixLines := func(raw []byte, prefix string) string {
		return prefix + strings.ReplaceAll(strings.TrimRight(string(raw), "\n"), "\n", "\n"+prefix)
	}
	return fmt.Sprintf("--- dry_run\n+++ %s\n%s\n%s\n", env, prefixLines(paper, "- "), prefixLines(target, "+ ")), nil
}

// Start starts the previewed deployment as a managed process; an already started ID returns its run.
func (d *Paper) Start(ctx context.Context, id string) (Run, error) {
	if run, err := d.Runs.Get(id); err == nil {
		return run, nil
	}
	draft := d.draft(id)
	if draft == nil || !draft.CanStart {
		return Run{}, fail.New(409, "deploy_preflight_required")
	}
	if !d.beginCheck() {
		return Run{}, fail.New(429, "too many requests")
	}
	defer d.endCheck()
	revision, err := d.checkedRevision()
	if err != nil || revision != draft.revision {
		return Run{}, fail.New(409, "deploy_revision_changed")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if Failed(d.Inspect(ctx, draft.spec, draft.request.Account)) {
		return Run{}, fail.New(409, "deploy_preflight_changed")
	}
	if PortCheck(draft.request.Port).Status != "pass" {
		return Run{}, fail.New(409, "deploy_preflight_changed")
	}
	run, err := d.Runs.Start(draft.ID, draft.request.Account, draft.request.Port, draft.raw, d.DataDir(), d.StrategyDir())
	if err != nil {
		return Run{}, fail.New(409, "deploy_start_unavailable")
	}
	return run, nil
}

// Stop stops a managed deployment run.
func (d *Paper) Stop(id string) (Run, error) {
	if _, err := d.Runs.Get(id); err != nil {
		return Run{}, fail.New(404, "not found")
	}
	run, err := d.Runs.Stop(id)
	if err != nil {
		return Run{}, fail.New(409, "deploy_stop_unavailable")
	}
	return run, nil
}

// Pending returns the stored preview id when it can still be started.
func (d *Paper) Pending(id string) (Preview, bool) {
	draft := d.draft(id)
	if draft == nil {
		return Preview{}, false
	}
	return draft.Preview, true
}
