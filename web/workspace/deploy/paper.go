package deploy

import (
	"context"
	"crypto/rand"
	"errors"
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
	// Market and Account name the market or paper/live account a check belongs to; empty for deployment-wide checks.
	Market  string `json:"market,omitempty"`
	Account string `json:"account,omitempty"`
}

// Request describes the paper deployment to build and check.
type Request struct {
	Source   string `json:"source"`
	Strategy string `json:"strategy"`
	Revision string `json:"revision"`
	TaskID   int64  `json:"task_id"`
	Trial    string `json:"trial"`
	Account  string `json:"account"`
	// Accounts names the paper account per market label; markets it does not name use Account. Markets of one
	// trade venue share one account, and one account trades one venue.
	Accounts map[string]string `json:"accounts,omitempty"`
	Port     int               `json:"port"`
}

// Preview is a built and checked deployment configuration (redacted), startable by its ID. Markets lists the
// markets of the deployment with the paper account that trades each.
type Preview struct {
	ID       string       `json:"id"`
	Config   string       `json:"config"`
	Markets  []PlanMarket `json:"markets"`
	Checks   []Check      `json:"checks"`
	CanStart bool         `json:"can_start"`
}

// Draft is a stored preview with everything needed to start it.
type Draft struct {
	Preview
	created  time.Time
	request  Request
	revision string
	raw      []byte
	spec     *config.Spec
	plan     Plan
}

// Options lists what a paper deployment can use.
type Options struct {
	// Markets are the markets of the workspace configuration; each runs in a deployment.
	Markets       []OptionMarket `json:"markets"`
	Strategies    []string       `json:"strategies"`
	Revision      string         `json:"revision"`
	PaperAccounts []string       `json:"paper_accounts"`
	LiveAccounts  []string       `json:"live_accounts"`
}

// OptionMarket is one market a deployment can run.
type OptionMarket struct {
	Label string `json:"label"`
	Venue string `json:"venue"`
	Type  string `json:"type"`
}

// LiveReview is the configuration diff and checks of moving a paper deployment to live accounts. Markets reports
// every market of the deployment on its own (its live account, whether its prerequisites hold and its checks);
// Checks lists every check, the market ones tagged with their market.
type LiveReview struct {
	Diff    string             `json:"diff"`
	Markets []LiveReviewMarket `json:"markets"`
	Checks  []Check            `json:"checks"`
}

// LiveReviewMarket is the promotion review of one market of a deployment.
type LiveReviewMarket struct {
	PlanMarket
	// Ready is false when a prerequisite of this market fails; the deployment is promotable only when every market is.
	Ready  bool    `json:"ready"`
	Checks []Check `json:"checks"`
}

// Paper is the managed paper deployment service: previews, checks and the run manager. Enabled is false
// unless the server started with a password on a loopback address.
type Paper struct {
	Enabled bool
	// Base is the workspace configuration the deployments derive from.
	Base *config.Spec
	// Inspect runs the data, account and process checks of a built deployment.
	Inspect func(context.Context, *config.Spec, []string) []Check
	// Research loads the research configuration of a backtest or trial source; web/dev supplies it.
	Research func(context.Context, Request) (*config.Config, error)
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
	return Check{Area: area, Code: code, Status: status}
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
	base := d.Base.View()
	paper, live := []string{}, []string{}
	for _, name := range slices.Sorted(maps.Keys(base.Accounts)) {
		account := base.Accounts[name]
		if paperAccount(name, account) {
			paper = append(paper, name)
		} else if AccountName.MatchString(name) && account != nil && !account.NoTrade {
			live = append(live, name)
		}
	}
	markets := []OptionMarket{}
	for _, ref := range DeployMarkets(base) {
		markets = append(markets, OptionMarket{Label: ref.Label, Venue: ref.Venue(), Type: ref.Market.Type})
	}
	return Options{
		Markets:    markets,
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
	base := d.Base.View()
	plan, planErr := PlanMarkets(base, request)
	if planErr != nil && errors.Is(planErr, errMarketAccounts) {
		return Preview{}, fail.New(400, "deploy_market_accounts")
	}
	accounts := []string{request.Account}
	if planErr == nil {
		accounts = plan.Accounts
	}
	for _, name := range accounts {
		if !paperAccount(name, base.Accounts[name]) {
			return Preview{}, fail.New(403, "deploy_paper_account_required")
		}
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
	draft.Markets = append([]PlanMarket{}, draft.plan.Markets...)
	if err == nil {
		draft.raw, err = marshalConfig(fields)
	}
	if err == nil && len(draft.raw) <= configLimit {
		spec, loadErr := config.LoadSpec(&config.LoadOptions{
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
		draft.Config = config.RedactConfigText(string(visible))
		draft.Checks = append(draft.Checks, PortCheck(request.Port))
		draft.Checks = append(draft.Checks, d.Inspect(ctx, draft.spec, draft.plan.Accounts)...)
	}
	if request.Source != "strategy" {
		draft.Checks = append(draft.Checks, Check{Area: "config", Code: "deploy_current_binary", Status: "warn"})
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
	// The loader expands ${VAR} in string values: write the already-resolved workspace values (bcrypt
	// hashes, literal "${") escaped so they load back unchanged in any process.
	var quoteDollars func(*yaml.Node)
	quoteDollars = func(node *yaml.Node) {
		if node.Kind == yaml.ScalarNode && node.Tag == "!!str" && strings.Contains(node.Value, "$") {
			node.Value = config.EscapeEnvText(node.Value)
			node.Style = yaml.DoubleQuotedStyle
		}
		for _, child := range node.Content {
			quoteDollars(child)
		}
	}
	quoteDollars(&document)
	return yaml.Marshal(&document)
}

func selectStrategy(base *config.Config, name string) (*config.Config, error) {
	if strat.SnapshotStrategyFactories()[name] == nil {
		return nil, fmt.Errorf("strategy is unavailable")
	}
	source := base.Clone()
	source.Policies = nil
	for _, policy := range base.TimeSeriesPolicies() {
		if policy.Name == name {
			source.Policies = append(source.Policies, policy)
		}
	}
	if len(source.Policies) == 0 {
		source.Policies = []*config.RunPolicyConfig{{Engine: config.EngineTimeSeries, Name: name}}
	}
	return source, nil
}

func managedConfig(spec *config.Spec, base, source *config.Config, draft *Draft) (map[string]any, error) {
	root := base
	// A managed paper robot trades the markets of the workspace configuration through the Hub: one paper account
	// per trade venue (any market type the venue can paper-trade); research and deployment must agree on the markets.
	plan, err := PlanMarkets(root, draft.request)
	draft.plan = plan
	if err != nil || root.Database == nil || !reflect.DeepEqual(source.Markets, root.Markets) ||
		len(source.Policies) == 0 || len(source.Policies) > 16 {
		if errors.Is(err, errMarketAccounts) {
			return nil, err
		}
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
	markets := make(map[string]*config.MarketConfig, len(plan.Markets))
	venues := make(map[string]any)
	for _, ref := range DeployMarkets(root) {
		clean := ref.Market.Clone()
		clean.Options = nil
		markets[ref.Label] = clean
		for _, venue := range []string{ref.Market.DataVenue(), ref.Market.TradeVenue()} {
			if fees, exists := root.Venues[venue]["fees"]; exists {
				venues[venue] = map[string]any{"fees": fees}
			}
		}
	}
	fields["markets"] = markets
	if len(venues) > 0 {
		fields["venues"] = venues
	}
	fields["name"] = "deploy-" + draft.ID
	fields["env"] = "dry_run"
	// The shared RunSpec loader requires a time boundary for time-series
	// policies. Use the preview instant independently of the research window.
	fields["time_start"] = draft.created.UTC().Format(time.RFC3339)
	fields["config_version"] = 2
	if len(plan.Accounts) == 1 {
		fields["pairs"] = source.Pairs
	}
	fields["run_timeframes"] = source.RunTimeframes
	perAccount := make(map[string]map[string]any, len(plan.Accounts))
	for _, name := range plan.Accounts {
		if perAccount[name], err = execution(spec, base, name); err != nil {
			return nil, err
		}
	}
	common, overrides := splitExecution(perAccount)
	fields["execution"] = common
	accounts := make(map[string]any, len(plan.Accounts))
	probeAccounts := make(map[string]*config.AccountConfig, len(plan.Accounts))
	for _, name := range plan.Accounts {
		account := *root.Accounts[name]
		account.APIServer = &config.AccPwdRole{PasswordHash: account.APIServer.PasswordHash, Role: "read"}
		account.RPCChannels = nil
		if account.Venue == "" {
			account.Venue = plan.venueOf(name)
		}
		probe := account
		probeAccounts[name] = &probe
		raw, err := yaml.Marshal(&account)
		if err != nil {
			return nil, err
		}
		entry := make(map[string]any)
		if err := yaml.Unmarshal(raw, &entry); err != nil {
			return nil, err
		}
		for key, value := range overrides[name] {
			entry[key] = value
		}
		accounts[name] = entry
	}
	fields["accounts"] = accounts
	fields["api_server"] = config.APIServerConfig{
		Enable: true, BindIPAddr: "127.0.0.1", Port: draft.request.Port,
		JWTSecretKey: rand.Text() + rand.Text(),
	}
	// every policy trades on the paper accounts that hold its pairs. One account keeps the pairs as the research
	// source wrote them. With several accounts the pairs belong to the account whose declared instruments contain
	// them (the Hub requires every pair of an account to be one of its instruments), so each policy copy carries
	// only its account's pairs and the root `pairs` is not written.
	policies := make([]*config.RunPolicyConfig, 0, len(source.Policies)*len(plan.Accounts))
	factories := strat.SnapshotStrategyFactories()
	owned := make(map[string]map[string]bool, len(plan.Accounts))
	probe := &config.Config{Markets: markets, Accounts: probeAccounts, Pairs: source.Pairs}
	for _, policy := range source.Policies {
		own := *policy
		own.Account = ""
		probe.Policies = append(probe.Policies, &own)
	}
	for _, name := range plan.Accounts {
		owned[name] = ownedPairs(perAccount[name], name, probe)
	}
	for _, policy := range source.Policies {
		if !policy.IsEngine(config.EngineTimeSeries) || factories[policy.Name] == nil {
			return nil, fmt.Errorf("only registered time-series policies are supported")
		}
		for _, name := range plan.Accounts {
			copy := *policy
			copy.Account = name
			if len(plan.Accounts) > 1 {
				pairs := policy.Pairs
				if len(pairs) == 0 {
					pairs = source.Pairs
				}
				copy.Pairs = nil
				for _, pair := range pairs {
					if owned[name][pair] {
						copy.Pairs = append(copy.Pairs, pair)
					}
				}
				if len(copy.Pairs) == 0 && len(pairs) > 0 {
					continue
				}
			}
			policies = append(policies, &copy)
		}
	}
	for _, name := range plan.Accounts {
		if !slices.ContainsFunc(policies, func(p *config.RunPolicyConfig) bool { return p.Account == name }) {
			return nil, fmt.Errorf("paper account %s holds none of the pairs of the strategies", name)
		}
	}
	fields["run_policy"] = policies
	return fields, nil
}

// instrumentIDs lists the instrument ids of an `execution.instruments` declaration (a map from SID to a unit with an
// `id`); anything else yields an empty set.
func instrumentIDs(declared any) map[string]bool {
	ids := make(map[string]bool)
	value := reflect.ValueOf(declared)
	if value.Kind() != reflect.Map {
		return ids
	}
	for _, key := range value.MapKeys() {
		unit := value.MapIndex(key)
		for unit.Kind() == reflect.Interface {
			unit = unit.Elem()
		}
		if unit.Kind() != reflect.Map {
			continue
		}
		for _, field := range unit.MapKeys() {
			if fmt.Sprint(field.Interface()) == "id" {
				entry := unit.MapIndex(field)
				for entry.Kind() == reflect.Interface {
					entry = entry.Elem()
				}
				ids[fmt.Sprint(entry.Interface())] = true
			}
		}
	}
	return ids
}

// execution copies the execution keys the operator wrote for the account (its own override, else the shared block).
// Nothing is required: the robot derives what is absent (instruments from the pairs, capital from the wallet, caps
// from the leverage, store and lease directory under the data directory) at start, and hosts its own Hub in-process
// unless `hub_socket` is written (entry.resolveTSExecution).
func execution(spec *config.Spec, base *config.Config, account string) (map[string]any, error) {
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
	return result, nil
}

func PortCheck(port int) Check {
	listener, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err == nil {
		listener.Close()
	}
	return newCheck("config", "deploy_dashboard_port", err == nil)
}

// ReviewLive returns the configuration diff and the checks of moving the previewed paper deployment to live
// accounts: account is the live account of every market, accounts overrides it per market label. Every market is
// reviewed on its own (its venue, its live account's credentials for the environment and execution settings), and
// the deployment is promotable only when every market is: one market whose live prerequisites fail refuses the
// whole move, naming that market.
func (d *Paper) ReviewLive(previewID, account string, accounts map[string]string, env string) (LiveReview, error) {
	if !AccountName.MatchString(account) || (env != "prod" && env != "test") {
		return LiveReview{}, fail.New(400, "bad request")
	}
	draft := d.draft(previewID)
	if draft == nil {
		return LiveReview{}, fail.New(409, "deploy_preflight_required")
	}
	labels := make(map[string]bool, len(draft.plan.Markets))
	for _, market := range draft.plan.Markets {
		labels[market.Label] = true
	}
	for label, name := range accounts {
		if !labels[label] || !AccountName.MatchString(name) {
			return LiveReview{}, fail.New(400, "deploy_market_accounts")
		}
	}
	base := d.Base.View()
	targets := make([]reviewTarget, 0, len(draft.plan.Markets))
	executions := make(map[string]map[string]any)
	liveVenue := make(map[string]string) // a live account trades one venue, like a paper one
	for _, market := range draft.plan.Markets {
		name := accounts[market.Label]
		if name == "" {
			name = account
		}
		live := base.Accounts[name]
		if live == nil || live.NoTrade || slices.Contains(draft.plan.Accounts, name) || paperAccount(name, live) {
			return LiveReview{}, fail.New(403, "deploy_live_account_required")
		}
		if liveVenue[name] != "" && liveVenue[name] != market.Venue {
			return LiveReview{}, fail.New(400, "deploy_market_accounts")
		}
		liveVenue[name] = market.Venue
		if executions[name] == nil {
			if exec, err := execution(d.Base, base, name); err == nil {
				executions[name] = exec
			} else {
				executions[name] = map[string]any{}
			}
		}
		targets = append(targets, reviewTarget{market: market, account: name, execution: executions[name]})
	}
	review := LiveReview{Markets: make([]LiveReviewMarket, 0, len(targets))}
	allReady := true
	for _, t := range targets {
		live := base.Accounts[t.account]
		hasCredentials := credentialsReady(live, t.market.Venue, env)
		// store, lease directory and instruments are derived for a live account; a funding policy that is written
		// must be the one a live account needs
		funding, _ := t.execution["funding_policy"].(string)
		configured := funding == "" || funding == "required-stream"
		checks := []Check{
			marketCheck(newCheck("config", "deploy_live_execution", configured), t),
			marketCheck(newCheck("account", "deploy_target_credentials", hasCredentials), t),
		}
		ready := configured && hasCredentials
		allReady = allReady && ready
		review.Markets = append(review.Markets, LiveReviewMarket{
			PlanMarket: PlanMarket{Label: t.market.Label, Venue: t.market.Venue, Type: t.market.Type, Account: t.account},
			Ready:      ready, Checks: checks,
		})
	}
	diff, err := liveDiff(draft, review.Markets, env, executions, base)
	if err != nil {
		return LiveReview{}, fail.New(500, "internal error")
	}
	review.Diff = diff
	review.Checks = []Check{newCheck("config", "deploy_live_environment", env == "prod")}
	for _, market := range review.Markets {
		review.Checks = append(review.Checks, market.Checks...)
	}
	if len(review.Markets) > 1 {
		review.Checks = append(review.Checks, newCheck("config", "deploy_live_markets_ready", allReady))
	}
	review.Checks = append(review.Checks,
		Check{Area: "data", Code: "deploy_live_feed_review", Status: "warn"},
		Check{Area: "account", Code: "deploy_live_permission_review", Status: "warn"},
		Check{Area: "account", Code: "deploy_live_audit_review", Status: "warn"})
	return review, nil
}

// reviewTarget is one market of a deployment and the live account that takes it over.
type reviewTarget struct {
	market    PlanMarket
	account   string
	execution map[string]any
}

func marketCheck(check Check, t reviewTarget) Check {
	check.Market, check.Account = t.market.Label, t.account
	return check
}

// liveDiff renders the paper deployment and its live counterpart (the accounts, execution, policies and
// dashboard that change) as one diff.
func liveDiff(draft *Draft, markets []LiveReviewMarket, env string, executions map[string]map[string]any, base *config.Config) (string, error) {
	paperConfig := draft.spec.View()
	projection := func(live bool) ([]byte, error) {
		environment := "dry_run"
		per := make(map[string]map[string]any)
		accountSettings := make(map[string]any)
		if live {
			environment = env
			for _, market := range markets {
				if _, seen := accountSettings[market.Account]; seen {
					continue
				}
				settings := map[string]any{}
				if credentialsReady(base.Accounts[market.Account], market.Venue, env) {
					settings["venue"] = market.Venue
					settings[env] = map[string]string{"api_key": "<redacted>", "api_secret": "<redacted>"}
				}
				accountSettings[market.Account] = settings
				per[market.Account] = executions[market.Account]
			}
		} else {
			for _, name := range draft.plan.Accounts {
				accountSettings[name] = map[string]any{"api_server": map[string]string{"role": "read", "pwd_hash": "<redacted>"}}
				per[name] = paperConfig.Execution
				if override := paperConfig.AccountExecution[name]; override != nil {
					per[name] = override
				}
			}
		}
		common, overrides := splitExecution(per)
		for name, over := range overrides {
			settings := accountSettings[name].(map[string]any)
			for key, value := range over {
				settings[key] = diffExecutionValue(key, value)
			}
		}
		execution := make(map[string]any)
		for key, value := range common {
			execution[key] = diffExecutionValue(key, value)
		}
		if live {
			execution["funding_policy"] = "required-stream"
		}
		policies := make([]any, 0, len(paperConfig.Policies))
		seen := make(map[string]bool)
		for _, policy := range paperConfig.Policies {
			account := policy.Account
			if live {
				account = livePolicyAccount(markets, account, draft.plan)
			}
			if key := policy.Name + "/" + account; !seen[key] {
				seen[key] = true
				policies = append(policies, map[string]string{"name": policy.Name, "account": account})
			}
		}
		fields := map[string]any{
			"env": environment, "accounts": accountSettings,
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

// livePolicyAccount maps the paper account of a policy copy to the live account of the same venue.
func livePolicyAccount(markets []LiveReviewMarket, paperAccount string, plan Plan) string {
	venue := plan.venueOf(paperAccount)
	for _, market := range markets {
		if market.Venue == venue {
			return market.Account
		}
	}
	return paperAccount
}

func diffExecutionValue(key string, value any) any {
	switch key {
	case "hub_socket", "store", "sender_lease_dir":
		return "<configured path>"
	}
	return value
}

func credentialsReady(account *config.AccountConfig, venue, env string) bool {
	if account == nil || !account.TradesOn(venue) {
		return false
	}
	key := account.Prod
	if env == "test" {
		key = account.Test
	}
	return !key.Empty() && config.CheckCredentials(venue, key) == nil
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
	if Failed(d.Inspect(ctx, draft.spec, draft.plan.Accounts)) {
		return Run{}, fail.New(409, "deploy_preflight_changed")
	}
	if PortCheck(draft.request.Port).Status != "pass" {
		return Run{}, fail.New(409, "deploy_preflight_changed")
	}
	run, err := d.Runs.Start(draft.ID, draft.request.Port, draft.raw, d.DataDir(), d.StrategyDir())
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

// ownedPairs are the pairs of one paper account: the declared `execution.instruments`, else (they are derived at
// start) what config.AccountPairs attributes to the account on the generated configuration (probe), the very rule
// the robot applies when it derives the declaration, so the policy copies carry what the account will register.
func ownedPairs(declared map[string]any, account string, probe *config.Config) map[string]bool {
	owned := instrumentIDs(declared["instruments"])
	if len(owned) > 0 {
		return owned
	}
	for _, pair := range probe.AccountPairs(account) {
		owned[pair.Symbol] = true
		for _, name := range pair.Names {
			owned[name] = true
		}
	}
	return owned
}
