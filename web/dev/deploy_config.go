package dev

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"maps"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/gofiber/fiber/v2"
	"golang.org/x/crypto/bcrypt"
	"gopkg.in/yaml.v3"
)

const deployConfigLimit = reportSnapshotLimit

var deployAccountName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

type deployRequest struct {
	Source   string `json:"source"`
	Strategy string `json:"strategy"`
	Revision string `json:"revision"`
	TaskID   int64  `json:"task_id"`
	Trial    string `json:"trial"`
	Account  string `json:"account"`
	Port     int    `json:"port"`
}

type deployPreview struct {
	ID       string        `json:"id"`
	Config   string        `json:"config"`
	Checks   []DeployCheck `json:"checks"`
	CanStart bool          `json:"can_start"`
}

type deployDraft struct {
	deployPreview
	created  time.Time
	request  deployRequest
	revision string
	raw      []byte
	spec     *config.RunSpec
}

func deployCheck(area, code string, ok bool) DeployCheck {
	status := "fail"
	if ok {
		status = "pass"
	}
	return DeployCheck{area, code, status}
}

func deployFailed(checks []DeployCheck) bool {
	return len(checks) == 0 || slices.ContainsFunc(checks, func(check DeployCheck) bool { return check.Status == "fail" })
}

func deployBinaryRevision() (string, error) {
	path, err := os.Executable()
	if err != nil {
		return "", err
	}
	return deployFileRevision(path)
}

func deployFileRevision(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", digest.Sum(nil)), nil
}

func (d *deploymentService) checkedRevision() (string, error) {
	current, err := deployBinaryRevision()
	if err != nil || d.runs.revision == "" {
		return "", fiber.NewError(fiber.StatusServiceUnavailable, "deploy_revision_unavailable")
	}
	if current != d.runs.revision {
		return "", fiber.NewError(fiber.StatusConflict, "deploy_revision_changed")
	}
	return current, nil
}

func paperDeployAccount(name string, account *config.AccountConfig) bool {
	if !deployAccountName.MatchString(name) || account == nil || account.NoTrade || account.APIServer == nil ||
		account.APIServer.Pwd != "" || account.HasCredentials() {
		return false
	}
	cost, err := bcrypt.Cost([]byte(account.APIServer.PasswordHash))
	return err == nil && cost <= 16
}

func (s *DevServer) deployOptions(c *fiber.Ctx) error {
	out, err := s.deployOptionsCore()
	if err != nil {
		return err
	}
	return deployResponse(c, out)
}

func (s *DevServer) deployOptionsCore() (any, error) {
	revision, err := s.deployment.checkedRevision()
	if err != nil {
		return nil, err
	}
	base := s.deployment.base.Config().Root
	paper, live := []string{}, []string{}
	for _, name := range slices.Sorted(maps.Keys(base.Accounts)) {
		account := base.Accounts[name]
		if paperDeployAccount(name, account) {
			paper = append(paper, name)
		} else if deployAccountName.MatchString(name) && account != nil && !account.NoTrade {
			live = append(live, name)
		}
	}
	return fiber.Map{
		"strategies": append([]string{}, slices.Sorted(maps.Keys(strat.SnapshotStrategyFactories()))...),
		"revision":   revision, "paper_accounts": paper, "live_accounts": live,
	}, nil
}

func (s *DevServer) deployResearchInput(ctx context.Context, request deployRequest) (*config.UnifiedConfig, error) {
	var raw string
	switch request.Source {
	case "backtest":
		q, conn, err := s.Conn()
		if err != nil {
			return nil, err
		}
		task, readErr := getBacktestTask(ctx, q, request.TaskID)
		conn.Close()
		if readErr != nil || task.Status != ormu.BtStatusDone {
			return nil, fmt.Errorf("backtest is unavailable")
		}
		raw, readErr = s.backtestSnapshot(task)
		if readErr != nil {
			return nil, readErr
		}
	case "trial":
		if !optimizeTrialID.MatchString(request.Trial) {
			return nil, fmt.Errorf("invalid trial id")
		}
		task, err := s.getOptimizeTask(ctx, request.TaskID)
		if err != nil {
			return nil, err
		}
		results, err := s.getOptimizeTrials(ctx, task.ID, true)
		if err != nil {
			return nil, err
		}
		index := slices.IndexFunc(results.Trials, func(trial opt.WorkbenchTrial) bool { return trial.ID == request.Trial })
		if index < 0 || results.Trials[index].Status != "ok" {
			return nil, fmt.Errorf("successful trial is unavailable")
		}
		input, err := s.optimizeSnapshot(task)
		if err != nil {
			return nil, err
		}
		draft, err := makeTrialBacktestDraft(input, results.Trials[index])
		if err != nil {
			return nil, err
		}
		raw = string(draft)
	default:
		return nil, fmt.Errorf("invalid research source")
	}
	if len(raw) == 0 || len(raw) > deployConfigLimit {
		return nil, fmt.Errorf("invalid source snapshot size")
	}
	spec, err := config.LoadRunSpec(&config.CmdArgs{NoDefault: true, ConfigData: raw, DataDir: s.DataDir()}, false)
	if err != nil {
		return nil, err
	}
	return spec.Config(), nil
}

func (s *DevServer) previewDeploy(c *fiber.Ctx) error {
	var request deployRequest
	if err := deployBody(c, &request); err != nil {
		return err
	}
	out, err := s.previewDeployCore(c.UserContext(), request)
	if err != nil {
		return err
	}
	return deployResponse(c, out)
}

func (s *DevServer) previewDeployCore(ctx context.Context, request deployRequest) (any, error) {
	if request.Port < 1024 || request.Port > 65535 || !deployAccountName.MatchString(request.Account) ||
		(request.Source != "strategy" && request.Source != "backtest" && request.Source != "trial") {
		return nil, fiber.ErrBadRequest
	}
	d := &s.deployment
	if !d.beginCheck() {
		return nil, fiber.ErrTooManyRequests
	}
	defer d.endCheck()
	base := d.base.Config()
	account := base.Root.Accounts[request.Account]
	if !paperDeployAccount(request.Account, account) {
		return nil, fiber.NewError(fiber.StatusForbidden, "deploy_paper_account_required")
	}
	revision, err := d.checkedRevision()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	source := base
	if request.Source == "strategy" {
		if request.Revision != revision {
			return nil, fiber.NewError(fiber.StatusConflict, "deploy_revision_changed")
		}
		source, err = selectDeployStrategy(base, request.Strategy)
	} else {
		source, err = s.deployResearchInput(ctx, request)
	}
	if err != nil {
		return nil, fiber.NewError(fiber.StatusUnprocessableEntity, "deploy_source_unavailable")
	}
	draft := &deployDraft{
		deployPreview: deployPreview{ID: strings.ToLower(rand.Text())},
		created:       time.Now(), request: request, revision: revision,
	}
	fields, err := managedDeployConfig(d.base, base, source, draft)
	if err == nil {
		draft.raw, err = marshalDeployConfig(fields)
	}
	if err == nil && len(draft.raw) <= deployConfigLimit {
		spec, loadErr := config.LoadRunSpec(&config.CmdArgs{
			NoDefault: true, ConfigData: string(draft.raw), DataDir: s.DataDir(),
		}, false)
		if loadErr != nil {
			err = fmt.Errorf("invalid deployment configuration")
		} else {
			draft.spec = spec
		}
	} else if err == nil {
		err = fmt.Errorf("deployment configuration exceeds size limit")
	}
	draft.Checks = append(draft.Checks, deployCheck("config", "deploy_configuration", err == nil))
	if err == nil {
		visible, redactErr := draft.spec.EffectiveYAML(true)
		if redactErr != nil {
			return nil, fiber.NewError(fiber.StatusUnprocessableEntity, "deploy_source_unavailable")
		}
		draft.Config = string(visible)
		draft.Checks = append(draft.Checks, deployPortCheck(request.Port))
		draft.Checks = append(draft.Checks, d.inspect(ctx, draft.spec, request.Account)...)
	}
	if request.Source != "strategy" {
		draft.Checks = append(draft.Checks, DeployCheck{"config", "deploy_current_binary", "warn"})
	}
	draft.CanStart = !deployFailed(draft.Checks)
	if draft.spec != nil && !d.save(draft) {
		return nil, fiber.ErrTooManyRequests
	}
	return draft.deployPreview, nil
}

func marshalDeployConfig(fields map[string]any) ([]byte, error) {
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

func selectDeployStrategy(base *config.UnifiedConfig, name string) (*config.UnifiedConfig, error) {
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

// soleDeployMarket returns the one market a managed paper deployment runs on: the configuration's only market,
// which must be a linear market with a broker. nil when the configuration does not have that shape.
func soleDeployMarket(root *config.Config) (string, *config.MarketConfig) {
	if root == nil || len(root.Markets) != 1 {
		return "", nil
	}
	for label, market := range root.Markets {
		if market != nil && market.Type == banexg.MarketLinear && market.TradeVenue() != "" {
			return label, market
		}
	}
	return "", nil
}

func managedDeployConfig(spec *config.RunSpec, base, source *config.UnifiedConfig, draft *deployDraft) (map[string]any, error) {
	root := base.Root
	// A managed paper robot trades one linear market through the Hub; research and deployment must agree on it.
	label, market := soleDeployMarket(root)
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
	fields["execution"], err = deployExecution(spec, base, draft.request.Account)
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

func deployExecution(spec *config.RunSpec, base *config.UnifiedConfig, account string) (map[string]any, error) {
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
