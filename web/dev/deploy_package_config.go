package dev

import (
	"errors"
	"fmt"
	"maps"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Live configuration generation for the deployment package. The workspace's
// merged YAML (config.yml + config.local.yml + extra --config files) is the
// source: it is adapted to a prod live robot, every credential-like value is
// replaced by an environment placeholder (config.yml) and, only when the user
// opted in, the real values are written to config.local.yml.

const (
	packageTurnstileEnv = "BANBOT_TURNSTILE_SECRET"
	envOpen             = "BANBOTENVOPEN"
	envClose            = "BANBOTENVCLOSE"
)

var (
	packageSecretKey = regexp.MustCompile(`(?i)(secret|passw|pwd|token|api_?key|private_?key|passphrase|access_?key|credential)`)
	packageURLKey    = regexp.MustCompile(`(?i)(^|_)url$`)
	packageEnvRef    = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)
	packageSentinel  = regexp.MustCompile(envOpen + `([A-Za-z0-9_]+)` + envClose)
	packageNonAlnum  = regexp.MustCompile(`[^A-Za-z0-9]+`)
)

// Development-only root settings that never belong in a live configuration.
// Keys with the bt_ prefix (backtest options) are dropped as well.
var packageDroppedRootKeys = []string{"time_end", "timerange", "historical_coverage", "llm_models"}

type packageConfigParams struct {
	Request      packageRequest
	PasswordHash string
	JWTSecret    string
	Now          time.Time
}

type packageEnvVar struct {
	Name string
	Desc string
}

type packageConfigResult struct {
	Config   []byte
	Local    []byte // nil when no secret needs a local file
	EnvVars  []packageEnvVar
	Accounts []string
	Address  string
}

type packageScrubber struct {
	vars    map[string]string
	order   []string
	secrets map[string]bool // top-level keys holding at least one credential
}

func (s *packageScrubber) addVar(name, desc string) {
	if _, ok := s.vars[name]; !ok {
		s.vars[name] = desc
		s.order = append(s.order, name)
	}
}

func packageEnvName(path []string) string {
	return "BANBOT_" + strings.ToUpper(strings.Trim(packageNonAlnum.ReplaceAllString(strings.Join(path, "_"), "_"), "_"))
}

func packageIsSecret(path []string) bool {
	last := path[len(path)-1]
	if packageSecretKey.MatchString(last) {
		return true
	}
	if packageURLKey.MatchString(last) {
		return path[0] == "database" || slices.Contains(path, "rpc_channels") || slices.Contains(path, "webhook")
	}
	return false
}

func sentinel(name string) string { return envOpen + name + envClose }

func (s *packageScrubber) walk(value any, path []string) any {
	switch item := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(item))
		for key, child := range item {
			child := child
			p := append(slices.Clone(path), key)
			if text, ok := child.(string); ok {
				switch {
				case text == "":
					out[key] = text
				case packageEnvRef.MatchString(text):
					for _, m := range packageEnvRef.FindAllStringSubmatch(text, -1) {
						s.addVar(m[1], "referenced by the development configuration at "+strings.Join(p, "."))
					}
					out[key] = text
				case packageIsSecret(p):
					name := packageEnvName(p)
					s.addVar(name, strings.Join(p, "."))
					s.secrets[p[0]] = true
					out[key] = sentinel(name)
				default:
					out[key] = text
				}
				continue
			}
			out[key] = s.walk(child, p)
		}
		return out
	case []any:
		out := make([]any, len(item))
		for i, child := range item {
			p := append(slices.Clone(path), strconv.Itoa(i))
			if text, ok := child.(string); ok && text != "" && packageEnvRef.MatchString(text) {
				out[i] = text
				continue
			}
			out[i] = s.walk(child, p)
		}
		return out
	default:
		return value
	}
}

func packageMap(value any) map[string]any {
	m, _ := value.(map[string]any)
	return m
}

// rewriteDataPaths points execution state paths at the package data directory.
func rewriteDataPaths(root map[string]any) {
	keys := []string{"store", "history", "sender_lease_dir", "hub_socket"}
	fix := func(m map[string]any) {
		for _, key := range keys {
			text, ok := m[key].(string)
			if !ok || text == "" || strings.HasPrefix(text, "$") || strings.HasPrefix(text, "@") || strings.Contains(text, "${") {
				continue
			}
			base := path.Base(strings.ReplaceAll(text, "\\", "/"))
			if base == "." || base == "/" {
				base = key
			}
			m[key] = "$execution/" + base
		}
	}
	if exec := packageMap(root["execution"]); exec != nil {
		fix(exec)
		for _, acc := range packageMap(exec["accounts"]) {
			if m := packageMap(acc); m != nil {
				fix(m)
			}
		}
	}
	for _, acc := range packageMap(root["accounts"]) {
		if m := packageMap(acc); m != nil {
			fix(m)
		}
	}
}

func packageCORS(host string, port int) []string {
	if host == "" {
		return []string{}
	}
	hostPort := host + ":" + strconv.Itoa(port)
	return []string{"http://" + hostPort, "https://" + host, "https://" + hostPort}
}

func buildPackageConfig(merged string, p packageConfigParams) (*packageConfigResult, error) {
	var root map[string]any
	if err := yaml.Unmarshal([]byte(merged), &root); err != nil || root == nil {
		return nil, errors.New("workspace configuration is not valid YAML")
	}
	req := p.Request
	for _, key := range packageDroppedRootKeys {
		delete(root, key)
	}
	for key := range root {
		if strings.HasPrefix(key, "bt_") {
			delete(root, key)
		}
	}
	root["env"] = "prod"
	// The shared loader requires a time boundary; live trading starts "now".
	root["time_start"] = p.Now.UTC().Format(time.RFC3339)

	exchangeName := ""
	if exg := packageMap(root["exchange"]); exg != nil {
		exchangeName, _ = exg["name"].(string)
		for key, item := range exg {
			// A development-machine proxy is meaningless on the server.
			if m := packageMap(item); m != nil {
				delete(m, "proxy")
			} else if key == "proxy" {
				delete(exg, key)
			}
		}
	}
	accounts := packageMap(root["accounts"])
	var tradable []string
	for name, raw := range accounts {
		acc := packageMap(raw)
		if acc == nil {
			continue
		}
		// Dashboard logins come from api_server.users only.
		delete(acc, "api_server")
		for _, item := range acc {
			if m := packageMap(item); m != nil {
				// Exchange credential block: a live robot only needs prod.
				delete(m, "test")
			}
		}
		if noTrade, _ := acc["no_trade"].(bool); !noTrade {
			tradable = append(tradable, name)
		}
	}
	slices.Sort(tradable)
	if len(tradable) == 0 {
		return nil, errors.New("the workspace configuration has no tradable account under accounts")
	}
	if exchangeName == "" {
		return nil, errors.New("exchange.name is not configured in the workspace")
	}
	rewriteDataPaths(root)
	delete(root, "api_server")

	scrub := &packageScrubber{vars: map[string]string{}, secrets: map[string]bool{}}
	public := scrub.walk(root, nil).(map[string]any)
	// Make sure every tradable account has credential placeholders.
	pubAccounts := packageMap(public["accounts"])
	placeholders := map[string]string{}
	for _, name := range tradable {
		acc := packageMap(pubAccounts[name])
		block := ""
		for key, item := range acc {
			if m := packageMap(item); m != nil && m["prod"] != nil {
				block = key
			}
		}
		if block == "" {
			block = exchangeName
		}
		exg := packageMap(acc[block])
		if exg == nil {
			exg = map[string]any{}
			acc[block] = exg
		}
		prod := packageMap(exg["prod"])
		if prod == nil {
			prod = map[string]any{}
			exg["prod"] = prod
		}
		for _, field := range []string{"api_key", "api_secret"} {
			if v, ok := prod[field].(string); ok && v != "" {
				continue
			}
			env := packageEnvName([]string{"accounts", name, block, "prod", field})
			prod[field] = sentinel(env)
			placeholders[env] = fmt.Sprintf("accounts.%s.%s.prod.%s", name, block, field)
		}
	}
	if len(pubAccounts) == 0 {
		return nil, errors.New("accounts are not configured in the workspace")
	}

	result := &packageConfigResult{Accounts: tradable, Address: packageAddress(req.ServerHost, req.Port)}
	local := map[string]any{}
	if req.IncludeSecrets {
		for top := range scrub.secrets {
			local[top] = root[top]
		}
	}
	needed := map[string]string{}
	for name, desc := range placeholders {
		needed[name] = desc
	}
	if !req.IncludeSecrets {
		for _, name := range scrub.order {
			needed[name] = scrub.vars[name]
		}
	} else {
		for _, name := range scrub.order {
			if strings.HasPrefix(scrub.vars[name], "referenced by") {
				needed[name] = scrub.vars[name]
			}
		}
	}

	roles := map[string]any{}
	for _, name := range tradable {
		roles[name] = req.Role
	}
	api := map[string]any{
		"enable":                     true,
		"bind_ip":                    "0.0.0.0",
		"port":                       req.Port,
		"jwt_secret_key":             p.JWTSecret,
		"CORS_origins":               packageCORS(req.ServerHost, req.Port),
		"enforce_legacy_write_roles": true,
		"users": []any{map[string]any{
			"user": req.Username, "pwd_hash": p.PasswordHash, "acc_roles": roles,
		}},
	}
	if t := req.Turnstile; t != nil {
		ts := map[string]any{"enable": true, "site_key": t.SiteKey}
		if t.SecretKey != "" {
			localAPI := packageMap(local["api_server"])
			if localAPI == nil {
				localAPI = map[string]any{}
				local["api_server"] = localAPI
			}
			localAPI["turnstile"] = map[string]any{"secret_key": t.SecretKey}
		} else {
			ts["secret_env"] = packageTurnstileEnv
			needed[packageTurnstileEnv] = "Cloudflare Turnstile secret key"
		}
		api["turnstile"] = ts
	}
	if req.Captcha == "pow" {
		api["pow_captcha"] = map[string]any{"enable": true}
	}
	public["api_server"] = api

	configHeader := "# banbot live configuration generated by the development WebUI.\n" +
		"# Credentials are NOT stored here: values named BANBOT_* are read from environment\n" +
		"# variables (see banbot.env.example / env.bat.example) or overridden in config.local.yml.\n" +
		"# Review pairs, run_policy, database and execution before going live.\n"
	cfg, err := marshalPackageYAML(configHeader, public)
	if err != nil {
		return nil, err
	}
	result.Config = cfg
	if len(local) > 0 {
		localHeader := "# WARNING: this file may contain exchange API credentials, database passwords and\n" +
			"# the Turnstile secret. Keep it private (mode 0600), never commit or share it.\n" +
			"# It overrides config.yml.\n"
		raw, err := marshalPackageYAML(localHeader, local)
		if err != nil {
			return nil, err
		}
		result.Local = raw
	}
	for _, name := range slices.Sorted(maps.Keys(needed)) {
		result.EnvVars = append(result.EnvVars, packageEnvVar{Name: name, Desc: needed[name]})
	}
	return result, nil
}

// marshalPackageYAML renders m so that the loader's pre-decode environment
// expansion cannot alter it: literal dollar signs (e.g. bcrypt hashes) become
// $ inside double-quoted scalars while ${NAME} references survive.
func marshalPackageYAML(header string, m map[string]any) ([]byte, error) {
	var doc yaml.Node
	if err := doc.Encode(m); err != nil {
		return nil, err
	}
	var visit func(*yaml.Node)
	visit = func(n *yaml.Node) {
		if n.Kind == yaml.ScalarNode && n.Tag == "!!str" {
			n.Value = packageEnvRef.ReplaceAllString(n.Value, envOpen+"${1}"+envClose)
			if strings.Contains(n.Value, "$") || strings.Contains(n.Value, envOpen) {
				n.Style = yaml.DoubleQuotedStyle
			}
		}
		for _, child := range n.Content {
			visit(child)
		}
	}
	visit(&doc)
	raw, err := yaml.Marshal(&doc)
	if err != nil {
		return nil, err
	}
	text := strings.ReplaceAll(string(raw), "$", `\u0024`)
	text = packageSentinel.ReplaceAllStringFunc(text, func(match string) string {
		return "${" + packageSentinel.FindStringSubmatch(match)[1] + "}"
	})
	return []byte(header + text), nil
}
