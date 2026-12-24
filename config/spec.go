package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
	"gopkg.in/yaml.v3"
)

// Spec is the validated, defaulted and frozen configuration of one run: the typed Config, the origin of every
// key and the directories and display location the run resolves paths with. Every engine and runtime holds a
// *Spec; nothing mutates one after construction. Engines are told apart by Spec.View().Policies[i].Engine.
//
// The View is shared and read-only by contract (internal/archtest rejects writes through it): a runtime that
// needs a changed configuration derives a new Spec (Derive, WithDirs, WithExecutionMode, Clone). State that
// changes while a run is live (the stake amount of a percentage-sized account) belongs to rtenv.AccountBook.
type Spec struct {
	cfg                  *Config
	effective            map[string]any
	origins              map[string]FieldOrigin
	args                 LoadOptions
	dataDir, strategyDir string
	location             *time.Location
	runtime              bool // cfg went through Config.NormalizeRuntime

	hashOnce sync.Once
	hash     string
	hashErr  error

	warnings []string // stored snapshots: what the lenient parse tolerated
	issues   []Issue  // non-fatal findings of the source layers, see LayerIssues
	scrub    envScrub // values ${VAR} expansion substituted: SecretValues lists them

	envLiteral bool // parsed with EnvKeepLiteral: see EnvLiteral
}

// EnvLiteral reports whether the spec was parsed with EnvKeepLiteral: its ${VAR} references are kept as text, so
// the configuration can be shown and stored but not run (ForRuntime refuses it).
func (s *Spec) EnvLiteral() bool { return s != nil && s.envLiteral }

// Warnings lists the removed or unknown keys and out-of-range values a lenient parse of a stored snapshot
// tolerated (nil for specs loaded to run). Re-running such a snapshot validates strictly and fails on them.
func (s *Spec) Warnings() []string {
	if s == nil {
		return nil
	}
	return slices.Clone(s.warnings)
}

// LayerIssues lists the non-fatal findings of the source layers: a literal credential in a user-level file
// (LoadOptions.UserLevel) is reported as warning secret_in_user_config. The messages never contain a value.
func (s *Spec) LayerIssues() []Issue {
	if s == nil {
		return nil
	}
	return slices.Clone(s.issues)
}

// NewSpec freezes a copy of cfg without filesystem roots.
func NewSpec(cfg *Config) *Spec { return NewSpecWithDirs(cfg, "", "") }

// NewSpecWithDirs freezes a copy of cfg with explicit filesystem roots. Empty directories remain empty; the
// constructor never reads the process-wide directory variables. cfg is not validated or defaulted: this is the
// constructor for configurations built in code (tools, tests); loaded files go through Raw.Spec.
func NewSpecWithDirs(cfg *Config, dataDir, strategyDir string, locations ...*time.Location) *Spec {
	spec := &Spec{dataDir: dataDir, strategyDir: strategyDir}
	if len(locations) > 0 {
		spec.location = locations[0]
	}
	if cfg == nil {
		return spec
	}
	spec.cfg = cfg.Clone()
	if spec.location == nil {
		spec.location, _ = cfg.ResolveDisplayLocation("")
	}
	return spec
}

// WrapSpec adopts cfg without copying it, for callers that already own a configuration they will not change
// again (pair-selection tools and tests). A nil cfg yields a spec without configuration.
func WrapSpec(cfg *Config, dataDir string) *Spec {
	return &Spec{cfg: cfg, dataDir: dataDir}
}

// View is the read-only configuration of the run. Callers must not modify it or anything reachable from it.
func (s *Spec) View() *Config {
	if s == nil {
		return nil
	}
	return s.cfg
}

// DataDir is the data directory the run resolves `$`/`@` paths against.
func (s *Spec) DataDir() string {
	if s == nil {
		return ""
	}
	return s.dataDir
}

// StrategyDir is the strategy directory (BanStratDir).
func (s *Spec) StrategyDir() string {
	if s == nil {
		return ""
	}
	return s.strategyDir
}

// Location is the display timezone of the run.
func (s *Spec) Location() *time.Location {
	if s != nil && s.location != nil {
		return s.location
	}
	return btime.HostLocation()
}

// Runtime reports whether the configuration was normalized for a Runtime (see ForRuntime).
func (s *Spec) Runtime() bool { return s != nil && s.runtime }

// ParsePath resolves a `$`/`@` prefixed path against the data directory.
func (s *Spec) ParsePath(path string) string {
	if strings.HasPrefix(path, "$") || strings.HasPrefix(path, "@") {
		return filepath.Join(s.dataDir, strings.TrimLeft(path, "$@\\/"))
	}
	return path
}

// DefaultAccount is the account of runs that name none: "default" outside prod, else the first tradable
// account by name ("" without one).
func (s *Spec) DefaultAccount() string {
	if s == nil || s.cfg == nil || !core.RealEnv(s.cfg.Env) {
		return DefAcc
	}
	for _, name := range slices.Sorted(maps.Keys(s.cfg.Accounts)) {
		if account := s.cfg.Accounts[name]; account != nil && !account.NoTrade {
			return name
		}
	}
	return ""
}

// Clone is a deep copy that shares nothing with s.
func (s *Spec) Clone() *Spec {
	if s == nil {
		return &Spec{}
	}
	return s.with(s.cfg.Clone())
}

// Derive returns a new Spec whose configuration is a deep copy of s's after change ran on it. change may be
// nil. The origins of the copy are those of s.
func (s *Spec) Derive(change func(*Config)) *Spec {
	if s == nil {
		return &Spec{}
	}
	cfg := s.cfg.Clone()
	if change != nil {
		change(cfg)
	}
	return s.with(cfg)
}

// DeriveForRun is Derive on the run-scoped copy of the configuration (Config.CloneForRun): the API server and
// notification sections are left out, as every child runtime of a process starts without them.
func (s *Spec) DeriveForRun(change func(*Config)) *Spec {
	if s == nil {
		return &Spec{}
	}
	cfg := s.cfg.CloneForRun()
	if change != nil {
		change(cfg)
	}
	return s.with(cfg)
}

// WithDirs returns a copy with other directories.
func (s *Spec) WithDirs(dataDir, strategyDir string) *Spec {
	res := s.Clone()
	res.dataDir, res.strategyDir = dataDir, strategyDir
	return res
}

// WithStrategyDir returns a copy with another strategy directory.
func (s *Spec) WithStrategyDir(strategyDir string) *Spec {
	return s.WithDirs(s.DataDir(), strategyDir)
}

// with builds a Spec around cfg that keeps the provenance of s.
func (s *Spec) with(cfg *Config) *Spec {
	return &Spec{
		cfg: cfg, effective: cloneStringMap(s.effective), origins: maps.Clone(s.origins), args: s.args,
		dataDir: s.dataDir, strategyDir: s.strategyDir, location: s.location, runtime: s.runtime, issues: s.issues, scrub: s.scrub, envLiteral: s.envLiteral,
	}
}

// Origin reports which source supplied a field (path syntax: a.b[0].c).
func (s *Spec) Origin(field string) (FieldOrigin, bool) {
	if s == nil {
		return FieldOrigin{}, false
	}
	origin, ok := s.origins[s.canonicalField(field)]
	return origin, ok
}

// Origins returns a copy of every field origin.
func (s *Spec) Origins() map[string]FieldOrigin {
	if s == nil {
		return nil
	}
	return maps.Clone(s.origins)
}

// Engines lists the engines the policies run on, sorted.
func (s *Spec) Engines() []string {
	if s == nil {
		return nil
	}
	return s.cfg.Engines()
}

// WithExecutionMode returns a copy whose effective configuration and provenance carry a CLI mode override
// (execution.mode), the mode the engines use.
func (s *Spec) WithExecutionMode(mode, source string) *Spec {
	res := s.Derive(func(c *Config) {
		if c.Execution == nil {
			c.Execution = make(map[string]any)
		}
		c.Execution["mode"] = mode
	})
	if res.effective == nil {
		res.effective = make(map[string]any)
	}
	execution, _ := res.effective["execution"].(map[string]any)
	if execution == nil {
		execution = make(map[string]any)
		res.effective["execution"] = execution
	}
	execution["mode"] = mode
	if res.origins == nil {
		res.origins = make(map[string]FieldOrigin)
	}
	res.origins["execution.mode"] = FieldOrigin{Source: source, Kind: "cli"}
	return res
}

// ForRuntime returns the spec normalized for a Runtime: defaults, validated markets, venues and accounts, and
// the policies of the time-series engine prepared. It consults the banexg registry and the embedded rule
// profiles but opens nothing. A spec already normalized is returned as is.
func (s *Spec) ForRuntime() (*Spec, *errs.Error) {
	if s == nil || s.cfg == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "Spec is required")
	}
	if s.envLiteral {
		return nil, errs.New(core.ErrBadConfig, NewIssue(CodeEnvLiteralNotRunnable, "",
			"the configuration was parsed with its ${VAR} references kept as text (EnvKeepLiteral) and cannot run; parse it with an expanding policy"))
	}
	if s.runtime {
		return s, nil
	}
	cfg := s.cfg.Clone()
	res := s.with(cfg)
	if res.origins == nil {
		res.origins = make(map[string]FieldOrigin)
	}
	if err := cfg.normalizeRuntime(func(path string) {
		if _, ok := res.origins[path]; !ok {
			res.origins[path] = FieldOrigin{Source: "default", Kind: "default"}
		}
	}); err != nil {
		return nil, err
	}
	res.runtime = true
	return res, nil
}

// EffectiveYAML renders the merged configuration with the command-line overrides applied, loadable on its own
// from a result directory. redact masks credentials and secrets.
func (s *Spec) EffectiveYAML(redact bool) ([]byte, error) {
	if s == nil || s.effective == nil {
		return nil, fmt.Errorf("Spec has no source configuration")
	}
	fields := cloneStringMap(s.effective)
	// CLI calendar times use the display timezone. Export their resolved instants
	// so loading the YAML later preserves the same range in any host timezone.
	if tr := s.cfg.TimeRange; tr != nil {
		switch {
		case s.args.hasTimeStart():
			fields["time_start"] = time.UnixMilli(tr.StartMS).UTC().Format(time.RFC3339Nano)
			if s.cfg.TimeEnd != "" {
				fields["time_end"] = time.UnixMilli(tr.EndMS).UTC().Format(time.RFC3339Nano)
			}
		case s.args.hasTimeRange():
			fields["timerange"] = time.UnixMilli(tr.StartMS).UTC().Format(time.RFC3339Nano) + ".." +
				time.UnixMilli(tr.EndMS).UTC().Format(time.RFC3339Nano)
		}
	}
	// An effective artifact is independently loadable from its result directory;
	// resolve advanced paths here while user files stay unchanged.
	for field, origin := range s.origins {
		if origin.Kind == "default" || !IsAdvancedPathField(field) || strings.HasPrefix(field, "run_policy[") && !s.factorField(field) {
			continue
		}
		path, err := s.ResolvePath(field)
		if err != nil {
			return nil, err
		}
		setEffectiveField(fields, field, path)
	}
	if redact {
		if database, ok := fields["database"].(map[string]any); ok {
			for _, key := range []string{"url", "sid_registry_url"} {
				if _, exists := database[key]; exists {
					database[key] = redactedValue
				}
			}
		}
		if models, ok := fields["llm_models"].(map[string]any); ok {
			for _, raw := range models {
				if model, ok := raw.(map[string]any); ok && model["base_url"] != nil {
					model["base_url"] = redactedValue
				}
			}
		}
		delete(fields, "mail")
		redactAccountCredentials(fields["accounts"])
		redactConfigFields(fields)
	}
	return yaml.Marshal(s.escapeValues(fields))
}

// escapeValues escapes the "${" of every written string so a loader never expands it; a spec parsed with
// EnvKeepLiteral holds placeholder text on purpose and writes it as it was read.
func (s *Spec) escapeValues(fields map[string]any) any {
	if s.envLiteral {
		return fields
	}
	return escapeEnvValues(fields)
}

// Hash is the SHA-256 of the redacted effective configuration, computed once.
func (s *Spec) Hash() (string, error) {
	s.hashOnce.Do(func() {
		raw, err := s.EffectiveYAML(true)
		if err != nil {
			s.hashErr = err
			return
		}
		digest := sha256.Sum256(raw)
		s.hash = hex.EncodeToString(digest[:])
	})
	return s.hash, s.hashErr
}

// IsAdvancedPathField identifies paths whose base is their declaring config
// file, including normalized [] indices used by private Web snapshots.
func IsAdvancedPathField(field string) bool {
	if field == "data.archive" || field == "execution.store" || field == "execution.history" || field == "execution.sender_lease_dir" || field == "execution.hub_socket" {
		return true
	}
	if (strings.HasPrefix(field, "accounts.") || strings.HasPrefix(field, "execution.accounts.")) && (strings.HasSuffix(field, ".store") || strings.HasSuffix(field, ".history") || strings.HasSuffix(field, ".sender_lease_dir") || strings.HasSuffix(field, ".hub_socket")) {
		return true
	}
	field = strings.Replace(field, "].factor.", "].", 1)
	return strings.HasPrefix(field, "run_policy[") && (strings.HasSuffix(field, "].archive") || (strings.Contains(field, "].chunks[") && strings.HasSuffix(field, ".path")))
}

func (s *Spec) factorField(field string) bool {
	if !strings.HasPrefix(field, "run_policy[") {
		return false
	}
	end := strings.IndexByte(field, ']')
	if end < 0 {
		return false
	}
	index, err := strconv.Atoi(field[len("run_policy["):end])
	return err == nil && index >= 0 && index < len(s.cfg.Policies) && s.cfg.Policies[index].IsEngine(EngineFactor)
}

func (s *Spec) canonicalField(field string) string {
	if strings.HasPrefix(field, "execution.accounts.") {
		return strings.TrimPrefix(field, "execution.")
	}
	if s.factorField(field) {
		return strings.Replace(field, "].factor.", "].", 1)
	}
	return field
}

func setEffectiveField(root map[string]any, path string, value any) {
	parts := strings.Split(strings.ReplaceAll(strings.ReplaceAll(path, "[", "."), "]", ""), ".")
	var current any = root
	for i, part := range parts {
		last := i == len(parts)-1
		switch item := current.(type) {
		case map[string]any:
			if last {
				item[part] = value
				return
			}
			current = item[part]
		case []any:
			index, err := strconv.Atoi(part)
			if err != nil || index < 0 || index >= len(item) {
				return
			}
			if last {
				item[index] = value
				return
			}
			current = item[index]
		default:
			return
		}
	}
}

func redactConfigFields(value any) {
	switch item := value.(type) {
	case map[string]any:
		for key, child := range item {
			lower := strings.ToLower(key)
			if SecretKey(key) || strings.Contains(lower, "secret") || strings.Contains(lower, "password") || strings.Contains(lower, "token") || lower == "pwd" || lower == "pwd_hash" || lower == "apikey" || lower == "api_key" || lower == "private_key" {
				item[key] = redactedValue
			} else if text, ok := child.(string); ok && embedsCredential(text) {
				item[key] = redactedValue
			} else {
				redactConfigFields(child)
			}
		}
	case []any:
		for i, child := range item {
			if text, ok := child.(string); ok && embedsCredential(text) {
				item[i] = redactedValue
				continue
			}
			redactConfigFields(child)
		}
	}
}

// ResolvePath resolves a final advanced path against its contributing source.
// It never changes the source YAML or expands a runtime path back onto disk.
func (s *Spec) ResolvePath(field string) (string, error) {
	field = s.canonicalField(field)
	value, ok := effectiveField(s.effective, field)
	if !ok {
		return "", fmt.Errorf("%s is not configured", field)
	}
	path, ok := value.(string)
	if !ok || strings.TrimSpace(path) == "" {
		return "", fmt.Errorf("%s must be a nonempty path", field)
	}
	if path == ":memory:" {
		return path, nil
	}
	if strings.HasPrefix(path, "$") || strings.HasPrefix(path, "@") {
		if s.dataDir == "" {
			return "", fmt.Errorf("%s requires DataDir", field)
		}
		return filepath.Join(s.dataDir, strings.TrimLeft(path, "$@\\/")), nil
	}
	if filepath.IsAbs(path) {
		return filepath.Clean(path), nil
	}
	origin, exists := s.origins[field]
	if !exists || origin.Kind == "default" {
		return "", fmt.Errorf("%s has no source path base", field)
	}
	base := s.dataDir
	if origin.Kind == "file" {
		base = filepath.Dir(origin.Source)
	}
	if base == "" {
		return filepath.Abs(path)
	}
	return filepath.Abs(filepath.Join(base, path))
}

func effectiveField(root map[string]any, path string) (any, bool) {
	parts := strings.Split(strings.ReplaceAll(strings.ReplaceAll(path, "[", "."), "]", ""), ".")
	var value any = root
	for _, part := range parts {
		switch item := value.(type) {
		case map[string]any:
			var ok bool
			value, ok = item[part]
			if !ok {
				return nil, false
			}
		case []any:
			index, err := strconv.Atoi(part)
			if err != nil || index < 0 || index >= len(item) {
				return nil, false
			}
			value = item[index]
		default:
			return nil, false
		}
	}
	return value, true
}

// Spec validates and freezes the raw configuration: it binds the merged tree to a Config, applies the
// command-line overrides and the time range, and checks every rule that needs no registry (known keys,
// policies, budgets, advanced sections, enums and ranges). Declared defaults are filled when the spec is
// normalized for a Runtime (ForRuntime): an unset key keeps meaning "unset" for the planners that read a spec
// before any runtime exists.
func (r *Raw) Spec() (*Spec, *errs.Error) {
	spec, err := r.spec()
	if err != nil {
		return nil, r.scrub.err(err)
	}
	spec.scrub = r.scrub
	spec.envLiteral = r.envLiteral
	spec.warnings = r.scrub.texts(spec.warnings)
	return spec, nil
}

func (r *Raw) spec() (*Spec, *errs.Error) {
	cfg, err := r.decode()
	if err != nil {
		return nil, err
	}
	if verr := cfg.validateSections(); verr != nil {
		if !r.lenient {
			return nil, errs.New(core.ErrBadConfig, verr)
		}
		r.warnings = append(r.warnings, verr.Error())
	}
	if verr := cfg.validatePolicies(); verr != nil {
		return nil, errs.New(core.ErrBadConfig, verr)
	}
	input := r.args
	if !r.parseOnly {
		if aerr := applyUnifiedArguments(cfg, &input); aerr != nil {
			return nil, errs.New(core.ErrBadConfig, aerr)
		}
	}
	location, locationErr := cfg.ResolveDisplayLocation(input.TimeZone)
	if locationErr != nil {
		return nil, errs.New(core.ErrBadConfig, locationErr)
	}
	effective := cloneStringMap(r.fields)
	origins := maps.Clone(r.origins)
	applyCLIOrigins(effective, origins, cfg, &input)
	for i := range cfg.Policies {
		path := fmt.Sprintf("run_policy[%d].engine", i)
		if _, ok := origins[path]; !ok {
			origins[path] = FieldOrigin{Source: EngineTimeSeries, Kind: "default"}
		}
	}
	if verr := validateSchema(cfg); verr != nil {
		if !r.lenient {
			return nil, errs.New(core.ErrBadConfig, verr)
		}
		r.warnings = append(r.warnings, verr.Error())
	}
	return &Spec{cfg: cfg, effective: effective, origins: origins, args: input, dataDir: r.dataDir, strategyDir: r.strategyDir, location: location, warnings: slices.Clone(r.warnings), issues: slices.Clone(r.issues), scrub: r.scrub}, nil
}

// LoadSpec loads, merges, validates and freezes the configuration named by args: the read-only entry boundary
// for every engine. ConfigData is parsed in memory without a temporary file.
func LoadSpec(args *LoadOptions, showLog bool) (*Spec, *errs.Error) {
	raw, err := LoadRaw(args, showLog)
	if err != nil {
		return nil, err
	}
	return raw.Spec()
}

// ParseSpec parses one in-memory document (path names it for messages and relative paths) without command-line
// arguments. It never installs globals, opens services or rewrites the source.
//
// env decides what ${VAR} references in data may read. A host that parses configuration it did not write
// (a web service validating user submissions) must not pass EnvExpandAll(): the references would read the
// host's environment. EnvDisabled() rejects them; EnvAllow / EnvLookup expand only what the caller names.
func ParseSpec(data []byte, path string, env EnvPolicy) (*Spec, *errs.Error) {
	raw, err := ParseRaw([][]byte{data}, []string{path}, env)
	if err != nil {
		return nil, err
	}
	return raw.Spec()
}

// ParseSpecFiles loads a chain of configuration files with the usual layer rules; `$`/`@` paths resolve
// against the data directory.
func ParseSpecFiles(paths []string, showLog bool, env EnvPolicy) (*Spec, *errs.Error) {
	resolved := make([]string, len(paths))
	for i, path := range paths {
		if strings.HasPrefix(path, "$") || strings.HasPrefix(path, "@") {
			dataDir := ResolveDataDir("")
			if dataDir == "" {
				return nil, errs.NewMsg(core.ErrBadConfig, "DataDir is required to resolve %s", path)
			}
			path = filepath.Join(dataDir, strings.TrimLeft(path, "$@\\/"))
		}
		resolved[i] = path
	}
	raw, err := readRaw(resolved, nil, nil, nil, showLog, false, env)
	if err != nil {
		return nil, err
	}
	raw.parseOnly = true
	return raw.Spec()
}

// LoadRuntimeSpec loads the configuration of a process rooted at args.DataDir and normalizes it for a Runtime.
func LoadRuntimeSpec(args *LoadOptions) (*Spec, *errs.Error) {
	if args == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "command arguments are required")
	}
	input := *args
	dataDir := ResolveDataDir(input.DataDir)
	if dataDir == "" {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime data directory is required")
	}
	dataDir, pathErr := filepath.Abs(dataDir)
	if pathErr != nil {
		return nil, errs.New(core.ErrBadConfig, pathErr)
	}
	base := &Spec{dataDir: dataDir, strategyDir: os.Getenv("BanStratDir")}
	input.Configs = nil
	input.DataDir = dataDir
	if !input.NoDefault {
		for _, name := range []string{"config.yml", "config.local.yml"} {
			path := filepath.Join(dataDir, name)
			if _, err := os.Stat(path); err == nil {
				input.Configs = append(input.Configs, path)
			}
		}
	}
	for _, path := range args.Configs {
		input.Configs = append(input.Configs, base.ParsePath(path))
	}
	input.NoDefault = true
	spec, err := LoadSpec(&input, false)
	if err != nil {
		return nil, err
	}
	spec, err = spec.ForRuntime()
	if err != nil {
		return nil, err
	}
	spec.dataDir, spec.strategyDir = dataDir, base.strategyDir
	return spec, nil
}

// Resolve runs fn on the spec's own configuration. It is the single sanctioned in-place step: a Runtime installs
// the canonical instrument names (`pairs`, `run_policy[].pairs`, `pair_params`) it resolved against its catalog
// before the spec is read concurrently. Everything else derives a new Spec.
func (s *Spec) Resolve(fn func(*Config) *errs.Error) *errs.Error {
	if s == nil || s.cfg == nil {
		return nil
	}
	return fn(s.cfg)
}

// MarshalYAML renders the canonical unified document of the spec's configuration: the root keys, one flat
// strategy list, the advanced sections, and the factor execution overrides written back under their accounts.
func (s *Spec) MarshalYAML() (any, error) {
	if s == nil || s.cfg == nil {
		return nil, fmt.Errorf("Spec has no configuration")
	}
	if err := s.cfg.validate(); err != nil {
		return nil, err
	}
	raw, err := yaml.Marshal(s.cfg)
	if err != nil {
		return nil, err
	}
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	if s.cfg.LLMModels == nil {
		delete(fields, "llm_models")
	}
	if len(s.cfg.AccountExecution) > 0 {
		accounts, _ := fields["accounts"].(map[string]any)
		if accounts == nil {
			accounts = make(map[string]any)
		}
		for name, override := range s.cfg.AccountExecution {
			account, _ := accounts[name].(map[string]any)
			if account == nil {
				account = make(map[string]any)
			}
			for key, value := range override {
				account[key] = value
			}
			accounts[name] = account
		}
		fields["accounts"] = accounts
	}
	return s.escapeValues(fields), nil
}

// SpecLenient is Spec for a stored snapshot that is only read (reports, research pages, comparisons): removed and
// unknown keys, malformed advanced sections and enum/range violations come back as warnings instead of errors.
// Structure the reader cannot work without (policies, budgets, YAML shape) still fails. Anything that runs or
// re-runs a configuration must use the strict Spec.
func (r *Raw) SpecLenient() (*Spec, []string, *errs.Error) {
	r.lenient = true
	spec, err := r.Spec()
	if err != nil {
		return nil, nil, err
	}
	return spec, spec.Warnings(), nil
}

// ParseStored parses one stored snapshot document leniently (see Raw.SpecLenient).
//
// Stored snapshots hold resolved values, so a host passes EnvDisabled() (a leftover reference then comes back
// as a warning) unless the snapshot is known to carry references it wants resolved.
func ParseStored(data []byte, path string, env EnvPolicy) (*Spec, []string, *errs.Error) {
	raws, names := [][]byte{data}, []string{path}
	raw, err := parseRawLayers(raws, names, nil, true, env)
	if err != nil {
		return nil, nil, err
	}
	raw.parseOnly = true
	return raw.SpecLenient()
}

// LoadStored loads the configuration files a stored task or report kept, leniently (see Raw.SpecLenient).
func LoadStored(args *LoadOptions) (*Spec, []string, *errs.Error) {
	raw, err := loadRaw(args, false, true)
	if err != nil {
		return nil, nil, err
	}
	return raw.SpecLenient()
}

// LogStoredWarnings logs what a lenient parse of a stored snapshot tolerated, for readers with no response field
// to carry it.
func LogStoredWarnings(source string, warnings []string) {
	for _, item := range warnings {
		log.Warn("stored configuration", zap.String("source", source), zap.String("warning", item))
	}
}
