package config

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/go-viper/mapstructure/v2"
	"gopkg.in/yaml.v3"
)

// FieldOrigin records which source supplied the final value of a key: a file, an inline document
// (ConfigData/stdin), the command line, or a default. Env marks a value that came out of ${VAR}
// expansion. Derived and CLI values are distinguished from file values so path bases are never guessed.
type FieldOrigin struct {
	Source string `yaml:"source"`
	Kind   string `yaml:"kind"`
	Env    bool   `yaml:"env,omitempty" json:"Env,omitempty"`
}

// Raw is the parsed configuration before validation: the merged YAML layers as a plain tree, the origin of
// every key and the command-line inputs. It is a first-class value so editors, preflight checks and the loader
// share one parse; Spec() validates, defaults and freezes it.
type Raw struct {
	fields               map[string]any
	origins              map[string]FieldOrigin
	llm                  map[string]any
	args                 LoadOptions
	dataDir, strategyDir string
	parseOnly            bool // ParseRaw: no command line, so no time range is required or resolved
	lenient              bool // stored snapshot: removed and unknown keys become warnings
	warnings             []string
	issues               []Issue  // non-fatal findings of the layers (secret_in_user_config)
	scrub                envScrub // values ${VAR} expansion substituted: never echoed by a message
	envLiteral           bool     // parsed with EnvKeepLiteral: ${VAR} text was kept, the configuration cannot run
}

// LoadRaw reads and merges the configuration sources named by args (default files, --config files, inline
// ConfigData) without validating them as a whole. Layer-level problems (duplicate keys, removed keys, malformed
// advanced sections) are already errors here.
func LoadRaw(args *LoadOptions, showLog bool) (*Raw, *errs.Error) {
	return loadRaw(args, showLog, false)
}

func loadRaw(args *LoadOptions, showLog, lenient bool) (*Raw, *errs.Error) {
	if args == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "command arguments are required")
	}
	input := *args
	input.ExplicitFlags = maps.Clone(args.ExplicitFlags)
	input.Configs = slices.Clone(args.Configs)
	input.Pairs, input.TimeFrames = slices.Clone(args.Pairs), slices.Clone(args.TimeFrames)
	dir := ResolveDataDir(input.DataDir)
	paths, pathErr := configFilePaths(&input, dir)
	if pathErr != nil {
		return nil, pathErr
	}
	var inline [][]byte
	var names []string
	if input.ConfigData != "" {
		inline, names = [][]byte{[]byte(input.ConfigData)}, []string{"ConfigData"}
	}
	var userLevel []bool
	if input.UserLevel {
		// the default files are worker-level; every --config file and the inline document are user-level
		userLevel = make([]bool, len(paths)+len(inline))
		for i := len(paths) - len(input.Configs); i < len(userLevel); i++ {
			userLevel[i] = true
		}
	}
	raw, err := readRaw(paths, inline, names, userLevel, showLog, lenient, input.Env)
	if err != nil {
		return nil, err
	}
	raw.args, raw.dataDir, raw.strategyDir = input, dir, os.Getenv("BanStratDir")
	return raw, nil
}

// ConfigFilePaths lists the YAML files a load with args reads, in merge order: the default config.yml and
// config.local.yml of the data directory that exist, then the --config files.
func ConfigFilePaths(args *LoadOptions) ([]string, *errs.Error) {
	if args == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "command arguments are required")
	}
	return configFilePaths(args, ResolveDataDir(args.DataDir))
}

func configFilePaths(input *LoadOptions, dir string) ([]string, *errs.Error) {
	var paths []string
	if !input.NoDefault {
		if dir == "" {
			return nil, errs.New(core.ErrBadConfig, NewIssue(CodeDataDirRequired, "", "-datadir or env BanDataDir is required"))
		}
		for _, name := range []string{"config.yml", "config.local.yml"} {
			path := filepath.Join(dir, name)
			if _, err := os.Stat(path); err == nil {
				paths = append(paths, path)
			} else if !os.IsNotExist(err) {
				return nil, errs.New(core.ErrBadConfig, err)
			}
		}
	}
	for _, path := range input.Configs {
		if strings.HasPrefix(path, "$") || strings.HasPrefix(path, "@") {
			if dir == "" {
				return nil, errs.NewMsg(core.ErrBadConfig, "DataDir required for %s", path)
			}
			path = filepath.Join(dir, strings.TrimLeft(path, "$@\\/"))
		}
		paths = append(paths, path)
	}
	return paths, nil
}

// ParseRaw parses in-memory YAML documents (paths name them for messages and path resolution). env decides
// what their ${VAR} references may read; a host parsing configuration it did not write passes EnvDisabled()
// or an EnvAllow / EnvLookup policy.
func ParseRaw(raws [][]byte, paths []string, env EnvPolicy) (*Raw, *errs.Error) {
	raw, err := parseRawLayers(raws, paths, nil, false, env)
	if raw != nil {
		raw.parseOnly = true
	}
	return raw, err
}

// readRaw reads the files (resolving symlinks) and parses them with the inline documents appended.
func readRaw(paths []string, inline [][]byte, inlineNames []string, userLevel []bool, showLog, lenient bool, env EnvPolicy) (*Raw, *errs.Error) {
	raws := make([][]byte, len(paths))
	names := make([]string, len(paths))
	for i, path := range paths {
		resolved, err := normalizedConfigPath(path)
		if err != nil {
			return nil, errs.New(core.ErrBadConfig, err)
		}
		raw, err := os.ReadFile(resolved)
		if err != nil {
			return nil, errs.NewFull(core.ErrIOReadFail, err, "Read %s Fail", path)
		}
		raws[i], names[i] = raw, resolved
		if showLog {
			log.Info("Using " + resolved)
		}
	}
	return parseRawLayers(append(raws, inline...), append(names, inlineNames...), userLevel, lenient, env)
}

// configDocument checks the document shape: one YAML document, a mapping root, no duplicate keys and no
// factor-engine keys at the root.
func configDocument(raw []byte) error {
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	var doc yaml.Node
	if err := decoder.Decode(&doc); err != nil && err != io.EOF {
		return err
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); err != io.EOF {
		if err != nil {
			return err
		}
		return invalidf("configuration must contain one YAML document")
	}
	if len(doc.Content) == 0 || doc.Content[0].Tag == "!!null" {
		return nil
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode {
		return invalidf("configuration root must be a mapping")
	}
	// Node decoding retains syntax; map decoding additionally rejects duplicates.
	var values map[string]any
	if err := root.Decode(&values); err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(values)) {
		if key == "execution" {
			continue
		}
		switch strings.ToLower(strings.ReplaceAll(key, "_", "")) {
		case "artifactpath", "definition", "expressions", "computationcontext", "execution",
			"mode", "chunks", "maxrecords", "maxpending", "decisioninterval", "decisiondelayms",
			"latencyms", "expiryms", "labelwaitms", "snapshot", "factor", "combo", "manifest",
			"strategyid", "accountid", "initialnav", "accountinitialnav", "prices", "fundingsource":
			return NewIssue(CodeUnknownKey, key, "%s is not a configuration key at the root; factor settings belong in run_policy[] or execution", key)
		}
	}
	if version := nodeValue(root, "config_version"); version != nil {
		if version.Kind != yaml.ScalarNode || version.Tag != "!!int" || (version.Value != "1" && version.Value != "2") {
			return invalidf("config_version must be the integer 1 or 2")
		}
	} else if _, exists := values["config_version"]; exists {
		return invalidf("config_version must be an explicit root scalar, not a YAML merge")
	}
	return nil
}

func nodeValue(mapping *yaml.Node, key string) *yaml.Node {
	if mapping == nil {
		return nil
	}
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			return mapping.Content[i+1]
		}
	}
	return nil
}

// configVersionIsV2 reports whether the document marks itself config_version: 2, which makes every
// run_policy entry carry an engine.
func configVersionIsV2(raw []byte) bool {
	var doc yaml.Node
	if yaml.Unmarshal(raw, &doc) != nil || len(doc.Content) == 0 {
		return false
	}
	version := nodeValue(doc.Content[0], "config_version")
	return version != nil && version.Value == "2"
}

// userLevel[i] marks layer i as a user-level file, which must not carry literal credentials.
func parseRawLayers(raws [][]byte, paths []string, userLevel []bool, lenient bool, env EnvPolicy) (res *Raw, rerr *errs.Error) {
	var scrub envScrub
	defer func() {
		if rerr != nil {
			rerr = scrub.err(rerr)
		}
	}()
	var warnings []string
	var issues []Issue
	var pendingEnv []pendingEnvIssue
	merged := make(map[string]any)
	llmMerged := make(map[string]any)
	origins := make(map[string]FieldOrigin)
	declaredAccounts, aliasedAccounts := make(map[string]bool), make(map[string]bool)
	for i, raw := range raws {
		if strings.EqualFold(filepath.Ext(paths[i]), ".json") {
			return nil, errs.New(core.ErrBadConfig, NewIssue(CodeConfigNotYAML, "", "%s: configuration must use YAML", filepath.Base(paths[i])))
		}
		if err := configDocument(raw); err != nil {
			if len(IssuesOf(err)) > 0 {
				return nil, errs.New(core.ErrBadConfig, layerIssue(err, paths[i]))
			}
			return nil, errs.New(core.ErrBadConfig, yamlIssue(err, paths[i]))
		}
		layer, envPaths, envValues, envIssues, err := expandLayerEnv(raw, env)
		scrub.add(envValues, envPaths)
		if err != nil {
			return nil, errs.New(core.ErrBadConfig, yamlIssue(err, paths[i]))
		}
		for _, issue := range envIssues {
			if lenient || (env.tolerateMissing && issue.Code == CodeEnvVarMissing) {
				warnings = append(warnings, paths[i]+": "+issue.Message)
			} else {
				pendingEnv = append(pendingEnv, pendingEnvIssue{issue: issue, source: paths[i]})
			}
		}
		colls.DeepCopyMap(llmMerged, extractLLMSection(layer))
		if i < len(userLevel) && userLevel[i] {
			issues = append(issues, userLevelSecrets(layer, envPaths, paths[i])...)
		}
		if accounts, ok := layer["accounts"].(map[string]any); ok {
			for name := range accounts {
				declaredAccounts[name] = true
			}
		}
		if lenient {
			sanitizeStoredLayer(layer, paths[i], &warnings)
		}
		dropIgnoredKeys(layer, paths[i], &warnings)
		aliases, err := normalizeConfigLayer(layer, configVersionIsV2(raw))
		if err != nil {
			return nil, errs.New(core.ErrBadConfig, layerIssue(err, paths[i]))
		}
		for _, name := range aliases {
			aliasedAccounts[name] = true
		}
		if err := validateLayerSections(layer); err != nil {
			if !lenient {
				return nil, errs.New(core.ErrBadConfig, layerIssue(err, paths[i]))
			}
			warnings = append(warnings, paths[i]+": "+err.Error())
		}
		recordLayerOrigins(origins, merged, layer, paths[i], envPaths)
		mergeConfigLayer(merged, layer)
	}
	if err := fatalEnvIssues(pendingEnv, origins); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	for _, name := range slices.Sorted(maps.Keys(aliasedAccounts)) {
		if !declaredAccounts[name] {
			return nil, errs.New(core.ErrBadConfig, NewIssue(CodeAccountUnknown, "execution.accounts."+name, "execution.accounts.%s refers to an unknown account", name))
		}
	}
	return &Raw{fields: cloneStringMap(merged), origins: origins, llm: llmMerged, lenient: lenient, warnings: scrub.texts(warnings), issues: issues, scrub: scrub, envLiteral: env.mode == envKeep}, nil
}

func joinPath(parent, key string) string {
	if parent == "" {
		return key
	}
	return parent + "." + key
}

func mergeConfigLayer(merged, layer map[string]any) {
	if _, ok := layer["timerange"]; ok {
		delete(merged, "time_start")
		delete(merged, "time_end")
	} else if _, start := layer["time_start"]; start {
		delete(merged, "timerange")
	} else if _, end := layer["time_end"]; end {
		delete(merged, "timerange")
	}
	for key := range noExtends {
		if _, ok := layer[key]; ok {
			delete(merged, key)
		}
	}
	colls.DeepCopyMap(merged, layer)
}

// validateLayerSections checks the sections whose shape is not a Go struct (data, execution, account factor
// overrides and run_policy engine fields) against the advanced schema.
func validateLayerSections(layer map[string]any) error {
	for _, key := range []string{"data", "execution"} {
		if value, exists := layer[key]; exists && value != nil {
			fields, ok := value.(map[string]any)
			if !ok {
				return fmt.Errorf("%s must be a mapping", key)
			}
			if err := validateAdvanced(key, fields); err != nil {
				return err
			}
		}
	}
	if accounts, ok := layer["accounts"].(map[string]any); ok {
		for _, name := range slices.Sorted(maps.Keys(accounts)) {
			fields, _ := accounts[name].(map[string]any)
			overrides := make(map[string]any)
			for _, key := range accountExecutionKeys {
				if value, exists := fields[key]; exists {
					overrides[key] = value
				}
			}
			if err := validateAdvanced("accounts."+name, overrides); err != nil {
				return err
			}
		}
	}
	value := layer["run_policy"]
	if value == nil {
		return nil
	}
	policies, ok := value.([]any)
	if !ok {
		return fmt.Errorf("run_policy must be a list or null")
	}
	for i, value := range policies {
		policy, ok := value.(map[string]any)
		if !ok {
			return fmt.Errorf("run_policy[%d] must be a mapping", i)
		}
		if err := checkPolicyEngine(i, policy); err != nil {
			return err
		}
		if !hasPolicyEngine(policy) {
			continue
		}
		for _, key := range []string{"engine", "id", "account"} {
			if value, exists := policy[key]; exists {
				text, ok := value.(string)
				if !ok || strings.TrimSpace(text) == "" {
					return fmt.Errorf("run_policy[%d].%s must be a nonempty string", i, key)
				}
			}
		}
		if value, exists := policy["capital_weight"]; exists {
			switch value.(type) {
			case int, uint64, float64:
			default:
				return fmt.Errorf("run_policy[%d].capital_weight must be a number", i)
			}
		}
		if value, exists := policy["factor"]; exists {
			fields, ok := value.(map[string]any)
			if !ok {
				return fmt.Errorf("run_policy[%d].factor must be a mapping", i)
			}
			if err := validateAdvanced(fmt.Sprintf("run_policy[%d].factor", i), fields); err != nil {
				return err
			}
			return fmt.Errorf("run_policy[%d]: factor overrides require engine: factor", i)
		}
		if err := validateAdvanced(fmt.Sprintf("run_policy[%d]", i), factorFields(policy)); err != nil {
			return err
		}
	}
	return nil
}

// recordLayerOrigins notes, for every key of layer, the source that supplied it. A replaced scalar or list
// drops the origins below it; noExtends sections and the timerange/time_start pair replace as a block.
func recordLayerOrigins(origins map[string]FieldOrigin, merged, layer map[string]any, source string, envPaths map[string]bool) {
	deleteField := func(key string) {
		for field := range origins {
			if field == key || strings.HasPrefix(field, key+".") || strings.HasPrefix(field, key+"[") {
				delete(origins, field)
			}
		}
	}
	if _, ok := layer["timerange"]; ok {
		deleteField("time_start")
		deleteField("time_end")
	}
	if _, ok := layer["time_start"]; ok {
		deleteField("timerange")
	}
	if _, ok := layer["time_end"]; ok {
		deleteField("timerange")
	}
	kind := "file"
	if source == "ConfigData" || source == "stdin" {
		kind = "inline"
	}
	var walk func(string, any, any)
	walk = func(path string, value, previous any) {
		currentMap, isMap := value.(map[string]any)
		previousMap, wasMap := previous.(map[string]any)
		if !isMap || !wasMap {
			deleteField(path)
		}
		origins[path] = FieldOrigin{Source: source, Kind: kind, Env: envPaths[path]}
		if isMap {
			for key, child := range currentMap {
				walk(path+"."+key, child, previousMap[key])
			}
		}
		if list, ok := value.([]any); ok {
			for i, child := range list {
				walk(fmt.Sprintf("%s[%d]", path, i), child, nil)
			}
		}
	}
	for key, value := range layer {
		previous := merged[key]
		if noExtends[key] {
			deleteField(key)
			previous = nil
		}
		walk(key, value, previous)
	}
}

// ignoredKeys are keys of earlier configuration templates that nothing reads any more. A layer that still carries
// one loads (the old templates stay valid) and gets a warning; the key is dropped before the strict key check,
// and `tool config-upgrade` removes it from the file (UpgradeRemovedKeys).
var ignoredKeys = map[string]string{
	"database.retention": "nothing reads it: the database keeps all data",
}

func dropIgnoredKeys(layer map[string]any, source string, warnings *[]string) {
	for _, path := range slices.Sorted(maps.Keys(ignoredKeys)) {
		section, key, _ := strings.Cut(path, ".")
		fields, ok := layer[section].(map[string]any)
		if !ok {
			continue
		}
		if _, exists := fields[key]; exists {
			delete(fields, key)
			*warnings = append(*warnings, fmt.Sprintf("%s: %s is ignored: %s", source, path, ignoredKeys[path]))
		}
	}
}

// decode binds the merged tree to a Config: it splits the account execution keys off the accounts, rejects
// keys no struct declares, and builds the policy list.
func (r *Raw) decode() (*Config, *errs.Error) {
	root := cloneStringMap(r.fields)
	delete(root, "config_version")
	for key := range root {
		if strings.HasPrefix(key, ExtensionPrefix) {
			delete(root, key) // extension keys only hold YAML anchors and notes
		}
	}
	cfg := &Config{AccountExecution: make(map[string]map[string]any)}
	if !r.scrub.empty() {
		scrub := r.scrub
		cfg.scrub = &scrub
	}
	if accounts, ok := root["accounts"].(map[string]any); ok {
		for name, raw := range accounts {
			fields, _ := raw.(map[string]any)
			overrides := make(map[string]any)
			for _, key := range accountExecutionKeys {
				if value, exists := fields[key]; exists {
					overrides[key] = value
					delete(fields, key)
				}
			}
			if len(overrides) > 0 {
				cfg.AccountExecution[name] = overrides
			}
		}
	}
	where := func(path string) string {
		for path != "" {
			if origin, ok := r.origins[path]; ok {
				return origin.Source
			}
			cut := strings.LastIndexAny(path, ".[")
			if cut < 0 {
				break
			}
			path = path[:cut]
		}
		return ""
	}
	var unknown []Issue
	collectUnknownKeys(reflect.TypeFor[Config](), root, "", where, &unknown)
	if r.lenient {
		for _, issue := range unknown {
			r.warnings = append(r.warnings, issue.Message)
		}
	} else if len(unknown) > 0 {
		return nil, errs.New(core.ErrBadConfig, &IssueList{Issues: unknown})
	}
	delete(root, "run_policy")
	if err := decodeInto(root, cfg); err != nil {
		return nil, errs.New(core.ErrBadConfig, decodeIssues(err))
	}
	if policies, ok := r.fields["run_policy"].([]any); ok {
		cfg.Policies = make([]*RunPolicyConfig, 0, len(policies))
		for _, value := range policies {
			policy, err := decodePolicy(value.(map[string]any))
			if err != nil {
				return nil, errs.New(core.ErrBadConfig, decodeIssues(err))
			}
			cfg.Policies = append(cfg.Policies, policy)
		}
	}
	if err := applyLLMConfig(r.llm, cfg); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	if err := ResolveLLMModels(cfg.LLMModels); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	return cfg, nil
}

func decodeInto(fields map[string]any, target any) error {
	return mapstructure.Decode(fields, target)
}

// pendingEnvIssue is an env_var_* problem of one layer, judged once all layers are merged.
type pendingEnvIssue struct {
	issue  Issue
	source string
}

// fatalEnvIssues keeps the problems whose field is still supplied by the layer that has them; a field a later
// layer overrides never uses the unresolved reference.
func fatalEnvIssues(pending []pendingEnvIssue, origins map[string]FieldOrigin) error {
	var kept []Issue
	for _, p := range pending {
		if origin, ok := origins[p.issue.Field]; ok && origin.Source == p.source {
			issue := p.issue
			if len(pending) > 1 {
				issue.Message = filepath.Base(p.source) + ": " + issue.Message
			}
			kept = append(kept, issue)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return &IssueList{Issues: kept}
}
