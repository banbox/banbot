package research

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"maps"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/setup"
	"gopkg.in/yaml.v3"
)

// Redaction prefixes the placeholder of a credential removed from an optimization draft.
const Redaction = "<redacted:"

const (
	backtestMarker = "<backtest-secret:"
	draftTTL       = time.Hour
	draftLimit     = 64
	draftBytes     = 1 << 20
	configPath     = "@config.yml"
)

// Secret is a credential node removed from a draft, with the YAML location it must return to.
type Secret struct {
	path  string
	value yaml.Node
}

// Evidence keeps the non-sensitive string entries of a provenance map.
func Evidence(input any) map[string]string {
	out := make(map[string]string)
	add := func(key, value string) {
		node := yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}
		if value != "" && !sensitiveField(&node, "", key) {
			out[key] = value
		}
	}
	switch fields := input.(type) {
	case map[string]any:
		for key, value := range fields {
			if value, ok := value.(string); ok {
				add(key, value)
			}
		}
	case map[string]string:
		for key, value := range fields {
			add(key, value)
		}
	}
	return out
}

// RedactOptimize replaces the credentials of a draft by stable placeholders.
func RedactOptimize(raw []byte) ([]byte, map[string]Secret, error) {
	return redact(raw, Redaction, sensitiveField)
}

func redact(raw []byte, prefix string, sensitive func(*yaml.Node, string, string) bool) ([]byte, map[string]Secret, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, nil, err
	}
	secrets := make(map[string]Secret)
	err := walk(&doc, "", "", func(node *yaml.Node, path, key string) (bool, error) {
		config.RedactComments(node)
		if !sensitive(node, path, key) {
			return false, nil
		}
		digest := sha256.Sum256([]byte(path))
		marker := fmt.Sprintf("%s%x>", prefix, digest[:8])
		secrets[marker] = Secret{path, *node}
		*node = yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: marker}
		return true, nil
	})
	if err != nil {
		return nil, nil, err
	}
	draft, err := yaml.Marshal(&doc)
	return draft, secrets, err
}

func sensitiveField(node *yaml.Node, path, key string) bool {
	if node.Tag == "!!null" {
		return false
	}
	lower := strings.ToLower(key)
	if strings.Contains(lower, "secret") || strings.Contains(lower, "password") ||
		strings.Contains(lower, "passphrase") || strings.Contains(lower, "token") {
		return true
	}
	switch strings.ReplaceAll(strings.ReplaceAll(lower, "_", ""), "-", "") {
	case "pwd", "pwdhash", "apikey", "privatekey", "accesskey", "authorization", "sidregistryurl":
		return true
	}
	if path == `["mail"]` || path == `["database"]["url"]` ||
		(strings.Contains(path, `["rpc_channels"]`) && (lower == "url" || lower == "webhook")) {
		return true
	}
	if node.Kind == yaml.ScalarNode && config.SecretScalar(pathKeys(path), node.Value) {
		return true
	}
	if node.Kind != yaml.ScalarNode || node.Tag != "!!str" {
		return false
	}
	endpoint, err := url.Parse(node.Value)
	return err == nil && endpoint.Host != "" &&
		(endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "")
}

// pathKeys lists the mapping keys of a walk path ("[\"a\"][0][\"b\"]"), sequence positions omitted.
func pathKeys(path string) []string {
	var keys []string
	for _, match := range walkKey.FindAllString(path, -1) {
		if key, err := strconv.Unquote(match); err == nil {
			keys = append(keys, key)
		}
	}
	return keys
}

var walkKey = regexp.MustCompile(`"(?:[^"\\]|\\.)*"`)

func walk(node *yaml.Node, path, key string, visit func(*yaml.Node, string, string) (bool, error)) error {
	stop, err := visit(node, path, key)
	if stop || err != nil {
		return err
	}
	switch node.Kind {
	case yaml.DocumentNode:
		return walk(node.Content[0], path, key, visit)
	case yaml.MappingNode:
		for i := 0; i < len(node.Content); i += 2 {
			childKey := node.Content[i].Value
			if err := walk(node.Content[i+1], path+"["+strconv.Quote(childKey)+"]", childKey, visit); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		for i, child := range node.Content {
			if err := walk(child, path+"["+strconv.Itoa(i)+"]", "", visit); err != nil {
				return err
			}
		}
	}
	return nil
}

// restore swaps the placeholders of one inline @config.yml back to their credentials. lookup maps a
// placeholder value to its secret (the second result is false when unknown); scalar nodes prefixed with
// prefix are the placeholders. It reports whether anything was restored.
func restore(configs map[string]string, paths []string, prefix, subject string,
	lookup func(placeholder string) (map[string]Secret, error),
) (bool, error) {
	if len(configs) != 1 || configs[configPath] == "" || (len(paths) != 0 && !slices.Equal(paths, []string{configPath})) {
		return false, fail.New(400, "a "+subject+" requires one inline config")
	}
	invalid := fail.New(400, "invalid "+subject+" YAML")
	// Resolve aliases and merges before matching markers to source locations.
	var fields map[string]any
	if err := yaml.Unmarshal([]byte(configs[configPath]), &fields); err != nil || len(fields) == 0 {
		return false, invalid
	}
	var doc yaml.Node
	if err := doc.Encode(fields); err != nil {
		return false, invalid
	}
	var secrets map[string]Secret
	var found bool
	err := walk(&doc, "", "", func(node *yaml.Node, location, _ string) (bool, error) {
		if node.Kind != yaml.ScalarNode || !strings.HasPrefix(node.Value, prefix) {
			return false, nil
		}
		if !found {
			found = true
			var err error
			if secrets, err = lookup(node.Value); err != nil {
				return false, err
			}
		}
		secret, ok := secrets[node.Value]
		if !ok || secret.path != location {
			return false, fail.New(400, "a credential placeholder has an invalid location")
		}
		*node = secret.value
		return true, nil
	})
	if err != nil || !found {
		return false, err
	}
	restored, err := yaml.Marshal(&doc)
	if err != nil {
		return false, invalid
	}
	configs[configPath] = string(restored)
	return true, nil
}

// RestoreOptimize puts the credentials of the source backtest draft back into the single inline config of
// an optimization request.
func RestoreOptimize(configs map[string]string, paths []string, source []byte) error {
	if len(configs) != 1 || configs[configPath] == "" || (len(paths) != 0 && !slices.Equal(paths, []string{configPath})) {
		return fail.New(400, "an optimization draft requires a source backtest and one inline config")
	}
	_, secrets, err := RedactOptimize(source)
	if err != nil {
		return fail.New(422, "saved backtest configuration is invalid")
	}
	_, err = restore(configs, paths, Redaction, "optimization draft", func(string) (map[string]Secret, error) { return secrets, nil })
	return err
}

// DraftSecrets keeps the credentials removed from data and trial drafts for a short time so the
// edited draft can be submitted without them passing through the browser.
type DraftSecrets struct {
	mu      sync.Mutex
	entries map[string]draftEntry
}

type draftEntry struct {
	expires time.Time
	secrets map[string]Secret
}

// Redact replaces the credentials of a draft by placeholders bound to a fresh cache entry. The second
// result fingerprints the public form.
func (c *DraftSecrets) Redact(raw []byte) ([]byte, any, error) {
	prefix := backtestMarker + rand.Text() + ":"
	draft, secrets, err := redact(raw, prefix, func(node *yaml.Node, path, key string) bool {
		return sensitiveField(node, path, key) || (node.Tag != "!!null" && setup.SensitiveKey(key))
	})
	if err != nil {
		return nil, nil, fail.New(422, "invalid backtest draft configuration")
	}
	if len(secrets) == 0 {
		return raw, report.ConfigFingerprint(string(raw)), nil
	}
	if len(raw) > draftBytes {
		return nil, nil, fail.New(413, "backtest draft configuration exceeds 1 MiB")
	}
	c.remember(prefix, secrets, time.Now())
	return draft, report.ConfigFingerprint(strings.ReplaceAll(string(draft), prefix, Redaction)), nil
}

func (c *DraftSecrets) remember(prefix string, secrets map[string]Secret, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[string]draftEntry)
	}
	var oldest string
	for key, entry := range c.entries {
		if !entry.expires.After(now) {
			delete(c.entries, key)
		} else if oldest == "" || entry.expires.Before(c.entries[oldest].expires) {
			oldest = key
		}
	}
	if len(c.entries) >= draftLimit {
		delete(c.entries, oldest)
	}
	c.entries[prefix] = draftEntry{expires: now.Add(draftTTL), secrets: secrets}
}

// Resolve restores the credentials of a draft the cache issued; it reports whether the config held any
// placeholder. Placeholders are accepted only from same-origin callers.
func (c *DraftSecrets) Resolve(sameOrigin bool, configs map[string]string, paths []string) (bool, error) {
	if !slices.ContainsFunc(slices.Collect(maps.Values(configs)), func(raw string) bool { return strings.Contains(raw, backtestMarker) }) {
		return false, nil
	}
	if !sameOrigin {
		return false, fail.New(403, "Forbidden")
	}
	return restore(configs, paths, backtestMarker, "backtest draft", func(placeholder string) (map[string]Secret, error) {
		id, _, _ := strings.Cut(strings.TrimPrefix(placeholder, backtestMarker), ":")
		c.mu.Lock()
		entry := c.entries[backtestMarker+id+":"]
		c.mu.Unlock()
		if !entry.expires.After(time.Now()) {
			return nil, fail.New(400, "backtest draft credentials are unavailable. Reload the draft.")
		}
		return entry.secrets, nil
	})
}

// DraftConfigPaths keeps the workspace configuration files a data draft reads. resolve maps a path to a
// regular-file candidate (the file name inside the data directory); a missing @config.local.yml is skipped.
func DraftConfigPaths(paths []string, resolve func(path string) (string, error)) ([]string, error) {
	var available []string
	for _, path := range paths {
		if path != "@config.yml" && path != "@config.local.yml" {
			return nil, fail.New(400, "unsupported workspace configuration path")
		}
		file, err := resolve(path)
		if err != nil {
			return nil, fail.New(400, "invalid workspace configuration path")
		}
		info, err := os.Lstat(file)
		if os.IsNotExist(err) && path == "@config.local.yml" {
			continue
		}
		if err != nil || !info.Mode().IsRegular() {
			return nil, fail.New(400, "invalid workspace configuration file")
		}
		available = append(available, path)
	}
	if len(available) == 0 {
		return nil, fail.New(400, "a data draft requires configuration inputs")
	}
	return available, nil
}

// DraftSource says which stored run or window a draft was built from.
type DraftSource struct {
	TaskID            int64  `json:"task_id,omitempty"`
	TrialID           string `json:"trial_id,omitempty"`
	SID               int32  `json:"sid,omitempty"`
	Pair              string `json:"pair,omitempty"`
	Timeframe         string `json:"timeframe,omitempty"`
	StartMS           int64  `json:"start_ms"`
	EndMS             int64  `json:"end_ms"`
	DataSource        any    `json:"data_source,omitempty"`
	StrategyVersion   any    `json:"strategy_version,omitempty"`
	ConfigFingerprint any    `json:"config_fingerprint,omitempty"`
	InputFingerprint  any    `json:"input_fingerprint,omitempty"`
}
