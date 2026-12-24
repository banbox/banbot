package config

import (
	"fmt"
	"maps"
	"net/url"
	"path"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// Layering of a configuration a client submits (an agent over MCP) on the configuration the server itself runs
// with: the workspace files go below, so a client need not know a credential to run a backtest, and never reads one.

// MaskedValue is what the workbench shows instead of a credential.
const MaskedValue = "••••••••"

// DefaultFileNames are the files of a data directory every load reads, in merge order: the base, then the local one.
var DefaultFileNames = []string{"config.yml", "config.local.yml"}

// OrderLayers sorts file names into merge order: config.yml first, config.local.yml last, the others by name
// between them.
func OrderLayers(names []string) []string {
	rank := func(name string) int {
		switch path.Base(strings.TrimLeft(strings.ReplaceAll(name, `\`, "/"), "@$/")) {
		case DefaultFileNames[0]:
			return 0
		case DefaultFileNames[1]:
			return 2
		}
		return 1
	}
	slices.SortFunc(names, func(a, b string) int {
		if d := rank(a) - rank(b); d != 0 {
			return d
		}
		return strings.Compare(a, b)
	})
	return names
}

// MaskedValueError names a submitted key that holds a mask placeholder instead of a value.
type MaskedValueError struct{ Key string }

func (e *MaskedValueError) Error() string {
	return fmt.Sprintf("%s holds a masked placeholder, not a value: remove the key (the server supplies database.url itself; a backtest needs no other credential) or set a real value", e.Key)
}

// databaseLink reports the two keys a submitted configuration may leave to the workspace.
func databaseLink(p []string) bool {
	return len(p) == 2 && p[0] == "database" && (p[1] == "url" || p[1] == "sid_registry_url")
}

var maskTokens = []string{"••••", redactedValue, "[redacted]"}

// CleanSubmitted prepares one submitted document: database.url and database.sid_registry_url that are empty or a
// mask placeholder are removed, so the workspace value applies; a placeholder anywhere else is a *MaskedValueError.
// declared are the top-level keys of the document. An unchanged or unparsable document is returned as it is.
func CleanSubmitted(data []byte) (out []byte, declared map[string]bool, err error) {
	var doc map[string]any
	if yaml.Unmarshal(data, &doc) != nil {
		return data, nil, nil
	}
	changed := false
	var walk func(p []string, value any) error
	walk = func(p []string, value any) error {
		switch item := value.(type) {
		case map[string]any:
			for _, key := range slices.Sorted(maps.Keys(item)) {
				child := append(p[:len(p):len(p)], key)
				text, isText := item[key].(string)
				if databaseLink(child) && (item[key] == nil || isText && (strings.TrimSpace(text) == "" ||
					text == MaskedValue || text == redactedValue || text == "[redacted]")) {
					delete(item, key)
					changed = true
					continue
				}
				if err := walk(child, item[key]); err != nil {
					return err
				}
			}
		case []any:
			for i, child := range item {
				last := ""
				if len(p) > 0 {
					last = p[len(p)-1]
				}
				next := append(p[:max(len(p)-1, 0):max(len(p)-1, 0)], fmt.Sprintf("%s[%d]", last, i))
				if err := walk(next, child); err != nil {
					return err
				}
			}
		case string:
			for _, token := range maskTokens {
				if strings.Contains(item, token) {
					return &MaskedValueError{Key: strings.Join(p, ".")}
				}
			}
		}
		return nil
	}
	if err := walk(nil, doc); err != nil {
		return nil, nil, err
	}
	declared = make(map[string]bool, len(doc))
	for key := range doc {
		declared[key] = true
	}
	if database, ok := doc["database"].(map[string]any); ok {
		_, declared["database.url"] = database["url"]
	}
	if !changed {
		return data, declared, nil
	}
	out, err = yaml.Marshal(doc)
	return out, declared, err
}

// Workspace blocks a submitted run never takes: they hold credentials or recipients and a backtest reads none of
// them, so a client can not redirect them.
var workspaceOmit = [][]string{
	{"mail"}, {"rpc_channels"}, {"api_server"}, {"signal_push"}, {"llm_models"},
	{"accounts", "*", "prod"}, {"accounts", "*", "test"}, {"accounts", "*", "rpc_channels"}, {"accounts", "*", "api_server"},
	{"markets", "*", "options"}, {"venues", "*", "options"},
}

// replacedBy lists, per workspace key, the submitted keys that replace it as a whole: merging them key by key would
// run something neither side wrote.
var replacedBy = map[string][]string{
	"markets": {"markets"}, "accounts": {"accounts"}, "wallet_amounts": {"wallet_amounts"}, "pair_params": {"pair_params"},
	"pairs": {"pairs", "pairlists"}, "pairlists": {"pairs", "pairlists"},
	"stake_amount": {"stake_amount", "stake_pct"}, "stake_pct": {"stake_amount", "stake_pct"},
}

// WorkspaceLayer turns one workspace configuration document into the layer below a submitted one. The only
// credentials it keeps are database.url and database.sid_registry_url; every other one is removed with its key.
// ${VAR} references are resolved under env (they are the operator's own) and the result escaped. databaseOnly keeps
// the database section alone. declared are the submitted top-level keys (CleanSubmitted). secrets are the kept
// credentials, for scrubbing messages. An empty layer is nil.
func WorkspaceLayer(data []byte, env EnvPolicy, databaseOnly bool, declared map[string]bool) (out []byte, secrets []string, err error) {
	var doc map[string]any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, nil, err
	}
	var walk func(p []string, value any) (any, bool)
	walk = func(p []string, value any) (any, bool) {
		switch item := value.(type) {
		case map[string]any:
			res := make(map[string]any, len(item))
			for key, child := range item {
				at := append(p[:len(p):len(p)], key)
				if !databaseLink(at) && (pathIs(at, workspaceOmit) || SecretKey(key) || dsnKey(key)) {
					continue
				}
				if v, ok := walk(at, child); ok {
					res[key] = v
				}
			}
			return res, true
		case []any:
			res := make([]any, 0, len(item))
			for _, child := range item {
				if v, ok := walk(p, child); ok {
					res = append(res, v)
				}
			}
			return res, true
		case string:
			text, problems, _ := expandEnvText(item, env)
			if len(problems) > 0 || text == "" && item != "" {
				return nil, false
			}
			if databaseLink(p) {
				if text == "" {
					return nil, false
				}
				secrets = append(secrets, urlSecrets(text)...)
			} else if embedsCredential(text) {
				return nil, false
			}
			if text != item && !strings.Contains(item, "$${") {
				var typed any
				if yaml.Unmarshal([]byte(text), &typed) == nil {
					switch typed.(type) {
					case bool, int, float64:
						return typed, true
					}
				}
			}
			return EscapeEnvText(text), true
		}
		return value, true
	}
	res, _ := walk(nil, doc)
	layer, _ := res.(map[string]any)
	for key, others := range replacedBy {
		if slices.ContainsFunc(others, func(other string) bool { return declared[other] }) {
			delete(layer, key)
		}
	}
	if database, ok := layer["database"].(map[string]any); ok && declared["database.url"] {
		delete(database, "url")
		delete(database, "sid_registry_url")
	}
	if databaseOnly {
		maps.DeleteFunc(layer, func(key string, _ any) bool { return key != "database" })
	}
	if len(layer) == 0 {
		return nil, secrets, nil
	}
	out, err = yaml.Marshal(layer)
	return out, secrets, err
}

// urlSecrets are a connection URL and its password, the strings a message must not repeat.
func urlSecrets(value string) []string {
	res := []string{value}
	if u, err := url.Parse(value); err == nil && u.User != nil {
		if password, ok := u.User.Password(); ok && len(password) >= 4 {
			res = append(res, password)
		}
	}
	return res
}
