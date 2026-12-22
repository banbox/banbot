// Package runcfg prepares the configuration inputs of a Web backtest request: it snapshots them into a
// private temporary directory and checks that a loaded configuration can run a time-series backtest.
package runcfg

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg/errs"
	"gopkg.in/yaml.v3"
)

// Prepare snapshots all configuration inputs of one request into a private temporary directory. The
// editor commonly sends @config.yml, which normally resolves to the shared data directory; writing
// there before parsing would let concurrent requests overwrite one another. configs holds the inline
// texts by path, paths the files to load (inline text wins); expand resolves a $ / @ alias or relative
// path to its source file. The returned paths are absolute and can be passed to config.GetConfig; the
// caller removes dir.
func Prepare(expand func(string) (string, error), configs map[string]string, paths []string) (dir string, resolved []string, err error) {
	dir, err = os.MkdirTemp("", "banbot-web-config-")
	if err != nil {
		return "", nil, err
	}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(dir)
			dir, resolved = "", nil
		}
	}()
	owners := make(map[string]string, len(configs)+len(paths))
	ownerKeys := make(map[string]string, len(configs)+len(paths))
	targets := make(map[string]string, len(configs)+len(paths))
	// put writes data below dir; a path that exists keeps the inline text it was first given.
	put := func(raw string, data []byte, overwrite bool) error {
		rel, err := tempPath(raw)
		if err != nil {
			return err
		}
		key := pathKey(raw)
		if owner := owners[rel]; owner != "" && (owner != raw || ownerKeys[rel] != key) {
			return fmt.Errorf("configuration paths %q and %q resolve to the same temporary file", owner, raw)
		}
		owners[rel], ownerKeys[rel] = raw, key
		target := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
			return err
		}
		if _, statErr := os.Stat(target); !overwrite && !os.IsNotExist(statErr) {
			if statErr != nil {
				return statErr
			}
		} else if err := os.WriteFile(target, data, 0644); err != nil {
			return err
		}
		targets[key] = target
		return nil
	}
	for raw, text := range configs {
		if strings.TrimSpace(text) == "" {
			continue
		}
		if strings.Contains(text, config.SecretMarker) {
			if text, err = restore(expand, raw, text); err != nil {
				return "", nil, err
			}
		}
		data, err := contents(expand, raw, []byte(text))
		if err != nil {
			return "", nil, err
		}
		if err := put(raw, data, true); err != nil {
			return "", nil, err
		}
	}
	resolved = make([]string, 0, len(paths))
	for _, raw := range paths {
		if target := targets[pathKey(raw)]; target != "" {
			resolved = append(resolved, target)
			continue
		}
		source, err := expand(raw)
		if err != nil {
			return "", nil, err
		}
		data, err := os.ReadFile(source)
		if err != nil {
			return "", nil, err
		}
		if data, err = contents(expand, raw, data); err != nil {
			return "", nil, err
		}
		if err := put(raw, data, false); err != nil {
			return "", nil, err
		}
		resolved = append(resolved, targets[pathKey(raw)])
	}
	return dir, resolved, nil
}

// restore puts the credentials the editor was not shown back into an inline configuration.
func restore(expand func(string) (string, error), raw, text string) (string, error) {
	source, err := expand(raw)
	if err != nil {
		return "", err
	}
	current, err := os.ReadFile(source)
	if err != nil {
		return "", config.ErrSecretPlaceholder
	}
	return config.RestoreConfigFile(text, string(current))
}

// tempPath is the relative file name of a configuration path inside the temporary directory.
func tempPath(raw string) (string, error) {
	path := strings.TrimSpace(raw)
	if path == "" {
		return "", fmt.Errorf("configuration path is empty")
	}
	if path[0] == '$' || path[0] == '@' {
		path = strings.TrimLeft(path[1:], "\\/")
	}
	path = filepath.Clean(filepath.FromSlash(path))
	if path == "." || path == ".." || strings.HasPrefix(path, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("configuration path escapes temporary directory: %q", raw)
	}
	if filepath.IsAbs(path) {
		path = filepath.Base(path)
	}
	if path == "" || path == "." {
		return "", fmt.Errorf("configuration path is invalid: %q", raw)
	}
	return path, nil
}

func pathKey(raw string) string {
	path := strings.TrimSpace(raw)
	if path != "" && (path[0] == '$' || path[0] == '@') {
		path = strings.TrimLeft(path[1:], "\\/")
	}
	return filepath.Clean(filepath.FromSlash(path))
}

// contents rewrites the relative advanced paths of a private copy to absolute ones, so the copy keeps
// the file bases of the original. Only the copy is normalized; the user's file and expressions stay intact.
func contents(expand func(string) (string, error), raw string, data []byte) ([]byte, error) {
	var fields map[string]any
	if err := yaml.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	source := raw
	if !filepath.IsAbs(source) {
		var err error
		if source, err = expand(raw); err != nil {
			return nil, err
		}
	}
	changed := false
	var walk func(string, any, bool) error
	walk = func(path string, value any, factorPolicy bool) error {
		switch item := value.(type) {
		case map[string]any:
			for key, child := range item {
				field := key
				if path != "" {
					field = path + "." + key
				}
				text, ok := child.(string)
				if ok && config.IsAdvancedPathField(field) && (!strings.HasPrefix(field, "run_policy[") || factorPolicy) {
					expanded := os.ExpandEnv(text)
					if expanded != "" && expanded != ":memory:" && !filepath.IsAbs(expanded) && !strings.HasPrefix(expanded, "$") && !strings.HasPrefix(expanded, "@") {
						abs, err := filepath.Abs(filepath.Join(filepath.Dir(source), expanded))
						if err != nil {
							return err
						}
						item[key], changed = abs, true
					}
				}
				if err := walk(field, child, factorPolicy); err != nil {
					return err
				}
			}
		case []any:
			for _, child := range item {
				isFactor := factorPolicy
				if path == "run_policy" {
					policy, _ := child.(map[string]any)
					isFactor = policy["engine"] == config.EngineFactor
				}
				if err := walk(path+"[]", child, isFactor); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := walk("", fields, false); err != nil {
		return nil, err
	}
	if !changed {
		return data, nil
	}
	return yaml.Marshal(fields)
}

// ValidateTimeSeries checks the fields a time-series backtest cannot run without.
func ValidateTimeSeries(cfg *config.Config) error {
	missing := func(name string) error { return errs.NewMsg(errs.CodeParamRequired, "%s is required", name) }
	switch {
	case cfg.TimeRange == nil || cfg.TimeRange.StartMS == 0 || cfg.TimeRange.EndMS == 0:
		return missing("time_range")
	case len(cfg.WalletAmounts) == 0:
		return missing("wallet_amounts")
	case cfg.StakeAmount == 0 && cfg.StakePct == 0:
		return missing("stake_amount or stake_pct")
	case len(cfg.Markets) == 0:
		return missing("markets")
	case len(cfg.QuoteCurrencies()) == 0:
		return missing("base_currency or a market quote")
	case cfg.Database == nil || cfg.Database.Url == "":
		return missing("database.url")
	}
	return nil
}
