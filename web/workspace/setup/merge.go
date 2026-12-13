package setup

import (
	"os"
	"path/filepath"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg/errs"
)

// MergeConfig merges the data directory's config files, the explicit config paths and the optional inline
// YAML text (later wins); skips names top-level keys left out.
func MergeConfig(dataDir string, configPaths []string, inText string, skips ...string) (string, error) {
	if dataDir == "" {
		return "", errs.NewMsg(errs.CodeParamRequired, "-datadir is empty")
	}
	var paths []string
	for _, name := range []string{"config.yml", "config.local.yml"} {
		path := filepath.Join(dataDir, name)
		if _, err := os.Stat(path); err == nil {
			paths = append(paths, path)
		}
	}
	paths = append(paths, configPaths...)
	if inText != "" {
		tmp, err := os.CreateTemp(os.TempDir(), "tmp_cfg")
		if err != nil {
			return "", err
		}
		defer os.Remove(tmp.Name())
		tmp.WriteString(inText)
		paths = append(paths, tmp.Name())
	}
	return config.MergeConfigPaths(paths, skips...)
}
