package cmdkit

import (
	"strings"

	"github.com/banbox/banbot/config"
)

// LoadDatabaseConfig resolves the configuration sources and returns the database section with the data
// directory. Errors carry stable codes and never quote values from the inputs.
func LoadDatabaseConfig(args *ConfigSourceFlags) (*config.DatabaseConfig, string, error) {
	dataDir := config.ResolveDataDir(args.DataDir)
	paths, pathErr := marketConfigPaths(args, dataDir)
	if pathErr != nil {
		return nil, "", pathErr
	}
	spec, err := config.ParseSpecFiles(paths, false, config.EnvExpandAll())
	if err != nil {
		return nil, "", Fail("invalid_config", "Could not load configuration. Check the config sources and values.")
	}
	db := spec.View().Database
	if db == nil || strings.TrimSpace(db.Url) == "" {
		return nil, "", Fail("invalid_config", "A database URL is required in the configuration.")
	}
	clone := *db
	return &clone, dataDir, nil
}
