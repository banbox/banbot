package cmdkit

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/storage"
	"github.com/spf13/pflag"
)

// ConfigSourceFlags are the flags of the read-only query commands: only the configuration sources, never the
// process-level logging or profiling flags.
type ConfigSourceFlags struct {
	DataDir   string
	Configs   []string
	NoDefault bool
	EnvFlag
}

func (f *ConfigSourceFlags) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&f.DataDir, "datadir", "", "path to the data directory")
	fs.StringArrayVar(&f.Configs, "config", nil, "config path; may be repeated")
	fs.BoolVar(&f.NoDefault, "no-default", false, "ignore config.yml and config.local.yml")
	f.EnvFlag.Bind(fs)
}

// QueryMarket reads the persisted market metadata through a direct database connection, so a query cannot
// trigger runtime bootstrap, QuestDB auto-start, migrations or exchange initialization.
func QueryMarket(ctx context.Context, args *ConfigSourceFlags, read func(context.Context, *storage.Queries) (any, error)) (any, error) {
	return QueryCatalog(ctx, args, func(ctx context.Context, reader *readmodel.Reader, _ *config.Config) (any, error) {
		return read(ctx, reader.Queries())
	})
}

// QueryCatalog is QueryMarket for the read model: the callback gets the read-only reader and the loaded
// configuration (markets, database section). A QueryError returned by the callback reaches the caller as it is;
// any other read failure is reported as database_read_failed without its details.
func QueryCatalog(ctx context.Context, args *ConfigSourceFlags, read func(context.Context, *readmodel.Reader, *config.Config) (any, error)) (any, error) {
	dataDir := config.ResolveDataDir(args.DataDir)
	paths, pathErr := marketConfigPaths(args, dataDir)
	if pathErr != nil {
		return nil, pathErr
	}
	spec, err := config.ParseSpecFiles(paths, false, args.Env())
	if err != nil {
		return nil, Fail("invalid_config", "Could not load configuration. Check the config sources and values.")
	}
	cfg := spec.View()
	db := cfg.Database
	if db == nil || strings.TrimSpace(db.Url) == "" {
		return nil, Fail("invalid_config", "A database URL is required in the configuration.")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	reader, closeFn, connErr := readmodel.Connect(ctx, readmodel.ConnectOptions{URL: db.Url, DBType: db.DbType, DataDir: dataDir})
	if connErr != nil {
		var ce *readmodel.ConnectError
		if errors.As(connErr, &ce) {
			return nil, Fail(ce.Code, ce.Message)
		}
		return nil, Fail("database_unavailable", "Could not connect to the configured database.")
	}
	defer closeFn()
	result, readErr := read(ctx, reader, cfg)
	if readErr != nil {
		var qe *QueryError
		if errors.As(readErr, &qe) {
			return nil, qe
		}
		return nil, Fail("database_read_failed", "Could not read the database metadata.")
	}
	return result, nil
}

func marketConfigPaths(args *ConfigSourceFlags, dir string) ([]string, error) {
	var paths []string
	invalidDir := Fail("invalid_config", "Specify --datadir or BanDataDir for data-directory configuration files.")
	if !args.NoDefault {
		if dir == "" {
			return nil, invalidDir
		}
		for _, file := range []string{"config.yml", "config.local.yml"} {
			path := filepath.Join(dir, file)
			_, err := os.Stat(path)
			if !os.IsNotExist(err) {
				paths = append(paths, path)
			}
		}
	}
	for _, path := range args.Configs {
		if strings.HasPrefix(path, "$") || strings.HasPrefix(path, "@") {
			if dir == "" {
				return nil, invalidDir
			}
			relative := strings.TrimLeft(path, "$@\\/")
			if !filepath.IsLocal(relative) {
				return nil, Fail("invalid_config", "A data-directory config path must stay inside the data directory.")
			}
			path = filepath.Join(dir, relative)
		}
		paths = append(paths, path)
	}
	return paths, nil
}
