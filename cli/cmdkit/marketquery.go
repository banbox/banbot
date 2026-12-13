package cmdkit

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
	"github.com/spf13/pflag"
)

// ConfigSourceFlags are the flags of the read-only query commands: only the configuration sources, never the
// process-level logging or profiling flags.
type ConfigSourceFlags struct {
	DataDir   string
	Configs   []string
	NoDefault bool
}

func (f *ConfigSourceFlags) Bind(fs *pflag.FlagSet) {
	fs.StringVar(&f.DataDir, "datadir", "", "path to the data directory")
	fs.StringArrayVar(&f.Configs, "config", nil, "config path; may be repeated")
	fs.BoolVar(&f.NoDefault, "no-default", false, "ignore config.yml and config.local.yml")
}

// QueryMarket reads the persisted market metadata through a direct database connection, so a query cannot
// trigger runtime bootstrap, QuestDB auto-start, migrations or exchange initialization.
func QueryMarket(ctx context.Context, args *ConfigSourceFlags, read func(context.Context, *storage.Queries) (any, error)) (any, error) {
	dataDir := config.ResolveDataDir(args.DataDir)
	paths, pathErr := marketConfigPaths(args, dataDir)
	if pathErr != nil {
		return nil, pathErr
	}
	spec, err := config.ParseSpecFiles(paths, false)
	if err != nil {
		return nil, Fail("invalid_config", "Could not load configuration. Check the config sources and values.")
	}
	db := spec.View().Database
	if db == nil || strings.TrimSpace(db.Url) == "" {
		return nil, Fail("invalid_config", "A database URL is required in the configuration.")
	}
	dsn := strings.ReplaceAll(db.Url, "@[127.0.0.1]", "@127.0.0.1")
	cfg, parseErr := pgx.ParseConfig(dsn)
	if parseErr != nil {
		return nil, Fail("invalid_config", "The configured database URL is invalid.")
	}
	var quest bool
	switch strings.ToLower(strings.TrimSpace(db.DbType)) {
	case "questdb", "quest":
		quest = true
	case "postgres", "postgresql", "timescale", "timescaledb", "postgresql+timescale":
	case "":
		switch cfg.Port {
		case 8812:
			quest = true
		case 5432:
		default:
			return nil, Fail("invalid_config", "Set database.db_type when using a non-standard database port.")
		}
	default:
		return nil, Fail("invalid_config", "Unsupported database.db_type.")
	}
	if quest {
		cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
		cfg.StatementCacheCapacity = 0
		cfg.DescriptionCacheCapacity = 0
	}
	// Connect directly so these queries cannot trigger runtime bootstrap,
	// QuestDB auto-start, migrations or exchange initialization.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, connErr := pgx.ConnectConfig(ctx, cfg)
	if connErr != nil {
		return nil, Fail("database_unavailable", "Could not connect to the configured database.")
	}
	defer conn.Close(context.WithoutCancel(ctx))
	identity := storage.CanonicalStorageIdentityForType("", db.Url, dataDir, db.DbType)
	result, readErr := read(ctx, storage.NewWithStorage(conn, storage.NewStorage(nil, quest, identity)))
	if readErr != nil {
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
