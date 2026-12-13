package entry

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
	"github.com/spf13/cobra"
)

func newQuerySymbolsCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "symbols", Short: "list persisted instruments by SID", Args: cobra.NoArgs}
	var args config.CmdArgs
	var exchange, kind, match string
	var after int32
	var limit int
	bindQueryConfig(&args, cmd.Flags())
	cmd.Flags().StringVar(&exchange, "exchange", "", "exchange identifier")
	cmd.Flags().StringVar(&kind, "kind", "", "filter by contract form: spot, perp, future or option")
	cmd.Flags().StringVar(&match, "symbol", "", "filter by case-insensitive symbol substring")
	cmd.Flags().Int32Var(&after, "after-id", 0, "return SIDs greater than this cursor")
	cmd.Flags().IntVar(&limit, "limit", 100, "maximum rows (1 to 500)")
	addJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if strings.TrimSpace(exchange) == "" || after < 0 || limit < 1 || limit > 500 {
			return nil, &queryError{"invalid_arguments", "Specify --exchange, a non-negative cursor and a limit from 1 to 500."}
		}
		return queryMarket(cmd.Context(), &args, func(ctx context.Context, q *storage.Queries) (any, error) {
			rows, err := catalog.On(q).ListInstruments(ctx, exchange)
			if err != nil {
				return nil, err
			}
			items := make([]*orm.Instrument, 0, min(limit, len(rows)))
			matchText := strings.ToLower(match)
			var next int32
			for _, row := range rows {
				if row.ID <= after || (kind != "" && row.Kind != kind) ||
					!strings.Contains(strings.ToLower(row.Symbol), matchText) {
					continue
				}
				if len(items) == limit {
					next = items[len(items)-1].ID
					break
				}
				items = append(items, row)
			}
			return map[string]any{"items": items, "next_after_id": next}, nil
		})
	})
	return cmd
}

func newQueryRangesCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "ranges", Short: "read persisted coverage metadata for a SID", Args: cobra.NoArgs}
	var args config.CmdArgs
	var sid int32
	var offset, limit int
	bindQueryConfig(&args, cmd.Flags())
	cmd.Flags().Int32Var(&sid, "sid", 0, "instrument ID from tool symbols")
	cmd.Flags().IntVar(&offset, "offset", 0, "number of segments to skip")
	cmd.Flags().IntVar(&limit, "limit", 100, "maximum segments (1 to 500)")
	addJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if sid <= 0 || offset < 0 || limit < 1 || limit > 500 {
			return nil, &queryError{"invalid_arguments", "Specify a positive --sid, a non-negative offset and a limit from 1 to 500."}
		}
		return queryMarket(cmd.Context(), &args, func(ctx context.Context, q *storage.Queries) (any, error) {
			rows, err := series.On(q).ListSRangesBySid(ctx, sid)
			if err != nil {
				return nil, err
			}
			start := min(offset, len(rows))
			end := start + min(limit, len(rows)-start)
			items := append([]*orm.SRange{}, rows[start:end]...)
			return map[string]any{"items": items, "total": len(rows)}, nil
		})
	})
	return cmd
}

func queryMarket(ctx context.Context, args *config.CmdArgs, read func(context.Context, *storage.Queries) (any, error)) (any, error) {
	dataDir := config.ResolveDataDir(args.DataDir)
	paths, pathErr := marketConfigPaths(args, dataDir)
	if pathErr != nil {
		return nil, pathErr
	}
	spec, err := config.LoadUnifiedConfigs(paths, false)
	if err != nil {
		return nil, &queryError{"invalid_config", "Could not load configuration. Check the config sources and values."}
	}
	db := spec.Root.Database
	if db == nil || strings.TrimSpace(db.Url) == "" {
		return nil, &queryError{"invalid_config", "A database URL is required in the configuration."}
	}
	dsn := strings.ReplaceAll(db.Url, "@[127.0.0.1]", "@127.0.0.1")
	cfg, parseErr := pgx.ParseConfig(dsn)
	if parseErr != nil {
		return nil, &queryError{"invalid_config", "The configured database URL is invalid."}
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
			return nil, &queryError{"invalid_config", "Set database.db_type when using a non-standard database port."}
		}
	default:
		return nil, &queryError{"invalid_config", "Unsupported database.db_type."}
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
		return nil, &queryError{"database_unavailable", "Could not connect to the configured database."}
	}
	defer conn.Close(context.WithoutCancel(ctx))
	identity := storage.CanonicalStorageIdentityForType("", db.Url, dataDir, db.DbType)
	result, readErr := read(ctx, storage.NewWithStorage(conn, storage.NewStorage(nil, quest, identity)))
	if readErr != nil {
		return nil, &queryError{"database_read_failed", "Could not read the database metadata."}
	}
	return result, nil
}

func marketConfigPaths(args *config.CmdArgs, dir string) ([]string, error) {
	var paths []string
	invalidDir := &queryError{"invalid_config", "Specify --datadir or BanDataDir for data-directory configuration files."}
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
				return nil, &queryError{"invalid_config", "A data-directory config path must stay inside the data directory."}
			}
			path = filepath.Join(dir, relative)
		}
		paths = append(paths, path)
	}
	return paths, nil
}
