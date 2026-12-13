package readmodel

import (
	"context"
	"strings"

	"github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
)

// ConnectOptions name the database of a read-only session. URL is the database.url of the configuration and
// DBType its db_type ("" = infer from the port: 8812 is QuestDB, 5432 is TimescaleDB).
type ConnectOptions struct {
	URL     string
	DBType  string
	DataDir string
}

// ConnectError is a failed Connect. Code is stable: invalid_config or database_unavailable. Message is safe to
// show and never contains the database URL.
type ConnectError struct {
	Code    string
	Message string
}

func (e *ConnectError) Error() string { return e.Message }

// Connect opens one direct, read-only connection and returns the reader and its close function. It never starts
// a runtime, auto-starts QuestDB, runs a migration or touches an exchange. On TimescaleDB the session is set to
// default_transaction_read_only, so even a bug cannot write through it.
func Connect(ctx context.Context, opts ConnectOptions) (*Reader, func(), error) {
	url := strings.ReplaceAll(strings.TrimSpace(opts.URL), "@[127.0.0.1]", "@127.0.0.1")
	if url == "" {
		return nil, nil, &ConnectError{"invalid_config", "A database URL is required in the configuration."}
	}
	cfg, err := pgx.ParseConfig(url)
	if err != nil {
		return nil, nil, &ConnectError{"invalid_config", "The configured database URL is invalid."}
	}
	var quest bool
	switch strings.ToLower(strings.TrimSpace(opts.DBType)) {
	case "questdb", "quest":
		quest = true
	case "postgres", "postgresql", "timescale", "timescaledb", "postgresql+timescale":
	case "":
		switch cfg.Port {
		case 8812:
			quest = true
		case 5432:
		default:
			return nil, nil, &ConnectError{"invalid_config", "Set database.db_type when using a non-standard database port."}
		}
	default:
		return nil, nil, &ConnectError{"invalid_config", "Unsupported database.db_type."}
	}
	if quest {
		cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
		cfg.StatementCacheCapacity = 0
		cfg.DescriptionCacheCapacity = 0
	} else {
		if cfg.RuntimeParams == nil {
			cfg.RuntimeParams = map[string]string{}
		}
		cfg.RuntimeParams["default_transaction_read_only"] = "on"
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, nil, &ConnectError{"database_unavailable", "Could not connect to the configured database."}
	}
	if quest {
		storage.UseQuestBoolCodec(conn)
	}
	identity := storage.CanonicalStorageIdentityForType("", opts.URL, opts.DataDir, opts.DBType)
	q := storage.NewWithStorage(conn, storage.NewStorage(nil, quest, identity))
	return On(q), func() { _ = conn.Close(context.WithoutCancel(ctx)) }, nil
}
