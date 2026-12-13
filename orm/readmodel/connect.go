package readmodel

import (
	"context"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/storage"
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

// Connect opens the database through a read-only storage.Storage (storage.ReadOnly) and returns the reader and the
// function that closes it. Storage owns the URL and db_type handling, the QuestDB exec mode and bool codec and the
// TimescaleDB default_transaction_read_only session setting; a write through Reader.Queries() fails with
// orm.ErrReadOnly. It never starts a runtime, auto-starts QuestDB, runs a migration or touches an exchange.
func Connect(ctx context.Context, opts ConnectOptions) (*Reader, func(), error) {
	if strings.TrimSpace(opts.URL) == "" {
		return nil, nil, &ConnectError{"invalid_config", "A database URL is required in the configuration."}
	}
	st, err := storage.OpenStorage(ctx, &config.DatabaseConfig{Url: opts.URL, DbType: opts.DBType}, opts.DataDir, storage.ReadOnly())
	if err != nil {
		if err.Code == core.ErrBadConfig {
			return nil, nil, &ConnectError{"invalid_config", "The configured database URL or db_type is invalid."}
		}
		return nil, nil, &ConnectError{"database_unavailable", "Could not connect to the configured database."}
	}
	return On(st.NewQueries(st.Pool())), st.Close, nil
}
