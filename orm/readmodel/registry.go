package readmodel

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
)

// ExportRegistrySIDs exports the (scope, symbol) -> sid mapping of the shared PostgreSQL SID registry
// (database.sid_registry_url), which is the cross-process authority of QuestDB deployments. The connection is
// read-only and the registry URL never appears in the result or in an error.
func ExportRegistrySIDs(ctx context.Context, registryURL string) (*SIDMapping, error) {
	cfg, err := pgx.ParseConfig(storage.NormalizeDatabaseURL(registryURL))
	if err != nil {
		return nil, fmt.Errorf("the SID registry URL is invalid")
	}
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = map[string]string{}
	}
	cfg.RuntimeParams["default_transaction_read_only"] = "on"
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("could not connect to the SID registry")
	}
	defer conn.Close(context.WithoutCancel(ctx))
	rows, err := conn.Query(ctx, `SELECT scope, symbol, sid FROM public.instrument_sid_registry ORDER BY scope, symbol`)
	if err != nil {
		return nil, fmt.Errorf("could not read the SID registry")
	}
	defer rows.Close()
	out := &SIDMapping{SchemaVersion: SchemaVersion, Source: SIDSourceRegistry, Items: []SIDEntry{}}
	for rows.Next() {
		var e SIDEntry
		if err := rows.Scan(&e.Scope, &e.Symbol, &e.Sid); err != nil {
			return nil, fmt.Errorf("could not read the SID registry")
		}
		out.Items = append(out.Items, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("could not read the SID registry")
	}
	sortSIDs(out.Items)
	out.Count = len(out.Items)
	return out, nil
}
