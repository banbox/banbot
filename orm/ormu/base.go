package ormu

import (
	"context"
	_ "embed"

	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banexg/errs"
)

// DBName is the name of the publication database (banpub.db is its file): task records and the mutable
// relational data shared by the tools.
const DBName = "banpub"

//go:embed sql/ui_schema.sql
var uiSchema string

// pubSource is the schema of the publication database; writers reapply it so upgrades add new tables.
func pubSource() *sqlitex.Source {
	return &sqlitex.Source{Name: DBName, Schema: uiSchema, Probe: "task", Reapply: true}
}

// OpenAt opens the banpub SQLite file at path through reg.
func OpenAt(ctx context.Context, reg *sqlitex.Registry, path string, write bool, timeoutMs int64) (*sqlitex.TrackedDB, *errs.Error) {
	return reg.Open(ctx, pubSource(), path, write, timeoutMs)
}

// ConnAt opens the banpub SQLite file at path for writing through reg.
func ConnAt(ctx context.Context, reg *sqlitex.Registry, path string) (*Queries, *sqlitex.TrackedDB, *errs.Error) {
	db, err := OpenAt(ctx, reg, path, true, 10000)
	if err != nil {
		return nil, nil, err
	}
	return New(db), db, nil
}

const (
	BtStatusInit = iota + 1
	BtStatusRunning
	BtStatusDone
	BtStatusFail
)
