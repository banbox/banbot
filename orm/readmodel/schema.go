package readmodel

import "context"

// SchemaStatus says which schema version the database is at and which this binary expects, so a reader never has
// to parse the migration scripts.
type SchemaStatus struct {
	SchemaVersion int    `json:"schema_version"`
	Backend       string `json:"backend"`
	// CurrentVersion is the highest applied migration version (0 for a database without migrations).
	CurrentVersion int64 `json:"current_version"`
	// TargetVersion is the newest version the binary migrates a database of this backend to.
	TargetVersion int64 `json:"target_version"`
	// PendingVersions are the versions above CurrentVersion the binary would apply, ascending; [] when none.
	PendingVersions []int64 `json:"pending_versions"`
	// UpToDate is true when no migration is pending: the tables the read model documents have the shape of this binary.
	UpToDate bool `json:"up_to_date"`
}

// SchemaStatus reads the applied version (one row) and compares it with the migration scripts of this binary. It
// writes nothing and counts nothing, so it is cheap enough for a health check; `tool db-migrate --plan` is the
// step-by-step view with row counts.
func (r *Reader) SchemaStatus(ctx context.Context) (*SchemaStatus, error) {
	st := r.q.Storage()
	if st == nil {
		return nil, argError("the reader has no storage")
	}
	v, err := st.ReadSchemaVersions(ctx)
	if err != nil {
		return nil, err
	}
	return &SchemaStatus{SchemaVersion: SchemaVersion, Backend: r.Backend(), CurrentVersion: v.Current,
		TargetVersion: v.Target, PendingVersions: v.Pending, UpToDate: v.UpToDate()}, nil
}
