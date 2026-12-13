package store

import (
	"database/sql"
	"fmt"
)

// Projection cursors and strategy snapshots share physical storage, while
// their typed APIs keep highwater/monotonicity and JSON snapshot rules separate.
const checkpointSchema = `CREATE TABLE IF NOT EXISTS exec_checkpoint(
account TEXT NOT NULL,kind TEXT NOT NULL,strategy TEXT NOT NULL,name TEXT NOT NULL,
checkpoint INTEGER,payload TEXT,PRIMARY KEY(account,kind,strategy,name),
CHECK((kind='projection' AND strategy='' AND checkpoint IS NOT NULL AND checkpoint>=0 AND payload IS NULL)
OR (kind='strategy' AND strategy<>'' AND checkpoint IS NULL AND payload IS NOT NULL AND json_valid(payload))));`

// checkExecutionSchema creates the execution schema in a fresh store and refuses a store written by another schema
// version: this build reads and writes version schemaVersion only, there is no in-place upgrade.
func checkExecutionSchema(tx *sql.Tx) error {
	var n int
	if err := tx.QueryRow("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='exec_schema'").Scan(&n); err != nil {
		return err
	}
	if n != 0 {
		var version int
		if err := tx.QueryRow("SELECT max(version) FROM exec_schema").Scan(&version); err != nil {
			return err
		}
		if version != schemaVersion {
			return fmt.Errorf("execution: store schema v%d is not supported (this build uses v%d); flatten the account and remove the store", version, schemaVersion)
		}
	}
	_, err := tx.Exec(executionSchema)
	return err
}
