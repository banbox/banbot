package storage

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// applyQuestDBMigrations executes individual non-transactional steps so a successful ADD COLUMN followed by a
// failed version marker can be retried. Only a duplicate-column error from an ADD COLUMN statement is idempotent;
// other failures stop the migration before its version can be recorded. The Go hook of a version
// (questMigrationHooks) runs after its SQL statements and before its marker, so a hook that fails or times out
// leaves the version unrecorded and is retried at the next start.
func (s *Storage) applyQuestDBMigrations(ctx context.Context, db QuestExecer, ddl string, current int64) (int64, error) {
	for _, migration := range questMigrationVersions(ddl) {
		version := migration.Version
		if version <= current {
			continue
		}
		for _, unit := range migration.Units {
			if err := s.applyQuestUnit(ctx, db, unit); err != nil {
				return current, err
			}
			if observe := s.Opts.Hooks.MigrationUnitApplied; observe != nil {
				observe(unit.Version, unit.Seq)
			}
		}
		if _, err := db.Exec(ctx, `insert into schema_migrations (version, applied_ts) values ($1,$2)`, version, time.Now().UTC()); err != nil {
			return current, err
		}
		current = version
	}
	return current, nil
}

// applyQuestUnit runs one unit of a QuestDB migration version.
func (s *Storage) applyQuestUnit(ctx context.Context, db QuestExecer, unit migrationUnit) error {
	version := unit.Version
	if unit.Hook != "" {
		hook := questMigrationHooks[version]
		hookDB, ok := db.(compactDB)
		if hook == nil || !ok {
			return fmt.Errorf("questdb migration %d needs a queryable connection", version)
		}
		if err := hook(ctx, s, hookDB); err != nil {
			return fmt.Errorf("questdb migration %d: %w", version, err)
		}
		return nil
	}
	statement := unit.SQL
	_, err := db.Exec(ctx, statement, pgx.QueryExecModeSimpleProtocol)
	upper := strings.ToUpper(statement)
	if err != nil {
		if !strings.HasPrefix(upper, "ALTER TABLE ") || !strings.Contains(upper, " ADD COLUMN ") || !IsQuestDuplicateColumnErr(err) {
			return fmt.Errorf("questdb migration %d: %w", version, err)
		}
	}
	if strings.HasPrefix(upper, "ALTER TABLE ") || strings.HasPrefix(upper, "INSERT INTO ") {
		// A WAL table applies a structural change or an insert asynchronously: later statements that
		// name the new column must not run before it is visible, and rows a migration carries over
		// must be readable before its version is recorded (the start-up that follows reads them, and
		// would take an instrument it cannot see yet for a new one).
		if err := s.waitQuestMigrationAlterApplied(ctx, db, statement); err != nil {
			return fmt.Errorf("questdb migration %d: %w", version, err)
		}
	}
	return nil
}

// waitQuestMigrationAlterApplied waits until the WAL of the table altered or written by statement (`ALTER TABLE
// <table> ...`, `INSERT INTO <table> ...`) is fully applied. A timeout fails the migration before its version is
// recorded, so it is retried at the next start: migration inserts must be idempotent (dedup keys).
func (s *Storage) waitQuestMigrationAlterApplied(ctx context.Context, db QuestExecer, statement string) error {
	probe, ok := db.(compactDB)
	fields := strings.Fields(statement)
	if !ok || len(fields) < 3 {
		return nil
	}
	table := strings.Trim(fields[2], `"'`)
	applied, err := s.waitVerify(ctx, func() (bool, error) {
		_, done, suspended, err := compactWalApplied(ctx, probe, table)
		if err != nil {
			if IsNotFound(err) {
				return true, nil // not a WAL table (or gone): nothing to wait for
			}
			return false, err
		}
		if suspended {
			return false, fmt.Errorf("WAL table %s is suspended", table)
		}
		return done, nil
	})
	if err != nil {
		return err
	}
	if !applied {
		return fmt.Errorf("%s of %s not applied before timeout %s", strings.ToUpper(fields[0]), table, s.Visibility().Verify().Timeout)
	}
	return nil
}
