package storage

import (
	"context"
	"fmt"
)

// RefSchemaStep creates the tables of one group of reference data (fundamentals, membership, FX rates, ...).
// These tables are not created by numbered migrations: their owning packages export a step (CREATE TABLE IF NOT
// EXISTS and friends) and the composition root passes the steps it wants to Storage.EnsureSchema, which runs
// them on its backend after the migrations and the bar tables. A step must be safe to repeat and must never drop
// or rewrite existing data; either backend function may be nil when the group needs nothing there. There is no
// registry filled by init functions: a process that forgets a step fails loudly (see EnsureSchema) instead of
// silently missing tables.
type RefSchemaStep struct {
	Name  string
	Quest func(ctx context.Context, db QuestExecer) error
	Pg    func(ctx context.Context, db PgSchemaDB) error
}

// NoRefSchema is the explicit choice of a process that needs no reference tables.
func NoRefSchema() []RefSchemaStep { return []RefSchemaStep{} }

func ensureQuestRefTables(ctx context.Context, db QuestExecer, steps []RefSchemaStep) error {
	for _, step := range steps {
		if step.Quest == nil {
			continue
		}
		if err := step.Quest(ctx, db); err != nil {
			return fmt.Errorf("ensure %s tables: %w", step.Name, err)
		}
	}
	return nil
}

func ensurePgRefTables(ctx context.Context, db PgSchemaDB, steps []RefSchemaStep) error {
	for _, step := range steps {
		if step.Pg == nil {
			continue
		}
		if err := step.Pg(ctx, db); err != nil {
			return fmt.Errorf("ensure %s tables: %w", step.Name, err)
		}
	}
	return nil
}
