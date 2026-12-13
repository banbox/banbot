package storage

import (
	"context"
	"fmt"
)

// Reference tables (fundamentals, membership, FX rates, curves, ...) are not created by numbered migrations: each
// owner registers idempotent "ensure" steps (CREATE TABLE IF NOT EXISTS and friends) that run at every schema
// setup on its backend, after the migrations and the bar tables. A step must be safe to repeat and must never
// drop or rewrite existing data.
type refSchemaStep struct {
	Name  string
	Quest func(ctx context.Context, db QuestExecer) error
	Pg    func(ctx context.Context, db PgSchemaDB) error
}

var RefSchemaSteps []refSchemaStep

// registerRefSchema adds the schema steps of one group of reference tables. Call it from an init function; either
// backend function may be nil when the group needs nothing there.
func RegisterRefSchema(name string, quest func(context.Context, QuestExecer) error, pg func(context.Context, PgSchemaDB) error) {
	RefSchemaSteps = append(RefSchemaSteps, refSchemaStep{Name: name, Quest: quest, Pg: pg})
}

func ensureQuestRefTables(ctx context.Context, db QuestExecer) error {
	for _, step := range RefSchemaSteps {
		if step.Quest == nil {
			continue
		}
		if err := step.Quest(ctx, db); err != nil {
			return fmt.Errorf("ensure %s tables: %w", step.Name, err)
		}
	}
	return nil
}

func ensurePgRefTables(ctx context.Context, db PgSchemaDB) error {
	for _, step := range RefSchemaSteps {
		if step.Pg == nil {
			continue
		}
		if err := step.Pg(ctx, db); err != nil {
			return fmt.Errorf("ensure %s tables: %w", step.Name, err)
		}
	}
	return nil
}
