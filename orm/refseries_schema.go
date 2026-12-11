package orm

import (
	"context"
	"fmt"
)

// Reference tables (fundamentals, membership, FX rates, curves, ...) are not created by numbered migrations: each
// owner registers idempotent "ensure" steps (CREATE TABLE IF NOT EXISTS and friends) that run at every schema
// setup on its backend, after the migrations and the bar tables. A step must be safe to repeat and must never
// drop or rewrite existing data.
type refSchemaStep struct {
	name  string
	quest func(ctx context.Context, db questExecer) error
	pg    func(ctx context.Context, db pgSchemaDB) error
}

var refSchemaSteps []refSchemaStep

// registerRefSchema adds the schema steps of one group of reference tables. Call it from an init function; either
// backend function may be nil when the group needs nothing there.
func registerRefSchema(name string, quest func(context.Context, questExecer) error, pg func(context.Context, pgSchemaDB) error) {
	refSchemaSteps = append(refSchemaSteps, refSchemaStep{name: name, quest: quest, pg: pg})
}

func ensureQuestRefTables(ctx context.Context, db questExecer) error {
	for _, step := range refSchemaSteps {
		if step.quest == nil {
			continue
		}
		if err := step.quest(ctx, db); err != nil {
			return fmt.Errorf("ensure %s tables: %w", step.name, err)
		}
	}
	return nil
}

func ensurePgRefTables(ctx context.Context, db pgSchemaDB) error {
	for _, step := range refSchemaSteps {
		if step.pg == nil {
			continue
		}
		if err := step.pg(ctx, db); err != nil {
			return fmt.Errorf("ensure %s tables: %w", step.name, err)
		}
	}
	return nil
}
