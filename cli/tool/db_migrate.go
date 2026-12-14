package tool

import (
	"context"
	"time"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/schemas"
	"github.com/banbox/banbot/orm/storage"
	"github.com/spf13/cobra"
)

// DBMigrateSchemaVersion is the version of the JSON shape of `tool db-migrate`.
const DBMigrateSchemaVersion = 1

// DBMigrateResult is the data of `tool db-migrate --json`. Plan holds the steps that were pending when the command
// started; after --apply, Applied is true and ResultingVersion is the schema version that was reached.
type DBMigrateResult struct {
	SchemaVersion    int                    `json:"schema_version"`
	Mode             string                 `json:"mode"` // "plan" or "apply"
	Applied          bool                   `json:"applied"`
	ResultingVersion int64                  `json:"resulting_version"`
	Plan             *storage.MigrationPlan `json:"plan"`
	// InstrumentsCompleted counts the instruments carried over from the former exsymbol catalog that got the
	// base, quote and settle currencies their symbol names (0 outside --apply).
	InstrumentsCompleted int `json:"instruments_completed"`
}

// NewDBMigrate is `tool db-migrate`: it lists the schema steps a start-up would run (default, --plan) without
// executing or writing anything, or runs them including the destructive ones (--apply).
func NewDBMigrate() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var plan, apply bool
	cmd := &cobra.Command{Use: "db-migrate", Short: "plan or apply the database schema migrations", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	cmd.Flags().BoolVar(&plan, "plan", false, "list the migration steps that would run, with affected row counts, and execute nothing (default)")
	cmd.Flags().BoolVar(&apply, "apply", false, "run the migrations, including steps that delete, drop or rename data; back up first")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if plan && apply {
			return nil, cmdkit.Fail("invalid_arguments", "Use either --plan or --apply.")
		}
		dbCfg, dataDir, err := cmdkit.LoadDatabaseConfig(&source)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 30*time.Minute)
		defer cancel()
		if !apply {
			return planDBMigration(ctx, dbCfg, dataDir)
		}
		return applyDBMigration(ctx, dbCfg, dataDir)
	})
	return cmd
}

func planDBMigration(ctx context.Context, dbCfg *config.DatabaseConfig, dataDir string) (any, error) {
	st, openErr := storage.OpenStorage(ctx, dbCfg, dataDir, storage.ReadOnly())
	if openErr != nil {
		return nil, cmdkit.Fail("database_unavailable", "Could not connect to the configured database.")
	}
	defer st.Close()
	plan, planErr := st.PlanMigrations(ctx)
	if planErr != nil {
		return nil, cmdkit.Fail("plan_failed", "Could not read the database to plan the migrations.")
	}
	return &DBMigrateResult{SchemaVersion: DBMigrateSchemaVersion, Mode: "plan", ResultingVersion: plan.CurrentVersion, Plan: plan}, nil
}

func applyDBMigration(ctx context.Context, dbCfg *config.DatabaseConfig, dataDir string) (any, error) {
	st, openErr := storage.OpenStorage(ctx, dbCfg, dataDir)
	if openErr != nil {
		return nil, cmdkit.Fail("database_unavailable", "Could not connect to the configured database.")
	}
	defer st.Close()
	plan, planErr := st.PlanMigrations(ctx)
	if planErr != nil {
		return nil, cmdkit.Fail("plan_failed", "Could not read the database to plan the migrations.")
	}
	run := *dbCfg
	run.AutoCreate, run.Migrate = true, true
	if err := st.EnsureSchema(ctx, &run, schemas.RefSteps()); err != nil {
		if storage.KindOf(err) == orm.ErrReadOnly {
			return nil, cmdkit.Fail("read_only", "The storage is read-only.")
		}
		return nil, cmdkit.Fail("migration_failed", "The migration stopped; check the log and run --plan to see what is left.")
	}
	after, afterErr := st.PlanMigrations(ctx)
	if afterErr != nil {
		return nil, cmdkit.Fail("plan_failed", "The migration ran but the schema version could not be read back.")
	}
	completed, completeErr := catalog.CompleteCarriedCurrencies(ctx, st, dataDir)
	if completeErr != nil {
		return nil, cmdkit.Fail("instrument_completion_failed", "The schema is migrated but the carried-over instruments could not be completed; run --apply again.")
	}
	return &DBMigrateResult{SchemaVersion: DBMigrateSchemaVersion, Mode: "apply", Applied: true, ResultingVersion: after.CurrentVersion,
		Plan: plan, InstrumentsCompleted: completed}, nil
}
