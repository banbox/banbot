package entry

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/schemas"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"golang.org/x/term"
)

// Legacy upgrade guard. A data directory and database written by v0.9.x are refused by v1.0.x: the YAML uses
// removed keys and the schema has destructive steps (table renames) that never run unattended. Instead of a
// terse start-up error, the commands that need the configuration or the database stop here and ask the user
// what to do, with every choice spelled out:
//
//   - configuration (loadSpec): upgrade the YAML files (originals saved next to them) or cancel;
//   - database (ensureSchemaGuarded): upgrade in place, back up and upgrade, delete everything and start with an
//     empty database, or cancel.
//
// Without a terminal nothing is asked: the environment variable BanLegacyUpgrade ("backup" or "inplace")
// opts in, otherwise the command fails with the instructions.

// LegacyUpgradeEnv is the opt-in of an unattended run: "backup" (back up, then upgrade) or "inplace" (upgrade
// without a backup). "Reset" is never available unattended.
const LegacyUpgradeEnv = "BanLegacyUpgrade"

// legacyConsole is where the guard talks to the user; tests replace it.
type legacyConsole struct {
	In          *bufio.Reader
	Out         io.Writer
	Interactive bool
}

var legacyUI = func() *legacyConsole {
	return &legacyConsole{In: bufio.NewReader(os.Stdin), Out: os.Stderr,
		Interactive: term.IsTerminal(int(os.Stdin.Fd())) && term.IsTerminal(int(os.Stderr.Fd()))}
}

// legacyConfigDeclined stops a process that was told "cancel" from asking again on its next load.
var legacyConfigDeclined atomic.Bool

func (c *legacyConsole) printf(format string, args ...any) { fmt.Fprintf(c.Out, format, args...) }

// ask prints the prompt and returns the trimmed answer; ok is false at end of input.
func (c *legacyConsole) ask(prompt string) (string, bool) {
	c.printf("%s", prompt)
	line, err := c.In.ReadString('\n')
	if err != nil && line == "" {
		return "", false
	}
	return strings.TrimSpace(line), true
}

// unattendedChoice reads BanLegacyUpgrade: "backup", "inplace" or "" (not opted in).
func unattendedChoice() string {
	switch v := strings.ToLower(strings.TrimSpace(os.Getenv(LegacyUpgradeEnv))); v {
	case "backup", "inplace":
		return v
	}
	return ""
}

// ---- configuration ----

type legacyConfigFile struct {
	path    string
	out     []byte
	report  *config.UpgradeReport
	changes int
}

// loadSpecWithUpgrade loads the specification; when that fails and a configuration file still has the v0.9
// shape, it offers to upgrade the files and loads again.
func (p *Process) loadSpecWithUpgrade() (*config.Spec, *errs.Error) {
	spec, err := config.LoadSpec(&p.Load, false)
	if err == nil || legacyConfigDeclined.Load() {
		return spec, err
	}
	if !p.offerConfigUpgrade(legacyUI()) {
		return spec, err
	}
	return config.LoadSpec(&p.Load, false)
}

func (p *Process) offerConfigUpgrade(ui *legacyConsole) bool {
	paths, pathErr := config.ConfigFilePaths(&p.Load)
	if pathErr != nil {
		return false
	}
	var files []legacyConfigFile
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		// keep ${VAR} as written: the upgrade neither needs the variables nor may write their values into a file
		out, report, err := config.UpgradeConfigWith(raw, config.EnvKeepLiteral(), config.UpgradeOptions{BtCompat: config.UpgradeCompatAuto})
		if err != nil || report == nil {
			continue
		}
		if n := len(report.Applied) + len(report.Removed); n > 0 {
			files = append(files, legacyConfigFile{path: path, out: out, report: report, changes: n})
		}
	}
	if len(files) == 0 {
		return false
	}
	ui.printf("\n==== Configuration written by an older banbot (v0.9.x) ====\n")
	ui.printf("These files use keys that v1.0 no longer reads:\n")
	for _, f := range files {
		ui.printf("  %s  (%d change(s))\n", f.path, f.changes)
		for _, item := range f.report.Applied {
			ui.printf("      %s -> %s\n", item.From, item.To)
		}
		for _, item := range f.report.Removed {
			ui.printf("      remove %s: %s\n", item.Key, item.Reason)
		}
	}
	choice := unattendedChoice()
	if !ui.Interactive {
		if choice == "" {
			ui.printf("\nNot upgraded: no terminal to ask on. Run the command in a terminal to be asked, set %s=backup to upgrade\n"+
				"(originals are kept as *.pre-upgrade-<time>.bak), or run `banbot tool config-upgrade FILE -o NEW`.\n\n", LegacyUpgradeEnv)
			return false
		}
	} else {
		ui.printf("\n  [1] Upgrade these files (originals are saved next to them as *.pre-upgrade-<time>.bak)  (default)\n")
		ui.printf("  [2] Cancel\n")
		answer, ok := ui.ask("Choose 1-2 [1]: ")
		if !ok || (answer != "" && answer != "1") {
			legacyConfigDeclined.Store(true)
			ui.printf("Cancelled. Nothing was changed.\n\n")
			return false
		}
	}
	stamp := time.Now().Format("20060102-150405")
	for _, f := range files {
		backup := f.path + ".pre-upgrade-" + stamp + ".bak"
		if err := copyFileMode(f.path, backup); err != nil {
			ui.printf("Could not back up %s: %v; nothing was changed.\n\n", f.path, err)
			return false
		}
		if err := os.WriteFile(f.path, f.out, 0o600); err != nil {
			ui.printf("Could not write %s: %v\n\n", f.path, err)
			return false
		}
		ui.printf("Upgraded %s (original: %s)\n", f.path, backup)
		for _, item := range f.report.Review {
			ui.printf("  check %s: %s\n", item.Key, item.Reason)
		}
	}
	ui.printf("Strategy source written for v0.9 is not changed here: run `banbot tool migrate-strategy` on it.\n\n")
	return true
}

func copyFileMode(src, dst string) error {
	raw, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	mode := os.FileMode(0o600)
	if info, err := os.Stat(src); err == nil {
		mode = info.Mode().Perm()
	}
	return os.WriteFile(dst, raw, mode)
}

// ---- database ----

// ensureSchemaGuarded is Storage.EnsureSchema for a session start. When the database is refused because it holds
// the v0.9 schema (steps that rename or delete data are pending), it asks the user how to go on. It returns the
// storage to use afterwards: a new one when the database was recreated.
func ensureSchemaGuarded(ctx context.Context, st *ormStorage.Storage, dbCfg *config.DatabaseConfig, dataDir string) (*ormStorage.Storage, *errs.Error) {
	return ensureSchemaGuardedWith(ctx, legacyUI(), st, dbCfg, dataDir)
}

func ensureSchemaGuardedWith(ctx context.Context, ui *legacyConsole, st *ormStorage.Storage, dbCfg *config.DatabaseConfig, dataDir string) (*ormStorage.Storage, *errs.Error) {
	err := st.EnsureSchema(ctx, dbCfg, schemas.RefSteps())
	if err == nil || ormStorage.KindOf(err) != orm.ErrMigrationRequired {
		return st, err
	}
	plan, planErr := st.PlanMigrations(ctx)
	if planErr != nil || !plan.RequiresMigrate {
		return st, err // an empty database without auto_create, not an old one
	}
	blocking := plan.Blocking()
	ui.printf("\n==== The database was written by an older banbot (v0.9.x) ====\n")
	ui.printf("Backend %s, schema version %d, this banbot needs %d. Upgrading renames or deletes data:\n", plan.Backend, plan.CurrentVersion, plan.TargetVersion)
	for _, step := range blocking {
		rows := "unknown rows"
		if step.AffectedRows != nil {
			rows = fmt.Sprintf("%d rows", *step.AffectedRows)
		}
		ui.printf("  v%d  %s  (%s)\n", step.Version, step.Description, rows)
	}
	canBackup := st.CanBackup()
	choice := ""
	if !ui.Interactive {
		choice = unattendedChoice()
		if choice == "" {
			ui.printf("\nNot upgraded: no terminal to ask on. Run the command in a terminal to choose how to upgrade, or set %s=backup\n"+
				"(back up with pg_dump, then upgrade) or %s=inplace (upgrade without a backup), or run `banbot tool db-migrate --apply`.\n\n", LegacyUpgradeEnv, LegacyUpgradeEnv)
			return st, err
		}
		if choice == "backup" && !canBackup {
			ui.printf("\n%s=backup is not available for QuestDB: copy its data directory while the server is stopped, then use %s=inplace.\n\n", LegacyUpgradeEnv, LegacyUpgradeEnv)
			return st, err
		}
	} else {
		ui.printf("\nHow do you want to go on?\n")
		ui.printf("  [1] Upgrade in place, no backup (the data is converted; this cannot be undone)\n")
		if canBackup {
			ui.printf("  [2] Back up the database to %s, then upgrade  (recommended)\n", filepath.Join(dataDir, "backup"))
		} else {
			ui.printf("  [2] (unavailable for QuestDB: stop the server, copy its data directory, then choose 1)\n")
		}
		ui.printf("  [3] DELETE all data and create a new empty database\n")
		ui.printf("  [4] Cancel, change nothing  (default)\n")
		answer, ok := ui.ask("Choose 1-4 [4]: ")
		if !ok {
			answer = "4"
		}
		switch answer {
		case "1":
			choice = "inplace"
		case "2":
			if !canBackup {
				ui.printf("Backup is not available for this database. Nothing was changed.\n\n")
				return st, err
			}
			choice = "backup"
		case "3":
			choice = "reset"
			confirm, _ := ui.ask("This permanently deletes ALL data in the database. Type DELETE to confirm: ")
			if confirm != "DELETE" {
				ui.printf("Not confirmed. Nothing was changed.\n\n")
				return st, err
			}
		default:
			ui.printf("Cancelled. Nothing was changed.\n\n")
			return st, err
		}
	}
	run := *dbCfg
	run.AutoCreate, run.Migrate = true, true
	switch choice {
	case "backup":
		ui.printf("Backing up the database ...\n")
		path, backupErr := ormStorage.BackupDatabase(ctx, dbCfg, filepath.Join(dataDir, "backup"))
		if backupErr != nil {
			ui.printf("Backup failed, nothing was changed: %v\n\n", backupErr)
			return st, errs.NewMsg(core.ErrDbExecFail, "database backup failed, upgrade not run: %v", backupErr)
		}
		ui.printf("Backup written to %s\n", path)
		ui.printf("  restore: SELECT timescaledb_pre_restore(); pg_restore -d <db> --no-owner %s; SELECT timescaledb_post_restore();\n", path)
	case "reset":
		ui.printf("Deleting all data ...\n")
		st.Close()
		if resetErr := ormStorage.ResetDatabase(ctx, dbCfg, dataDir); resetErr != nil {
			return nil, resetErr
		}
		fresh, openErr := ormStorage.OpenStorage(ctx, dbCfg, dataDir)
		if openErr != nil {
			return nil, openErr
		}
		if ensureErr := fresh.EnsureSchema(ctx, &run, schemas.RefSteps()); ensureErr != nil {
			fresh.Close()
			return nil, ensureErr
		}
		ui.printf("The database is empty and on the current schema.\n\n")
		return fresh, nil
	}
	ui.printf("Upgrading the database ...\n")
	if upErr := st.EnsureSchema(ctx, &run, schemas.RefSteps()); upErr != nil {
		ui.printf("The upgrade stopped: %s\nThe state is unchanged or partly upgraded: restore the backup, or run `banbot tool db-migrate --plan`.\n\n", firstLine(upErr.Error()))
		return st, upErr
	}
	if _, compErr := catalog.CompleteCarriedCurrencies(ctx, st, dataDir); compErr != nil {
		ui.printf("The schema is upgraded but carried-over instruments could not be completed (%s); run `banbot tool db-migrate --apply` again.\n", firstLine(compErr.Error()))
	}
	ui.printf("The database is upgraded.\n\n")
	return st, nil
}

func firstLine(text string) string {
	line, _, _ := strings.Cut(text, "\n")
	return line
}
