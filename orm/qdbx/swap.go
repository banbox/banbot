package qdbx

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const recoveryTimeout = 5 * time.Second

// recoveryContext keeps cleanup and rollback running after the caller's context ends: a half-finished swap must
// be undone or finished even when the operation that started it was cancelled.
func recoveryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), recoveryTimeout)
}

// DropTable removes a temporary rewrite table with a recovery context.
func DropTable(ctx context.Context, db Execer, table string) error {
	recoveryCtx, cancel := recoveryContext(ctx)
	defer cancel()
	if _, err := db.Exec(recoveryCtx, fmt.Sprintf("DROP TABLE IF EXISTS %s", quoteIdent(table))); err != nil {
		return fmt.Errorf("cleanup rewrite table %s: %w", table, err)
	}
	return nil
}

// CleanupFailure drops a temporary table after a failed rewrite step and reports cause (plus any cleanup error).
func CleanupFailure(ctx context.Context, db Execer, table string, cause error) error {
	if cleanupErr := DropTable(ctx, db, table); cleanupErr != nil {
		return fmt.Errorf("%w; %w", cause, cleanupErr)
	}
	return cause
}

func TableExists(ctx context.Context, db DB, table string) (bool, error) {
	var count int64
	if err := db.QueryRow(ctx, `SELECT count(*) FROM tables() WHERE table_name = $1`, table).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

func RenameTable(ctx context.Context, db Execer, from, to string) error {
	_, err := db.Exec(ctx, fmt.Sprintf("RENAME TABLE %s TO %s", quoteIdent(from), quoteIdent(to)))
	return err
}

// errText formats a possibly nil error the way %v does.
func errText(err error) string { return fmt.Sprint(err) }

// Stage names the step of a swap that failed.
type Stage uint8

const (
	StageReconcile Stage = iota + 1
	StageVerifySource
	StageIntent
	StageRename
	StageActivate
	StageVerifyActivated
	StageCleanup
)

// SwapError is a failed swap step. ReadFailure marks failures of a verification read after a clean rollback (the
// swap did not happen); every other failure is an execution failure.
type SwapError struct {
	Stage       Stage
	ReadFailure bool
	Err         error
}

func (e *SwapError) Error() string { return e.Err.Error() }
func (e *SwapError) Unwrap() error { return e.Err }

func swapErr(stage Stage, read bool, err error) error {
	return &SwapError{Stage: stage, ReadFailure: read, Err: err}
}

// Expectation is the snapshot a swapped table must reproduce. TableExpectation and CompactExpectation are the
// two kinds.
type Expectation interface {
	fill(*Intent)
	verify(ctx context.Context, v *Visibility, db DB, table string, sourceView bool) error
}

type tableExpectation struct {
	sidColumn, sourcePredicate string
	snapshot                   *TableSnapshot
}

// TableExpectation expects the rows of the source selected by sourcePredicate (all rows for the swapped-in table)
// to match snapshot.
func TableExpectation(sidColumn, sourcePredicate string, snapshot *TableSnapshot) Expectation {
	return &tableExpectation{sidColumn: sidColumn, sourcePredicate: sourcePredicate, snapshot: snapshot}
}

func (e *tableExpectation) fill(in *Intent) {
	in.Kind, in.SIDColumn, in.SourcePredicate, in.TableSnapshot = "table", e.sidColumn, e.sourcePredicate, e.snapshot
}

func (e *tableExpectation) verify(ctx context.Context, v *Visibility, db DB, table string, sourceView bool) error {
	if e.snapshot == nil || e.sidColumn == "" {
		return errors.New("QuestDB table rewrite intent has no snapshot")
	}
	predicate := ""
	if sourceView {
		predicate = e.sourcePredicate
	}
	return v.VerifyTableSnapshot(ctx, db, table, e.sidColumn, predicate, e.snapshot)
}

type compactExpectation struct {
	spec     *CompactSpec
	snapshot *CompactSnapshot
}

// CompactExpectation expects the live rows (latest version per key) to match snapshot.
func CompactExpectation(spec CompactSpec, snapshot *CompactSnapshot) Expectation {
	return &compactExpectation{spec: &spec, snapshot: snapshot}
}

func (e *compactExpectation) fill(in *Intent) {
	in.Kind, in.CompactMeta, in.CompactSnapshot = "compact", e.spec, e.snapshot
}

func (e *compactExpectation) verify(ctx context.Context, v *Visibility, db DB, table string, _ bool) error {
	if e.spec == nil || e.snapshot == nil {
		return errors.New("QuestDB compact rewrite intent has no snapshot")
	}
	return v.VerifyCompactSnapshot(ctx, db, table, e.spec, e.snapshot)
}

func expectationOf(intent *Intent) (Expectation, error) {
	switch intent.Kind {
	case "table":
		return &tableExpectation{sidColumn: intent.SIDColumn, sourcePredicate: intent.SourcePredicate, snapshot: intent.TableSnapshot}, nil
	case "compact":
		return &compactExpectation{spec: intent.CompactMeta, snapshot: intent.CompactSnapshot}, nil
	default:
		return nil, fmt.Errorf("unknown QuestDB rewrite intent kind %q", intent.Kind)
	}
}

// Plan describes a swap of Source with the already written, WAL-visible Temp table. Backup is the name the old
// table keeps until the new one is verified. Label names the swapped table in errors ("rewritten table",
// "compact table").
type Plan struct {
	Source, Temp, Backup string
	Label                string
	Expect               Expectation
}

// VerifiedPlan is a Plan whose source table was verified against its expectation. Only Swapper.Verify creates
// one, and Swapper.Replace accepts nothing else: a DROP or RENAME of a live table cannot be reached without the
// snapshot verification first.
type VerifiedPlan struct {
	plan     Plan
	verified bool
}

// Source is the table the plan replaces.
func (p VerifiedPlan) Source() string { return p.plan.Source }

// Swapper replaces tables atomically enough to recover: a durable Intent is written before the first RENAME, the
// new table is verified after activation, and an interrupted swap is reconciled from the intent.
type Swapper struct {
	Intents IntentStore
	Vis     *Visibility
}

// swapState names which of the three tables of an interrupted swap exist.
type swapState uint8

const (
	swapStateAmbiguous  swapState = iota // none exists, nothing to decide from
	swapSourceTemp                       // source + temp: crashed after the temp was built, before the first rename
	swapTempBackup                       // temp + backup: source renamed to backup, temp not yet activated
	swapSourceBackup                     // source + backup: temp activated, backup not yet dropped
	swapBackupOnly                       // only the backup is left
	swapTempOnly                         // only the temp is left
	swapSourceOnly                       // only the source is left
	swapStateImpossible                  // source + temp + backup all exist
)

// classifySwapState maps the existence of the swap's tables to the recovery case. It is pure.
func classifySwapState(sourceExists, tempExists, backupExists bool) swapState {
	switch {
	case sourceExists && tempExists && !backupExists:
		return swapSourceTemp
	case !sourceExists && tempExists && backupExists:
		return swapTempBackup
	case sourceExists && !tempExists && backupExists:
		return swapSourceBackup
	case !sourceExists && !tempExists && backupExists:
		return swapBackupOnly
	case !sourceExists && tempExists && !backupExists:
		return swapTempOnly
	case sourceExists && !tempExists && !backupExists:
		return swapSourceOnly
	case sourceExists && tempExists && backupExists:
		return swapStateImpossible
	default:
		return swapStateAmbiguous
	}
}

// swapRecovery is one reconcile run: the stored intent and the recovery-scoped handles every case uses. Every
// DROP or RENAME it issues is preceded by a verification of the table that stays or becomes the source.
type swapRecovery struct {
	ctx    context.Context
	db     SwapDB
	vis    *Visibility
	expect Expectation
	intent *Intent
	remove func(source string) error
}

func (r *swapRecovery) verify(name string, sourceView bool) error {
	return r.expect.verify(r.ctx, r.vis, r.db, name, sourceView)
}
func (r *swapRecovery) drop(name string) error { return DropTable(r.ctx, r.db, name) }
func (r *swapRecovery) rename(from, to string) error {
	return RenameTable(r.ctx, r.db, from, to)
}
func (r *swapRecovery) finish() error { return r.remove(r.intent.Source) }

// Reconcile finishes or rolls back an interrupted swap of table, if its intent exists.
func (s *Swapper) Reconcile(ctx context.Context, db SwapDB, table string) error {
	intent, err := s.Intents.Load(table)
	if err != nil || intent == nil {
		return err
	}
	expect, err := expectationOf(intent)
	if err != nil {
		return err
	}
	recoveryCtx, cancel := recoveryContext(ctx)
	defer cancel()

	sourceExists, err := TableExists(recoveryCtx, db, intent.Source)
	if err != nil {
		return fmt.Errorf("inspect rewrite source %s: %w", intent.Source, err)
	}
	tempExists, err := TableExists(recoveryCtx, db, intent.Temp)
	if err != nil {
		return fmt.Errorf("inspect rewrite temp %s: %w", intent.Temp, err)
	}
	backupExists, err := TableExists(recoveryCtx, db, intent.Backup)
	if err != nil {
		return fmt.Errorf("inspect rewrite backup %s: %w", intent.Backup, err)
	}
	r := &swapRecovery{ctx: recoveryCtx, db: db, vis: s.Vis, expect: expect, intent: intent, remove: s.Intents.Remove}
	switch classifySwapState(sourceExists, tempExists, backupExists) {
	case swapSourceTemp:
		return r.sourceAndTemp()
	case swapTempBackup:
		return r.tempAndBackup()
	case swapSourceBackup:
		return r.sourceAndBackup()
	case swapBackupOnly:
		return r.backupOnly()
	case swapTempOnly:
		return r.tempOnly()
	case swapSourceOnly:
		return r.sourceOnly()
	default:
		return fmt.Errorf("ambiguous QuestDB rewrite state for %s: source=%t temp=%t backup=%t", intent.Source, sourceExists, tempExists, backupExists)
	}
}

// sourceAndTemp: the swap never renamed anything. The source must still match its snapshot before the temp goes.
func (r *swapRecovery) sourceAndTemp() error {
	in := r.intent
	if err := r.verify(in.Source, true); err != nil {
		return fmt.Errorf("reconcile rewrite source before temporary cleanup: %w", err)
	}
	if err := r.drop(in.Temp); err != nil {
		return err
	}
	return r.finish()
}

// tempAndBackup: the source was moved to the backup. A verified temp is activated, otherwise a verified backup
// is restored; with neither verified nothing is dropped.
func (r *swapRecovery) tempAndBackup() error {
	in := r.intent
	if err := r.verify(in.Temp, false); err == nil {
		if err := r.rename(in.Temp, in.Source); err != nil {
			return fmt.Errorf("resume rewrite activation: %w", err)
		}
		if err := r.verify(in.Source, false); err != nil {
			return fmt.Errorf("verify resumed rewrite activation: %w", err)
		}
		if err := r.drop(in.Backup); err != nil {
			return err
		}
		return r.finish()
	}
	if err := r.verify(in.Backup, true); err != nil {
		return fmt.Errorf("neither rewrite temp nor backup is verified: %w", err)
	}
	if err := r.rename(in.Backup, in.Source); err != nil {
		return fmt.Errorf("restore rewrite backup: %w", err)
	}
	if err := r.verify(in.Source, true); err != nil {
		return fmt.Errorf("verify restored rewrite source: %w", err)
	}
	if err := r.drop(in.Temp); err != nil {
		return err
	}
	return r.finish()
}

// sourceAndBackup: the temp was activated. A verified activation drops the backup; otherwise the invalid source
// is kept as the temp and a verified backup is restored.
func (r *swapRecovery) sourceAndBackup() error {
	in := r.intent
	if err := r.verify(in.Source, false); err == nil {
		if err := r.drop(in.Backup); err != nil {
			return err
		}
		return r.finish()
	}
	if err := r.verify(in.Backup, true); err != nil {
		return fmt.Errorf("activated rewrite and backup are both unverified: %w", err)
	}
	if err := r.rename(in.Source, in.Temp); err != nil {
		return fmt.Errorf("preserve invalid rewrite source: %w", err)
	}
	if err := r.rename(in.Backup, in.Source); err != nil {
		return fmt.Errorf("restore rewrite backup: %w", err)
	}
	if err := r.verify(in.Source, true); err != nil {
		return fmt.Errorf("verify restored rewrite source: %w", err)
	}
	if err := r.drop(in.Temp); err != nil {
		return err
	}
	return r.finish()
}

// backupOnly: restore the backup once it verifies.
func (r *swapRecovery) backupOnly() error {
	in := r.intent
	if err := r.verify(in.Backup, true); err != nil {
		return fmt.Errorf("verify lone rewrite backup: %w", err)
	}
	if err := r.rename(in.Backup, in.Source); err != nil {
		return fmt.Errorf("restore lone rewrite backup: %w", err)
	}
	if err := r.verify(in.Source, true); err != nil {
		return fmt.Errorf("verify restored lone rewrite source: %w", err)
	}
	return r.finish()
}

// tempOnly: activate the temp once it verifies.
func (r *swapRecovery) tempOnly() error {
	in := r.intent
	if err := r.verify(in.Temp, false); err != nil {
		return fmt.Errorf("verify lone rewrite temp: %w", err)
	}
	if err := r.rename(in.Temp, in.Source); err != nil {
		return fmt.Errorf("activate lone rewrite temp: %w", err)
	}
	if err := r.verify(in.Source, false); err != nil {
		return fmt.Errorf("verify activated lone rewrite temp: %w", err)
	}
	return r.finish()
}

// sourceOnly: the intent is stale; it is cleared only when the source verifies against the new or old snapshot.
func (r *swapRecovery) sourceOnly() error {
	in := r.intent
	if targetErr := r.verify(in.Source, false); targetErr != nil {
		if sourceErr := r.verify(in.Source, true); sourceErr != nil {
			return fmt.Errorf("lone rewrite source is unverified: target=%w source=%w", targetErr, sourceErr)
		}
	}
	return r.finish()
}

// Verify reconciles any interrupted swap of the plan's source, then verifies that the source still matches the
// snapshot the temporary table was built from. On failure the temporary table is dropped; the source is never
// touched. It is the only way to obtain a VerifiedPlan.
func (s *Swapper) Verify(ctx context.Context, db SwapDB, plan Plan) (VerifiedPlan, error) {
	if plan.Source == "" || plan.Temp == "" || plan.Backup == "" || plan.Expect == nil {
		return VerifiedPlan{}, errors.New("incomplete QuestDB swap plan")
	}
	if err := s.Reconcile(ctx, db, plan.Source); err != nil {
		return VerifiedPlan{}, swapErr(StageReconcile, false, fmt.Errorf("reconcile interrupted %s rewrite: %w", plan.Label, err))
	}
	if err := plan.Expect.verify(ctx, s.Vis, db, plan.Source, true); err != nil {
		cause := fmt.Errorf("verify %s source snapshot before rename: %w", plan.Label, err)
		return VerifiedPlan{}, swapErr(StageVerifySource, true, CleanupFailure(ctx, db, plan.Temp, cause))
	}
	return VerifiedPlan{plan: plan, verified: true}, nil
}

// Abort drops a temporary table of a swap that did not start renaming and clears its intent. The intent stays
// when the drop fails, so recovery can still find the temporary table.
func (s *Swapper) Abort(ctx context.Context, db Execer, source, temporary string, cause error) error {
	if err := DropTable(ctx, db, temporary); err != nil {
		return fmt.Errorf("%w; temporary cleanup failed: %w; recovery intent retained for %s", cause, err, source)
	}
	if err := s.Intents.Remove(source); err != nil {
		return fmt.Errorf("%w; clear swap intent: %w", cause, err)
	}
	return cause
}

// Replace swaps the verified plan in: intent, source -> backup, temp -> source, verification of the activated
// table, backup drop, intent removal. Every failure before the backup drop restores the source.
func (s *Swapper) Replace(ctx context.Context, db SwapDB, vp VerifiedPlan) error {
	if !vp.verified {
		return errors.New("QuestDB swap requires a verified plan")
	}
	p := vp.plan
	intent := &Intent{Version: intentVersion, Source: p.Source, Temp: p.Temp, Backup: p.Backup}
	p.Expect.fill(intent)
	if err := s.Intents.Save(intent); err != nil {
		err = fmt.Errorf("persist QuestDB rewrite swap intent: %w", err)
		return swapErr(StageIntent, false, CleanupFailure(ctx, db, p.Temp, err))
	}
	if err := RenameTable(ctx, db, p.Source, p.Backup); err != nil {
		cause := fmt.Errorf("rename source to backup: %w", err)
		return swapErr(StageRename, false, s.Abort(ctx, db, p.Source, p.Temp, cause))
	}
	if err := RenameTable(ctx, db, p.Temp, p.Source); err != nil {
		recoveryCtx, cancel := recoveryContext(ctx)
		restoreErr := RenameTable(recoveryCtx, db, p.Backup, p.Source)
		cancel()
		if restoreErr != nil {
			return swapErr(StageActivate, false, fmt.Errorf("activate %s: %w; restore source failed: %w; backup=%s temp=%s", p.Label, err, restoreErr, p.Backup, p.Temp))
		}
		if cleanupErr := DropTable(ctx, db, p.Temp); cleanupErr != nil {
			return swapErr(StageActivate, false, fmt.Errorf("activate %s: %w; source restored; temporary cleanup failed: %w; temp=%s", p.Label, err, cleanupErr, p.Temp))
		}
		if clearErr := s.Intents.Remove(p.Source); clearErr != nil {
			return swapErr(StageActivate, false, fmt.Errorf("activate %s: %w; source restored; clear swap intent: %w", p.Label, err, clearErr))
		}
		return swapErr(StageActivate, false, fmt.Errorf("activate %s: %w; source restored; temp=%s", p.Label, err, p.Temp))
	}
	if err := p.Expect.verify(ctx, s.Vis, db, p.Source, true); err != nil {
		recoveryCtx, cancel := recoveryContext(ctx)
		moveErr := RenameTable(recoveryCtx, db, p.Source, p.Temp)
		restoreErr := RenameTable(recoveryCtx, db, p.Backup, p.Source)
		cancel()
		if moveErr != nil || restoreErr != nil {
			return swapErr(StageVerifyActivated, false, fmt.Errorf("verify activated %s: %w; restore failed: move=%s restore=%s; backup=%s temp=%s", p.Label, err, errText(moveErr), errText(restoreErr), p.Backup, p.Temp))
		}
		if cleanupErr := DropTable(ctx, db, p.Temp); cleanupErr != nil {
			return swapErr(StageVerifyActivated, false, fmt.Errorf("verify activated %s: %w; source restored; temporary cleanup failed: %w; temp=%s", p.Label, err, cleanupErr, p.Temp))
		}
		if clearErr := s.Intents.Remove(p.Source); clearErr != nil {
			return swapErr(StageVerifyActivated, false, fmt.Errorf("verify activated %s: %w; source restored; clear swap intent: %w", p.Label, err, clearErr))
		}
		return swapErr(StageVerifyActivated, true, fmt.Errorf("verify activated %s: %w; source restored; temp=%s", p.Label, err, p.Temp))
	}
	cleanupCtx, cancel := recoveryContext(ctx)
	_, cleanupErr := db.Exec(cleanupCtx, fmt.Sprintf("DROP TABLE %s", quoteIdent(p.Backup)))
	cancel()
	if cleanupErr != nil {
		return swapErr(StageCleanup, false, fmt.Errorf("drop %s backup %s: %w", p.Label, p.Backup, cleanupErr))
	}
	if err := s.Intents.Remove(p.Source); err != nil {
		return swapErr(StageCleanup, false, fmt.Errorf("clear completed %s swap intent: %w", p.Label, err))
	}
	return nil
}
