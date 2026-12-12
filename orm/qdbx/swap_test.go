package qdbx

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestDropTableUsesRecoveryContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var usable bool
	var gotSQL string
	db := execFunc(func(ctx context.Context, sql string) error {
		usable = ctx.Err() == nil
		gotSQL = sql
		return nil
	})
	if err := DropTable(ctx, db, "tmp_table"); err != nil {
		t.Fatal(err)
	}
	if !usable {
		t.Fatal("cleanup used the canceled rewrite context")
	}
	if gotSQL != `DROP TABLE IF EXISTS "tmp_table"` {
		t.Fatalf("cleanup SQL = %q", gotSQL)
	}
}

func TestDropTablePropagatesCleanupError(t *testing.T) {
	wantErr := errors.New("drop failed")
	db := execFunc(func(context.Context, string) error { return wantErr })
	err := DropTable(context.Background(), db, "tmp_table")
	if !errors.Is(err, wantErr) {
		t.Fatalf("cleanup error = %v, want %v", err, wantErr)
	}
}

type execFunc func(ctx context.Context, sql string) error

func (f execFunc) Exec(ctx context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, f(ctx, sql)
}

var (
	swapColumns = []Column{{Name: "sid", Type: "INT", UpsertKey: true}, {Name: "metric", Type: "DOUBLE"}}
	columnsRow  = regexp.MustCompile(`table_columns\('([^']*)'\)`)
)

func columnRows(metricType string) *rowsStub {
	return newRows([][]any{{"sid", "INT", false, true}, {"metric", metricType, false, false}})
}

// swapHarness scripts a SwapDB over empty tables. Every statement, every verification read (as "columns:<table>")
// and every intent store call lands in one ordered log, so the tests assert the exact order of a swap.
type swapHarness struct {
	t       *testing.T
	log     []string
	exists  map[string]bool // tables() answers; nil = nothing exists
	badRead map[string]bool // verification of these tables reads a mismatching schema
	execErr func(sql string) error
	// afterExec runs after a statement was recorded (e.g. to flip what later reads return).
	afterExec func(sql string)
	intents   *MemIntentStore
	swapper   *Swapper
	expected  *TableSnapshot
}

func newSwapHarness(t *testing.T) *swapHarness {
	h := &swapHarness{t: t, exists: map[string]bool{}, badRead: map[string]bool{}, intents: NewMemIntentStore()}
	h.swapper = &Swapper{Intents: &loggedIntents{h: h, MemIntentStore: h.intents}, Vis: &Visibility{Poll: scriptPoll(1)}}
	h.expected = &TableSnapshot{Columns: swapColumns, Counts: map[int32]int64{}, Fingerprint: testFingerprint(swapColumns, nil)}
	return h
}

func (h *swapHarness) db() *fakeDB {
	return &fakeDB{
		exec: func(sql string, _ ...any) (pgconn.CommandTag, error) {
			h.log = append(h.log, sql)
			if h.afterExec != nil {
				defer h.afterExec(sql)
			}
			if h.execErr != nil {
				if err := h.execErr(sql); err != nil {
					return pgconn.CommandTag{}, err
				}
			}
			return pgconn.CommandTag{}, nil
		},
		query: func(sql string, _ ...any) (pgx.Rows, error) {
			if m := columnsRow.FindStringSubmatch(sql); m != nil {
				h.log = append(h.log, "columns:"+m[1])
				if h.badRead[m[1]] {
					return columnRows("FLOAT"), nil
				}
				return columnRows("DOUBLE"), nil
			}
			return newRows(nil), nil
		},
		queryRow: func(sql string, args ...any) pgx.Row {
			if strings.Contains(sql, "FROM tables()") {
				if h.exists[args[0].(string)] {
					return rowOf(int64(1))
				}
				return rowOf(int64(0))
			}
			return rowOf(int64(0))
		},
	}
}

func (h *swapHarness) plan() Plan {
	return Plan{Source: "source", Temp: "tmp", Backup: "backup", Label: "rewritten table", Expect: TableExpectation("sid", "", h.expected)}
}

func (h *swapHarness) saveIntent() {
	h.t.Helper()
	intent := &Intent{Version: intentVersion, Source: "source", Temp: "tmp", Backup: "backup"}
	h.plan().Expect.fill(intent)
	mustNoErr(h.t, h.intents.Save(intent))
}

func (h *swapHarness) checkLog(want ...string) {
	h.t.Helper()
	if strings.Join(h.log, "\n") != strings.Join(want, "\n") {
		h.t.Fatalf("statement order mismatch\n got: %q\nwant: %q", h.log, want)
	}
}

// loggedIntents records intent store calls in the harness log.
type loggedIntents struct {
	h *swapHarness
	*MemIntentStore
}

func (s *loggedIntents) Save(intent *Intent) error {
	s.h.log = append(s.h.log, "intent.save")
	return s.MemIntentStore.Save(intent)
}

func (s *loggedIntents) Remove(table string) error {
	s.h.log = append(s.h.log, "intent.remove")
	return s.MemIntentStore.Remove(table)
}

const (
	sqlSourceToBackup = `RENAME TABLE "source" TO "backup"`
	sqlTempToSource   = `RENAME TABLE "tmp" TO "source"`
	sqlBackupToSource = `RENAME TABLE "backup" TO "source"`
	sqlSourceToTemp   = `RENAME TABLE "source" TO "tmp"`
	sqlDropBackup     = `DROP TABLE "backup"`
	sqlDropTempSafe   = `DROP TABLE IF EXISTS "tmp"`
	sqlDropBackupSafe = `DROP TABLE IF EXISTS "backup"`
)

func replaceTable(ctx context.Context, s *Swapper, db SwapDB, source, tmp, backup, sidColumn, predicate string, expected *TableSnapshot) error {
	verified, err := s.Verify(ctx, db, Plan{
		Source: source, Temp: tmp, Backup: backup, Label: "rewritten table",
		Expect: TableExpectation(sidColumn, predicate, expected),
	})
	if err != nil {
		return err
	}
	return s.Replace(ctx, db, verified)
}

func TestReplaceRejectsChangedSourceBeforeRename(t *testing.T) {
	swapper := &Swapper{Intents: NewMemIntentStore(), Vis: &Visibility{Poll: scriptPoll(1)}}
	execSQL := make([]string, 0, 1)
	db := &fakeDB{
		exec: func(sql string, _ ...any) (pgconn.CommandTag, error) {
			execSQL = append(execSQL, sql)
			return pgconn.CommandTag{}, nil
		},
		queryRow: func(sql string, _ ...any) pgx.Row {
			if strings.Contains(sql, "FROM tables()") {
				return rowOf(int64(0))
			}
			return rowOf(int64(1))
		},
		query: func(sql string, _ ...any) (pgx.Rows, error) {
			switch {
			case strings.Contains(sql, "table_columns"):
				return newRows([][]any{{"sid", "INT", false, true}, {"metric", "DOUBLE", false, false}}), nil
			case strings.Contains(sql, "count(*)"):
				return newRows([][]any{{int32(7), int64(1)}}), nil
			default:
				return newRows([][]any{{int32(7), float64(1.25)}}), nil
			}
		},
	}
	expected := &TableSnapshot{
		Columns:     swapColumns,
		Counts:      map[int32]int64{},
		Fingerprint: testFingerprint(swapColumns, nil),
	}
	err := replaceTable(context.Background(), swapper, db, "source", "tmp", "backup", "sid", "sid = 7", expected)
	if err == nil || !strings.Contains(err.Error(), "before rename") {
		t.Fatalf("changed source error = %v, want pre-rename validation failure", err)
	}
	if len(execSQL) != 1 || execSQL[0] != sqlDropTempSafe {
		t.Fatalf("changed source did not only clean up the temporary table: %v", execSQL)
	}
	var swapErr *SwapError
	if !errors.As(err, &swapErr) || swapErr.Stage != StageVerifySource || !swapErr.ReadFailure {
		t.Fatalf("changed source error = %#v, want a read failure of StageVerifySource", err)
	}
}

func TestReplaceDropsBackupOnlyAfterValidation(t *testing.T) {
	swapper := &Swapper{Intents: NewMemIntentStore(), Vis: &Visibility{}}
	execSQL := make([]string, 0, 3)
	db := &fakeDB{
		exec: func(sql string, _ ...any) (pgconn.CommandTag, error) {
			execSQL = append(execSQL, sql)
			return pgconn.CommandTag{}, nil
		},
		query: func(sql string, _ ...any) (pgx.Rows, error) {
			if strings.Contains(sql, "table_columns") {
				return newRows([][]any{{"sid", "INT", false, true}, {"metric", "DOUBLE", false, false}}), nil
			}
			return newRows(nil), nil
		},
	}
	expected := &TableSnapshot{Columns: swapColumns, Counts: map[int32]int64{}, Fingerprint: testFingerprint(swapColumns, nil)}
	if err := replaceTable(context.Background(), swapper, db, "source", "tmp", "backup", "sid", "", expected); err != nil {
		t.Fatal(err)
	}
	if len(execSQL) != 3 || !strings.HasPrefix(execSQL[0], `RENAME TABLE "source"`) || !strings.HasPrefix(execSQL[1], `RENAME TABLE "tmp"`) || execSQL[2] != sqlDropBackup {
		t.Fatalf("replacement order = %v", execSQL)
	}
}

func TestReplaceKeepsSourcePredicateAfterActivation(t *testing.T) {
	swapper := &Swapper{Intents: NewMemIntentStore(), Vis: &Visibility{}}
	filteredRows := [][]any{{int32(7), float64(1.25)}}
	unfilteredRows := [][]any{{int32(7), float64(1.25)}, {int32(8), float64(9.5)}}
	execSQL := make([]string, 0, 3)
	db := &fakeDB{
		exec: func(sql string, _ ...any) (pgconn.CommandTag, error) {
			execSQL = append(execSQL, sql)
			return pgconn.CommandTag{}, nil
		},
		query: func(sql string, _ ...any) (pgx.Rows, error) {
			switch {
			case strings.Contains(sql, "table_columns"):
				return newRows([][]any{
					{"sid", "INT", false, true},
					{"metric", "DOUBLE", false, false},
				}), nil
			case strings.Contains(sql, "count(*)"):
				if strings.Contains(sql, "WHERE sid = 7") {
					return newRows([][]any{{int32(7), int64(1)}}), nil
				}
				return newRows([][]any{{int32(7), int64(1)}, {int32(8), int64(1)}}), nil
			default:
				if strings.Contains(sql, "WHERE sid = 7") {
					return newRows(filteredRows), nil
				}
				return newRows(unfilteredRows), nil
			}
		},
	}
	expected := &TableSnapshot{
		Columns:     swapColumns,
		Counts:      map[int32]int64{7: 1},
		RowCount:    1,
		Fingerprint: testFingerprint(swapColumns, filteredRows),
	}
	if err := replaceTable(context.Background(), swapper, db, "source", "tmp", "backup", "sid", "sid = 7", expected); err != nil {
		t.Fatalf("replacement with filtered source = %v", err)
	}
	if len(execSQL) != 3 || execSQL[2] != sqlDropBackup {
		t.Fatalf("replacement order = %v", execSQL)
	}
}

func TestReplaceRestoresBackupWhenFinalValidationFails(t *testing.T) {
	swapper := &Swapper{Intents: NewMemIntentStore(), Vis: &Visibility{Poll: scriptPoll(1)}}
	execSQL := make([]string, 0, 4)
	db := &fakeDB{
		exec: func(sql string, _ ...any) (pgconn.CommandTag, error) {
			execSQL = append(execSQL, sql)
			return pgconn.CommandTag{}, nil
		},
		query: func(sql string, _ ...any) (pgx.Rows, error) {
			if strings.Contains(sql, "table_columns") {
				metricType := "DOUBLE"
				if len(execSQL) >= 2 {
					metricType = "FLOAT"
				}
				return newRows([][]any{{"sid", "INT", false, true}, {"metric", metricType, false, false}}), nil
			}
			return newRows(nil), nil
		},
	}
	expected := &TableSnapshot{Columns: swapColumns, Counts: map[int32]int64{}, Fingerprint: testFingerprint(swapColumns, nil)}
	err := replaceTable(context.Background(), swapper, db, "source", "tmp", "backup", "sid", "", expected)
	if err == nil || !strings.Contains(err.Error(), "source restored") {
		t.Fatalf("replacement error = %v, want restored source", err)
	}
	if len(execSQL) != 5 || strings.Contains(joinSQL(execSQL), sqlDropBackup) {
		t.Fatalf("failed replacement deleted backup: %v", execSQL)
	}
	if execSQL[2] != sqlSourceToTemp || execSQL[3] != sqlBackupToSource {
		t.Fatalf("restore order = %v", execSQL)
	}
	if execSQL[4] != sqlDropTempSafe {
		t.Fatalf("temporary table cleanup = %q", execSQL[4])
	}
}

func TestReplaceRejectsCorruptionAfterAnyRow(t *testing.T) {
	columns := []Column{
		{Name: "sid", Type: "INT", UpsertKey: true},
		{Name: "ts", Type: "TIMESTAMP", Designated: true, UpsertKey: true},
		{Name: "metric", Type: "DOUBLE"},
		{Name: "note", Type: "STRING"},
	}
	for _, test := range []struct {
		name      string
		rowCount  int
		corruptAt int
	}{
		{name: "second row", rowCount: 4, corruptAt: 1},
		{name: "sixty-fifth row", rowCount: 65, corruptAt: 64},
	} {
		t.Run(test.name, func(t *testing.T) {
			rows := make([][]any, test.rowCount)
			counts := make(map[int32]int64)
			for i := range rows {
				sid := int32(i%2 + 1)
				metric := any(float64(i) + 0.25)
				if i%5 == 0 {
					metric = nil
				}
				note := any("row")
				if i%3 == 0 {
					note = nil
				}
				rows[i] = []any{sid, time.UnixMilli(int64(100 + i)).UTC(), metric, note}
				counts[sid]++
			}
			if test.rowCount > 2 {
				rows[2] = append([]any(nil), rows[1]...)
				counts = make(map[int32]int64)
				for _, row := range rows {
					counts[row[0].(int32)]++
				}
			}
			actualRows := make([][]any, len(rows))
			for i, row := range rows {
				actualRows[i] = append([]any(nil), row...)
			}
			actualRows[test.corruptAt][2] = float64(999999)
			var valuesCalls int
			var execSQL []string
			db := &fakeDB{
				exec: func(sql string, _ ...any) (pgconn.CommandTag, error) {
					execSQL = append(execSQL, sql)
					return pgconn.CommandTag{}, nil
				},
				query: func(sql string, _ ...any) (pgx.Rows, error) {
					switch {
					case strings.Contains(sql, "table_columns"):
						return newRows([][]any{{"sid", "INT", false, true}, {"ts", "TIMESTAMP", true, true}, {"metric", "DOUBLE", false, false}, {"note", "STRING", false, false}}), nil
					case strings.Contains(sql, "count(*)"):
						return countRows(counts), nil
					default:
						streamRows := rows
						if len(execSQL) >= 2 {
							streamRows = actualRows
						}
						stream := newRows(streamRows)
						stream.valuesCalls = &valuesCalls
						return stream, nil
					}
				},
			}
			expected := &TableSnapshot{
				Columns:     columns,
				Counts:      counts,
				RowCount:    int64(len(rows)),
				Fingerprint: testFingerprint(columns, rows),
			}
			swapper := &Swapper{Intents: NewMemIntentStore(), Vis: &Visibility{Poll: scriptPoll(1)}}

			err := replaceTable(context.Background(), swapper, db, "source", "tmp", "backup", "sid", "", expected)
			if err == nil || !strings.Contains(err.Error(), "source restored") {
				t.Fatalf("corrupt row replacement error = %v, want source restoration", err)
			}
			if valuesCalls != len(rows)*2 {
				t.Fatalf("source and activated fingerprints consumed %d rows, want %d", valuesCalls, len(rows)*2)
			}
			if len(execSQL) != 5 || strings.Contains(joinSQL(execSQL), sqlDropBackup) {
				t.Fatalf("corrupt row was allowed to drop the backup: %v", execSQL)
			}
			if execSQL[2] != sqlSourceToTemp || execSQL[3] != sqlBackupToSource {
				t.Fatalf("corrupt row did not preserve recovery order: %v", execSQL)
			}
			if execSQL[4] != sqlDropTempSafe {
				t.Fatalf("temporary table cleanup = %q", execSQL[4])
			}
		})
	}
}

// Swapper.Verify failing on the source snapshot may only drop the temporary table: the source is never touched and
// no intent exists afterwards.
func TestSwapperVerifyMismatchDropsOnlyTempAndLeavesNoIntent(t *testing.T) {
	h := newSwapHarness(t)
	h.badRead["source"] = true
	_, err := h.swapper.Verify(context.Background(), h.db(), h.plan())
	var swapErr *SwapError
	if err == nil || !errors.As(err, &swapErr) || swapErr.Stage != StageVerifySource || !swapErr.ReadFailure {
		t.Fatalf("Verify error = %v, want a source-verification read failure", err)
	}
	h.checkLog("columns:source", sqlDropTempSafe)
	if h.intents.Pending("source") {
		t.Fatal("failed verification left an intent")
	}
	for _, sql := range h.log {
		if strings.Contains(sql, `"source"`) {
			t.Fatalf("source table was touched: %q", sql)
		}
	}
}

func TestSwapperVerifyRejectsIncompletePlan(t *testing.T) {
	h := newSwapHarness(t)
	for name, mutate := range map[string]func(*Plan){
		"source": func(p *Plan) { p.Source = "" },
		"temp":   func(p *Plan) { p.Temp = "" },
		"backup": func(p *Plan) { p.Backup = "" },
		"expect": func(p *Plan) { p.Expect = nil },
	} {
		plan := h.plan()
		mutate(&plan)
		if _, err := h.swapper.Verify(context.Background(), h.db(), plan); err == nil {
			t.Fatalf("incomplete plan without %s was accepted", name)
		}
	}
	h.checkLog()
}

func TestSwapperReplaceRefusesZeroValueVerifiedPlan(t *testing.T) {
	h := newSwapHarness(t)
	if err := h.swapper.Replace(context.Background(), h.db(), VerifiedPlan{}); err == nil {
		t.Fatal("zero-value VerifiedPlan was accepted")
	}
	h.checkLog()
	if h.intents.Pending("") || h.intents.Pending("source") {
		t.Fatal("refused replace saved an intent")
	}
}

func TestSwapperReplaceSuccessStatementOrder(t *testing.T) {
	h := newSwapHarness(t)
	db := h.db()
	verified, err := h.swapper.Verify(context.Background(), db, h.plan())
	mustNoErr(t, err)
	if verified.Source() != "source" {
		t.Fatalf("VerifiedPlan.Source = %q", verified.Source())
	}
	mustNoErr(t, h.swapper.Replace(context.Background(), db, verified))
	// The intent is durable before the first RENAME, the backup is dropped only after the activated table was
	// verified, and the intent is removed last.
	h.checkLog(
		"columns:source",
		"intent.save",
		sqlSourceToBackup,
		sqlTempToSource,
		"columns:source",
		sqlDropBackup,
		"intent.remove",
	)
	if h.intents.Pending("source") {
		t.Fatal("completed swap left an intent")
	}
}

func TestSwapperReplaceIntentSaveFailureNeverRenames(t *testing.T) {
	h := newSwapHarness(t)
	db := h.db()
	verified, err := h.swapper.Verify(context.Background(), db, h.plan())
	mustNoErr(t, err)
	h.intents.SaveErr = errors.New("disk full")
	err = h.swapper.Replace(context.Background(), db, verified)
	var swapErr *SwapError
	if !errors.Is(err, h.intents.SaveErr) || !errors.As(err, &swapErr) || swapErr.Stage != StageIntent {
		t.Fatalf("Replace error = %v, want StageIntent failure", err)
	}
	h.checkLog("columns:source", "intent.save", sqlDropTempSafe)
}

func TestSwapperReplaceFirstRenameFailureAborts(t *testing.T) {
	h := newSwapHarness(t)
	db := h.db()
	verified, err := h.swapper.Verify(context.Background(), db, h.plan())
	mustNoErr(t, err)
	renameErr := errors.New("rename failed")
	h.execErr = func(sql string) error {
		if sql == sqlSourceToBackup {
			return renameErr
		}
		return nil
	}
	err = h.swapper.Replace(context.Background(), db, verified)
	var swapErr *SwapError
	if !errors.Is(err, renameErr) || !errors.As(err, &swapErr) || swapErr.Stage != StageRename {
		t.Fatalf("Replace error = %v, want StageRename failure", err)
	}
	h.checkLog("columns:source", "intent.save", sqlSourceToBackup, sqlDropTempSafe, "intent.remove")
	if h.intents.Pending("source") {
		t.Fatal("aborted swap left an intent")
	}
}

func TestSwapperReplaceRenameTempFailureRestoresBackupAndClearsIntent(t *testing.T) {
	h := newSwapHarness(t)
	db := h.db()
	verified, err := h.swapper.Verify(context.Background(), db, h.plan())
	mustNoErr(t, err)
	activateErr := errors.New("activate failed")
	h.execErr = func(sql string) error {
		if sql == sqlTempToSource {
			return activateErr
		}
		return nil
	}
	err = h.swapper.Replace(context.Background(), db, verified)
	var swapErr *SwapError
	if !errors.Is(err, activateErr) || !errors.As(err, &swapErr) || swapErr.Stage != StageActivate {
		t.Fatalf("Replace error = %v, want StageActivate failure", err)
	}
	if !strings.Contains(err.Error(), "source restored") {
		t.Fatalf("Replace error = %v, want restored source", err)
	}
	h.checkLog("columns:source", "intent.save", sqlSourceToBackup, sqlTempToSource, sqlBackupToSource, sqlDropTempSafe, "intent.remove")
	if h.intents.Pending("source") {
		t.Fatal("rolled back swap left an intent")
	}
}

func TestSwapperReplaceRenameTempFailureWithFailedRestoreKeepsIntent(t *testing.T) {
	h := newSwapHarness(t)
	db := h.db()
	verified, err := h.swapper.Verify(context.Background(), db, h.plan())
	mustNoErr(t, err)
	h.execErr = func(sql string) error {
		if sql == sqlTempToSource || sql == sqlBackupToSource {
			return errors.New("rename failed")
		}
		return nil
	}
	if err := h.swapper.Replace(context.Background(), db, verified); err == nil || !strings.Contains(err.Error(), "restore source failed") {
		t.Fatalf("Replace error = %v, want failed restore", err)
	}
	if !h.intents.Pending("source") {
		t.Fatal("unrestored swap lost its recovery intent")
	}
	for _, sql := range h.log {
		if strings.HasPrefix(sql, "DROP") {
			t.Fatalf("a table was dropped although the source was not restored: %v", h.log)
		}
	}
}

func TestSwapperReplaceRenameTempFailureWithFailedTempCleanupKeepsIntent(t *testing.T) {
	h := newSwapHarness(t)
	db := h.db()
	verified, err := h.swapper.Verify(context.Background(), db, h.plan())
	mustNoErr(t, err)
	h.execErr = func(sql string) error {
		switch sql {
		case sqlTempToSource:
			return errors.New("activate failed")
		case sqlDropTempSafe:
			return errors.New("drop failed")
		}
		return nil
	}
	err = h.swapper.Replace(context.Background(), db, verified)
	if err == nil || !strings.Contains(err.Error(), "temporary cleanup failed") {
		t.Fatalf("Replace error = %v, want temporary cleanup failure", err)
	}
	if !h.intents.Pending("source") {
		t.Fatal("failed temp cleanup cleared the recovery intent")
	}
	if h.log[len(h.log)-1] == "intent.remove" {
		t.Fatalf("intent was removed after the failed cleanup: %v", h.log)
	}
}

func TestSwapperReplaceActivatedVerificationFailureMovesTablesBack(t *testing.T) {
	h := newSwapHarness(t)
	db := h.db()
	verified, err := h.swapper.Verify(context.Background(), db, h.plan())
	mustNoErr(t, err)
	// After the second RENAME the activated source reads back a different schema.
	h.afterExec = func(sql string) {
		if sql == sqlTempToSource {
			h.badRead["source"] = true
		}
		if sql == sqlBackupToSource {
			h.badRead["source"] = false
		}
	}
	err = h.swapper.Replace(context.Background(), db, verified)
	var swapErr *SwapError
	if err == nil || !errors.As(err, &swapErr) || swapErr.Stage != StageVerifyActivated || !swapErr.ReadFailure {
		t.Fatalf("Replace error = %v, want a StageVerifyActivated read failure", err)
	}
	h.checkLog(
		"columns:source",
		"intent.save",
		sqlSourceToBackup,
		sqlTempToSource,
		"columns:source",
		sqlSourceToTemp,
		sqlBackupToSource,
		sqlDropTempSafe,
		"intent.remove",
	)
	if h.intents.Pending("source") {
		t.Fatal("rolled back swap left an intent")
	}
}

func TestSwapperReplaceActivatedVerificationFailureWithFailedTempCleanupKeepsIntent(t *testing.T) {
	h := newSwapHarness(t)
	db := h.db()
	verified, err := h.swapper.Verify(context.Background(), db, h.plan())
	mustNoErr(t, err)
	h.afterExec = func(sql string) {
		if sql == sqlTempToSource {
			h.badRead["source"] = true
		}
	}
	h.execErr = func(sql string) error {
		if sql == sqlDropTempSafe {
			return errors.New("drop failed")
		}
		return nil
	}
	err = h.swapper.Replace(context.Background(), db, verified)
	if err == nil || !strings.Contains(err.Error(), "temporary cleanup failed") {
		t.Fatalf("Replace error = %v, want temporary cleanup failure", err)
	}
	if !h.intents.Pending("source") {
		t.Fatal("failed temp cleanup cleared the recovery intent")
	}
	if strings.Contains(joinSQL(h.log), sqlDropBackup) {
		t.Fatalf("backup dropped although the activated table was not verified: %v", h.log)
	}
}

func TestSwapperReplaceBackupDropFailureKeepsIntent(t *testing.T) {
	h := newSwapHarness(t)
	db := h.db()
	verified, err := h.swapper.Verify(context.Background(), db, h.plan())
	mustNoErr(t, err)
	h.execErr = func(sql string) error {
		if sql == sqlDropBackup {
			return errors.New("drop failed")
		}
		return nil
	}
	err = h.swapper.Replace(context.Background(), db, verified)
	var swapErr *SwapError
	if err == nil || !errors.As(err, &swapErr) || swapErr.Stage != StageCleanup {
		t.Fatalf("Replace error = %v, want StageCleanup failure", err)
	}
	if !h.intents.Pending("source") {
		t.Fatal("failed backup drop cleared the recovery intent")
	}
}

func TestSwapperAbortKeepsIntentWhenTempDropFails(t *testing.T) {
	h := newSwapHarness(t)
	h.saveIntent()
	cause := errors.New("cause")
	h.execErr = func(string) error { return errors.New("drop failed") }
	err := h.swapper.Abort(context.Background(), h.db(), "source", "tmp", cause)
	if !errors.Is(err, cause) || !strings.Contains(err.Error(), "recovery intent retained") {
		t.Fatalf("Abort error = %v", err)
	}
	if !h.intents.Pending("source") {
		t.Fatal("failed temp drop cleared the recovery intent")
	}

	h.execErr = nil
	if err := h.swapper.Abort(context.Background(), h.db(), "source", "tmp", cause); !errors.Is(err, cause) {
		t.Fatalf("Abort error = %v, want the cause", err)
	}
	if h.intents.Pending("source") {
		t.Fatal("successful abort kept the intent")
	}
}

// TestSwapperReconcileMatrix covers every table-state combination of an interrupted swap: which tables exist,
// which of them still reproduce the snapshot, the exact statements that finish or undo the swap, and whether the
// recovery intent is cleared.
func TestSwapperReconcileMatrix(t *testing.T) {
	type tables struct{ source, temp, backup bool }
	tests := []struct {
		name    string
		exist   tables
		bad     []string // tables whose verification read mismatches
		want    []string // expected log
		wantErr string   // non-empty: Reconcile must fail with this text and keep the intent
	}{
		{
			name:  "source+temp drops the temp after verifying the source",
			exist: tables{source: true, temp: true},
			want:  []string{"columns:source", sqlDropTempSafe, "intent.remove"},
		},
		{
			name:    "source+temp with unverified source keeps everything",
			exist:   tables{source: true, temp: true},
			bad:     []string{"source"},
			want:    []string{"columns:source"},
			wantErr: "reconcile rewrite source before temporary cleanup",
		},
		{
			name:  "temp+backup resumes the activation",
			exist: tables{temp: true, backup: true},
			want:  []string{"columns:tmp", sqlTempToSource, "columns:source", sqlDropBackupSafe, "intent.remove"},
		},
		{
			name:  "temp+backup with bad temp restores the backup",
			exist: tables{temp: true, backup: true},
			bad:   []string{"tmp"},
			want:  []string{"columns:tmp", "columns:backup", sqlBackupToSource, "columns:source", sqlDropTempSafe, "intent.remove"},
		},
		{
			name:    "temp+backup with nothing verified is left alone",
			exist:   tables{temp: true, backup: true},
			bad:     []string{"tmp", "backup"},
			want:    []string{"columns:tmp", "columns:backup"},
			wantErr: "neither rewrite temp nor backup is verified",
		},
		{
			name:  "source+backup with activated source drops the backup",
			exist: tables{source: true, backup: true},
			want:  []string{"columns:source", sqlDropBackupSafe, "intent.remove"},
		},
		{
			name:  "source+backup with bad source moves it aside and restores the backup",
			exist: tables{source: true, backup: true},
			bad:   []string{"source"},
			want:  []string{"columns:source", "columns:backup", sqlSourceToTemp, sqlBackupToSource, "columns:source", sqlDropTempSafe, "intent.remove"},
		},
		{
			name:    "source+backup with nothing verified is left alone",
			exist:   tables{source: true, backup: true},
			bad:     []string{"source", "backup"},
			want:    []string{"columns:source", "columns:backup"},
			wantErr: "activated rewrite and backup are both unverified",
		},
		{
			name:  "lone backup is restored",
			exist: tables{backup: true},
			want:  []string{"columns:backup", sqlBackupToSource, "columns:source", "intent.remove"},
		},
		{
			name:    "lone unverified backup is never renamed",
			exist:   tables{backup: true},
			bad:     []string{"backup"},
			want:    []string{"columns:backup"},
			wantErr: "verify lone rewrite backup",
		},
		{
			name:  "lone temp is activated",
			exist: tables{temp: true},
			want:  []string{"columns:tmp", sqlTempToSource, "columns:source", "intent.remove"},
		},
		{
			name:    "lone unverified temp is never renamed",
			exist:   tables{temp: true},
			bad:     []string{"tmp"},
			want:    []string{"columns:tmp"},
			wantErr: "verify lone rewrite temp",
		},
		{
			name:  "lone source only clears the intent",
			exist: tables{source: true},
			want:  []string{"columns:source", "intent.remove"},
		},
		{
			name:    "ambiguous: no table exists",
			want:    nil,
			wantErr: "ambiguous QuestDB rewrite state",
		},
		{
			name:    "ambiguous: all three tables exist",
			exist:   tables{source: true, temp: true, backup: true},
			want:    nil,
			wantErr: "ambiguous QuestDB rewrite state",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newSwapHarness(t)
			h.saveIntent()
			h.exists = map[string]bool{"source": test.exist.source, "tmp": test.exist.temp, "backup": test.exist.backup}
			for _, name := range test.bad {
				h.badRead[name] = true
			}
			// A restored source reads back as the good table again.
			h.afterExec = func(sql string) {
				if sql == sqlBackupToSource || sql == sqlTempToSource {
					h.badRead["source"] = false
				}
			}
			err := h.swapper.Reconcile(context.Background(), h.db(), "source")
			if test.wantErr == "" {
				mustNoErr(t, err)
				if h.intents.Pending("source") {
					t.Fatal("reconciled swap kept its intent")
				}
			} else {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("Reconcile error = %v, want %q", err, test.wantErr)
				}
				if !h.intents.Pending("source") {
					t.Fatal("failed reconcile cleared the recovery intent")
				}
			}
			h.checkLog(test.want...)
		})
	}
}

func TestSwapperReconcileWithoutIntentDoesNothing(t *testing.T) {
	h := newSwapHarness(t)
	mustNoErr(t, h.swapper.Reconcile(context.Background(), h.db(), "source"))
	h.checkLog()
}

func TestSwapperReconcileFailedDropKeepsIntent(t *testing.T) {
	h := newSwapHarness(t)
	h.saveIntent()
	h.exists = map[string]bool{"source": true, "tmp": true}
	h.execErr = func(string) error { return errors.New("drop failed") }
	if err := h.swapper.Reconcile(context.Background(), h.db(), "source"); err == nil {
		t.Fatal("failed temp drop was reported as reconciled")
	}
	if !h.intents.Pending("source") {
		t.Fatal("failed temp drop cleared the recovery intent")
	}
}
