package orm

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/qdbx"
	"github.com/jackc/pgx/v5"
)

// schemaLockSession is a scripted advisory-lock session.
type schemaLockSession struct {
	calls     []string
	tryLocked bool
	lockErr   error
	unlocked  bool
	unlockErr error
	destroyed *bool
}

func (s *schemaLockSession) Exec(_ context.Context, sql string, _ ...any) error {
	s.calls = append(s.calls, sql)
	return s.lockErr
}

func (s *schemaLockSession) QueryBool(_ context.Context, sql string, _ ...any) (bool, error) {
	s.calls = append(s.calls, sql)
	if strings.Contains(sql, "pg_advisory_unlock") {
		return s.unlocked, s.unlockErr
	}
	return s.tryLocked, nil
}

func (s *schemaLockSession) Release(destroy bool) {
	s.calls = append(s.calls, "release")
	s.destroyed = &destroy
}

func runSchemaLockSession(s *schemaLockSession, fn func() error) error {
	return withPgSchemaLockSession(context.Background(), func(context.Context) (pgLockSession, error) { return s, nil }, fn)
}

func TestPgSchemaLockWrapsSetup(t *testing.T) {
	// free lock: taken, setup runs inside, unlocked, session returned to the pool
	s := &schemaLockSession{tryLocked: true, unlocked: true}
	setupErr := errors.New("setup failed")
	err := runSchemaLockSession(s, func() error {
		s.calls = append(s.calls, "setup")
		return setupErr
	})
	want := []string{"SELECT pg_try_advisory_lock($1)", "setup", "SELECT pg_advisory_unlock($1)", "release"}
	if !errors.Is(err, setupErr) || strings.Join(s.calls, "|") != strings.Join(want, "|") || *s.destroyed {
		t.Fatalf("err=%v destroyed=%v calls=%v", err, *s.destroyed, s.calls)
	}

	// lock held by another process: this one waits for it before the setup
	s = &schemaLockSession{tryLocked: false, unlocked: true}
	if err := runSchemaLockSession(s, func() error { s.calls = append(s.calls, "setup"); return nil }); err != nil {
		t.Fatal(err)
	}
	want = []string{"SELECT pg_try_advisory_lock($1)", "SELECT pg_advisory_lock($1)", "setup", "SELECT pg_advisory_unlock($1)", "release"}
	if strings.Join(s.calls, "|") != strings.Join(want, "|") {
		t.Fatalf("calls=%v", s.calls)
	}
}

func TestPgSchemaLockNeverLeaksTheLock(t *testing.T) {
	// a failed (cancelled) wait: the setup does not run and the session is closed, a late grant dies with it
	s := &schemaLockSession{lockErr: context.Canceled}
	ran := false
	err := runSchemaLockSession(s, func() error { ran = true; return nil })
	if !errors.Is(err, context.Canceled) || ran || s.destroyed == nil || !*s.destroyed {
		t.Fatalf("err=%v ran=%v destroyed=%v", err, ran, s.destroyed)
	}
	// an unlock that fails or reports "not held": the session is closed instead of going back to the pool
	for _, s := range []*schemaLockSession{
		{tryLocked: true, unlockErr: errors.New("connection lost")},
		{tryLocked: true, unlocked: false},
	} {
		if err := runSchemaLockSession(s, func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		if s.destroyed == nil || !*s.destroyed {
			t.Fatalf("session kept after a failed unlock: %v", s.calls)
		}
	}
}

func TestQuestSchemaSetupLeaseIsExclusive(t *testing.T) {
	storage := testStorage(t, true)
	root := t.TempDir()
	unlock, err := lockQuestSchemaSetup(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	// a second setup on the same storage waits; here it gives up with its context
	ctx, cancel := context.WithTimeout(context.Background(), 5*qdbx.LockPollInterval)
	_, err = lockQuestSchemaSetup(ctx, root)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second setup lease: %v, want a wait that ends with the context", err)
	}
	// and gets the lease as soon as the first setup is done
	got := make(chan error, 1)
	go func() {
		second, err := lockQuestSchemaSetup(context.Background(), root)
		if err == nil {
			second()
		}
		got <- err
	}()
	select {
	case err := <-got:
		t.Fatalf("second setup did not wait for the first: %v", err)
	case <-time.After(5 * qdbx.LockPollInterval):
	}
	unlock()
	select {
	case err := <-got:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second setup never got the released lease")
	}
	// the schema lease does not exclude the table leases the setup takes next
	unlock, err = lockQuestSchemaSetup(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	unlockTables, err := storage.lockAllCompactTablesRead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	unlockTables()
	// a storage without identity has no lease to take
	if noop, err := lockQuestSchemaSetup(context.Background(), ""); err != nil {
		t.Fatal(err)
	} else {
		noop()
	}
}

// schemaVersionRow / schemaVersionDB replay what `select max(version)` returns read after read.
type schemaVersionRow struct {
	version *int64
	err     error
}

func (r schemaVersionRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*dest[0].(**int64) = r.version
	return nil
}

type schemaVersionDB struct {
	reads []*int64 // the last entry repeats
	err   error
	calls int
}

func (db *schemaVersionDB) QueryRow(context.Context, string, ...any) pgx.Row {
	idx := min(db.calls, len(db.reads)-1)
	db.calls++
	if db.err != nil {
		return schemaVersionRow{err: db.err}
	}
	return schemaVersionRow{version: db.reads[idx]}
}

// The version markers of a QuestDB setup are WAL rows. The setup returns (and frees its lease for the next
// process) only once they can be read; a timeout or a read failure is an error, never "nothing to wait for".
func TestQuestSchemaVersionVisibilityWait(t *testing.T) {
	v := func(n int64) *int64 { return &n }
	storage := testStorage(t, true, compactWaitScript(4))

	// empty table, then an older version, then the written one
	db := &schemaVersionDB{reads: []*int64{nil, v(7), v(9)}}
	if err := storage.waitQuestSchemaVersionVisible(context.Background(), db, 9); err != nil || db.calls != 3 {
		t.Fatalf("visible on the third read: err=%v reads=%d", err, db.calls)
	}
	// never visible within the timeout
	db = &schemaVersionDB{reads: []*int64{v(7)}}
	err := storage.waitQuestSchemaVersionVisible(context.Background(), db, 9)
	if err == nil || !strings.Contains(err.Error(), "schema version 9 is not visible") || db.calls != 4 {
		t.Fatalf("timeout: err=%v reads=%d", err, db.calls)
	}
	// a failing probe is reported, not treated as visible
	db = &schemaVersionDB{reads: []*int64{nil}, err: errors.New("table is suspended")}
	if err := storage.waitQuestSchemaVersionVisible(context.Background(), db, 9); err == nil || !strings.Contains(err.Error(), "suspended") {
		t.Fatalf("probe failure: %v", err)
	}
}
