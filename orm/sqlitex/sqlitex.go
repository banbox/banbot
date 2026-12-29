// Package sqlitex is the SQLite infrastructure of the order (ormo) and task (ormu) stores: a Registry that owns
// the connection pools of one runtime, schema initialization, WAL setup, busy retry and the TrackedDB handle
// that reports connections held past their timeout. It knows nothing of the time-series databases (orm).
package sqlitex

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/internal/sqlreclaim"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
	_ "modernc.org/sqlite"
)

// Source describes the schema of one kind of database file. Trade and publication databases may point at the
// same file during tests or migrations, but they never share a pool or a one-time initialization marker.
type Source struct {
	// Name identifies the source inside a Registry.
	Name string
	// Schema is the idempotent DDL that creates the tables.
	Schema string
	// Probe is a table whose absence marks an uninitialized file.
	Probe string
	// Reapply runs Schema again whenever a writer opens an existing file, so new tables and indexes appear on
	// upgrade.
	Reapply bool
}

// TrackedDB is a handle on a shared pool that reports itself when it is still open after its timeout. Close
// releases the handle only: the pool belongs to the Registry.
type TrackedDB struct {
	*sql.DB
	acquireTime time.Time
	timeoutMs   int64
	path        string
	stack       string
	closed      bool
	mu          sync.Mutex
}

// Close marks the handle closed. The underlying pool stays open for other handles.
func (t *TrackedDB) Close() error {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	return nil
}

// IsClosed reports whether the handle has been closed.
func (t *TrackedDB) IsClosed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed
}

// Registry owns the SQLite pools and the schema-initialization markers of one runtime. The zero value is not
// usable; create it with NewRegistry.
type Registry struct {
	mu     sync.Mutex
	pools  map[string]*sql.DB
	inited map[string]bool
	// maint stops the space maintenance of the write pools (sqlreclaim.Maintain) and waits for it.
	maintCtx    context.Context
	maintCancel context.CancelFunc
	maintWG     sync.WaitGroup
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	ctx, cancel := context.WithCancel(context.Background()) // lifetime root of the pool maintenance, cancelled by Close
	return &Registry{pools: make(map[string]*sql.DB), inited: make(map[string]bool), maintCtx: ctx, maintCancel: cancel}
}

// Close closes every pool of the registry. Handles opened before must not be used afterwards.
func (r *Registry) Close() error {
	r.maintCancel() // a slice in progress finishes before its pool closes
	r.maintWG.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	var first error
	for key, db := range r.pools {
		if err := db.Close(); err != nil && first == nil {
			first = err
		}
		delete(r.pools, key)
	}
	clear(r.inited)
	return first
}

// Open returns a handle on the pool of (src, path, write), creating and initializing the pool on first use.
// timeoutMs is both the SQLite busy timeout and the time after which a still-open handle is logged.
func (r *Registry) Open(ctx context.Context, src *Source, path string, write bool, timeoutMs int64) (*TrackedDB, *errs.Error) {
	key := src.Name + "\x00" + path
	if write {
		key += ":write"
	} else {
		key += ":read"
	}
	r.mu.Lock()
	if err := ctx.Err(); err != nil {
		r.mu.Unlock()
		return nil, errs.New(core.ErrDbConnFail, err)
	}
	db, exists := r.pools[key]
	if !exists {
		var err *errs.Error
		if db, err = r.openPool(ctx, src, path, write, timeoutMs); err != nil {
			r.mu.Unlock()
			return nil, err
		}
		r.pools[key] = db
		if write {
			r.startMaintenance(db, path)
		}
	}
	r.mu.Unlock()

	tracked := &TrackedDB{
		DB:          db,
		acquireTime: time.Now(),
		timeoutMs:   timeoutMs,
		path:        path,
		stack:       errs.CallStack(3, 20),
	}
	if timeoutMs > 0 {
		goroutine.Detached("sqlitex.Registry.Open", func() { monitorTimeout(tracked) })
	}
	return tracked, nil
}

// startMaintenance runs the periodic space check of a write pool (r.mu held).
func (r *Registry) startMaintenance(db *sql.DB, path string) {
	r.maintWG.Add(1)
	goroutine.Go(r.maintCtx, "sqlitex.Registry.reclaim", func() {
		defer r.maintWG.Done()
		sqlreclaim.Maintain(r.maintCtx, func() *sql.DB { return db }, sqlreclaim.Options{Path: path, Name: filepath.Base(path)})
	})
}

// openPool opens one pool and initializes the schema once per (source, path). The caller holds r.mu, which also
// serializes the initialization of fresh files.
func (r *Registry) openPool(ctx context.Context, src *Source, path string, write bool, timeoutMs int64) (*sql.DB, *errs.Error) {
	if timeoutMs <= 0 {
		timeoutMs = 5000
	}
	// Keep the lock timeout explicit before other per-connection pragmas.
	openFlag := fmt.Sprintf("_pragma=busy_timeout(%d)", timeoutMs)
	openFlag += "&_pragma=synchronous(NORMAL)&_pragma=cache_size(-64000)"
	openFlag += "&_pragma=mmap_size(300000000)"
	if write {
		// Born incremental, WAL bounded (the space policy of every SQLite file, sqlreclaim package).
		for _, p := range sqlreclaim.OpenPragmas() {
			openFlag += "&_pragma=" + p
		}
		openFlag += "&cache=shared&mode=rwc"
	} else {
		openFlag += "&mode=ro"
	}
	db, err_ := sql.Open("sqlite", fmt.Sprintf("file:%s?%s", path, openFlag))
	if err_ != nil {
		return nil, errs.New(core.ErrDbConnFail, err_)
	}
	if write {
		// SQLite WAL admits one writer at a time: more connections only contend on the file lock, and an idle
		// writer would block other processes.
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(0)
	} else {
		db.SetMaxOpenConns(4)
		db.SetMaxIdleConns(1)
	}
	// Short lifetimes give other processes a chance at the lock.
	db.SetConnMaxLifetime(30 * time.Second)
	db.SetConnMaxIdleTime(1 * time.Second)
	if write {
		if err_ = enableWAL(ctx, db, time.Duration(timeoutMs)*time.Millisecond); err_ != nil {
			_ = db.Close()
			return nil, errs.New(core.ErrDbExecFail, err_)
		}
	}
	initKey := src.Name + "\x00" + path
	if r.inited[initKey] {
		return db, nil
	}
	var count int
	err_ = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name=?;", src.Probe).Scan(&count)
	switch {
	case err_ == nil && count > 0:
		if write && src.Reapply {
			if _, err_ = db.Exec(src.Schema); err_ != nil {
				_ = db.Close()
				return nil, errs.New(core.ErrDbExecFail, err_)
			}
		}
	case write:
		log.Info("init sqlite structure", zap.String("path", path))
		if err_ = createSchema(ctx, db, src, time.Duration(timeoutMs)*time.Millisecond); err_ != nil {
			_ = db.Close()
			return nil, errs.New(core.ErrDbExecFail, err_)
		}
	case err_ != nil:
		_ = db.Close()
		return nil, errs.New(core.ErrDbExecFail, err_)
	default:
		_ = db.Close()
		return nil, errs.NewMsg(core.ErrDbExecFail, "db is empty: %v", path)
	}
	r.inited[initKey] = true
	if write {
		// the schema exists: convert a file of an older build and give back what it already holds free
		sqlreclaim.Prepare(ctx, db, sqlreclaim.Options{Path: path, Name: src.Name})
	}
	return db, nil
}

// createSchema initializes a new file once, even when another registry or process opens it at the same time.
func createSchema(ctx context.Context, db *sql.DB, src *Source, timeout time.Duration) error {
	return WithImmediateTx(ctx, db, timeout, func(conn *sql.Conn) error {
		var count int
		err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name=?;", src.Probe).Scan(&count)
		if err != nil || count > 0 {
			return err
		}
		_, err = conn.ExecContext(ctx, src.Schema)
		return err
	})
}

type errorCoder interface {
	Code() int
}

func enableWAL(ctx context.Context, db *sql.DB, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return retryBusy(ctx, 50*time.Millisecond, func() error {
		_, err := db.Exec("PRAGMA journal_mode = WAL")
		return err
	})
}

// retryBusy runs fn again after delay while it fails with SQLITE_BUSY and ctx is alive.
func retryBusy(ctx context.Context, delay time.Duration, fn func() error) error {
	for {
		err := fn()
		if err == nil || !isBusy(err) {
			return err
		}
		if ctx.Err() != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(delay):
		}
	}
}

// monitorTimeout logs the creation stack of a handle that is still open after its timeout.
func monitorTimeout(tracked *TrackedDB) {
	timeout := time.Duration(tracked.timeoutMs) * time.Millisecond
	time.Sleep(timeout)
	if !tracked.IsClosed() {
		log.Error("SQLite handle open longer than timeout",
			zap.String("path", tracked.path),
			zap.Duration("timeout", timeout),
			zap.Duration("held_for", time.Since(tracked.acquireTime)),
			zap.String("stack", tracked.stack))
	}
}

// IfParam is one optional condition of a dynamically built query: Tpl (with one %d placeholder number) is
// appended when Cond holds, and Val is then bound.
type IfParam struct {
	Cond bool
	Val  interface{}
	Tpl  string
}

// BuildQuery appends the templates of the fields whose condition holds to b, numbering the placeholders from
// start, and returns the extended parameters and the next placeholder number.
func BuildQuery(b *strings.Builder, params []interface{}, start int, fields []IfParam) ([]interface{}, int) {
	for _, f := range fields {
		if f.Cond {
			b.WriteString(fmt.Sprintf(f.Tpl, start))
			params = append(params, f.Val)
			start++
		}
	}
	return params, start
}
