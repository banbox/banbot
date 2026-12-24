// Package calllog records which tools AI clients called on the live MCP endpoint of a robot, so an
// account administrator can see what a connected client did. It stores no arguments and no results.
package calllog

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
	_ "modernc.org/sqlite"
)

// Filename is the database of the call log in the data directory.
const Filename = "live-mcp-calls.sqlite"

const (
	DefaultRetentionDays = 30
	maxRetentionDays     = 365
	DefaultMaxRows       = 20000
	maxMaxRows           = 200000

	queueSize  = 1024
	batchSize  = 64
	pruneBatch = 500
	// prunePasses bounds the delete batches of one account in one pruning round.
	prunePasses = 40
	pruneEvery  = 10 * time.Minute
	closeWait   = 2 * time.Second
)

const schema = `
CREATE TABLE IF NOT EXISTS mcp_calls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account TEXT NOT NULL,
    at_ms INTEGER NOT NULL,
    tool TEXT NOT NULL,
    level TEXT NOT NULL,
    class TEXT NOT NULL,
    key_id TEXT NOT NULL,
    client TEXT NOT NULL,
    outcome TEXT NOT NULL,
    error TEXT NOT NULL,
    duration_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS mcp_calls_recent ON mcp_calls (account, at_ms, id);
`

// Entry is one recorded tool call.
type Entry struct {
	Account string `json:"-"`
	AtMS    int64  `json:"at_ms"`
	Tool    string `json:"tool"`
	// Level is the permission the tool needs and Class is read or write; both empty for an unknown tool.
	Level string `json:"level"`
	Class string `json:"class"`
	KeyID string `json:"key_id,omitempty"`
	// Client is the label of the API key, or the name the client reported about itself.
	Client string `json:"client"`
	// Outcome is "ok" or the error code.
	Outcome    string `json:"outcome"`
	Error      string `json:"error,omitempty"`
	DurationMS int64  `json:"duration_ms"`
}

// Options bounds a log. Zero values select the defaults.
type Options struct {
	Dir           string
	Disabled      bool
	RetentionDays int
	MaxRows       int
}

// Log is a bounded, asynchronous call record. Record never blocks and does no I/O.
type Log struct {
	opts    Options
	queue   chan Entry
	flush   chan chan struct{}
	quit    chan struct{}
	done    chan struct{}
	start   sync.Once
	stop    sync.Once
	closed  atomic.Bool
	dropped atomic.Uint64

	mu sync.Mutex // guards db
	db *sql.DB
}

// New returns a log; nothing is opened or started before the first use.
func New(opts Options) *Log {
	if opts.RetentionDays <= 0 {
		opts.RetentionDays = DefaultRetentionDays
	}
	opts.RetentionDays = min(opts.RetentionDays, maxRetentionDays)
	if opts.MaxRows <= 0 {
		opts.MaxRows = DefaultMaxRows
	}
	opts.MaxRows = min(opts.MaxRows, maxMaxRows)
	return &Log{opts: opts, queue: make(chan Entry, queueSize), flush: make(chan chan struct{}),
		quit: make(chan struct{}), done: make(chan struct{})}
}

// Enabled says whether calls are being recorded.
func (l *Log) Enabled() bool { return l != nil && !l.opts.Disabled }

// RetentionDays is how long a record is kept and shown.
func (l *Log) RetentionDays() int { return l.opts.RetentionDays }

// Dropped counts the records lost to a full queue or a failed write.
func (l *Log) Dropped() uint64 { return l.dropped.Load() }

// Record queues one entry; a full queue drops it and counts the loss.
func (l *Log) Record(e Entry) {
	if !l.Enabled() || l.closed.Load() {
		return
	}
	l.start.Do(func() { goroutine.Detached("calllog.run", l.run) })
	select {
	case l.queue <- e:
	default:
		l.dropped.Add(1)
	}
}

// Close writes what is queued, waiting a short time at most.
func (l *Log) Close() {
	if l == nil {
		return
	}
	l.stop.Do(func() {
		l.closed.Store(true)
		l.start.Do(func() { close(l.done) })
		close(l.quit)
		select {
		case <-l.done:
		case <-time.After(closeWait):
			return
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.db != nil {
			_ = l.db.Close()
			l.db = nil
		}
	})
}

// wait returns once the entries queued before it are written, or ctx ends.
func (l *Log) wait(ctx context.Context) {
	l.start.Do(func() { goroutine.Detached("calllog.run", l.run) })
	ack := make(chan struct{})
	select {
	case l.flush <- ack:
	case <-l.done:
		return
	case <-ctx.Done():
		return
	}
	select {
	case <-ack:
	case <-l.done:
	case <-ctx.Done():
	}
}

func (l *Log) run() {
	defer close(l.done)
	ticker := time.NewTicker(pruneEvery)
	defer ticker.Stop()
	unpruned := -1 // prune along with the first write after a start
	drain := func(first ...Entry) {
		batch := first
		// only what is queued now, so a busy producer cannot hold a flush back
		for n := len(l.queue); n > 0; n-- {
			batch = append(batch, <-l.queue)
			if len(batch) >= batchSize {
				l.write(batch)
				unpruned, batch = countUp(unpruned, len(batch)), batch[:0]
			}
		}
		if len(batch) > 0 {
			l.write(batch)
			unpruned = countUp(unpruned, len(batch))
		}
		if unpruned < 0 || unpruned >= min(pruneBatch, l.opts.MaxRows) {
			l.prune()
			unpruned = 0
		}
	}
	for {
		select {
		case e := <-l.queue:
			drain(e)
		case ack := <-l.flush:
			if len(l.queue) > 0 {
				drain()
			}
			close(ack)
		case <-ticker.C:
			l.prune()
		case <-l.quit:
			if len(l.queue) > 0 {
				drain()
			}
			return
		}
	}
}

// countUp adds n written entries, keeping the "prune now" mark.
func countUp(unpruned, n int) int {
	if unpruned < 0 {
		return unpruned
	}
	return unpruned + n
}

// open returns the database; without create a missing file yields nil.
func (l *Log) open(create bool) (*sql.DB, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.db != nil {
		return l.db, nil
	}
	if !filepath.IsAbs(l.opts.Dir) {
		return nil, errors.New("call log requires an absolute data directory")
	}
	path := filepath.Join(l.opts.Dir, Filename)
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if !create {
			return nil, nil
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, err
		}
		if err := file.Close(); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	case !info.Mode().IsRegular():
		return nil, errors.New("call log requires a regular database file")
	}
	dbPath := filepath.ToSlash(path)
	if dbPath[0] != '/' {
		dbPath = "/" + dbPath
	}
	options := url.Values{
		"mode":    {"rw"},
		"_pragma": {"busy_timeout(2000)", "journal_mode(WAL)", "synchronous(NORMAL)"},
		"_txlock": {"immediate"},
	}
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: dbPath, RawQuery: options.Encode()}).String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, err
	}
	l.db = db
	return db, nil
}

func (l *Log) write(batch []Entry) {
	err := func() (err error) {
		defer goroutine.Capture("calllog.write", &err)
		db, err := l.open(true)
		if err != nil {
			return err
		}
		tx, err := db.Begin()
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		for _, e := range batch {
			if _, err := tx.Exec(`INSERT INTO mcp_calls (account, at_ms, tool, level, class, key_id, client, outcome, error, duration_ms)
				VALUES (?,?,?,?,?,?,?,?,?,?)`, e.Account, e.AtMS, e.Tool, e.Level, e.Class, e.KeyID, e.Client, e.Outcome, e.Error, e.DurationMS); err != nil {
				return err
			}
		}
		return tx.Commit()
	}()
	if err != nil {
		l.dropped.Add(uint64(len(batch)))
		log.Warn("write MCP call log", zap.Error(err))
	}
}

func (l *Log) cutoff() int64 {
	return time.Now().AddDate(0, 0, -l.opts.RetentionDays).UnixMilli()
}

// prune deletes expired rows and the oldest rows above the cap of each account, in bounded batches.
func (l *Log) prune() {
	err := func() (err error) {
		defer goroutine.Capture("calllog.prune", &err)
		db, err := l.open(false)
		if db == nil {
			return err
		}
		rows, err := db.Query(`SELECT DISTINCT account FROM mcp_calls`)
		if err != nil {
			return err
		}
		var accounts []string
		for rows.Next() {
			var account string
			if err := rows.Scan(&account); err != nil {
				_ = rows.Close()
				return err
			}
			accounts = append(accounts, account)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		for _, account := range accounts {
			if err := deleteBatches(db, `DELETE FROM mcp_calls WHERE id IN (SELECT id FROM mcp_calls
				WHERE account=? AND at_ms<? LIMIT ?)`, account, l.cutoff(), pruneBatch); err != nil {
				return err
			}
			if err := deleteBatches(db, `DELETE FROM mcp_calls WHERE id IN (SELECT id FROM mcp_calls
				WHERE account=? ORDER BY at_ms DESC, id DESC LIMIT ? OFFSET ?)`, account, pruneBatch, l.opts.MaxRows); err != nil {
				return err
			}
		}
		return nil
	}()
	if err != nil {
		log.Warn("prune MCP call log", zap.Error(err))
	}
}

func deleteBatches(db *sql.DB, query string, args ...any) error {
	for range prunePasses {
		res, err := db.Exec(query, args...)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n < pruneBatch {
			return err
		}
	}
	return nil
}

// OutcomeAnyError selects every call that did not succeed.
const OutcomeAnyError = "error"

// Filter selects records of one account, newest first. FromMS and ToMS bound the time to [FromMS, ToMS).
type Filter struct {
	Account, Tool, Outcome, KeyID string
	FromMS, ToMS                  int64
	Cursor                        string
	Limit                         int
}

// ErrCursor reports a cursor that no page returned.
var ErrCursor = errors.New("invalid cursor")

// List returns one page and the cursor of the next, which is empty on the last page.
func (l *Log) List(ctx context.Context, f Filter) ([]Entry, string, error) {
	if f.Account == "" || f.Limit <= 0 {
		return nil, "", errors.New("call log list needs an account and a limit")
	}
	where := []string{"account=?", "at_ms>=?"}
	args := []any{f.Account, max(f.FromMS, l.cutoff())}
	add := func(cond string, values ...any) {
		where, args = append(where, cond), append(args, values...)
	}
	if f.ToMS > 0 {
		add("at_ms<?", f.ToMS)
	}
	if f.Tool != "" {
		add("tool=?", f.Tool)
	}
	switch f.Outcome {
	case "":
	case OutcomeAnyError:
		add("outcome<>'ok'")
	default:
		add("outcome=?", f.Outcome)
	}
	if f.KeyID != "" {
		add("key_id=?", f.KeyID)
	}
	if f.Cursor != "" {
		at, id, ok := strings.Cut(f.Cursor, ".")
		atMS, err1 := strconv.ParseInt(at, 10, 64)
		rowID, err2 := strconv.ParseInt(id, 10, 64)
		if !ok || err1 != nil || err2 != nil {
			return nil, "", ErrCursor
		}
		add("(at_ms, id) < (?, ?)", atMS, rowID)
	}
	l.wait(ctx)
	db, err := l.open(false)
	if db == nil {
		return nil, "", err
	}
	rows, err := db.QueryContext(ctx, `SELECT id, at_ms, tool, level, class, key_id, client, outcome, error, duration_ms
		FROM mcp_calls WHERE `+strings.Join(where, " AND ")+` ORDER BY at_ms DESC, id DESC LIMIT ?`, append(args, f.Limit+1)...)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var out []Entry
	var next string
	var lastAt, lastID int64
	for rows.Next() {
		e := Entry{Account: f.Account}
		var id int64
		if err := rows.Scan(&id, &e.AtMS, &e.Tool, &e.Level, &e.Class, &e.KeyID, &e.Client, &e.Outcome, &e.Error, &e.DurationMS); err != nil {
			return nil, "", err
		}
		if len(out) == f.Limit {
			next = strconv.FormatInt(lastAt, 10) + "." + strconv.FormatInt(lastID, 10)
			break
		}
		lastAt, lastID = e.AtMS, id
		out = append(out, e)
	}
	return out, next, rows.Err()
}
