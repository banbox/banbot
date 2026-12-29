// Package session stores the browser assistant's conversations in SQLite. Every read and write made on behalf of a
// user is filtered by the owning account and user, so one login cannot see another's conversations.
package session

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const (
	// MaxSessions is how many conversations one owner keeps; creating more removes the oldest.
	MaxSessions = 100
	// MaxEvents is how many events one conversation keeps; older ones are dropped.
	MaxEvents = 2000
)

// ErrNotFound covers a missing session and one owned by somebody else alike.
var ErrNotFound = errors.New("session not found")

// Owner identifies who a conversation belongs to. The development workspace has one owner: the zero value.
type Owner struct{ Account, User string }

// Session is one conversation and its settings.
type Session struct {
	ID    string `json:"id"`
	Owner Owner  `json:"-"`
	Title string `json:"title"`
	Model string `json:"model,omitempty"`
	// FollowTasks runs a read-only turn when a task submitted in the conversation finishes.
	FollowTasks bool `json:"follow_tasks"`
	// DailyCheck runs one read-only turn a day.
	DailyCheck bool `json:"daily_check"`
	// Policy records which private data the model has been sent during this conversation (bit set).
	Policy      int   `json:"-"`
	LastDailyMS int64 `json:"-"`
	CreatedMS   int64 `json:"created_ms"`
	UpdatedMS   int64 `json:"updated_ms"`
	LastSeq     int64 `json:"last_seq"`
	// PendingTasks counts submitted tasks that have not been reported yet.
	PendingTasks int `json:"pending_tasks"`
}

// Event is one entry of the append-only log of a conversation.
type Event struct {
	Seq  int64
	Type string
	Data json.RawMessage
}

// PendingTask is a submitted task the conversation still waits for.
type PendingTask struct {
	TaskID int64 `json:"task_id"`
	// Follow runs the follow-up of this task although the conversation's switch is off.
	Follow bool `json:"follow"`
}

// Watch is a submitted task whose completion the conversation waits for.
type Watch struct {
	Session   Session
	TaskID    int64
	CreatedMS int64
	Follow    bool
}

type Store struct{ db *sql.DB }

const schema = `
CREATE TABLE IF NOT EXISTS session (
	id TEXT PRIMARY KEY, account TEXT NOT NULL, user TEXT NOT NULL, title TEXT NOT NULL, model TEXT NOT NULL,
	follow_tasks INTEGER NOT NULL, daily_check INTEGER NOT NULL, policy INTEGER NOT NULL,
	last_daily_ms INTEGER NOT NULL, created_ms INTEGER NOT NULL, updated_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS session_owner ON session(account, user, updated_ms);
CREATE TABLE IF NOT EXISTS event (
	session_id TEXT NOT NULL REFERENCES session(id) ON DELETE CASCADE, seq INTEGER NOT NULL,
	type TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY (session_id, seq));
CREATE TABLE IF NOT EXISTS watch (
	session_id TEXT NOT NULL REFERENCES session(id) ON DELETE CASCADE, task_id INTEGER NOT NULL,
	created_ms INTEGER NOT NULL, PRIMARY KEY (session_id, task_id));
CREATE TABLE IF NOT EXISTS watch_follow (
	session_id TEXT NOT NULL, task_id INTEGER NOT NULL, PRIMARY KEY (session_id, task_id),
	FOREIGN KEY (session_id, task_id) REFERENCES watch(session_id, task_id) ON DELETE CASCADE);
`

// Path is the database file under a data directory.
func Path(dataDir string) string { return filepath.Join(dataDir, "agent", "sessions.sqlite") }

// Open creates or opens the database under dataDir. The file is readable by the owner only.
func Open(dataDir string) (*Store, error) {
	path := Path(dataDir)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("agent sessions: %w", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("agent sessions: %w", err)
	}
	if err = f.Close(); err != nil {
		return nil, fmt.Errorf("agent sessions: %w", err)
	}
	dbPath := filepath.ToSlash(path)
	if !strings.HasPrefix(dbPath, "/") {
		dbPath = "/" + dbPath
	}
	opts := url.Values{"_pragma": {"busy_timeout(10000)", "foreign_keys(1)", "journal_mode(WAL)"}, "_txlock": {"immediate"}}
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: dbPath, RawQuery: opts.Encode()}).String())
	if err != nil {
		return nil, fmt.Errorf("agent sessions: %w", err)
	}
	db.SetMaxOpenConns(1)
	if _, err = db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("agent sessions: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

// Create stores a new conversation for owner and drops the owner's oldest beyond MaxSessions.
func (s *Store) Create(ctx context.Context, owner Owner, title, model string) (Session, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return Session{}, err
	}
	now := time.Now().UnixMilli()
	sess := Session{ID: fmt.Sprintf("%x", id), Owner: owner, Title: title, Model: model, CreatedMS: now, UpdatedMS: now}
	_, err := s.db.ExecContext(ctx, `INSERT INTO session VALUES (?, ?, ?, ?, ?, 0, 0, 0, 0, ?, ?)`,
		sess.ID, owner.Account, owner.User, title, model, now, now)
	if err != nil {
		return Session{}, err
	}
	_, err = s.db.ExecContext(ctx, `DELETE FROM session WHERE account = ? AND user = ? AND id NOT IN (
		SELECT id FROM session WHERE account = ? AND user = ? ORDER BY updated_ms DESC, rowid DESC LIMIT ?)`,
		owner.Account, owner.User, owner.Account, owner.User, MaxSessions)
	return sess, err
}

const columns = `s.id, s.account, s.user, s.title, s.model, s.follow_tasks, s.daily_check, s.policy, s.last_daily_ms,
	s.created_ms, s.updated_ms, COALESCE((SELECT MAX(seq) FROM event e WHERE e.session_id = s.id), 0),
	(SELECT COUNT(*) FROM watch w WHERE w.session_id = s.id)`

type scanner interface{ Scan(...any) error }

func scan(row scanner, extra ...any) (Session, error) {
	var v Session
	dest := append([]any{&v.ID, &v.Owner.Account, &v.Owner.User, &v.Title, &v.Model, &v.FollowTasks, &v.DailyCheck,
		&v.Policy, &v.LastDailyMS, &v.CreatedMS, &v.UpdatedMS, &v.LastSeq, &v.PendingTasks}, extra...)
	err := row.Scan(dest...)
	return v, err
}

// Get returns a conversation of owner.
func (s *Store) Get(ctx context.Context, owner Owner, id string) (Session, error) {
	v, err := scan(s.db.QueryRowContext(ctx, `SELECT `+columns+` FROM session s WHERE id = ? AND account = ? AND user = ?`,
		id, owner.Account, owner.User))
	if errors.Is(err, sql.ErrNoRows) {
		return Session{}, ErrNotFound
	}
	return v, err
}

// List returns the conversations of owner, the most recently used first.
func (s *Store) List(ctx context.Context, owner Owner) ([]Session, error) {
	return s.query(ctx, `SELECT `+columns+` FROM session s WHERE account = ? AND user = ?
		ORDER BY updated_ms DESC, rowid DESC`, owner.Account, owner.User)
}

func (s *Store) query(ctx context.Context, query string, args ...any) ([]Session, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list := []Session{}
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, v)
	}
	return list, rows.Err()
}

// Settings changes the follow-up switches; nil keeps a value. Turning the daily check on starts its 24 hours.
func (s *Store) Settings(ctx context.Context, owner Owner, id string, followTasks, dailyCheck *bool) error {
	v, err := s.Get(ctx, owner, id)
	if err != nil {
		return err
	}
	if followTasks != nil {
		v.FollowTasks = *followTasks
	}
	if dailyCheck != nil {
		if *dailyCheck && !v.DailyCheck {
			v.LastDailyMS = time.Now().UnixMilli()
		}
		v.DailyCheck = *dailyCheck
	}
	_, err = s.db.ExecContext(ctx, `UPDATE session SET follow_tasks = ?, daily_check = ?, last_daily_ms = ? WHERE id = ?`,
		v.FollowTasks, v.DailyCheck, v.LastDailyMS, id)
	return err
}

// CountDaily is how many conversations of owner have the daily check on.
func (s *Store) CountDaily(ctx context.Context, owner Owner) (n int, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM session WHERE account = ? AND user = ? AND daily_check = 1`,
		owner.Account, owner.User).Scan(&n)
	return
}

// Touch records that a turn starts: the chosen model and the private data it may be sent.
func (s *Store) Touch(ctx context.Context, id, model string, policy int) error {
	_, err := s.db.ExecContext(ctx, `UPDATE session SET model = ?, policy = policy | ?, updated_ms = ? WHERE id = ?`,
		model, policy, time.Now().UnixMilli(), id)
	return err
}

// Delete removes a conversation of owner with its events and watches.
func (s *Store) Delete(ctx context.Context, owner Owner, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM session WHERE id = ? AND account = ? AND user = ?`,
		id, owner.Account, owner.User)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return errors.Join(err, ErrNotFound)
	}
	return nil
}

// Append adds an event at seq. It fails when the conversation was deleted.
func (s *Store) Append(ctx context.Context, id string, seq int64, kind string, data json.RawMessage) error {
	if _, err := s.db.ExecContext(ctx, `INSERT INTO event VALUES (?, ?, ?, ?)`, id, seq, kind, string(data)); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM event WHERE session_id = ? AND seq <= ?`, id, seq-MaxEvents)
	return err
}

// Events returns the events of a conversation of owner with a sequence above after, oldest first.
func (s *Store) Events(ctx context.Context, owner Owner, id string, after int64) ([]Event, error) {
	if _, err := s.Get(ctx, owner, id); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT seq, type, data FROM event WHERE session_id = ? AND seq > ? ORDER BY seq`, id, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []Event
	for rows.Next() {
		var e Event
		var data string
		if err := rows.Scan(&e.Seq, &e.Type, &data); err != nil {
			return nil, err
		}
		e.Data = json.RawMessage(data)
		list = append(list, e)
	}
	return list, rows.Err()
}

// AddWatch waits for a task submitted in the conversation.
func (s *Store) AddWatch(ctx context.Context, id string, taskID int64) error {
	_, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO watch VALUES (?, ?, ?)`, id, taskID, time.Now().UnixMilli())
	return err
}

// FollowTask asks for the follow-up of one pending task; ErrNotFound when the conversation does not wait for it.
func (s *Store) FollowTask(ctx context.Context, id string, taskID int64) error {
	if _, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO watch_follow
		SELECT session_id, task_id FROM watch WHERE session_id = ? AND task_id = ?`, id, taskID); err != nil {
		return err
	}
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM watch_follow WHERE session_id = ? AND task_id = ?`, id, taskID).Scan(&n)
	if err == nil && n == 0 {
		err = ErrNotFound
	}
	return err
}

// followed tells whether a watch row (alias x) has its own follow-up switch on.
const followed = `EXISTS(SELECT 1 FROM watch_follow f WHERE f.session_id = x.session_id AND f.task_id = x.task_id)`

// Pending lists the tasks a conversation waits for.
func (s *Store) Pending(ctx context.Context, id string) ([]PendingTask, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT x.task_id, `+followed+` FROM watch x WHERE x.session_id = ? ORDER BY x.task_id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []PendingTask
	for rows.Next() {
		var p PendingTask
		if err := rows.Scan(&p.TaskID, &p.Follow); err != nil {
			return nil, err
		}
		list = append(list, p)
	}
	return list, rows.Err()
}

// Watches lists every pending watch.
func (s *Store) Watches(ctx context.Context) ([]Watch, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+columns+`, x.task_id, x.created_ms, `+followed+` FROM watch x JOIN session s ON s.id = x.session_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []Watch
	for rows.Next() {
		var w Watch
		w.Session, err = scan(rows, &w.TaskID, &w.CreatedMS, &w.Follow)
		if err != nil {
			return nil, err
		}
		list = append(list, w)
	}
	return list, rows.Err()
}

// ClaimWatch removes a watch and reports whether this caller removed it, so one completion is reported once.
func (s *Store) ClaimWatch(ctx context.Context, id string, taskID int64) (bool, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM watch WHERE session_id = ? AND task_id = ?`, id, taskID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// DueDaily lists the conversations whose daily check last ran at or before the given time.
func (s *Store) DueDaily(ctx context.Context, before int64) ([]Session, error) {
	return s.query(ctx, `SELECT `+columns+` FROM session s WHERE daily_check = 1 AND last_daily_ms <= ?`, before)
}

// ClaimDaily moves the last run time from old to now and reports whether this caller did it.
func (s *Store) ClaimDaily(ctx context.Context, id string, old, now int64) (bool, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE session SET last_daily_ms = ? WHERE id = ? AND last_daily_ms = ? AND daily_check = 1`,
		now, id, old)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// Prune removes conversations last used before cutoff.
func (s *Store) Prune(ctx context.Context, cutoffMS int64) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM session WHERE updated_ms < ?`, cutoffMS)
	return err
}
