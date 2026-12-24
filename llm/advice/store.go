package advice

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	_ "modernc.org/sqlite"
)

// Store keeps decisions.
type Store interface {
	Begin(Record) error  // writes the pending record before the call
	Finish(Record) error // completes a pending or abandoned record
	// Mark records what a verdict did and, once the ledger confirms it, the order it belongs to.
	Mark(id string, effect Effect, orderID string) error
	Abandon() (int, error) // turns pending records into abandoned ones
	Usage(dayStartMS int64) (Usage, error)
	List(Query) ([]Record, error)
	Export(w io.Writer, q Query) error // JSONL
	Close() error
}

type sqliteStore struct{ db *sql.DB }

const storeSchema = `
CREATE TABLE IF NOT EXISTS decisions (
 id TEXT PRIMARY KEY, schema_version INTEGER NOT NULL, kind TEXT NOT NULL, policy TEXT NOT NULL,
 account TEXT NOT NULL, instrument TEXT NOT NULL, timeframe TEXT NOT NULL, bar_end_ms INTEGER NOT NULL,
 tag TEXT NOT NULL, side TEXT NOT NULL, seq INTEGER NOT NULL, key TEXT NOT NULL, mode TEXT NOT NULL,
 prompt_id TEXT NOT NULL, prompt_version TEXT NOT NULL, system_hash TEXT NOT NULL, input_json TEXT NOT NULL,
 market_hash TEXT NOT NULL, account_hash TEXT NOT NULL, response_text TEXT NOT NULL,
 response_truncated INTEGER NOT NULL, model_entry TEXT NOT NULL, model TEXT NOT NULL,
 in_tokens INTEGER, out_tokens INTEGER, usage_known INTEGER NOT NULL, cost_usd REAL,
 asked_ms INTEGER NOT NULL, answered_ms INTEGER NOT NULL, latency_ms INTEGER NOT NULL,
 visible_at_ms INTEGER NOT NULL, expires_at_ms INTEGER NOT NULL, status TEXT NOT NULL, error TEXT NOT NULL,
 verdict_json TEXT NOT NULL, effect TEXT NOT NULL, order_id TEXT NOT NULL, source_ref TEXT NOT NULL,
 charge_calls INTEGER NOT NULL, charge_tokens INTEGER NOT NULL, charge_usd REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS decisions_asked ON decisions(asked_ms, id);
CREATE TABLE IF NOT EXISTS prompts (
 system_hash TEXT PRIMARY KEY, prompt_id TEXT NOT NULL, prompt_version TEXT NOT NULL, system TEXT NOT NULL
);`

type column struct {
	name  string
	value any // pointer into a Record, usable both as argument and as scan target
}

func columns(r *Record) []column {
	return []column{
		{"id", &r.ID}, {"schema_version", &r.SchemaVersion}, {"kind", &r.Kind}, {"policy", &r.Policy},
		{"account", &r.Account}, {"instrument", &r.Instrument}, {"timeframe", &r.TimeFrame},
		{"bar_end_ms", &r.BarEndMS}, {"tag", &r.Tag}, {"side", &r.Side}, {"seq", &r.Seq}, {"key", &r.Key},
		{"mode", &r.Mode}, {"prompt_id", &r.PromptID}, {"prompt_version", &r.PromptVersion},
		{"system_hash", &r.SystemHash}, {"input_json", &r.InputJSON}, {"market_hash", &r.MarketHash},
		{"account_hash", &r.AccountHash}, {"response_text", &r.ResponseText},
		{"response_truncated", &r.ResponseTruncated}, {"model_entry", &r.ModelEntry}, {"model", &r.Model},
		{"in_tokens", &r.InTokens}, {"out_tokens", &r.OutTokens}, {"usage_known", &r.UsageKnown},
		{"cost_usd", &r.CostUSD}, {"asked_ms", &r.AskedMS}, {"answered_ms", &r.AnsweredMS},
		{"latency_ms", &r.LatencyMS}, {"visible_at_ms", &r.VisibleAtMS}, {"expires_at_ms", &r.ExpiresAtMS},
		{"status", &r.Status}, {"error", &r.Error}, {"verdict_json", jsonColumn{&r.Verdict}},
		{"effect", &r.Effect}, {"order_id", &r.OrderID}, {"source_ref", &r.SourceRef},
		{"charge_calls", &r.Charge.Calls}, {"charge_tokens", &r.Charge.Tokens}, {"charge_usd", &r.Charge.USD},
	}
}

func split(r *Record) (names []string, values []any) {
	for _, c := range columns(r) {
		names = append(names, c.name)
		values = append(values, c.value)
	}
	return names, values
}

// OpenStore opens or creates the decision database, usually <datadir>/advice/advice.sqlite.
func OpenStore(path string) (Store, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("advice: store path: %w", err)
	}
	if err = os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("advice: create store directory: %w", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("advice: create store: %w", err)
	}
	if err = f.Close(); err != nil {
		return nil, fmt.Errorf("advice: create store: %w", err)
	}
	dbPath := filepath.ToSlash(path)
	if !strings.HasPrefix(dbPath, "/") {
		dbPath = "/" + dbPath
	}
	opts := url.Values{"mode": {"rw"}, "_pragma": {"busy_timeout(10000)", "synchronous(FULL)"}, "_txlock": {"immediate"}}
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: dbPath, RawQuery: opts.Encode()}).String())
	if err != nil {
		return nil, fmt.Errorf("advice: open store: %w", err)
	}
	db.SetMaxOpenConns(1)
	s := &sqliteStore{db: db}
	err = s.write(func(tx *sql.Tx) error {
		var version int
		if err := tx.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
			return err
		}
		if version > SchemaVersion {
			return fmt.Errorf("schema version %d is newer than %d", version, SchemaVersion)
		}
		_, err := tx.Exec(storeSchema + fmt.Sprintf("PRAGMA user_version=%d;", SchemaVersion))
		return err
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("advice: initialize store: %w", err)
	}
	return s, nil
}

func (s *sqliteStore) Close() error { return s.db.Close() }

// write runs apply in a BEGIN IMMEDIATE transaction, which takes the writer lock before any read.
func (s *sqliteStore) write(apply func(*sql.Tx) error) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := apply(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func insert(tx *sql.Tx, r Record) error {
	if r.System != "" {
		_, err := tx.Exec("INSERT OR IGNORE INTO prompts VALUES (?,?,?,?)", r.SystemHash, r.PromptID, r.PromptVersion, r.System)
		if err != nil {
			return err
		}
	}
	names, values := split(&r)
	_, err := tx.Exec("INSERT INTO decisions ("+strings.Join(names, ",")+") VALUES (?"+
		strings.Repeat(",?", len(names)-1)+")", values...)
	return err
}

func (s *sqliteStore) Begin(r Record) error {
	return s.write(func(tx *sql.Tx) error { return insert(tx, r) })
}

func (s *sqliteStore) reserve(r Record, b Budget) (ok bool, err error) {
	err = s.write(func(tx *sql.Tx) error {
		used, err := usage(tx, dayStartMS(r.AskedMS))
		if err != nil || b.exceededBy(used, r.Charge) {
			return err
		}
		ok = true
		return insert(tx, r)
	})
	return ok && err == nil, err
}

// one reports an error unless a statement changed exactly one row.
func one(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return errors.New("advice: no such decision to update")
	}
	return nil
}

func (s *sqliteStore) Finish(r Record) error {
	names, values := split(&r)
	return s.write(func(tx *sql.Tx) error {
		args := append(values[1:], r.ID, StatusPending, StatusAbandoned)
		return one(tx.Exec("UPDATE decisions SET "+strings.Join(names[1:], "=?,")+
			"=? WHERE id=? AND status IN (?,?)", args...))
	})
}

func (s *sqliteStore) Mark(id string, effect Effect, orderID string) error {
	return s.write(func(tx *sql.Tx) error {
		return one(tx.Exec("UPDATE decisions SET effect=?, order_id=? WHERE id=?", effect, orderID, id))
	})
}

func (s *sqliteStore) Abandon() (n int, err error) {
	err = s.write(func(tx *sql.Tx) error {
		res, err := tx.Exec("UPDATE decisions SET status=?, error=? WHERE status=?",
			StatusAbandoned, "left pending by a stopped process", StatusPending)
		if err != nil {
			return err
		}
		rows, err := res.RowsAffected()
		n = int(rows)
		return err
	})
	return n, err
}

type queryer interface {
	QueryRow(query string, args ...any) *sql.Row
}

func usage(q queryer, dayStart int64) (u Usage, err error) {
	const day = 24 * 60 * 60 * 1000
	err = q.QueryRow(`SELECT COALESCE(SUM(charge_calls),0), COALESCE(SUM(charge_tokens),0),
 COALESCE(SUM(charge_usd),0.0) FROM decisions WHERE asked_ms>=? AND asked_ms<?`, dayStart, dayStart+day).
		Scan(&u.Calls, &u.Tokens, &u.USD)
	return u, err
}

func (s *sqliteStore) Usage(dayStartMS int64) (Usage, error) { return usage(s.db, dayStartMS) }

func buildQuery(q Query) (string, []any) {
	var where []string
	var args []any
	add := func(cond string, set bool, vals ...any) {
		if set {
			where, args = append(where, cond), append(args, vals...)
		}
	}
	add("id=?", q.ID != "", q.ID)
	add("kind=?", q.Kind != "", q.Kind)
	add("policy=?", q.Policy != "", q.Policy)
	add("account=?", q.Account != "", q.Account)
	add("instrument=?", q.Instrument != "", q.Instrument)
	add("status=?", q.Status != "", q.Status)
	add("asked_ms>=?", q.FromMS != 0, q.FromMS)
	add("asked_ms<?", q.ToMS != 0, q.ToMS)
	order, cmp := "ASC", ">"
	if q.Newest {
		order, cmp = "DESC", "<"
	}
	add("(asked_ms,id)"+cmp+"(SELECT asked_ms,id FROM decisions WHERE id=?)", q.Cursor != "", q.Cursor)
	names, _ := split(&Record{})
	text := "SELECT " + strings.Join(names, ",") + " FROM decisions"
	if len(where) > 0 {
		text += " WHERE " + strings.Join(where, " AND ")
	}
	text += " ORDER BY asked_ms " + order + ", id " + order
	if q.Limit > 0 {
		text += " LIMIT ?"
		args = append(args, q.Limit)
	}
	return text, args
}

func (s *sqliteStore) each(q Query, fn func(Record) error) error {
	text, args := buildQuery(q)
	rows, err := s.db.Query(text, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var r Record
		_, targets := split(&r)
		if err := rows.Scan(targets...); err != nil {
			return err
		}
		if err := fn(r); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *sqliteStore) List(q Query) ([]Record, error) {
	var out []Record
	err := s.each(q, func(r Record) error {
		out = append(out, r)
		return nil
	})
	return out, err
}

// Export writes one record per line. It reads everything first, so that a slow writer does not hold the
// only database connection.
func (s *sqliteStore) Export(w io.Writer, q Query) error {
	records, err := s.List(q)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	for _, r := range records {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	return nil
}
