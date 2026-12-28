package advice

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"modernc.org/sqlite"
)

// Store keeps decisions. Every call must give up when its context ends, and reading must not hold up
// writing.
type Store interface {
	// Reserve checks the budget of the record's UTC day, counting the records of its Kind.Class only, and writes the
	// pending record with its Charge in one atomic step, also across processes. It reports false, writing nothing,
	// when the budget does not allow it.
	Reserve(ctx context.Context, r Record, b Budget) (bool, error)
	Begin(ctx context.Context, r Record) error // writes a pending record of a decision that is not budgeted
	// Finish completes a pending or abandoned record. It calls stamp inside the write transaction, once the
	// write lock is held, and stores the record as stamp leaves it.
	Finish(ctx context.Context, r *Record, stamp func(*Record)) error
	// KeepUnstored takes the final state of a record whose Finish failed, without a verdict, and writes it once the
	// database takes writes again, at the latest before the next read by List or Export. It does not block.
	KeepUnstored(r Record)
	// Expire turns an ok record into an expired one without a verdict.
	Expire(ctx context.Context, id, reason string) error
	// Mark records what an ok verdict did and, once the ledger confirms it, the order it belongs to. Of passed, reduced
	// and blocked the strongest one stays, whichever comes last.
	Mark(ctx context.Context, id string, effect Effect, orderID string) error
	Abandon(ctx context.Context) (int, error)                   // turns pending records into abandoned ones
	Usage(ctx context.Context, dayStartMS int64) (Usage, error) // of every run and budget class
	RunUsage(ctx context.Context, identity string, dayStartMS int64) (Usage, error)
	// ClassUsage is the consumption of a budget class in a UTC day, what Reserve checks, of one run or with identity "" of
	// all.
	ClassUsage(ctx context.Context, class BudgetClass, identity string, dayStartMS int64) (Usage, error)
	// AddOutcomes stores what postures did to new entries and the orders that came of them, see Outcome.
	AddOutcomes(ctx context.Context, rows []Outcome, orders map[string]OrderRef) error
	Outcomes(ctx context.Context, q Query, limit int) ([]Outcome, error)
	PruneOutcomes(ctx context.Context, identity, account string, beforeMS int64) (int64, error)
	// EffectCounts and CountsSince are counts of outcomes for a dashboard, see counts.go.
	EffectCounts(ctx context.Context, identity, account string, ids []string) ([]EffectCount, error)
	CountsSince(ctx context.Context, identity, account string, sinceMS int64, limit int) (DayCounts, error)
	List(ctx context.Context, q Query) ([]Record, error)
	Export(ctx context.Context, w io.Writer, q Query) error // JSONL, closed by a trailer
	Close() error
}

// sqliteStore writes through one connection and reads through others; in WAL mode readers do not block the
// writer.
type sqliteStore struct {
	db, reads *sql.DB

	mu       sync.Mutex // guards unstored
	unstored []Record
	flushing sync.Mutex // one writer of unstored at a time
}

const (
	// maxUnstored bounds the records kept for a later write; further ones stay pending until the next start.
	maxUnstored = 256
	// flushWait is the longest a read waits for the records still to be written.
	flushWait = 200 * time.Millisecond
)

var errNoDecision = errors.New("advice: no such decision to update")

const storeSchema = `
CREATE TABLE IF NOT EXISTS decisions (
 id TEXT PRIMARY KEY, schema_version INTEGER NOT NULL, kind TEXT NOT NULL, policy TEXT NOT NULL,
 account TEXT NOT NULL, identity TEXT NOT NULL DEFAULT '', instrument TEXT NOT NULL, timeframe TEXT NOT NULL, bar_end_ms INTEGER NOT NULL,
 tag TEXT NOT NULL, side TEXT NOT NULL, seq INTEGER NOT NULL, key TEXT NOT NULL, mode TEXT NOT NULL,
 prompt_id TEXT NOT NULL, prompt_version TEXT NOT NULL, system_hash TEXT NOT NULL, input_json TEXT NOT NULL,
 market_hash TEXT NOT NULL, account_hash TEXT NOT NULL, response_text TEXT NOT NULL,
 response_truncated INTEGER NOT NULL, model_entry TEXT NOT NULL, model TEXT NOT NULL,
 in_tokens INTEGER, out_tokens INTEGER, usage_known INTEGER NOT NULL, cost_usd REAL,
 asked_ms INTEGER NOT NULL, answered_ms INTEGER NOT NULL, latency_ms INTEGER NOT NULL,
 visible_at_ms INTEGER NOT NULL, expires_at_ms INTEGER NOT NULL, status TEXT NOT NULL, error TEXT NOT NULL,
 verdict_json TEXT NOT NULL, reason TEXT NOT NULL, effect TEXT NOT NULL, order_id TEXT NOT NULL, source_ref TEXT NOT NULL,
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
		{"account", &r.Account}, {"identity", &r.Identity}, {"instrument", &r.Instrument}, {"timeframe", &r.TimeFrame},
		{"bar_end_ms", &r.BarEndMS}, {"tag", &r.Tag}, {"side", &r.Side}, {"seq", &r.Seq}, {"key", &r.Key},
		{"mode", &r.Mode}, {"prompt_id", &r.PromptID}, {"prompt_version", &r.PromptVersion},
		{"system_hash", &r.SystemHash}, {"input_json", &r.InputJSON}, {"market_hash", &r.MarketHash},
		{"account_hash", &r.AccountHash}, {"response_text", &r.ResponseText},
		{"response_truncated", &r.ResponseTruncated}, {"model_entry", &r.ModelEntry}, {"model", &r.Model},
		{"in_tokens", &r.InTokens}, {"out_tokens", &r.OutTokens}, {"usage_known", &r.UsageKnown},
		{"cost_usd", &r.CostUSD}, {"asked_ms", &r.AskedMS}, {"answered_ms", &r.AnsweredMS},
		{"latency_ms", &r.LatencyMS}, {"visible_at_ms", &r.VisibleAtMS}, {"expires_at_ms", &r.ExpiresAtMS},
		{"status", &r.Status}, {"error", &r.Error}, {"verdict_json", jsonColumn{&r.Verdict}}, {"reason", &r.Reason},
		{"effect", &r.Effect}, {"order_id", &r.OrderID}, {"source_ref", &r.SourceRef},
		{"charge_calls", &r.Charge.Calls}, {"charge_tokens", &r.Charge.Tokens}, {"charge_usd", &r.Charge.USD},
	}
}

func split(r *Record) (names []string, values []any) { return splitColumns(columns(r)) }

// OpenStore opens or creates the decision database, usually <datadir>/advice/advice.sqlite.
func OpenStore(ctx context.Context, path string) (Store, error) {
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
	open := func(conns int, pragmas ...string) (*sql.DB, error) {
		// the busy timeout is short because busy waits are retried here, where the context can stop them
		opts := url.Values{"mode": {"rw"}, "_pragma": append([]string{"busy_timeout(20)", "synchronous(FULL)"}, pragmas...)}
		if conns == 1 {
			opts.Set("_txlock", "immediate")
		}
		db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: dbPath, RawQuery: opts.Encode()}).String())
		if err != nil {
			return nil, fmt.Errorf("advice: open store: %w", err)
		}
		db.SetMaxOpenConns(conns)
		return db, nil
	}
	db, err := open(1)
	if err != nil {
		return nil, err
	}
	reads, err := open(4, "query_only(1)")
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	s := &sqliteStore{db: db, reads: reads}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = retryBusy(ctx, func() error {
		_, err := db.ExecContext(ctx, "PRAGMA journal_mode=WAL")
		return err
	})
	if err == nil {
		err = s.write(ctx, func(tx *sql.Tx) error {
			var version int
			if err := tx.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
				return err
			}
			if version > SchemaVersion {
				return fmt.Errorf("schema version %d is newer than %d", version, SchemaVersion)
			}
			if err := upgradeTables(tx); err != nil {
				return err
			}
			_, err := tx.Exec(storeSchema + outcomeSchema + fmt.Sprintf("PRAGMA user_version=%d;", SchemaVersion))
			return err
		})
	}
	if err != nil {
		_ = s.Close()
		return nil, fmt.Errorf("advice: initialize store: %w", err)
	}
	return s, nil
}

func (s *sqliteStore) Close() error { return errors.Join(s.reads.Close(), s.db.Close()) }

func (s *sqliteStore) KeepUnstored(r Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.unstored) < maxUnstored {
		s.unstored = append(s.unstored, r)
	}
}

// writeUnstored writes what KeepUnstored took, as far as the database lets it within flushWait.
func (s *sqliteStore) writeUnstored(ctx context.Context) {
	s.flushing.Lock()
	defer s.flushing.Unlock()
	s.mu.Lock()
	records := s.unstored
	s.unstored = nil
	s.mu.Unlock()
	if len(records) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, flushWait)
	defer cancel()
	for i := range records {
		if err := s.finish(ctx, &records[i], nil); err != nil && !errors.Is(err, errNoDecision) {
			s.mu.Lock()
			s.unstored = append(records[i:], s.unstored...)
			s.mu.Unlock()
			return
		}
	}
}

// retryBusy repeats fn while the database is locked by someone else and ctx lasts.
func retryBusy(ctx context.Context, fn func() error) error {
	for {
		err := fn()
		var e *sqlite.Error
		if !errors.As(err, &e) || e.Code()&0xff != 5 && e.Code()&0xff != 6 { // SQLITE_BUSY, SQLITE_LOCKED
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// write runs apply in a BEGIN IMMEDIATE transaction, which takes the writer lock before any read. apply
// may run again after a busy database.
func (s *sqliteStore) write(ctx context.Context, apply func(*sql.Tx) error) error {
	return retryBusy(ctx, func() error {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		if err := apply(tx); err != nil {
			return err
		}
		return tx.Commit()
	})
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

func (s *sqliteStore) Begin(ctx context.Context, r Record) error {
	return s.write(ctx, func(tx *sql.Tx) error { return insert(tx, r) })
}

func (s *sqliteStore) Reserve(ctx context.Context, r Record, b Budget) (ok bool, err error) {
	err = s.write(ctx, func(tx *sql.Tx) error {
		ok = false
		used, err := usage(ctx, tx, r.Kind.Class(), dayStartMS(r.AskedMS), "")
		if err != nil || b.exceededBy(used, r.Charge) {
			return err
		}
		ok = true
		return insert(tx, r)
	})
	return ok && err == nil, err
}

func dayStartMS(ms int64) int64 {
	const day = 24 * 60 * 60 * 1000
	return ms - ms%day
}

// one reports an error unless a statement changed exactly one row.
func one(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return errNoDecision
	}
	return nil
}

func (s *sqliteStore) Finish(ctx context.Context, r *Record, stamp func(*Record)) error {
	err := s.finish(ctx, r, stamp)
	if err == nil {
		s.writeUnstored(ctx)
	}
	return err
}

func (s *sqliteStore) finish(ctx context.Context, r *Record, stamp func(*Record)) error {
	var done Record
	err := s.write(ctx, func(tx *sql.Tx) error {
		done = *r
		if stamp != nil {
			stamp(&done)
		}
		names, values := split(&done)
		args := append(values[1:], done.ID, StatusPending, StatusAbandoned)
		return one(tx.Exec("UPDATE decisions SET "+strings.Join(names[1:], "=?,")+
			"=? WHERE id=? AND status IN (?,?)", args...))
	})
	if err == nil {
		*r = done
	}
	return err
}

func (s *sqliteStore) Expire(ctx context.Context, id, reason string) error {
	verdict := jsonColumn{&Verdict{}}
	return s.write(ctx, func(tx *sql.Tx) error {
		return one(tx.Exec("UPDATE decisions SET status=?, error=?, verdict_json=? WHERE id=? AND status=?",
			StatusExpired, reason, verdict, id, StatusOK))
	})
}

// acted lists the effects under which an order can exist.
func acted(e Effect) bool {
	return slices.Contains([]Effect{EffectPassed, EffectReduced, EffectExited, EffectStopMoved}, e)
}

// effectRank orders what one posture did to several entries; no other effect gives way to an earlier one.
func effectRank(e Effect) int {
	switch e {
	case EffectPassed:
		return 1
	case EffectReduced:
		return 2
	}
	return 3
}

func (s *sqliteStore) Mark(ctx context.Context, id string, effect Effect, orderID string) error {
	if !acted(effect) && !slices.Contains([]Effect{EffectNone, EffectBlocked, EffectDropped}, effect) {
		return fmt.Errorf("advice: unknown effect %q", effect)
	}
	if orderID != "" && !acted(effect) {
		return fmt.Errorf("advice: effect %s cannot belong to an order", effect)
	}
	return s.write(ctx, func(tx *sql.Tx) error {
		return one(tx.Exec("UPDATE decisions SET effect=CASE WHEN CASE effect WHEN 'blocked' THEN 3 WHEN 'reduced' THEN 2 ELSE 0 END>? THEN effect ELSE ? END,"+
			" order_id=CASE WHEN ?='' THEN order_id ELSE ? END WHERE id=? AND status=?", effectRank(effect), effect, orderID, orderID, id, StatusOK))
	})
}

func (s *sqliteStore) Abandon(ctx context.Context) (n int, err error) {
	err = s.write(ctx, func(tx *sql.Tx) error {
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
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// usage is the consumption of a UTC day: of one budget class or with "" of all, of one run or with identity "" of all.
func usage(ctx context.Context, q queryer, class BudgetClass, dayStart int64, identity string) (u Usage, err error) {
	const day = 24 * 60 * 60 * 1000
	err = q.QueryRowContext(ctx, `SELECT COALESCE(SUM(charge_calls),0), COALESCE(SUM(charge_tokens),0),
 COALESCE(SUM(charge_usd),0.0), COALESCE(SUM(MAX(charge_usd-COALESCE(cost_usd,0.0),0.0)),0.0) FROM decisions WHERE asked_ms>=? AND asked_ms<? AND (?='' OR identity=?)
 AND (?='' OR CASE WHEN kind IN (?,?) THEN ? WHEN kind=? THEN ? ELSE ? END=?)`, dayStart, dayStart+day, identity, identity,
		class, KindEntry, KindExit, BudgetReview, KindPropose, BudgetPropose, BudgetPosture, class).
		Scan(&u.Calls, &u.Tokens, &u.USD, &u.EstimatedUSD)
	return u, err
}

func (s *sqliteStore) Usage(ctx context.Context, dayStartMS int64) (Usage, error) {
	return s.RunUsage(ctx, "", dayStartMS)
}

func (s *sqliteStore) RunUsage(ctx context.Context, identity string, dayStartMS int64) (Usage, error) {
	return s.ClassUsage(ctx, "", identity, dayStartMS)
}

func (s *sqliteStore) ClassUsage(ctx context.Context, class BudgetClass, identity string, dayStartMS int64) (u Usage, err error) {
	err = retryBusy(ctx, func() error {
		u, err = usage(ctx, s.reads, class, dayStartMS, identity)
		return err
	})
	return u, err
}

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
	add("identity=?", q.Identity != "", q.Identity)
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

func (s *sqliteStore) List(ctx context.Context, q Query) (out []Record, err error) {
	s.writeUnstored(ctx)
	err = retryBusy(ctx, func() error {
		out, err = s.list(ctx, q)
		return err
	})
	return out, err
}

func (s *sqliteStore) list(ctx context.Context, q Query) ([]Record, error) {
	text, args := buildQuery(q)
	rows, err := s.reads.QueryContext(ctx, text, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Record
	for rows.Next() {
		var r Record
		_, targets := split(&r)
		if err := rows.Scan(targets...); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// exportTrailer is the last line of an export; a file without it was cut. SHA256 covers the record lines as written,
// each with its line break: it finds damage and edits by hand, but anyone can compute it for other content.
type exportTrailer struct {
	Records int    `json:"records"`
	SHA256  string `json:"sha256"`
}

type trailerLine struct {
	Trailer *exportTrailer `json:"export_trailer"`
}

// Export writes one record per line and then the trailer.
func (s *sqliteStore) Export(ctx context.Context, w io.Writer, q Query) error {
	records, err := s.List(ctx, q)
	if err != nil {
		return err
	}
	digest := sha256.New()
	enc := json.NewEncoder(io.MultiWriter(w, digest))
	enc.SetEscapeHTML(false)
	for _, r := range records {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	return enc.Encode(trailerLine{&exportTrailer{Records: len(records), SHA256: hex.EncodeToString(digest.Sum(nil))}})
}
