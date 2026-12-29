package approval

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/dnum"
	_ "modernc.org/sqlite"
)

var (
	ErrNotFound = errors.New("approval not found")
	ErrConflict = errors.New("approval conflict")
	ErrLimit    = errors.New("approval limit reached")
	ErrExpired  = errors.New("approval expired")
	// ErrDaily is a daily quota refusal; it is also an ErrLimit.
	ErrDaily = fmt.Errorf("%w (daily)", ErrLimit)
)

type Store struct {
	db *sql.DB
}

// MaxListLimit bounds one page of List.
const MaxListLimit = 50

const StoreFilename = "live-approvals.sqlite"

const storeSchema = `
CREATE TABLE IF NOT EXISTS approvals (
    node TEXT NOT NULL,
    account TEXT NOT NULL,
    id TEXT NOT NULL,
    applicant TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    dispatched_at INTEGER NOT NULL DEFAULT 0,
    payload TEXT NOT NULL,
    PRIMARY KEY (node, account, id),
    UNIQUE (node, account, applicant, idempotency_key)
);
CREATE INDEX IF NOT EXISTS approval_recent ON approvals (node, account, created_at);
CREATE INDEX IF NOT EXISTS approval_applicant_recent ON approvals (node, account, applicant, created_at);
CREATE INDEX IF NOT EXISTS approval_active ON approvals (node, account, applicant, status, expires_at)
    WHERE status IN ('pending', 'approved', 'dispatching');
CREATE INDEX IF NOT EXISTS approval_dispatched ON approvals (node, account, applicant, dispatched_at)
    WHERE dispatched_at > 0;
CREATE TABLE IF NOT EXISTS approval_verification_audit (
    node TEXT NOT NULL,
    account TEXT NOT NULL,
    approval_id TEXT NOT NULL,
    verifier TEXT NOT NULL,
    verified_at INTEGER NOT NULL,
    PRIMARY KEY (node, account, approval_id)
);
CREATE INDEX IF NOT EXISTS approval_unresolved ON approvals (node)
    WHERE status IN ('dispatching', 'unknown');
`

func OpenStore(dataDir string) (*Store, error) {
	if !filepath.IsAbs(dataDir) {
		return nil, errors.New("approval store requires an absolute data directory")
	}
	path := filepath.Join(dataDir, StoreFilename)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err == nil {
		if err := file.Close(); err != nil {
			return nil, err
		}
	} else if errors.Is(err, os.ErrExist) {
		info, err := os.Lstat(path)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, errors.New("approval store requires a regular database file")
		}
		if info.Mode().Perm() != 0600 {
			if err := os.Chmod(path, 0600); err != nil {
				return nil, err
			}
		}
	} else {
		return nil, err
	}

	dbPath := filepath.ToSlash(path)
	if dbPath[0] != '/' {
		dbPath = "/" + dbPath
	}
	options := url.Values{
		"mode":    {"rw"},
		"_pragma": {"busy_timeout(10000)", "synchronous(FULL)"},
		"_txlock": {"immediate"},
	}
	dsn := (&url.URL{Scheme: "file", Path: dbPath, RawQuery: options.Encode()}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	store := &Store{db: db}
	if err := store.write(func(tx *sql.Tx) error {
		_, err := tx.Exec(storeSchema)
		return err
	}); err != nil {
		db.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

// byPrincipal matches the approvals counted for a principal: its own, or those of every paired key.
func byPrincipal(scope string) string {
	if scope == config.PairedKeysPrincipal {
		return "applicant GLOB ?"
	}
	return "applicant=?"
}

// BEGIN IMMEDIATE takes SQLite's writer lock before reading any quota or state.
func (s *Store) write(apply func(*sql.Tx) error) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := apply(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func scanRecord(row *sql.Row) (Record, error) {
	var record Record
	var payload []byte
	if err := row.Scan(&payload); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return record, ErrNotFound
		}
		return record, err
	}
	err := json.Unmarshal(payload, &record)
	return record, err
}

// Create stores a pending request. scope is the principal the request quotas count over (empty: the applicant).
func (s *Store) Create(record Record, scope string, window time.Duration, maxRequests, maxPending int) (Record, error) {
	if scope == "" {
		scope = record.Applicant
	}
	err := s.write(func(tx *sql.Tx) error {
		existing, err := scanRecord(tx.QueryRow(approvalByKey, record.Node, record.Account, record.Applicant, record.IdempotencyKey))
		switch {
		case err == nil:
			if existing.Fingerprint != record.Fingerprint {
				return ErrConflict
			}
			record = existing
			return nil
		case !errors.Is(err, ErrNotFound):
			return err
		}
		existing, err = scanRecord(tx.QueryRow(approvalByID, record.Node, record.Account, record.ID))
		if err == nil {
			return ErrConflict
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}

		now := time.Now()
		if record.Status != "pending" || record.DispatchedAtMS != 0 {
			return ErrConflict
		}
		if record.ExpiresAtMS <= now.UnixMilli() {
			return ErrExpired
		}
		if maxRequests > 0 && window <= 0 {
			return ErrLimit
		}
		within := func(who, share string, maxRequests, maxPending int) error {
			var count int
			if maxRequests > 0 {
				recent := `SELECT count(*) FROM approvals
					WHERE node=? AND account=? AND ` + byPrincipal(who) + ` AND created_at>?`
				if err := tx.QueryRow(recent, record.Node, record.Account, who, now.Add(-window).UnixMilli()).Scan(&count); err != nil {
					return err
				}
				if count >= maxRequests {
					return &LimitError{Key: share + "max_calls", Limit: float64(maxRequests), Used: float64(count)}
				}
			}
			if maxPending > 0 {
				pending := `SELECT count(*) FROM approvals WHERE node=? AND account=? AND ` + byPrincipal(who) + `
					AND status IN ('pending', 'approved') AND expires_at>?`
				if err := tx.QueryRow(pending, record.Node, record.Account, who, now.UnixMilli()).Scan(&count); err != nil {
					return err
				}
				if count >= maxPending {
					return &LimitError{Key: share + "the fixed limit of requests waiting for a decision", Limit: float64(maxPending), Used: float64(count)}
				}
			}
			return nil
		}
		if err := within(scope, "", maxRequests, maxPending); err != nil {
			return err
		}
		// Under a shared scope one requester must not use up what the others share.
		if scope != record.Applicant {
			calls, pending := SharedLimits(maxRequests, maxPending)
			if err := within(record.Applicant, "this key's share of ", calls, pending); err != nil {
				return err
			}
		}

		record.CreatedAtMS = now.UnixMilli()
		payload, err := json.Marshal(record)
		if err != nil {
			return err
		}
		_, err = tx.Exec(`INSERT INTO approvals
			(node, account, id, applicant, idempotency_key, status, created_at, expires_at, payload)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			record.Node, record.Account, record.ID, record.Applicant, record.IdempotencyKey,
			record.Status, record.CreatedAtMS, record.ExpiresAtMS, string(payload))
		return err
	})
	if err != nil {
		return Record{}, err
	}
	return record, nil
}

// SharedLimits is what one key may use of the limits all paired keys share: half of the hourly calls and
// two fifths of the pending slots, at least one of each. Zero stays unlimited.
func SharedLimits(maxRequests, maxPending int) (calls, pending int) {
	if maxRequests > 0 {
		calls = max(1, maxRequests/2)
	}
	if maxPending > 0 {
		pending = max(1, maxPending*2/5)
	}
	return calls, pending
}

const approvalByID = `SELECT payload FROM approvals WHERE node=? AND account=? AND id=?`
const approvalByKey = `SELECT payload FROM approvals WHERE node=? AND account=? AND applicant=? AND idempotency_key=?`

func (s *Store) Get(node, account, id string) (Record, error) {
	return scanRecord(s.db.QueryRow(approvalByID, node, account, id))
}

func (s *Store) GetByKey(record Record) (Record, error) {
	return scanRecord(s.db.QueryRow(approvalByKey, record.Node, record.Account, record.Applicant, record.IdempotencyKey))
}

// List returns up to limit records, newest first, and the number of pending requests. before is the
// exclusive keyset cursor (0 for the first page); next is the cursor of the following page, 0 on the last.
func (s *Store) List(node, account, applicant string, now, before int64, limit int) (records []Record, pending int, next int64, err error) {
	if limit <= 0 || limit > MaxListLimit {
		limit = MaxListLimit
	}
	const filter = ` FROM approvals WHERE node=? AND account=? AND (?='' OR applicant=?)`
	// The count and page share a single read snapshot, including concurrent writes.
	const query = `SELECT payload, rowid, (SELECT count(*)` + filter + `
	    AND status='pending' AND expires_at>?)` + filter + `
		AND (?=0 OR rowid<?) ORDER BY rowid DESC LIMIT ?`
	rows, err := s.db.Query(query, node, account, applicant, applicant, now, node, account, applicant, applicant, before, before, limit+1)
	if err != nil {
		return nil, 0, 0, err
	}
	defer rows.Close()
	records = make([]Record, 0)
	var last int64
	for rows.Next() {
		var payload []byte
		var record Record
		var row int64
		if err := rows.Scan(&payload, &row, &pending); err != nil {
			return nil, 0, 0, err
		}
		if err := json.Unmarshal(payload, &record); err != nil {
			return nil, 0, 0, err
		}
		if len(records) == limit {
			next = last
			break
		}
		records, last = append(records, record), row
	}
	return records, pending, next, rows.Err()
}

func (s *Store) Transition(record Record, from string, limits *DispatchLimits) error {
	return s.write(func(tx *sql.Tx) error {
		current, err := scanRecord(tx.QueryRow(approvalByID, record.Node, record.Account, record.ID))
		if err != nil {
			return err
		}
		if current.Status != from || record.Status == "" || record.Status == from || record.Status == "pending" {
			return ErrConflict
		}
		switch from {
		case "pending", "approved":
		case "dispatching":
			if record.Status == "approved" {
				return ErrConflict
			}
		default:
			return ErrConflict
		}

		now := time.Now()
		if record.Status == "approved" || record.Status == "dispatching" {
			if current.ExpiresAtMS <= now.UnixMilli() {
				return ErrExpired
			}
			if current.ApprovedAtMS == 0 {
				current.ApprovedAtMS = now.UnixMilli()
			}
		}
		if record.Approver != "" {
			current.Approver = record.Approver
		}
		if record.Status == "dispatching" {
			// Reserve the refreshed preview in the same commit that claims dispatch.
			current.Preview = record.Preview
			if err := checkDispatchLimits(tx, current, now, limits); err != nil {
				return err
			}
			current.DispatchedAtMS = now.UnixMilli()
		}
		current.Status = record.Status
		current.Reason = record.Reason
		current.Result = record.Result
		current.CompletedAtMS = record.CompletedAtMS
		return updateRecord(tx, current)
	})
}

func updateRecord(tx *sql.Tx, record Record) error {
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	_, err = tx.Exec(`UPDATE approvals SET status=?, dispatched_at=?, payload=?
		WHERE node=? AND account=? AND id=?`, record.Status, record.DispatchedAtMS,
		string(payload), record.Node, record.Account, record.ID)
	return err
}

func (s *Store) Unresolved(node, account string, afterRow, recentAfter int64) ([]Record, int64, error) {
	const query = `SELECT rowid, payload FROM approvals
		WHERE node=? AND (?='' OR account=?) AND rowid>? AND status IN ('dispatching','unknown')
		AND (status='dispatching' OR (
			json_extract(payload, '$.reconciliation.verified_at_ms') IS NULL AND
			(dispatched_at>? OR json_extract(payload, '$.reconciliation') IS NULL)
		))
		ORDER BY rowid LIMIT ?`
	rows, err := s.db.Query(query, node, account, account, afterRow, recentAfter, reconcileBatch)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	records := make([]Record, 0, reconcileBatch)
	for rows.Next() {
		var payload []byte
		var record Record
		if err := rows.Scan(&afterRow, &payload); err != nil {
			return nil, 0, err
		}
		if err := json.Unmarshal(payload, &record); err != nil {
			return nil, 0, err
		}
		records = append(records, record)
	}
	if len(records) < reconcileBatch {
		afterRow = 0
	}
	return records, afterRow, rows.Err()
}

func (s *Store) Reconcile(record Record, status string, outcome Reconciliation, result *Result) error {
	return s.write(func(tx *sql.Tx) error {
		current, err := scanRecord(tx.QueryRow(approvalByID, record.Node, record.Account, record.ID))
		if err != nil {
			return err
		}
		if (current.Status != "unknown" && current.Status != "dispatching") || current.Status != record.Status ||
			(current.Reconciliation != nil && current.Reconciliation.VerifiedAtMS != 0) {
			return ErrConflict
		}
		if current.Reconciliation != nil && outcome.Conclusion == "needs_review" {
			return nil
		}
		current.Status = status
		current.Reconciliation = &outcome
		if current.CompletedAtMS == 0 {
			current.CompletedAtMS = outcome.CheckedAtMS
		}
		if outcome.Conclusion != "needs_review" {
			current.Reason = ""
		} else if current.Reason == "" {
			current.Reason = "dispatch_interrupted"
		}
		if result != nil {
			current.Result = result
		}
		return updateRecord(tx, current)
	})
}

func (s *Store) Verify(record Record, user string, now int64) (Record, error) {
	var current Record
	err := s.write(func(tx *sql.Tx) error {
		var err error
		current, err = scanRecord(tx.QueryRow(approvalByID, record.Node, record.Account, record.ID))
		if err != nil {
			return err
		}
		outcome := current.Reconciliation
		if current.Status != "unknown" || outcome == nil || outcome.Conclusion != "needs_review" || outcome.VerifiedAtMS != 0 {
			return ErrConflict
		}
		outcome.VerifiedBy, outcome.VerifiedAtMS = user, now
		_, err = tx.Exec(`INSERT INTO approval_verification_audit
			(node, account, approval_id, verifier, verified_at) VALUES (?, ?, ?, ?, ?)`,
			current.Node, current.Account, current.ID, user, now)
		if err != nil {
			return err
		}
		return updateRecord(tx, current)
	})
	return current, err
}

func checkDispatchLimits(tx *sql.Tx, record Record, now time.Time, limits *DispatchLimits) error {
	if limits == nil {
		return nil
	}
	principal := limits.Scope
	if principal == "" {
		principal = record.Applicant
	}
	if err := checkDailyLimits(tx, record, principal, now, limits); err != nil {
		return err
	}
	scope := ` FROM approvals WHERE node=? AND account=? AND ` + byPrincipal(principal) + ` AND dispatched_at>0 AND dispatched_at>?`
	if limits.MaxInFlight > 0 {
		var count int
		if err := tx.QueryRow(`SELECT count(*)`+scope+` AND status='dispatching'`,
			record.Node, record.Account, principal, 0).Scan(&count); err != nil {
			return err
		}
		if count >= limits.MaxInFlight {
			return &LimitError{Key: "max_in_flight", Limit: float64(limits.MaxInFlight), Used: float64(count)}
		}
	}
	if limits.MaxCalls <= 0 && len(limits.MaxCumulative) == 0 {
		return nil
	}
	if limits.Window <= 0 {
		return ErrLimit
	}
	after := now.Add(-limits.Window).UnixMilli()
	if limits.MaxCalls > 0 {
		var count int
		if err := tx.QueryRow(`SELECT count(*)`+scope,
			record.Node, record.Account, principal, after).Scan(&count); err != nil {
			return err
		}
		if count >= limits.MaxCalls {
			return &LimitError{Key: "max_calls", Limit: float64(limits.MaxCalls), Used: float64(count)}
		}
	}
	if len(limits.MaxCumulative) == 0 {
		return nil
	}

	remaining := make(map[string]dnum.Dec, len(limits.MaxCumulative))
	for currency, maximum := range limits.MaxCumulative {
		if maximum < 0 || math.IsNaN(maximum) || math.IsInf(maximum, 0) {
			return ErrLimit
		}
		remaining[currency] = dnum.NewFromFloat(maximum)
	}
	// Decimal addition keeps repeated amounts such as 0.1 exact at the limit.
	subtract := func(notional map[string]float64) error {
		for currency, budget := range remaining {
			amount := notional[currency]
			if amount < 0 || math.IsNaN(amount) || math.IsInf(amount, 0) {
				return ErrLimit
			}
			budget = budget.Sub(dnum.NewFromFloat(amount))
			if budget.IsNegative() {
				maximum := limits.MaxCumulative[currency]
				used := dnum.NewFromFloat(maximum).Sub(budget.Add(dnum.NewFromFloat(amount)))
				return &LimitError{Key: "max_cumulative." + currency, Limit: maximum, Used: used.Decimal().InexactFloat64()}
			}
			remaining[currency] = budget
		}
		return nil
	}
	priors, err := windowRecords(tx, record.Node, record.Account, principal, after)
	if err != nil {
		return err
	}
	for _, prior := range priors {
		if err := subtract(prior.Preview.Notional); err != nil {
			return err
		}
	}
	return subtract(record.Preview.Notional)
}

// querier is satisfied by *sql.DB and *sql.Tx, so the dispatch check and the read-only usage views share
// one definition of "what counts against a quota".
type querier interface {
	Query(query string, args ...any) (*sql.Rows, error)
}

func scanRecords(rows *sql.Rows) ([]Record, error) {
	defer rows.Close()
	var records []Record
	for rows.Next() {
		var payload []byte
		var record Record
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(payload, &record); err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

// windowRecords lists the principal's dispatches after the rolling-window start; every status counts.
func windowRecords(q querier, node, account, applicant string, after int64) ([]Record, error) {
	rows, err := q.Query(`SELECT payload FROM approvals WHERE node=? AND account=? AND `+byPrincipal(applicant)+` AND dispatched_at>0 AND dispatched_at>?`,
		node, account, applicant, after)
	if err != nil {
		return nil, err
	}
	return scanRecords(rows)
}

// dailyRecords lists the dispatches charged to the UTC day of now. Dispatches that provably did not
// execute are released.
func dailyRecords(q querier, node, account, applicant string, now time.Time) ([]Record, error) {
	rows, err := q.Query(`SELECT payload FROM approvals WHERE node=? AND account=? AND `+byPrincipal(applicant)+`
		AND dispatched_at>=? AND dispatched_at>0 AND status NOT IN ('failed','stale','expired','rejected')`,
		node, account, applicant, now.UTC().Truncate(24*time.Hour).UnixMilli())
	if err != nil {
		return nil, err
	}
	return scanRecords(rows)
}

// Usage is the sum of previewed notionals (decimal-exact) and call count over a set of dispatches.
type Usage struct {
	Notional map[string]float64 `json:"notional"`
	Calls    int                `json:"calls"`
}

func sumUsage(records []Record) Usage {
	sums := map[string]dnum.Dec{}
	for _, r := range records {
		for currency, amount := range r.Preview.Notional {
			if amount < 0 || math.IsNaN(amount) || math.IsInf(amount, 0) {
				continue
			}
			sums[currency] = sums[currency].Add(dnum.NewFromFloat(amount))
		}
	}
	usage := Usage{Notional: make(map[string]float64, len(sums)), Calls: len(records)}
	for currency, sum := range sums {
		usage.Notional[currency], _ = sum.Float64()
	}
	return usage
}

// dailyUsage and windowUsage read the same records the dispatch claim charges against.
func (s *Store) DailyUsage(node, account, applicant string, now time.Time) (Usage, error) {
	records, err := dailyRecords(s.db, node, account, applicant, now)
	return sumUsage(records), err
}

func (s *Store) WindowUsage(node, account, applicant string, window time.Duration, now time.Time) (Usage, error) {
	records, err := windowRecords(s.db, node, account, applicant, now.Add(-window).UnixMilli())
	return sumUsage(records), err
}

// checkDailyLimits enforces the per-UTC-day call and notional caps inside the dispatch-claim transaction,
// so concurrent approvals cannot overshoot them.
func checkDailyLimits(tx *sql.Tx, record Record, principal string, now time.Time, limits *DispatchLimits) error {
	if limits.DailyCalls <= 0 && len(limits.DailyNotional) == 0 {
		return nil
	}
	priors, err := dailyRecords(tx, record.Node, record.Account, principal, now)
	if err != nil {
		return err
	}
	remaining := make(map[string]dnum.Dec, len(limits.DailyNotional))
	for currency, maximum := range limits.DailyNotional {
		if maximum < 0 || math.IsNaN(maximum) || math.IsInf(maximum, 0) {
			return ErrDaily
		}
		remaining[currency] = dnum.NewFromFloat(maximum)
	}
	subtract := func(notional map[string]float64) error {
		for currency, amount := range notional {
			if amount < 0 || math.IsNaN(amount) || math.IsInf(amount, 0) {
				return ErrDaily
			}
			if len(limits.DailyNotional) == 0 {
				continue
			}
			// A currency without a daily cap is refused outright: remaining defaults to zero.
			left := remaining[currency].Sub(dnum.NewFromFloat(amount))
			if left.IsNegative() {
				maximum := limits.DailyNotional[currency]
				used := dnum.NewFromFloat(maximum).Sub(remaining[currency])
				return &LimitError{Key: "daily_max_notional." + currency, Limit: maximum, Used: used.Decimal().InexactFloat64(), Daily: true}
			}
			remaining[currency] = left
		}
		return nil
	}
	calls := len(priors)
	for _, prior := range priors {
		if err := subtract(prior.Preview.Notional); err != nil {
			return err
		}
	}
	if limits.DailyCalls > 0 && calls >= limits.DailyCalls {
		return &LimitError{Key: "daily_max_calls", Limit: float64(limits.DailyCalls), Used: float64(calls), Daily: true}
	}
	return subtract(record.Preview.Notional)
}

// pausedApproval returns the ID of an unresolved approval that must pause its principal on a real account:
// an unknown outcome nobody has verified, or a dispatch that has been "dispatching" longer than the timeout.
func (s *Store) PausedApproval(node, account, applicant, exceptID string, now time.Time, timeout time.Duration) (string, error) {
	var id string
	err := s.db.QueryRow(`SELECT id FROM approvals WHERE node=? AND account=? AND `+byPrincipal(applicant)+` AND id<>? AND (
		(status='unknown' AND json_extract(payload, '$.reconciliation.verified_at_ms') IS NULL)
		OR (status='dispatching' AND dispatched_at>0 AND dispatched_at<?)) LIMIT 1`,
		node, account, applicant, exceptID, now.Add(-timeout).UnixMilli()).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return id, err
}

// Put overwrites the stored payload of a record without any state check. Tests use it to plant journal states.
func (s *Store) Put(record Record) error {
	return s.write(func(tx *sql.Tx) error { return updateRecord(tx, record) })
}
