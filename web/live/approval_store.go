package live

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

	"github.com/shopspring/decimal"
	_ "modernc.org/sqlite"
)

var (
	errApprovalNotFound = errors.New("approval not found")
	errApprovalConflict = errors.New("approval conflict")
	errApprovalLimit    = errors.New("approval limit reached")
	errApprovalExpired  = errors.New("approval expired")
	// errApprovalDaily is a daily quota refusal; it is also an errApprovalLimit.
	errApprovalDaily = fmt.Errorf("%w (daily)", errApprovalLimit)
)

type approvalStore struct {
	db *sql.DB
}

const approvalStoreFilename = "live-approvals.sqlite"

const approvalStoreSchema = `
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

func openApprovalStore(dataDir string) (*approvalStore, error) {
	if !filepath.IsAbs(dataDir) {
		return nil, errors.New("approval store requires an absolute data directory")
	}
	path := filepath.Join(dataDir, approvalStoreFilename)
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
	store := &approvalStore{db: db}
	if err := store.write(func(tx *sql.Tx) error {
		_, err := tx.Exec(approvalStoreSchema)
		return err
	}); err != nil {
		db.Close()
		return nil, err
	}
	return store, nil
}

func (s *approvalStore) close() error {
	return s.db.Close()
}

// BEGIN IMMEDIATE takes SQLite's writer lock before reading any quota or state.
func (s *approvalStore) write(apply func(*sql.Tx) error) error {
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

func scanApprovalRecord(row *sql.Row) (approvalRecord, error) {
	var record approvalRecord
	var payload []byte
	if err := row.Scan(&payload); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return record, errApprovalNotFound
		}
		return record, err
	}
	err := json.Unmarshal(payload, &record)
	return record, err
}

func (s *approvalStore) create(record approvalRecord, window time.Duration, maxRequests, maxPending int) (approvalRecord, error) {
	err := s.write(func(tx *sql.Tx) error {
		existing, err := scanApprovalRecord(tx.QueryRow(approvalByKey, record.Node, record.Account, record.Applicant, record.IdempotencyKey))
		switch {
		case err == nil:
			if existing.Fingerprint != record.Fingerprint {
				return errApprovalConflict
			}
			record = existing
			return nil
		case !errors.Is(err, errApprovalNotFound):
			return err
		}
		existing, err = scanApprovalRecord(tx.QueryRow(approvalByID, record.Node, record.Account, record.ID))
		if err == nil {
			return errApprovalConflict
		}
		if !errors.Is(err, errApprovalNotFound) {
			return err
		}

		now := time.Now()
		if record.Status != "pending" || record.DispatchedAtMS != 0 {
			return errApprovalConflict
		}
		if record.ExpiresAtMS <= now.UnixMilli() {
			return errApprovalExpired
		}
		if maxRequests > 0 {
			if window <= 0 {
				return errApprovalLimit
			}
			const recent = `SELECT count(*) FROM approvals
				WHERE node=? AND account=? AND applicant=? AND created_at>?`
			var count int
			if err := tx.QueryRow(recent, record.Node, record.Account, record.Applicant, now.Add(-window).UnixMilli()).Scan(&count); err != nil {
				return err
			}
			if count >= maxRequests {
				return errApprovalLimit
			}
		}
		if maxPending > 0 {
			const pending = `SELECT count(*) FROM approvals WHERE node=? AND account=? AND applicant=?
				AND status IN ('pending', 'approved') AND expires_at>?`
			var count int
			if err := tx.QueryRow(pending, record.Node, record.Account, record.Applicant, now.UnixMilli()).Scan(&count); err != nil {
				return err
			}
			if count >= maxPending {
				return errApprovalLimit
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
		return approvalRecord{}, err
	}
	return record, nil
}

const approvalByID = `SELECT payload FROM approvals WHERE node=? AND account=? AND id=?`
const approvalByKey = `SELECT payload FROM approvals WHERE node=? AND account=? AND applicant=? AND idempotency_key=?`

func (s *approvalStore) get(node, account, id string) (approvalRecord, error) {
	return scanApprovalRecord(s.db.QueryRow(approvalByID, node, account, id))
}

func (s *approvalStore) getByKey(record approvalRecord) (approvalRecord, error) {
	return scanApprovalRecord(s.db.QueryRow(approvalByKey, record.Node, record.Account, record.Applicant, record.IdempotencyKey))
}

func (s *approvalStore) list(node, account, applicant string, now int64) ([]approvalRecord, int, error) {
	const filter = ` FROM approvals WHERE node=? AND account=? AND (?='' OR applicant=?)`
	// The count and page share a single read snapshot, including concurrent writes.
	const query = `SELECT payload, (SELECT count(*)` + filter + `
	    AND status='pending' AND expires_at>?)` + filter + `
		ORDER BY created_at DESC, rowid DESC LIMIT 50`
	rows, err := s.db.Query(query, node, account, applicant, applicant, now, node, account, applicant, applicant)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	records := make([]approvalRecord, 0)
	var active int
	for rows.Next() {
		var payload []byte
		var record approvalRecord
		if err := rows.Scan(&payload, &active); err != nil {
			return nil, 0, err
		}
		if err := json.Unmarshal(payload, &record); err != nil {
			return nil, 0, err
		}
		records = append(records, record)
	}
	return records, active, rows.Err()
}

func (s *approvalStore) transition(record approvalRecord, from string, limits *approvalDispatchLimits) error {
	return s.write(func(tx *sql.Tx) error {
		current, err := scanApprovalRecord(tx.QueryRow(approvalByID, record.Node, record.Account, record.ID))
		if err != nil {
			return err
		}
		if current.Status != from || record.Status == "" || record.Status == from || record.Status == "pending" {
			return errApprovalConflict
		}
		switch from {
		case "pending", "approved":
		case "dispatching":
			if record.Status == "approved" {
				return errApprovalConflict
			}
		default:
			return errApprovalConflict
		}

		now := time.Now()
		if record.Status == "approved" || record.Status == "dispatching" {
			if current.ExpiresAtMS <= now.UnixMilli() {
				return errApprovalExpired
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
			if err := checkApprovalDispatchLimits(tx, current, now, limits); err != nil {
				return err
			}
			current.DispatchedAtMS = now.UnixMilli()
		}
		current.Status = record.Status
		current.Reason = record.Reason
		current.Result = record.Result
		current.CompletedAtMS = record.CompletedAtMS
		return updateApproval(tx, current)
	})
}

func updateApproval(tx *sql.Tx, record approvalRecord) error {
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	_, err = tx.Exec(`UPDATE approvals SET status=?, dispatched_at=?, payload=?
		WHERE node=? AND account=? AND id=?`, record.Status, record.DispatchedAtMS,
		string(payload), record.Node, record.Account, record.ID)
	return err
}

func (s *approvalStore) unresolved(node, account string, afterRow, recentAfter int64) ([]approvalRecord, int64, error) {
	const query = `SELECT rowid, payload FROM approvals
		WHERE node=? AND (?='' OR account=?) AND rowid>? AND status IN ('dispatching','unknown')
		AND (status='dispatching' OR (
			json_extract(payload, '$.reconciliation.verified_at_ms') IS NULL AND
			(dispatched_at>? OR json_extract(payload, '$.reconciliation') IS NULL)
		))
		ORDER BY rowid LIMIT ?`
	rows, err := s.db.Query(query, node, account, account, afterRow, recentAfter, approvalReconcileBatch)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	records := make([]approvalRecord, 0, approvalReconcileBatch)
	for rows.Next() {
		var payload []byte
		var record approvalRecord
		if err := rows.Scan(&afterRow, &payload); err != nil {
			return nil, 0, err
		}
		if err := json.Unmarshal(payload, &record); err != nil {
			return nil, 0, err
		}
		records = append(records, record)
	}
	if len(records) < approvalReconcileBatch {
		afterRow = 0
	}
	return records, afterRow, rows.Err()
}

func (s *approvalStore) reconcile(record approvalRecord, status string, outcome approvalReconciliation, result *approvalResult) error {
	return s.write(func(tx *sql.Tx) error {
		current, err := scanApprovalRecord(tx.QueryRow(approvalByID, record.Node, record.Account, record.ID))
		if err != nil {
			return err
		}
		if (current.Status != "unknown" && current.Status != "dispatching") || current.Status != record.Status ||
			(current.Reconciliation != nil && current.Reconciliation.VerifiedAtMS != 0) {
			return errApprovalConflict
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
		return updateApproval(tx, current)
	})
}

func (s *approvalStore) verify(record approvalRecord, user string, now int64) (approvalRecord, error) {
	var current approvalRecord
	err := s.write(func(tx *sql.Tx) error {
		var err error
		current, err = scanApprovalRecord(tx.QueryRow(approvalByID, record.Node, record.Account, record.ID))
		if err != nil {
			return err
		}
		outcome := current.Reconciliation
		if current.Status != "unknown" || outcome == nil || outcome.Conclusion != "needs_review" || outcome.VerifiedAtMS != 0 {
			return errApprovalConflict
		}
		outcome.VerifiedBy, outcome.VerifiedAtMS = user, now
		_, err = tx.Exec(`INSERT INTO approval_verification_audit
			(node, account, approval_id, verifier, verified_at) VALUES (?, ?, ?, ?, ?)`,
			current.Node, current.Account, current.ID, user, now)
		if err != nil {
			return err
		}
		return updateApproval(tx, current)
	})
	return current, err
}

func checkApprovalDispatchLimits(tx *sql.Tx, record approvalRecord, now time.Time, limits *approvalDispatchLimits) error {
	if limits == nil {
		return nil
	}
	if err := checkApprovalDailyLimits(tx, record, now, limits); err != nil {
		return err
	}
	const scope = ` FROM approvals WHERE node=? AND account=? AND applicant=? AND dispatched_at>0 AND dispatched_at>?`
	if limits.MaxInFlight > 0 {
		var count int
		if err := tx.QueryRow(`SELECT count(*)`+scope+` AND status='dispatching'`,
			record.Node, record.Account, record.Applicant, 0).Scan(&count); err != nil {
			return err
		}
		if count >= limits.MaxInFlight {
			return errApprovalLimit
		}
	}
	if limits.MaxCalls <= 0 && len(limits.MaxCumulative) == 0 {
		return nil
	}
	if limits.Window <= 0 {
		return errApprovalLimit
	}
	after := now.Add(-limits.Window).UnixMilli()
	if limits.MaxCalls > 0 {
		var count int
		if err := tx.QueryRow(`SELECT count(*)`+scope,
			record.Node, record.Account, record.Applicant, after).Scan(&count); err != nil {
			return err
		}
		if count >= limits.MaxCalls {
			return errApprovalLimit
		}
	}
	if len(limits.MaxCumulative) == 0 {
		return nil
	}

	remaining := make(map[string]decimal.Decimal, len(limits.MaxCumulative))
	for currency, maximum := range limits.MaxCumulative {
		if maximum < 0 || math.IsNaN(maximum) || math.IsInf(maximum, 0) {
			return errApprovalLimit
		}
		remaining[currency] = decimal.NewFromFloat(maximum)
	}
	// Decimal addition keeps repeated amounts such as 0.1 exact at the limit.
	subtract := func(notional map[string]float64) error {
		for currency, budget := range remaining {
			amount := notional[currency]
			if amount < 0 || math.IsNaN(amount) || math.IsInf(amount, 0) {
				return errApprovalLimit
			}
			budget = budget.Sub(decimal.NewFromFloat(amount))
			if budget.IsNegative() {
				return errApprovalLimit
			}
			remaining[currency] = budget
		}
		return nil
	}
	if err := subtract(record.Preview.Notional); err != nil {
		return err
	}
	priors, err := approvalWindowRecords(tx, record.Node, record.Account, record.Applicant, after)
	if err != nil {
		return err
	}
	for _, prior := range priors {
		if err := subtract(prior.Preview.Notional); err != nil {
			return err
		}
	}
	return nil
}

// approvalQuerier is satisfied by *sql.DB and *sql.Tx, so the dispatch check and the read-only usage views share
// one definition of "what counts against a quota".
type approvalQuerier interface {
	Query(query string, args ...any) (*sql.Rows, error)
}

func scanApprovalRecords(rows *sql.Rows) ([]approvalRecord, error) {
	defer rows.Close()
	var records []approvalRecord
	for rows.Next() {
		var payload []byte
		var record approvalRecord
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

// approvalWindowRecords lists the principal's dispatches after the rolling-window start; every status counts.
func approvalWindowRecords(q approvalQuerier, node, account, applicant string, after int64) ([]approvalRecord, error) {
	rows, err := q.Query(`SELECT payload FROM approvals WHERE node=? AND account=? AND applicant=? AND dispatched_at>0 AND dispatched_at>?`,
		node, account, applicant, after)
	if err != nil {
		return nil, err
	}
	return scanApprovalRecords(rows)
}

// approvalDailyRecords lists the dispatches charged to the UTC day of now. Dispatches that provably did not
// execute are released.
func approvalDailyRecords(q approvalQuerier, node, account, applicant string, now time.Time) ([]approvalRecord, error) {
	rows, err := q.Query(`SELECT payload FROM approvals WHERE node=? AND account=? AND applicant=?
		AND dispatched_at>=? AND dispatched_at>0 AND status NOT IN ('failed','stale','expired','rejected')`,
		node, account, applicant, now.UTC().Truncate(24*time.Hour).UnixMilli())
	if err != nil {
		return nil, err
	}
	return scanApprovalRecords(rows)
}

// approvalUsage is the sum of previewed notionals (decimal-exact) and call count over a set of dispatches.
type approvalUsage struct {
	Notional map[string]float64 `json:"notional"`
	Calls    int                `json:"calls"`
}

func sumApprovalUsage(records []approvalRecord) approvalUsage {
	sums := map[string]decimal.Decimal{}
	for _, r := range records {
		for currency, amount := range r.Preview.Notional {
			if amount < 0 || math.IsNaN(amount) || math.IsInf(amount, 0) {
				continue
			}
			sums[currency] = sums[currency].Add(decimal.NewFromFloat(amount))
		}
	}
	usage := approvalUsage{Notional: make(map[string]float64, len(sums)), Calls: len(records)}
	for currency, sum := range sums {
		usage.Notional[currency], _ = sum.Float64()
	}
	return usage
}

// dailyUsage and windowUsage read the same records the dispatch claim charges against.
func (s *approvalStore) dailyUsage(node, account, applicant string, now time.Time) (approvalUsage, error) {
	records, err := approvalDailyRecords(s.db, node, account, applicant, now)
	return sumApprovalUsage(records), err
}

func (s *approvalStore) windowUsage(node, account, applicant string, window time.Duration, now time.Time) (approvalUsage, error) {
	records, err := approvalWindowRecords(s.db, node, account, applicant, now.Add(-window).UnixMilli())
	return sumApprovalUsage(records), err
}

// checkApprovalDailyLimits enforces the per-UTC-day call and notional caps inside the dispatch-claim transaction,
// so concurrent approvals cannot overshoot them.
func checkApprovalDailyLimits(tx *sql.Tx, record approvalRecord, now time.Time, limits *approvalDispatchLimits) error {
	if limits.DailyCalls <= 0 && len(limits.DailyNotional) == 0 {
		return nil
	}
	priors, err := approvalDailyRecords(tx, record.Node, record.Account, record.Applicant, now)
	if err != nil {
		return err
	}
	remaining := make(map[string]decimal.Decimal, len(limits.DailyNotional))
	for currency, maximum := range limits.DailyNotional {
		if maximum < 0 || math.IsNaN(maximum) || math.IsInf(maximum, 0) {
			return errApprovalDaily
		}
		remaining[currency] = decimal.NewFromFloat(maximum)
	}
	subtract := func(notional map[string]float64) error {
		for currency, amount := range notional {
			if amount < 0 || math.IsNaN(amount) || math.IsInf(amount, 0) {
				return errApprovalDaily
			}
			if len(limits.DailyNotional) == 0 {
				continue
			}
			// A currency without a daily cap is refused outright: remaining defaults to zero.
			left := remaining[currency].Sub(decimal.NewFromFloat(amount))
			if left.IsNegative() {
				return errApprovalDaily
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
		return errApprovalDaily
	}
	return subtract(record.Preview.Notional)
}

// pausedApproval returns the ID of an unresolved approval that must pause its principal on a real account:
// an unknown outcome nobody has verified, or a dispatch that has been "dispatching" longer than the timeout.
func (s *approvalStore) pausedApproval(node, account, applicant, exceptID string, now time.Time, timeout time.Duration) (string, error) {
	var id string
	err := s.db.QueryRow(`SELECT id FROM approvals WHERE node=? AND account=? AND applicant=? AND id<>? AND (
		(status='unknown' AND json_extract(payload, '$.reconciliation.verified_at_ms') IS NULL)
		OR (status='dispatching' AND dispatched_at>0 AND dispatched_at<?)) LIMIT 1`,
		node, account, applicant, exceptID, now.Add(-timeout).UnixMilli()).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return id, err
}
