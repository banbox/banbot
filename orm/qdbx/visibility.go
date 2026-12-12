package qdbx

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// TimeoutError reports that data written to a WAL table did not become visible inside the wait window. The write
// itself succeeded: callers must keep their recovery markers and retry the read later, never act destructively on
// the missing rows.
type TimeoutError struct {
	What   string
	Waited time.Duration
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("questdb %s not visible before timeout (%s)", e.What, e.Waited)
}

// Recoverable marks the error as one a caller must treat as retryable with its recovery state kept.
func (*TimeoutError) Recoverable() bool { return true }

// IsTimeout reports whether err is a visibility timeout.
func IsTimeout(err error) bool {
	var timeout *TimeoutError
	return errors.As(err, &timeout)
}

// IsRecoverable reports whether err (or an error it wraps) carries the Recoverable marker.
func IsRecoverable(err error) bool {
	var marker interface{ Recoverable() bool }
	return errors.As(err, &marker) && marker.Recoverable()
}

// Window is one polling budget: how long to wait and how often to look.
type Window struct {
	Timeout  time.Duration
	Interval time.Duration
}

// PollFunc evaluates check until it holds, errors, the timeout passes or ctx ends. It reports whether check held.
type PollFunc func(ctx context.Context, w Window, check func() (bool, error)) (bool, error)

// Visibility is the single owner of write-then-read waiting on QuestDB WAL tables. The zero value uses the
// production windows; tests shorten them or replace Poll.
type Visibility struct {
	// ReadTimeout is the read-after-write budget of metadata and series reads (default 3s).
	ReadTimeout time.Duration
	// SeriesTimeout is the budget of series table maintenance (default 5s).
	SeriesTimeout time.Duration
	// GraceTimeout is the owner/recovery grace of K-line inserts: it must absorb the WAL backlog of concurrent
	// historical batches (default 30s).
	GraceTimeout time.Duration
	// VerifyTimeout is the budget of snapshot and WAL-apply verification of table rewrites (default 30s).
	VerifyTimeout time.Duration
	// ReadInterval is the poll interval of the read windows (default 50ms).
	ReadInterval time.Duration
	// VerifyInterval is the poll interval of the verify window (default 100ms).
	VerifyInterval time.Duration
	// Poll replaces the polling loop (unit tests only).
	Poll PollFunc
}

func orDur(v, def time.Duration) time.Duration {
	if v > 0 {
		return v
	}
	return def
}

// Read is the read-after-write window of metadata reads.
func (v *Visibility) Read() Window {
	return Window{orDur(v.ReadTimeout, 3*time.Second), orDur(v.ReadInterval, 50*time.Millisecond)}
}

// Series is the window of series table maintenance.
func (v *Visibility) Series() Window {
	return Window{orDur(v.SeriesTimeout, 5*time.Second), orDur(v.ReadInterval, 50*time.Millisecond)}
}

// Grace is the window of K-line insert visibility.
func (v *Visibility) Grace() Window {
	return Window{orDur(v.GraceTimeout, 30*time.Second), orDur(v.ReadInterval, 50*time.Millisecond)}
}

// Verify is the window of snapshot and WAL-apply verification.
func (v *Visibility) Verify() Window {
	return Window{orDur(v.VerifyTimeout, 30*time.Second), orDur(v.VerifyInterval, 100*time.Millisecond)}
}

// Wait evaluates check until it holds. ok=false with a nil error means the window passed without check holding;
// callers that need a typed timeout use Await.
func (v *Visibility) Wait(ctx context.Context, w Window, check func() (bool, error)) (bool, error) {
	if v != nil && v.Poll != nil {
		return v.Poll(ctx, w, check)
	}
	return Poll(ctx, w, check)
}

// Await is Wait that turns an expired window into a *TimeoutError describing what was awaited.
func (v *Visibility) Await(ctx context.Context, w Window, what string, check func() (bool, error)) error {
	ok, err := v.Wait(ctx, w, check)
	if err != nil {
		return err
	}
	if !ok {
		return &TimeoutError{What: what, Waited: w.Timeout}
	}
	return nil
}

// Poll is the production polling loop: constant interval, bounded by the window timeout, cancelled by ctx. A
// check error ends the wait immediately; check always runs at least once.
func Poll(ctx context.Context, w Window, check func() (bool, error)) (bool, error) {
	deadline := time.Now().Add(w.Timeout)
	for {
		ok, err := check()
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
		if !time.Now().Before(deadline) {
			return false, nil
		}
		wait := w.Interval
		if wait <= 0 {
			wait = 0
		} else if deadlineWait := time.Until(deadline); deadlineWait < wait {
			wait = deadlineWait
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return false, ctx.Err()
		case <-timer.C:
		}
	}
}

// Probe selects the rows WaitRows counts. Table is required; the other fields narrow the count.
type Probe struct {
	Table string
	// SIDColumn and Sid restrict the count to one series when HasSID is set.
	SIDColumn string
	Sid       int32
	HasSID    bool
	// TimeColumn restricts the count to From <= ts < To when To is set.
	TimeColumn string
	From, To   time.Time
	// Want is the expected row count. With AtLeast the count must reach Want; otherwise it must equal Want, and a
	// larger count is an error because the snapshot the caller wrote can no longer be matched.
	Want    int64
	AtLeast bool
}

func (p Probe) query() (string, []any) {
	sql := "SELECT count(*) FROM " + quoteIdent(p.Table)
	var args []any
	var conds []string
	if p.HasSID {
		col := p.SIDColumn
		if col == "" {
			col = "sid"
		}
		args = append(args, p.Sid)
		conds = append(conds, fmt.Sprintf("%s = $%d", quoteIdent(col), len(args)))
	}
	if !p.To.IsZero() {
		col := p.TimeColumn
		if col == "" {
			col = "ts"
		}
		args = append(args, NormalizeTimestamp(p.From), NormalizeTimestamp(p.To))
		conds = append(conds, fmt.Sprintf("%s >= $%d AND %s < $%d", quoteIdent(col), len(args)-1, quoteIdent(col), len(args)))
	}
	for i, c := range conds {
		if i == 0 {
			sql += " WHERE " + c
		} else {
			sql += " AND " + c
		}
	}
	return sql, args
}

// WaitRows waits until the rows selected by p reach the wanted count. It returns the last observed count and a
// *TimeoutError when the window passes first.
func (v *Visibility) WaitRows(ctx context.Context, db DB, w Window, p Probe) (int64, error) {
	var last int64
	sql, args := p.query()
	err := v.Await(ctx, w, fmt.Sprintf("rows of %s (got=%d want=%d)", p.Table, last, p.Want), func() (bool, error) {
		if err := db.QueryRow(ctx, sql, args...).Scan(&last); err != nil {
			return false, err
		}
		switch {
		case last == p.Want:
			return true, nil
		case last > p.Want && p.AtLeast:
			return true, nil
		case last > p.Want:
			return false, fmt.Errorf("table %s row count exceeded expected snapshot: got=%d expected=%d", p.Table, last, p.Want)
		}
		return false, nil
	})
	if tErr := (*TimeoutError)(nil); errors.As(err, &tErr) {
		tErr.What = fmt.Sprintf("rows of %s (got=%d want=%d)", p.Table, last, p.Want)
	}
	return last, err
}

// WaitTimestamp waits for the max timestamp returned by query (a single nullable timestamp column) to reach
// want. A WAL INSERT can be temporarily invisible to the next SELECT, so an expired window is a *TimeoutError
// while query failures and context cancellation are returned unchanged.
func (v *Visibility) WaitTimestamp(ctx context.Context, db DB, w Window, query string, args []any, want time.Time) error {
	want = NormalizeTimestamp(want)
	return v.Await(ctx, w, "timestamp "+want.Format(time.RFC3339Nano), func() (bool, error) {
		var maxTS *time.Time
		if err := db.QueryRow(ctx, query, args...).Scan(&maxTS); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		return maxTS != nil && !maxTS.Before(want), nil
	})
}

// WaitSchema waits until the columns of table satisfy ok (a column added, dropped or retyped by WAL-applied DDL).
func (v *Visibility) WaitSchema(ctx context.Context, db DB, w Window, table string, ok func([]Column) bool) ([]Column, error) {
	var cols []Column
	err := v.Await(ctx, w, "schema of "+table, func() (bool, error) {
		var err error
		cols, err = QueryColumns(ctx, db, table)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		return ok(cols), nil
	})
	return cols, err
}

// NormalizeTimestamp is the precision QuestDB stores: UTC microseconds.
func NormalizeTimestamp(ts time.Time) time.Time {
	return ts.UTC().Truncate(time.Microsecond)
}
