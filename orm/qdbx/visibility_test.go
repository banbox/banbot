package qdbx

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

var shortWindow = Window{Timeout: 30 * time.Millisecond, Interval: 5 * time.Millisecond}

func requireTimeout(t *testing.T, err error) *TimeoutError {
	t.Helper()
	var timeout *TimeoutError
	if err == nil || !errors.As(err, &timeout) {
		t.Fatalf("error = %v, want *TimeoutError", err)
	}
	if !timeout.Recoverable() || !IsRecoverable(err) || !IsTimeout(err) {
		t.Fatalf("timeout %v is not marked recoverable", err)
	}
	// The marker survives wrapping, as callers add context.
	if wrapped := fmt.Errorf("outer: %w", err); !IsRecoverable(wrapped) || !IsTimeout(wrapped) {
		t.Fatalf("wrapped timeout lost the recoverable marker: %v", wrapped)
	}
	return timeout
}

func TestRecoverableMarkerOnlyOnTimeouts(t *testing.T) {
	for _, err := range []error{nil, errors.New("plain"), context.Canceled, fmt.Errorf("wrapped: %w", context.DeadlineExceeded)} {
		if IsRecoverable(err) || IsTimeout(err) {
			t.Fatalf("%v wrongly reported as recoverable timeout", err)
		}
	}
}

func TestAwaitTimeoutIsRecoverable(t *testing.T) {
	vis := &Visibility{}
	calls := 0
	err := vis.Await(context.Background(), shortWindow, "rows", func() (bool, error) {
		calls++
		return false, nil
	})
	timeout := requireTimeout(t, err)
	if timeout.What != "rows" || timeout.Waited != shortWindow.Timeout {
		t.Fatalf("timeout = %+v", timeout)
	}
	if calls < 2 {
		t.Fatalf("the window was not polled: calls=%d", calls)
	}
	if !strings.Contains(err.Error(), "not visible before timeout") {
		t.Fatalf("timeout text = %q", err)
	}
}

func TestWaitReportsExpiredWindowWithoutError(t *testing.T) {
	ok, err := (&Visibility{}).Wait(context.Background(), shortWindow, func() (bool, error) { return false, nil })
	if ok || err != nil {
		t.Fatalf("Wait = (%v, %v), want (false, nil)", ok, err)
	}
	// A nil Visibility still polls with the production loop.
	var nilVis *Visibility
	if ok, err := nilVis.Wait(context.Background(), shortWindow, func() (bool, error) { return true, nil }); !ok || err != nil {
		t.Fatalf("nil Visibility Wait = (%v, %v)", ok, err)
	}
}

func TestPollHookReplacesLoopAndTimeoutKeepsWindow(t *testing.T) {
	var gotWindow Window
	hookCalls := 0
	vis := &Visibility{Poll: func(_ context.Context, w Window, check func() (bool, error)) (bool, error) {
		hookCalls++
		gotWindow = w
		return false, nil
	}}
	w := Window{Timeout: 7 * time.Hour, Interval: time.Hour}
	timeout := requireTimeout(t, vis.Await(context.Background(), w, "anything", func() (bool, error) {
		t.Fatal("the check must only run through the Poll hook")
		return false, nil
	}))
	if hookCalls != 1 || gotWindow != w || timeout.Waited != 7*time.Hour {
		t.Fatalf("hook calls=%d window=%+v timeout=%+v", hookCalls, gotWindow, timeout)
	}
}

func TestVisibilityWindowsUseOverridesAndDefaults(t *testing.T) {
	var zero Visibility
	if w := zero.Read(); w.Timeout != 3*time.Second || w.Interval != 50*time.Millisecond {
		t.Fatalf("default read window = %+v", w)
	}
	if w := zero.Verify(); w.Timeout != 30*time.Second || w.Interval != 100*time.Millisecond {
		t.Fatalf("default verify window = %+v", w)
	}
	vis := Visibility{ReadTimeout: time.Millisecond, ReadInterval: 2 * time.Millisecond, VerifyTimeout: 3 * time.Millisecond, VerifyInterval: 4 * time.Millisecond, SeriesTimeout: 5 * time.Millisecond, GraceTimeout: 6 * time.Millisecond}
	if vis.Read() != (Window{time.Millisecond, 2 * time.Millisecond}) ||
		vis.Verify() != (Window{3 * time.Millisecond, 4 * time.Millisecond}) ||
		vis.Series() != (Window{5 * time.Millisecond, 2 * time.Millisecond}) ||
		vis.Grace() != (Window{6 * time.Millisecond, 2 * time.Millisecond}) {
		t.Fatalf("overridden windows = %+v %+v %+v %+v", vis.Read(), vis.Verify(), vis.Series(), vis.Grace())
	}
}

func TestAwaitReturnsCheckErrorUnchangedAndStopsWaiting(t *testing.T) {
	wantErr := errors.New("query failed")
	calls := 0
	err := (&Visibility{}).Await(context.Background(), Window{Timeout: time.Hour, Interval: time.Millisecond}, "x", func() (bool, error) {
		calls++
		return false, wantErr
	})
	if err != wantErr || calls != 1 || IsRecoverable(err) {
		t.Fatalf("err=%v calls=%d, want the query error unchanged after one check", err, calls)
	}
}

func TestAwaitReturnsContextCancellationUnchanged(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	err := (&Visibility{}).Await(ctx, Window{Timeout: time.Hour, Interval: time.Hour}, "x", func() (bool, error) {
		calls++
		return false, nil
	})
	if err != context.Canceled || calls != 1 || IsRecoverable(err) || IsTimeout(err) {
		t.Fatalf("err=%v calls=%d, want context.Canceled after one check", err, calls)
	}

	// Cancellation during the wait ends it too.
	ctx, cancel = context.WithCancel(context.Background())
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()
	err = (&Visibility{}).Await(ctx, Window{Timeout: time.Hour, Interval: time.Hour}, "x", func() (bool, error) { return false, nil })
	if err != context.Canceled {
		t.Fatalf("err=%v, want context.Canceled", err)
	}
}

func TestPollRunsCheckAtLeastOnceAndSucceedsLate(t *testing.T) {
	calls := 0
	ok, err := Poll(context.Background(), Window{Timeout: 0, Interval: 0}, func() (bool, error) {
		calls++
		return false, nil
	})
	if ok || err != nil || calls != 1 {
		t.Fatalf("zero window Poll = (%v, %v) calls=%d", ok, err, calls)
	}
	calls = 0
	ok, err = Poll(context.Background(), Window{Timeout: time.Second, Interval: time.Millisecond}, func() (bool, error) {
		calls++
		return calls == 3, nil
	})
	if !ok || err != nil || calls != 3 {
		t.Fatalf("late success Poll = (%v, %v) calls=%d", ok, err, calls)
	}
}

func TestWaitRowsTimeoutIsRecoverableAndReportsCount(t *testing.T) {
	db := &fakeDB{queryRow: func(string, ...any) pgx.Row { return rowOf(int64(1)) }}
	got, err := (&Visibility{}).WaitRows(context.Background(), db, shortWindow, Probe{Table: "bars", Want: 2})
	timeout := requireTimeout(t, err)
	if got != 1 || !strings.Contains(timeout.What, "bars") || !strings.Contains(timeout.What, "got=1 want=2") {
		t.Fatalf("got=%d timeout=%+v", got, timeout)
	}
}

func TestWaitRowsTimeoutThroughPollHook(t *testing.T) {
	vis := &Visibility{Poll: scriptPoll(2)}
	db := &fakeDB{queryRow: func(string, ...any) pgx.Row { return rowOf(int64(0)) }}
	_, err := vis.WaitRows(context.Background(), db, Window{Timeout: time.Hour}, Probe{Table: "bars", Want: 1})
	requireTimeout(t, err)
}

func TestWaitRowsPollsUntilWantedCount(t *testing.T) {
	counts := []int64{0, 1, 3}
	calls := 0
	var gotSQL string
	var gotArgs []any
	db := &fakeDB{queryRow: func(sql string, args ...any) pgx.Row {
		gotSQL, gotArgs = sql, args
		n := counts[calls]
		calls++
		return rowOf(n)
	}}
	from := time.UnixMilli(1000)
	got, err := (&Visibility{Poll: scriptPoll(5)}).WaitRows(context.Background(), db, shortWindow, Probe{
		Table: "bars", SIDColumn: "sid", Sid: 7, HasSID: true, TimeColumn: "ts", From: from, To: from.Add(time.Minute), Want: 3,
	})
	if err != nil || got != 3 || calls != 3 {
		t.Fatalf("got=%d err=%v calls=%d", got, err, calls)
	}
	if !strings.Contains(gotSQL, `"sid" = $1`) || !strings.Contains(gotSQL, `"ts" >= $2 AND "ts" < $3`) || len(gotArgs) != 3 {
		t.Fatalf("probe query = %q args=%v", gotSQL, gotArgs)
	}
}

func TestWaitRowsLargerCountFailsUnlessAtLeast(t *testing.T) {
	calls := 0
	db := &fakeDB{queryRow: func(string, ...any) pgx.Row {
		calls++
		return rowOf(int64(5))
	}}
	_, err := (&Visibility{}).WaitRows(context.Background(), db, shortWindow, Probe{Table: "bars", Want: 3})
	if err == nil || IsRecoverable(err) || !strings.Contains(err.Error(), "exceeded expected snapshot") {
		t.Fatalf("larger count error = %v, want a non-recoverable mismatch", err)
	}
	if calls != 1 {
		t.Fatalf("an excess count must end the wait, queried %d times", calls)
	}

	got, err := (&Visibility{}).WaitRows(context.Background(), db, shortWindow, Probe{Table: "bars", Want: 3, AtLeast: true})
	if err != nil || got != 5 {
		t.Fatalf("AtLeast WaitRows = (%d, %v), want (5, nil)", got, err)
	}
}

func TestWaitRowsQueryErrorIsReturnedUnchanged(t *testing.T) {
	wantErr := errors.New("connection reset")
	calls := 0
	db := &fakeDB{queryRow: func(string, ...any) pgx.Row {
		calls++
		return rowErr(wantErr)
	}}
	_, err := (&Visibility{}).WaitRows(context.Background(), db, Window{Timeout: time.Hour, Interval: time.Millisecond}, Probe{Table: "bars", Want: 1})
	if err != wantErr || calls != 1 {
		t.Fatalf("err=%v calls=%d, want the query error unchanged after one query", err, calls)
	}
}

func TestWaitRowsContextCancellationIsReturnedUnchanged(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	db := &fakeDB{queryRow: func(string, ...any) pgx.Row { return rowOf(int64(0)) }}
	_, err := (&Visibility{}).WaitRows(ctx, db, Window{Timeout: time.Hour, Interval: time.Hour}, Probe{Table: "bars", Want: 1})
	if err != context.Canceled {
		t.Fatalf("err=%v, want context.Canceled", err)
	}
}

func TestWaitTimestampTimeoutIsRecoverable(t *testing.T) {
	want := time.UnixMilli(2_000).UTC()
	older := want.Add(-time.Millisecond)
	for name, row := range map[string]pgx.Row{
		"null max":      rowOf((*time.Time)(nil)),
		"older max":     rowOf(&older),
		"no rows":       rowErr(pgx.ErrNoRows),
		"zero time ptr": rowOf(nil),
	} {
		t.Run(name, func(t *testing.T) {
			db := &fakeDB{queryRow: func(string, ...any) pgx.Row { return row }}
			err := (&Visibility{}).WaitTimestamp(context.Background(), db, shortWindow, "SELECT max(ts)", nil, want)
			requireTimeout(t, err)
		})
	}
}

func TestWaitTimestampSucceedsOnceVisibleAndNormalizesToMicroseconds(t *testing.T) {
	want := time.UnixMilli(2_000).UTC().Add(123 * time.Nanosecond)
	visible := time.UnixMilli(2_000).UTC()
	calls := 0
	db := &fakeDB{queryRow: func(string, ...any) pgx.Row {
		calls++
		if calls < 3 {
			stale := visible.Add(-time.Second)
			return rowOf(&stale)
		}
		return rowOf(&visible)
	}}
	if err := (&Visibility{Poll: scriptPoll(5)}).WaitTimestamp(context.Background(), db, shortWindow, "SELECT max(ts)", nil, want); err != nil {
		t.Fatal(err)
	}
	if calls != 3 {
		t.Fatalf("calls=%d, want 3", calls)
	}
}

func TestWaitTimestampQueryErrorAndCancellationAreReturnedUnchanged(t *testing.T) {
	wantErr := errors.New("query failed")
	calls := 0
	db := &fakeDB{queryRow: func(string, ...any) pgx.Row {
		calls++
		return rowErr(wantErr)
	}}
	err := (&Visibility{}).WaitTimestamp(context.Background(), db, Window{Timeout: time.Hour, Interval: time.Millisecond}, "SELECT max(ts)", nil, time.Now())
	if err != wantErr || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	db = &fakeDB{queryRow: func(string, ...any) pgx.Row { return rowOf((*time.Time)(nil)) }}
	err = (&Visibility{}).WaitTimestamp(ctx, db, Window{Timeout: time.Hour, Interval: time.Hour}, "SELECT max(ts)", nil, time.Now())
	if err != context.Canceled {
		t.Fatalf("err=%v, want context.Canceled", err)
	}
}

func TestWaitSchemaTimeoutIsRecoverableAndReturnsLastColumns(t *testing.T) {
	db := &fakeDB{query: func(string, ...any) (pgx.Rows, error) {
		return newRows([][]any{{"sid", "INT", false, true}}), nil
	}}
	cols, err := (&Visibility{}).WaitSchema(context.Background(), db, shortWindow, "series_q", func(cols []Column) bool { return HasColumn(cols, "metric") })
	timeout := requireTimeout(t, err)
	if len(cols) != 1 || cols[0].Name != "sid" || !strings.Contains(timeout.What, "series_q") {
		t.Fatalf("cols=%+v timeout=%+v", cols, timeout)
	}
}

func TestWaitSchemaPollsUntilColumnAppears(t *testing.T) {
	calls := 0
	db := &fakeDB{query: func(string, ...any) (pgx.Rows, error) {
		calls++
		if calls < 3 {
			return newRows([][]any{{"sid", "INT", false, true}}), nil
		}
		return newRows([][]any{{"sid", "INT", false, true}, {"metric", "DOUBLE", false, false}}), nil
	}}
	cols, err := (&Visibility{Poll: scriptPoll(5)}).WaitSchema(context.Background(), db, shortWindow, "series_q", func(cols []Column) bool { return HasColumn(cols, "metric") })
	if err != nil || len(cols) != 2 || calls != 3 {
		t.Fatalf("cols=%+v err=%v calls=%d", cols, err, calls)
	}
}

func TestWaitSchemaQueryErrorAndCancellationAreReturnedUnchanged(t *testing.T) {
	wantErr := errors.New("metadata unavailable")
	calls := 0
	db := &fakeDB{query: func(string, ...any) (pgx.Rows, error) {
		calls++
		return nil, wantErr
	}}
	_, err := (&Visibility{}).WaitSchema(context.Background(), db, Window{Timeout: time.Hour, Interval: time.Millisecond}, "series_q", func([]Column) bool { return true })
	if err != wantErr || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	db = &fakeDB{query: func(string, ...any) (pgx.Rows, error) { return newRows(nil), nil }}
	_, err = (&Visibility{}).WaitSchema(ctx, db, Window{Timeout: time.Hour, Interval: time.Hour}, "series_q", func([]Column) bool { return false })
	if err != context.Canceled {
		t.Fatalf("err=%v, want context.Canceled", err)
	}
}

func TestNormalizeTimestampTruncatesToUTCMicroseconds(t *testing.T) {
	loc := time.FixedZone("x", 3600)
	in := time.Date(2026, 1, 2, 3, 4, 5, 123456789, loc)
	got := NormalizeTimestamp(in)
	if got.Location() != time.UTC || got.Nanosecond() != 123456000 || !got.Equal(in.Truncate(time.Microsecond)) {
		t.Fatalf("NormalizeTimestamp = %v", got)
	}
}
