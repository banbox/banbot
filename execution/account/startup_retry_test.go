package account

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/banbox/banexg/errs"
)

func limitedError(retryAfter int64) error {
	e := errs.NewMsg(errs.CodeRateLimit, "HTTP 429")
	if retryAfter > 0 {
		e.Data = retryAfter
	}
	return fmt.Errorf("read depth: %w", e)
}

func TestRateLimitRetry(t *testing.T) {
	var waits []time.Duration
	policy := RateLimitRetry{Attempts: 4, Backoff: time.Second, MaxWait: time.Minute,
		Sleep: func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil }}
	run := func(errorsSeen ...error) (int, error) {
		waits = nil
		calls := 0
		err := policy.Do(context.Background(), "test", func() error {
			calls++
			if calls <= len(errorsSeen) {
				return errorsSeen[calls-1]
			}
			return nil
		})
		return calls, err
	}
	// the venue's Retry-After is honoured, never shortened; without one the backoff doubles
	if calls, err := run(limitedError(7), limitedError(1)); err != nil || calls != 3 || fmt.Sprint(waits) != "[7s 2s]" {
		t.Fatal(calls, err, waits)
	}
	// anything that is not a rate limit is returned at once
	other := errors.New("bad credentials")
	if calls, err := run(other); err != other || calls != 1 || waits != nil {
		t.Fatal(calls, err, waits)
	}
	always := []error{limitedError(1), limitedError(1), limitedError(1), limitedError(1), limitedError(1)}
	calls, err := run(always...)
	var typed *errs.Error
	if calls != 4 || !errors.As(err, &typed) || typed.Code != errs.CodeRateLimit {
		t.Fatal(calls, err)
	}
	// a Retry-After beyond the budget ends the start instead of retrying inside the venue's window
	if calls, err := run(limitedError(3600)); err == nil || calls != 1 || waits != nil {
		t.Fatal(calls, err, waits)
	}
	cancelled := policy
	cancelled.Sleep = nil
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := cancelled.Do(ctx, "test", func() error { return limitedError(30) }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
