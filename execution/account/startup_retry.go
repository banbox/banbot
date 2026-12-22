package account

import (
	"context"
	"fmt"
	"time"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// RateLimitRetry bounds how long a start waits out a venue rate limit. A process that exits on the first 429 and
// is restarted at once only extends the limit, up to an IP ban.
type RateLimitRetry struct {
	Attempts int           // calls of the operation, the first included
	Backoff  time.Duration // wait after the first limited call, doubled after each further one
	MaxWait  time.Duration // sum of all waits
	// Sleep waits d or returns ctx's error; nil uses a timer.
	Sleep func(ctx context.Context, d time.Duration) error
}

// StartupRetry is the policy of venue reads and settings made while a runtime starts.
var StartupRetry = RateLimitRetry{Attempts: 6, Backoff: 5 * time.Second, MaxWait: 5 * time.Minute}

// Do runs op until it does not report a rate limit or temporary ban (banexg's errs.CodeRateLimit and
// errs.CodeTemporarilyBanned; op must keep the venue error reachable through errors.As). It waits at least the
// venue's Retry-After. Every other result is returned at once. When the attempts are used up, or the next wait
// would exceed MaxWait, the last error is returned wrapped.
func (r RateLimitRetry) Do(ctx context.Context, stage string, op func() error) error {
	sleep := r.Sleep
	if sleep == nil {
		sleep = sleepContext
	}
	backoff, waited := r.Backoff, time.Duration(0)
	for attempt := 1; ; attempt++ {
		err := op()
		pause := RateLimitPause(err)
		if pause == 0 {
			return err
		}
		pause = max(pause, backoff)
		if attempt >= r.Attempts || waited+pause > r.MaxWait {
			return fmt.Errorf("startup: %s: the venue still limits requests after %d attempts and %s of waiting (next wait %s, limit %s): restart later: %w",
				stage, attempt, waited, pause, r.MaxWait, err)
		}
		log.Warn("venue rate limit during startup; waiting before retrying", zap.String("stage", stage),
			zap.Int("attempt", attempt), zap.Duration("wait", pause), zap.Error(err))
		if serr := sleep(ctx, pause); serr != nil {
			return fmt.Errorf("startup: %s: stopped while waiting out a rate limit: %w", stage, serr)
		}
		waited += pause
		backoff *= 2
	}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
