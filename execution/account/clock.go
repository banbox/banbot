package account

import (
	"context"
	"time"
)

// Clock is the time source of the work the account owner does on its own initiative: the private report worker's
// cadence and freeze stamps, the venue-outage tracking, the order halt reset stamp and the order-rate guard.
// It is injected through ExecutionTiming.Clock so a simulated run reads simulated time; a nil Clock is the wall
// clock, the production default. Real-time deadlines (context timeouts, tickers, RPC timeouts) are not clock
// reads and stay on the runtime's own timers.
type Clock func() time.Time

// WallClock is the production time source: the only place the account owner reads the process clock by default.
func WallClock() time.Time { return time.Now() }

// Now is the current time of the clock; a nil Clock reads the wall clock.
func (c Clock) Now() time.Time {
	if c == nil {
		return WallClock()
	}
	return c()
}

// NowMS is Now in Unix milliseconds.
func (c Clock) NowMS() int64 { return c.Now().UnixMilli() }

// operationDeadline is the wall-clock deadline of an operation bounded by timeout and by the caller's own
// deadline. Context deadlines are wall time by definition, so this is deliberately not the injected Clock.
func operationDeadline(timeout time.Duration, caller context.Context) time.Time {
	deadline := time.Now().Add(timeout)
	if caller != nil {
		if callerDeadline, ok := caller.Deadline(); ok && callerDeadline.Before(deadline) {
			deadline = callerDeadline
		}
	}
	return deadline
}
