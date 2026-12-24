package botlease

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type fakeClock struct {
	wall time.Time
	mono time.Duration
}

func (c *fakeClock) Wall() time.Time     { return c.wall }
func (c *fakeClock) Mono() time.Duration { return c.mono }
func (c *fakeClock) pass(d time.Duration) {
	c.wall = c.wall.Add(d)
	c.mono += d
}

func writeLease(t *testing.T, path string, epoch int64, expires time.Time) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, fmt.Appendf(nil, `{"epoch":%d,"expires_at_ms":%d}`, epoch, expires.UnixMilli()), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

func testGuard(t *testing.T) (*Guard, *fakeClock, string) {
	path := filepath.Join(t.TempDir(), "lease.json")
	clock := &fakeClock{wall: time.UnixMilli(1_800_000_000_000)}
	return New(path, 3, clock), clock, path
}

func want(t *testing.T, g *Guard, state State, reason string) {
	t.Helper()
	if got := g.Check(); got.State != state || got.Reason != reason {
		t.Fatalf("status = %+v, want state %d reason %q", got, state, reason)
	}
}

func TestNilGuardAllows(t *testing.T) {
	var g *Guard
	if !g.EntriesAllowed() || g.Superseded() {
		t.Fatal("without a lease everything is allowed")
	}
}

func TestExpiryMissingUnreadableAndRenewal(t *testing.T) {
	g, clock, path := testGuard(t)
	want(t, g, Expired, "missing")
	clock.pass(maxAge)
	writeLease(t, path, 3, clock.wall.Add(time.Minute))
	want(t, g, Valid, "")
	clock.pass(time.Minute + Skew - time.Millisecond)
	want(t, g, Valid, "")
	clock.pass(time.Millisecond)
	want(t, g, Expired, "expired")
	writeLease(t, path, 3, clock.wall.Add(time.Minute))
	clock.pass(maxAge)
	want(t, g, Valid, "")
	for _, body := range []string{"", "{", `{"epoch":3}`, `{"expires_at_ms":5}`} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		clock.pass(maxAge)
		want(t, g, Expired, "unreadable")
	}
}

func TestReadIsCachedForOneSecond(t *testing.T) {
	g, clock, path := testGuard(t)
	writeLease(t, path, 3, clock.wall.Add(time.Minute))
	want(t, g, Valid, "")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	clock.pass(maxAge - time.Millisecond)
	want(t, g, Valid, "")
	clock.pass(time.Millisecond)
	want(t, g, Expired, "missing")
}

func TestWallClockJumps(t *testing.T) {
	g, clock, path := testGuard(t)
	writeLease(t, path, 3, clock.wall.Add(time.Minute))
	want(t, g, Valid, "")
	// set back one hour: the unchanged lease still ends one minute after it was read
	clock.wall = clock.wall.Add(-time.Hour)
	clock.mono += time.Minute + Skew
	want(t, g, Expired, "expired")
	// a suspended host: the monotonic clock stood still while the wall clock moved
	g, clock, path = testGuard(t)
	writeLease(t, path, 3, clock.wall.Add(time.Minute))
	want(t, g, Valid, "")
	clock.wall = clock.wall.Add(time.Hour)
	want(t, g, Expired, "expired")
	// a lease far in the future is trusted only for maxRemaining from one read
	g, clock, path = testGuard(t)
	writeLease(t, path, 3, clock.wall.Add(24*time.Hour))
	want(t, g, Valid, "")
	clock.pass(maxRemaining + Skew)
	want(t, g, Expired, "expired")
}

func TestSupersededIsFinal(t *testing.T) {
	g, clock, path := testGuard(t)
	writeLease(t, path, 3, clock.wall.Add(time.Minute))
	want(t, g, Valid, "")
	writeLease(t, path, 4, clock.wall.Add(time.Minute))
	clock.pass(maxAge)
	want(t, g, Superseded, "superseded")
	writeLease(t, path, 3, clock.wall.Add(time.Minute))
	clock.pass(maxAge)
	want(t, g, Superseded, "superseded")
	called := false
	g.Watch(context.Background(), time.Millisecond, func() { called = true })
	if !called {
		t.Fatal("watch must report a superseded process")
	}
}

// An expired lease of another placement is still another placement.
func TestOtherEpochOutranksExpiry(t *testing.T) {
	g, clock, path := testGuard(t)
	writeLease(t, path, 2, clock.wall.Add(-time.Hour))
	want(t, g, Superseded, "superseded")
}

func TestAtomicReplaceWhileReading(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lease.json")
	writeLease(t, path, 3, time.Now().Add(time.Minute))
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for n := 0; ctx.Err() == nil; n++ {
			writeLease(t, path, 3, time.Now().Add(time.Minute+time.Duration(n)*time.Millisecond))
		}
	}()
	g := New(path, 3, &fakeClock{wall: time.Now()})
	for ctx.Err() == nil {
		g.read = false // force a read each time
		if got := g.Check(); got.State != Valid {
			t.Fatalf("a replaced lease read as %+v", got)
		}
	}
	<-done
}
