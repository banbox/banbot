package download

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// script answers a poll function from a fixed sequence (the last answer repeats) and counts the calls.
type script struct {
	answers []bool
	err     error
	calls   int
}

func (s *script) next() (bool, error) {
	i := s.calls
	s.calls++
	if s.err != nil {
		return false, s.err
	}
	if i >= len(s.answers) {
		i = len(s.answers) - 1
	}
	return s.answers[i], nil
}

func peerCase(covered, active *script, ownerErr *errs.Error, ownerCalls *int, grace time.Duration) peerWait {
	return peerWait{
		poll: time.Millisecond, grace: grace, covered: covered.next, active: active.next,
		ownerExit: func(context.Context) *errs.Error {
			*ownerCalls++
			return ownerErr
		},
	}
}

func TestAwaitPeerPollsUntilTheRangeIsCovered(t *testing.T) {
	covered := &script{answers: []bool{false, false, true}}
	active := &script{answers: []bool{true}}
	owner := 0
	out, err := awaitPeer(context.Background(), peerCase(covered, active, nil, &owner, time.Hour), 7, "1m", 0)
	if err != nil || out != peerCovered {
		t.Fatalf("outcome=%v err=%v", out, err)
	}
	if covered.calls != 3 || owner != 0 {
		t.Fatalf("covered polls=%d owner checks=%d, want 3 and 0", covered.calls, owner)
	}
}

func TestAwaitPeerOwnerExit(t *testing.T) {
	gone := func() (*script, *script) { return &script{answers: []bool{false}}, &script{answers: []bool{false}} }
	t.Run("restarts the download while retries remain", func(t *testing.T) {
		c, a := gone()
		owner := 0
		out, err := awaitPeer(context.Background(), peerCase(c, a, nil, &owner, 0), 7, "1m", storage.KlineInsertMaxRetry-1)
		if err != nil || out != peerRetry || owner != 1 {
			t.Fatalf("outcome=%v err=%v owner checks=%d", out, err, owner)
		}
	})
	t.Run("fails after the last retry", func(t *testing.T) {
		c, a := gone()
		owner := 0
		_, err := awaitPeer(context.Background(), peerCase(c, a, nil, &owner, 0), 7, "1m", storage.KlineInsertMaxRetry)
		if err == nil || err.Code != core.ErrRunTime {
			t.Fatalf("err=%v, want a run-time failure", err)
		}
	})
	t.Run("the owner's own failure wins", func(t *testing.T) {
		c, a := gone()
		owner := 0
		ownerErr := errs.NewMsg(core.ErrDbReadFail, "owner crashed")
		_, err := awaitPeer(context.Background(), peerCase(c, a, ownerErr, &owner, 0), 7, "1m", 0)
		if err != ownerErr {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("a vanished lock is tolerated for the grace period", func(t *testing.T) {
		c, a := gone()
		owner := 0
		start := time.Now()
		out, err := awaitPeer(context.Background(), peerCase(c, a, nil, &owner, 20*time.Millisecond), 7, "1m", 0)
		if err != nil || out != peerRetry || time.Since(start) < 20*time.Millisecond {
			t.Fatalf("outcome=%v err=%v after %v", out, err, time.Since(start))
		}
	})
}

// A timeout leaves the owner's pending-insert marker alone: the owner is not judged (ownerExit is never
// consulted), and the error is a typed not-visible timeout so callers keep the recovery state.
func TestAwaitPeerTimeoutKeepsTheMarker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	covered, active := &script{answers: []bool{false}}, &script{answers: []bool{true}}
	owner := 0
	out, err := awaitPeer(ctx, peerCase(covered, active, nil, &owner, time.Hour), 7, "1m", 0)
	if err == nil || out != peerCovered {
		t.Fatalf("outcome=%v err=%v, want a timeout error", out, err)
	}
	if err.Code != core.ErrTimeout || !storage.IsNotVisible(err) {
		t.Fatalf("code=%d notVisible=%v, want ErrTimeout and orm.ErrNotVisible", err.Code, storage.IsNotVisible(err))
	}
	if !errors.Is(err, orm.ErrNotVisible) || owner != 0 {
		t.Fatalf("owner judged on timeout: checks=%d", owner)
	}
	if covered.calls < 2 {
		t.Fatalf("polled %d times before the timeout", covered.calls)
	}
}

func TestAwaitPeerReadFailure(t *testing.T) {
	boom := errors.New("read boom")
	covered, active := &script{err: boom}, &script{answers: []bool{true}}
	owner := 0
	_, err := awaitPeer(context.Background(), peerCase(covered, active, nil, &owner, 0), 7, "1m", 0)
	if err == nil || err.Code != core.ErrDbReadFail || !errors.Is(err, boom) || owner != 0 {
		t.Fatalf("err=%v owner=%d", err, owner)
	}
}
