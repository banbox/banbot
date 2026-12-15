package download

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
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

// takeScript answers the take-over of an exited owner's marker from a fixed sequence (the last answer repeats).
type takeScript struct {
	outcomes []series.OrphanOutcome
	err      *errs.Error
	calls    int
}

func (s *takeScript) take(context.Context) (series.OrphanOutcome, *errs.Error) {
	i := min(s.calls, len(s.outcomes)-1)
	s.calls++
	return s.outcomes[i], s.err
}

func peerCase(covered, active *script, take *takeScript, grace time.Duration) peerWait {
	return peerWait{poll: time.Millisecond, grace: grace, covered: covered.next, active: active.next, takeOver: take.take}
}

func recovered() *takeScript {
	return &takeScript{outcomes: []series.OrphanOutcome{series.OrphanRecovered}}
}

func TestAwaitPeerPollsUntilTheRangeIsCovered(t *testing.T) {
	covered := &script{answers: []bool{false, false, true}}
	active := &script{answers: []bool{true}}
	take := recovered()
	out, err := awaitPeer(context.Background(), peerCase(covered, active, take, time.Hour), 7, "1m", 0)
	if err != nil || out != peerCovered {
		t.Fatalf("outcome=%v err=%v", out, err)
	}
	if covered.calls != 3 || take.calls != 0 {
		t.Fatalf("covered polls=%d take-overs=%d, want 3 and 0", covered.calls, take.calls)
	}
}

func TestAwaitPeerOwnerExit(t *testing.T) {
	gone := func() (*script, *script) { return &script{answers: []bool{false}}, &script{answers: []bool{false}} }
	t.Run("recovers the marker and restarts the download while retries remain", func(t *testing.T) {
		c, a := gone()
		take := recovered()
		out, err := awaitPeer(context.Background(), peerCase(c, a, take, 0), 7, "1m", storage.KlineInsertMaxRetry-1)
		if err != nil || out != peerRetry || take.calls != 1 {
			t.Fatalf("outcome=%v err=%v take-overs=%d", out, err, take.calls)
		}
	})
	t.Run("fails after the last retry", func(t *testing.T) {
		c, a := gone()
		_, err := awaitPeer(context.Background(), peerCase(c, a, recovered(), 0), 7, "1m", storage.KlineInsertMaxRetry)
		if err == nil || err.Code != core.ErrRunTime {
			t.Fatalf("err=%v, want a run-time failure", err)
		}
	})
	t.Run("a failed recovery wins", func(t *testing.T) {
		c, a := gone()
		takeErr := errs.NewMsg(core.ErrDbReadFail, "recovery failed")
		take := &takeScript{outcomes: []series.OrphanOutcome{series.OrphanNone}, err: takeErr}
		_, err := awaitPeer(context.Background(), peerCase(c, a, take, 0), 7, "1m", 0)
		if err != takeErr {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("rows not yet visible keep the marker and report a retryable timeout", func(t *testing.T) {
		c, a := gone()
		take := &takeScript{outcomes: []series.OrphanOutcome{series.OrphanKept}}
		out, err := awaitPeer(context.Background(), peerCase(c, a, take, 0), 7, "1m", 0)
		if err == nil || out != peerCovered || err.Code != core.ErrTimeout || !storage.IsNotVisible(err) {
			t.Fatalf("outcome=%v err=%v, want a not-visible timeout", out, err)
		}
	})
	t.Run("another recoverer holds the ownership: keep waiting until it is done", func(t *testing.T) {
		c, a := &script{answers: []bool{false, false, true}}, &script{answers: []bool{false}}
		take := &takeScript{outcomes: []series.OrphanOutcome{series.OrphanBusy, series.OrphanBusy, series.OrphanBusy}}
		out, err := awaitPeer(context.Background(), peerCase(c, a, take, 0), 7, "1m", 0)
		if err != nil || out != peerCovered || take.calls != 2 {
			t.Fatalf("outcome=%v err=%v take-overs=%d", out, err, take.calls)
		}
	})
	t.Run("a vanished lock is tolerated for the grace period", func(t *testing.T) {
		c, a := gone()
		start := time.Now()
		out, err := awaitPeer(context.Background(), peerCase(c, a, recovered(), 20*time.Millisecond), 7, "1m", 0)
		if err != nil || out != peerRetry || time.Since(start) < 20*time.Millisecond {
			t.Fatalf("outcome=%v err=%v after %v", out, err, time.Since(start))
		}
	})
}

// A timeout leaves the owner's pending-insert marker alone: the owner is not judged (no take-over is
// attempted), and the error is a typed not-visible timeout so callers keep the recovery state.
func TestAwaitPeerTimeoutKeepsTheMarker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	covered, active := &script{answers: []bool{false}}, &script{answers: []bool{true}}
	take := recovered()
	out, err := awaitPeer(ctx, peerCase(covered, active, take, time.Hour), 7, "1m", 0)
	if err == nil || out != peerCovered {
		t.Fatalf("outcome=%v err=%v, want a timeout error", out, err)
	}
	if err.Code != core.ErrTimeout || !storage.IsNotVisible(err) {
		t.Fatalf("code=%d notVisible=%v, want ErrTimeout and orm.ErrNotVisible", err.Code, storage.IsNotVisible(err))
	}
	if !errors.Is(err, orm.ErrNotVisible) || take.calls != 0 {
		t.Fatalf("owner judged on timeout: take-overs=%d", take.calls)
	}
	if covered.calls < 2 {
		t.Fatalf("polled %d times before the timeout", covered.calls)
	}
}

func TestAwaitPeerReadFailure(t *testing.T) {
	boom := errors.New("read boom")
	covered, active := &script{err: boom}, &script{answers: []bool{true}}
	take := recovered()
	_, err := awaitPeer(context.Background(), peerCase(covered, active, take, 0), 7, "1m", 0)
	if err == nil || err.Code != core.ErrDbReadFail || !errors.Is(err, boom) || take.calls != 0 {
		t.Fatalf("err=%v take-overs=%d", err, take.calls)
	}
}
