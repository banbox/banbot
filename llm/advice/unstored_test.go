package advice

import (
	"context"
	"errors"
	"testing"
	"time"
)

// failingStore refuses the first fail calls of Finish.
type failingStore struct {
	Store
	fail *int
}

func (s failingStore) Finish(ctx context.Context, r *Record, stamp func(*Record)) error {
	if *s.fail > 0 {
		*s.fail--
		return errors.New("disk full")
	}
	return s.Store.Finish(ctx, r, stamp)
}

func TestFailedFinalWriteIsRetriedAndNeverLeftPending(t *testing.T) {
	for _, tc := range []struct {
		fail   int
		status Status
		lost   int64
	}{{1, StatusOK, 0}, {2, StatusError, 1}} {
		c := newClock()
		fail := tc.fail
		s := failingStore{Store: openTestStore(t, ""), fail: &fail}
		e := testEngine(t, testOptions(s, c, replying(goodEntry)))
		rec, v := ask(e, c, entryPoint, time.Minute)
		if rec.Status != tc.status || (v == Verdict{}) != (tc.lost > 0) || e.StoreFailures() != tc.lost {
			t.Errorf("fail %d: %s %+v, %d lost", tc.fail, rec.Status, v, e.StoreFailures())
		}
		if got := stored(t, s, rec.ID); got.Status != tc.status || (got.Verdict == Verdict{}) != (tc.lost > 0) {
			t.Errorf("fail %d: stored %s %q %+v", tc.fail, got.Status, got.Error, got.Verdict)
		}
	}
	// a decision made without asking, whose record cannot be completed
	c := newClock()
	fail := 2
	s := failingStore{Store: openTestStore(t, ""), fail: &fail}
	e := testEngine(t, testOptions(s, c, replying(goodEntry)))
	prompt, _ := PromptFor(KindEntry)
	rec := e.Decline(bg, entryPoint, prompt, entrySnap, entryBounds, c.Now().Add(time.Minute), StatusAbandoned, "queue_full")
	if got := stored(t, s, rec.ID); got.Status != StatusAbandoned || e.StoreFailures() != 1 {
		t.Errorf("declined: stored %s, %d lost", got.Status, e.StoreFailures())
	}
}
