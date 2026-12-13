package spider

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/pkg/banio"
	"github.com/banbox/banexg/errs"
)

type streamHarness struct {
	miner   *Miner
	spider  *LiveSpider
	out     chan int
	watched [][]string
	mu      sync.Mutex
	got     []int
	watchEr error
	st      *stream[int]
}

func newStreamHarness(t *testing.T) *streamHarness {
	t.Helper()
	spider := NewLiveSpider(&banio.ServerIO{Data: map[string]string{}, DataExp: map[string]int64{}}, nil, nil)
	h := &streamHarness{spider: spider, out: make(chan int, 8)}
	h.miner = &Miner{spider: spider, ExgName: "test", Market: "spot", retryWaits: btime.NewRetryWaits(0, []int64{50})}
	h.st = &stream[int]{
		m: h.miner, name: "watchX", subject: "x", label: "X", subs: NewPairSubs(),
		watch: func(pairs []string) (<-chan int, *errs.Error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.watched = append(h.watched, append([]string(nil), pairs...))
			if h.watchEr != nil {
				return nil, errs.New(core.ErrRunTime, h.watchEr)
			}
			return h.out, nil
		},
		publish: func(batch []int) {
			h.mu.Lock()
			h.got = append(h.got, batch...)
			h.mu.Unlock()
		},
	}
	t.Cleanup(func() { spider.Stop(); spider.Join() })
	return h
}

func (h *streamHarness) watchCalls() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([][]string(nil), h.watched...)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestStreamStartSubscribesOnceAndPublishesBatches(t *testing.T) {
	h := newStreamHarness(t)
	h.st.start([]string{"A"})
	if h.st.subs.status() != 2 || len(h.watchCalls()) != 1 {
		t.Fatalf("status=%d watch=%v, want subscribed once", h.st.subs.status(), h.watchCalls())
	}
	// the same pair again is not watched again; a new pair is watched alone and shares the worker
	h.st.start([]string{"A"})
	h.st.start([]string{"B"})
	calls := h.watchCalls()
	if len(calls) != 2 || len(calls[1]) != 1 || calls[1][0] != "B" {
		t.Fatalf("watch calls = %v, want [A] then only the new pair [B]", calls)
	}
	h.out <- 1
	h.out <- 2
	waitFor(t, "published batch", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.got) == 2
	})
}

func TestStreamWorkerExitResetsStatusAndSchedulesRetry(t *testing.T) {
	h := newStreamHarness(t)
	h.st.start([]string{"A"})
	close(h.out)
	waitFor(t, "worker exit", func() bool { return h.st.subs.status() == 0 })
	next := h.miner.retryWaits.NextRetry("watchX")
	if next == 0 {
		t.Fatal("worker exit did not schedule a retry")
	}
	// recovery waits for the back-off, then resubscribes every known pair
	h.st.recover("test:spot", next-1)
	if len(h.watchCalls()) != 1 {
		t.Fatalf("recovered before the back-off elapsed: %v", h.watchCalls())
	}
	h.out = make(chan int, 1)
	h.st.recover("test:spot", next+1)
	calls := h.watchCalls()
	if len(calls) != 2 || len(calls[1]) != 1 || calls[1][0] != "A" || h.st.subs.status() != 2 {
		t.Fatalf("watch calls = %v status=%d, want the known pair resubscribed", calls, h.st.subs.status())
	}
}

func TestStreamWatchFailureKeepsPairsForRetry(t *testing.T) {
	h := newStreamHarness(t)
	h.watchEr = errors.New("boom")
	h.st.start([]string{"A"})
	if h.st.subs.status() != 0 || h.miner.retryWaits.NextRetry("watchX") == 0 || h.st.subs.Len() != 1 {
		t.Fatalf("status=%d next=%d pairs=%d, want idle with a retry scheduled and the pair kept",
			h.st.subs.status(), h.miner.retryWaits.NextRetry("watchX"), h.st.subs.Len())
	}
	h.watchEr = nil
	h.st.start(nil)
	if h.st.subs.status() != 2 {
		t.Fatalf("retry did not resubscribe the pair: status=%d", h.st.subs.status())
	}
}

func TestStreamEnabledGateSkipsWatch(t *testing.T) {
	h := newStreamHarness(t)
	var open atomic.Bool
	h.st.enabled = open.Load
	h.st.start([]string{"A"})
	if len(h.watchCalls()) != 0 || h.st.subs.Len() != 0 {
		t.Fatalf("a disabled stream subscribed: %v", h.watchCalls())
	}
	open.Store(true)
	h.st.start([]string{"A"})
	if len(h.watchCalls()) != 1 {
		t.Fatalf("an enabled stream did not subscribe: %v", h.watchCalls())
	}
}

func TestGapMonitorSeedsOnceAndSamplesAtMostEverySecond(t *testing.T) {
	g := newGapMonitor()
	g.seed([]string{"A"}, 1000)
	g.seed([]string{"A", "B"}, 5000)
	if v, _ := g.last("A"); v != 1000 {
		t.Fatalf("seed overwrote the clock of a known pair: %d", v)
	}
	if v, ok := g.last("B"); !ok || v != 5000 {
		t.Fatalf("new pair not seeded: %d %v", v, ok)
	}
	g.observe("A", 1000, 2000) // more than 900ms after the last push: recorded
	if v, _ := g.last("A"); v != 2000 {
		t.Fatalf("last = %d, want 2000", v)
	}
	g.observe("A", 2000, 2500) // 500ms later: not recorded
	if v, _ := g.last("A"); v != 2000 {
		t.Fatalf("a push within 900ms moved the clock: %d", v)
	}
	g.restart()
	if v, _ := g.last("A"); v != 2000 {
		t.Fatalf("restart dropped the last push times: %d", v)
	}
}
