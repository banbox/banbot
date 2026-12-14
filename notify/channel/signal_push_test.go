package channel

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for i := 0; i < 300; i++ {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met")
}

func TestSignalPusherDeliversInOrderAndRetries(t *testing.T) {
	var mu sync.Mutex
	var got []string
	var down atomic.Bool
	down.Store(true)
	p := newSignalPusher(func(m *SignalOrderMsg) error {
		if down.Load() {
			return errors.New("down")
		}
		mu.Lock()
		got = append(got, m.LocalID)
		mu.Unlock()
		return nil
	}, 8, nil, 5*time.Millisecond, 10*time.Millisecond)
	defer p.Stop()
	p.Enqueue(&SignalOrderMsg{LocalID: "a"})
	p.Enqueue(&SignalOrderMsg{LocalID: "b"})
	time.Sleep(50 * time.Millisecond)
	if p.Pending() != 2 {
		t.Fatalf("pending %d while down", p.Pending())
	}
	down.Store(false)
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 2 })
	if got[0] != "a" || got[1] != "b" {
		t.Fatalf("order %v", got)
	}
}

func TestSignalPusherBoundedAndCoalesces(t *testing.T) {
	block := make(chan struct{})
	p := NewSignalPusher(func(m *SignalOrderMsg) error { <-block; return nil }, 3, nil)
	defer func() { close(block); p.Stop() }()
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		p.Enqueue(&SignalOrderMsg{LocalID: id})
	}
	// the worker holds one message in flight, the queue itself never exceeds 3
	if n := p.Pending(); n > 3 {
		t.Fatalf("queue not bounded: %d", n)
	}
	p.Enqueue(&SignalOrderMsg{LocalID: "e", Filled: 5})
	p.mu.Lock()
	defer p.mu.Unlock()
	last := p.queue[len(p.queue)-1]
	if last.LocalID != "e" || last.Filled != 5 || len(p.queue) > 3 {
		t.Fatalf("coalesce failed: %+v len=%d", last, len(p.queue))
	}
}

func TestSignalPusherReplayResendsRecent(t *testing.T) {
	var mu sync.Mutex
	var got []string
	p := NewSignalPusher(func(m *SignalOrderMsg) error {
		mu.Lock()
		got = append(got, m.LocalID)
		mu.Unlock()
		return nil
	}, 8, nil)
	defer p.Stop()
	p.Enqueue(&SignalOrderMsg{LocalID: "a"})
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 1 })
	p.Replay()
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 2 })
	if got[1] != "a" {
		t.Fatalf("%v", got)
	}
}

func TestSignalPusherEnqueueNeverBlocksAfterStop(t *testing.T) {
	p := NewSignalPusher(func(*SignalOrderMsg) error { return nil }, 2, nil)
	p.Stop()
	if p.Enqueue(&SignalOrderMsg{LocalID: "x"}) {
		t.Fatal("enqueue after stop")
	}
	var nilP *SignalPusher
	if nilP.Enqueue(&SignalOrderMsg{}) {
		t.Fatal("nil pusher")
	}
}

func TestSignalOrderMsgMarginModeJSON(t *testing.T) {
	b, err := json.Marshal(&SignalOrderMsg{MarginMode: "isolated"})
	if err != nil || !strings.Contains(string(b), `"margin_mode":"isolated"`) {
		t.Fatalf("%s %v", b, err)
	}
	var got SignalOrderMsg
	if err := json.Unmarshal([]byte(`{"local_id":"a"}`), &got); err != nil || got.MarginMode != "" {
		t.Fatalf("%+v %v", got, err)
	}
}
