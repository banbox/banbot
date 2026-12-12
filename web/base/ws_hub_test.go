package base

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
)

func testSeriesMsg(sid int32, ts int64) *data.SeriesMsg {
	return &data.SeriesMsg{NotifySeries: data.NotifySeries{TFSecs: 60, Interval: 5, Rows: []*orm.DataSeries{
		{Sid: sid, TimeMS: ts, Values: map[string]any{"open": 1.5, "custom": "x"}},
	}}}
}

func addTestClient(h *WsHub, sink func([]byte) error, keys ...string) *WsClient {
	c := newWsClient(h, nil)
	c.sink = sink
	if !h.admit(c) {
		panic("hub closed")
	}
	h.setSubscription(c, true, keys...)
	return c
}

func TestWsHubFrameKeepsCustomFields(t *testing.T) {
	h := NewWsHub(nil)
	got := make(chan []byte, 1)
	addTestClient(h, func(raw []byte) error { got <- append([]byte(nil), raw...); return nil }, sidKey(7))
	h.Publish(testSeriesMsg(7, 1000))
	select {
	case raw := <-got:
		var frame struct {
			A      string           `json:"a"`
			Series []map[string]any `json:"series"`
			Secs   int              `json:"secs"`
			Upd    int              `json:"upd"`
		}
		if err := json.Unmarshal(raw, &frame); err != nil {
			t.Fatalf("frame %s: %v", raw, err)
		}
		if frame.A != "subscribe" || frame.Secs != 60 || frame.Upd != 5 || len(frame.Series) != 1 {
			t.Fatalf("frame = %s", raw)
		}
		if frame.Series[0]["custom"] != "x" && frame.Series[0]["Values"] == nil && frame.Series[0]["values"] == nil {
			t.Fatalf("custom field lost: %s", raw)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no frame delivered")
	}
	h.Close()
	h.Join()
}

// A client whose writer is stuck must neither block Publish nor starve healthy clients.
func TestWsHubSlowClientDoesNotAffectOthers(t *testing.T) {
	h := NewWsHub(nil)
	release := make(chan struct{})
	slow := addTestClient(h, func([]byte) error { <-release; return nil }, sidKey(1))
	var mu sync.Mutex
	var seen []int64
	addTestClient(h, func(raw []byte) error {
		var f struct {
			Series []struct {
				TimeMS int64 `json:"TimeMS"`
			} `json:"series"`
		}
		_ = json.Unmarshal(raw, &f)
		if len(f.Series) == 0 {
			return nil
		}
		mu.Lock()
		seen = append(seen, f.Series[0].TimeMS)
		mu.Unlock()
		return nil
	}, sidKey(1))
	const total = wsClientQueue * 4
	start := time.Now()
	for i := 0; i < total; i++ {
		h.Publish(testSeriesMsg(1, int64(i)))
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Publish blocked on a slow client: %v", d)
	}
	// The healthy client has its own bounded queue, so a burst may drop its
	// oldest frames; it must still drain to the latest frame and not starve.
	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		n, last := len(seen), int64(-1)
		if n > 0 {
			last = seen[n-1]
		}
		mu.Unlock()
		if last == int64(total-1) {
			if n < wsClientQueue {
				t.Fatalf("healthy client starved: got %d frames", n)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("healthy client did not reach the latest frame: got %d frames, last=%d", n, last)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(slow.queue) > wsClientQueue {
		t.Fatalf("queue exceeded bound: %d", len(slow.queue))
	}
	close(release)
	h.Close()
	h.Join()
}

func TestWsClientOfferDropsOldestAndDisconnectsAfterTimeout(t *testing.T) {
	c := newWsClient(NewWsHub(nil), nil)
	now := time.Now()
	for i := 0; i < wsClientQueue; i++ {
		if !c.offer([]byte{byte(i)}, now) {
			t.Fatal("healthy queue must accept")
		}
	}
	if !c.offer([]byte{200}, now) || len(c.queue) != wsClientQueue {
		t.Fatalf("overflow must drop the oldest and keep going: len=%d", len(c.queue))
	}
	if first := <-c.queue; first[0] != 1 {
		t.Fatalf("oldest frame must be dropped, head = %d", first[0])
	}
	for len(c.queue) < wsClientQueue {
		c.queue <- []byte{0}
	}
	if c.offer([]byte{202}, now.Add(wsSlowDisconnect+time.Second)) {
		t.Fatal("a client overflowing past the timeout must be reported slow")
	}
	// A drained queue resets the overflow clock.
	for len(c.queue) > 0 {
		<-c.queue
	}
	if !c.offer([]byte{1}, now.Add(time.Hour)) || c.overflowAt.Load() != 0 {
		t.Fatal("healthy offer must reset the overflow clock")
	}
}

func TestWsHubSlowClientIsDisconnectedAndPublishRaces(t *testing.T) {
	h := NewWsHub(nil)
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	c := addTestClient(h, func([]byte) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return nil
	}, sidKey(3))
	h.Publish(testSeriesMsg(3, 0))
	<-started // the writer now holds one frame and is stuck
	for len(c.queue) < wsClientQueue {
		c.queue <- []byte{0}
	}
	c.overflowAt.Store(time.Now().Add(-time.Minute).UnixNano())
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				h.Publish(testSeriesMsg(3, int64(i)))
			}
		}()
	}
	wg.Wait()
	deadline := time.Now().Add(2 * time.Second)
	for !c.closed.Load() {
		if time.Now().After(deadline) {
			t.Fatal("slow client was not disconnected")
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.mu.RLock()
	_, still := h.clients[c]
	h.mu.RUnlock()
	if still {
		t.Fatal("disconnected client must leave the hub")
	}
	close(release)
	h.Close()
	h.Join()
	h.Publish(testSeriesMsg(3, 1)) // after Close: no panic, no delivery
}
