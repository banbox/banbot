package base

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	dataspider "github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/wshub"
)

func testSeriesMsg(sid int32, ts int64) *dataspider.SeriesMsg {
	return &dataspider.SeriesMsg{NotifySeries: dataspider.NotifySeries{TFSecs: 60, Interval: 5, Rows: []*orm.DataSeries{
		{Sid: sid, TimeMS: ts, Values: map[string]any{"open": 1.5, "custom": "x"}},
	}}}
}

type sinkConn struct{ write func([]byte) error }

func (s sinkConn) WriteText(raw []byte, _ time.Duration) error { return s.write(raw) }
func (s sinkConn) Close()                                      {}

func addTestClient(h *WsHub, sink func([]byte) error, sids ...int32) *wshub.Client[int32] {
	c, ok := h.hub.Admit(sinkConn{sink})
	if !ok {
		panic("hub closed")
	}
	h.hub.Subscribe(c, sids...)
	return c
}

func TestWsHubFrameKeepsCustomFields(t *testing.T) {
	h := NewWsHub(nil)
	got := make(chan []byte, 1)
	addTestClient(h, func(raw []byte) error { got <- append([]byte(nil), raw...); return nil }, 7)
	h.Publish(testSeriesMsg(7, 1000))
	select {
	case raw := <-got:
		var frame struct {
			Topic string `json:"topic"`
			Data  struct {
				Series []map[string]any `json:"series"`
				Secs   int              `json:"secs"`
				Upd    int              `json:"upd"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &frame); err != nil {
			t.Fatalf("frame %s: %v", raw, err)
		}
		if frame.Topic != "series" || frame.Data.Secs != 60 || frame.Data.Upd != 5 || len(frame.Data.Series) != 1 {
			t.Fatalf("frame = %s", raw)
		}
		if frame.Data.Series[0]["custom"] != "x" && frame.Data.Series[0]["Values"] == nil && frame.Data.Series[0]["values"] == nil {
			t.Fatalf("custom field lost: %s", raw)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no frame delivered")
	}
	h.Close()
	h.Join()
}

// A series client whose writer is stuck must neither block Publish nor starve healthy clients.
func TestWsHubSlowClientDoesNotAffectOthers(t *testing.T) {
	h := NewWsHub(nil)
	release := make(chan struct{})
	addTestClient(h, func([]byte) error { <-release; return nil }, 1)
	var mu sync.Mutex
	var seen []int64
	addTestClient(h, func(raw []byte) error {
		var f struct {
			Data struct {
				Series []struct {
					TimeMS int64 `json:"TimeMS"`
				} `json:"series"`
			} `json:"data"`
		}
		_ = json.Unmarshal(raw, &f)
		if len(f.Data.Series) == 0 {
			return nil
		}
		mu.Lock()
		seen = append(seen, f.Data.Series[0].TimeMS)
		mu.Unlock()
		return nil
	}, 1)
	const total = 64 * 4
	start := time.Now()
	for i := 0; i < total; i++ {
		h.Publish(testSeriesMsg(1, int64(i)))
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Publish blocked on a slow client: %v", d)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		n, last := len(seen), int64(-1)
		if n > 0 {
			last = seen[n-1]
		}
		mu.Unlock()
		if last == int64(total-1) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("healthy client did not reach the latest frame: got %d frames, last=%d", n, last)
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(release)
	h.Close()
	h.Join()
}

// An instrument streamed by two account runtimes is pushed once: the first source to publish it owns it.
func TestWsHubPublishFromStreamsEachInstrumentFromOneSource(t *testing.T) {
	h := NewWsHub(nil)
	var mu sync.Mutex
	var got []int64
	addTestClient(h, func(raw []byte) error {
		var f struct {
			Data struct {
				Series []struct {
					TimeMS int64 `json:"TimeMS"`
				} `json:"series"`
			} `json:"data"`
		}
		_ = json.Unmarshal(raw, &f)
		mu.Lock()
		got = append(got, f.Data.Series[0].TimeMS)
		mu.Unlock()
		return nil
	}, 5, 6)
	h.PublishFrom("alpha", testSeriesMsg(5, 1))
	h.PublishFrom("beta", testSeriesMsg(5, 2)) // the same instrument from another account: dropped
	h.PublishFrom("beta", testSeriesMsg(6, 3)) // an instrument only beta streams
	h.PublishFrom("alpha", testSeriesMsg(5, 4))
	h.PublishFrom("alpha", nil)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= 3 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // a wrongly delivered duplicate would arrive by now
	h.Close()
	h.Join()
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 3 || got[0] != 1 || got[1] != 3 || got[2] != 4 {
		t.Fatalf("delivered %v, want [1 3 4]", got)
	}
}
