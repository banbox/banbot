package wshub

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeConn struct {
	write  func([]byte) error
	closed atomic.Bool
}

func (f *fakeConn) WriteText(raw []byte, _ time.Duration) error { return f.write(raw) }
func (f *fakeConn) Close()                                      { f.closed.Store(true) }

func newClient(t *testing.T, h *Hub[string], write func([]byte) error, keys ...string) (*Client[string], *fakeConn) {
	t.Helper()
	conn := &fakeConn{write: write}
	c, ok := h.Admit(conn)
	if !ok {
		t.Fatal("hub closed")
	}
	h.Subscribe(c, keys...)
	return c, conn
}

func TestPublishReachesOnlySubscribers(t *testing.T) {
	h := New[string](Options{})
	got := make(chan string, 4)
	newClient(t, h, func(raw []byte) error { got <- string(raw); return nil }, "a")
	other := make(chan string, 4)
	_, _ = newClient(t, h, func(raw []byte) error { other <- string(raw); return nil }, "b")
	h.Publish("a", []byte("one"))
	select {
	case v := <-got:
		if v != "one" {
			t.Fatalf("got %q", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no frame")
	}
	select {
	case v := <-other:
		t.Fatalf("unsubscribed client received %q", v)
	case <-time.After(50 * time.Millisecond):
	}
	if !h.Subscribed("a") || h.Subscribed("zzz") {
		t.Fatal("Subscribed disagrees with the subscriptions")
	}
	h.Close()
	h.Join()
	h.Publish("a", []byte("late")) // after Close: no panic, no delivery
}

func TestUnsubscribeAndCloseRemoveSubscriptions(t *testing.T) {
	h := New[string](Options{})
	c, conn := newClient(t, h, func([]byte) error { return nil }, "a", "b")
	h.Unsubscribe(c, "a")
	if h.Subscribed("a") || !h.Subscribed("b") {
		t.Fatal("unsubscribe must drop only the named key")
	}
	c.Close()
	c.Close() // idempotent
	if h.Subscribed("b") || h.Clients() != 0 || !conn.closed.Load() || !c.Closed() {
		t.Fatal("closing a client must drop its subscriptions and close the socket")
	}
	h.Subscribe(c, "late")
	if h.Subscribed("late") {
		t.Fatal("a closed client must not subscribe")
	}
	h.Close()
	h.Join()
}

func TestClosedHubRefusesClients(t *testing.T) {
	h := New[string](Options{})
	h.Close()
	if _, ok := h.Admit(&fakeConn{write: func([]byte) error { return nil }}); ok {
		t.Fatal("closed hub admitted a client")
	}
	conn := &fakeConn{}
	h.Serve(conn, func(*Client[string]) { t.Fatal("handler must not run") })
	if !conn.closed.Load() {
		t.Fatal("refused socket must be closed")
	}
	h.Join()
}

func TestHubsAreIndependent(t *testing.T) {
	a, b := New[string](Options{}), New[string](Options{})
	ca, _ := newClient(t, a, func([]byte) error { return nil }, "shared")
	_, _ = newClient(t, b, func([]byte) error { return nil }, "shared")
	ca.Close()
	if a.Subscribed("shared") || !b.Subscribed("shared") {
		t.Fatal("closing a client of one hub affected another")
	}
	a.Close()
	b.Close()
	a.Join()
	b.Join()
}

// A client whose writer is stuck must neither block Publish nor starve healthy clients.
func TestSlowClientDoesNotAffectOthers(t *testing.T) {
	h := New[string](Options{Queue: 8})
	release := make(chan struct{})
	slow, _ := newClient(t, h, func([]byte) error { <-release; return nil }, "k")
	var mu sync.Mutex
	var seen []byte
	newClient(t, h, func(raw []byte) error { mu.Lock(); seen = append(seen, raw[0]); mu.Unlock(); return nil }, "k")
	const total = 8 * 4
	start := time.Now()
	for i := 0; i < total; i++ {
		h.Publish("k", []byte{byte(i)})
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Publish blocked on a slow client: %v", d)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		n, last := len(seen), -1
		if n > 0 {
			last = int(seen[n-1])
		}
		mu.Unlock()
		if last == total-1 {
			if n < 8 {
				t.Fatalf("healthy client starved: %d frames", n)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("healthy client stuck at %d frames, last=%d", n, last)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(slow.queue) > 8 {
		t.Fatalf("queue exceeded bound: %d", len(slow.queue))
	}
	close(release)
	h.Close()
	h.Join()
}

func TestOfferDropsOldestAndReportsSlowAfterTimeout(t *testing.T) {
	h := New[string](Options{Queue: 4, SlowDisconnect: time.Second})
	c := &Client[string]{hub: h, queue: make(chan []byte, 4)}
	now := time.Now()
	for i := 0; i < 4; i++ {
		if !c.offer([]byte{byte(i)}, now) {
			t.Fatal("healthy queue must accept")
		}
	}
	if !c.offer([]byte{200}, now) || len(c.queue) != 4 {
		t.Fatalf("overflow must drop the oldest and keep going: len=%d", len(c.queue))
	}
	if first := <-c.queue; first[0] != 1 {
		t.Fatalf("oldest frame must be dropped, head = %d", first[0])
	}
	for len(c.queue) < 4 {
		c.queue <- []byte{0}
	}
	if c.offer([]byte{202}, now.Add(2*time.Second)) {
		t.Fatal("a client overflowing past the timeout must be reported slow")
	}
	for len(c.queue) > 0 {
		<-c.queue
	}
	if !c.offer([]byte{1}, now.Add(time.Hour)) || c.overflowAt.Load() != 0 {
		t.Fatal("a healthy offer must reset the overflow clock")
	}
}

func TestSlowClientIsDisconnectedAndPublishRaces(t *testing.T) {
	h := New[string](Options{Queue: 4})
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	c, conn := newClient(t, h, func([]byte) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return nil
	}, "k")
	h.Publish("k", []byte{0})
	<-started // the writer now holds one frame and is stuck
	for len(c.queue) < 4 {
		c.queue <- []byte{0}
	}
	c.overflowAt.Store(time.Now().Add(-time.Minute).UnixNano())
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				h.Publish("k", []byte{1})
			}
		}()
	}
	wg.Wait()
	deadline := time.Now().Add(2 * time.Second)
	for !c.Closed() || !conn.closed.Load() {
		if time.Now().After(deadline) {
			t.Fatal("slow client was not disconnected")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if h.Clients() != 0 {
		t.Fatal("disconnected client must leave the hub")
	}
	close(release)
	h.Close()
	h.Join()
}

func TestWriteErrorClosesOnlyThatClient(t *testing.T) {
	h := New[string](Options{})
	bad, _ := newClient(t, h, func([]byte) error { return errBoom }, "k")
	var got atomic.Int32
	good, _ := newClient(t, h, func([]byte) error { got.Add(1); return nil }, "k")
	h.Publish("k", []byte("x"))
	deadline := time.Now().Add(2 * time.Second)
	for !bad.Closed() || got.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("write failure must close the failing client and still serve the other")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if good.Closed() {
		t.Fatal("healthy client closed")
	}
	h.Close()
	h.Join()
}

func TestBroadcastAndSendReachClients(t *testing.T) {
	h := New[string](Options{})
	var n atomic.Int32
	c, _ := newClient(t, h, func([]byte) error { n.Add(1); return nil })
	newClient(t, h, func([]byte) error { n.Add(1); return nil })
	h.Broadcast([]byte("all"))
	c.Send([]byte("one"))
	deadline := time.Now().Add(2 * time.Second)
	for n.Load() < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("delivered %d of 3 frames", n.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.Close()
	h.Join()
	if c.Send([]byte("x")) {
		t.Fatal("Send on a closed client must fail")
	}
}

type testErr string

func (e testErr) Error() string { return string(e) }

const errBoom = testErr("boom")

func TestTopicFrames(t *testing.T) {
	topic := Topic[struct {
		N int `json:"n"`
	}]{Name: "tick"}
	frame, err := topic.Frame(struct {
		N int `json:"n"`
	}{3})
	if err != nil || string(frame) != `{"topic":"tick","data":{"n":3}}` {
		t.Fatalf("frame %s %v", frame, err)
	}
	if got := string(topic.FrameRawID("m1", []byte(`{}`))); got != `{"topic":"tick","id":"m1","data":{}}` {
		t.Fatalf("id frame %s", got)
	}
	if d := topic.Desc(); d.Name != "tick" || d.Schema == nil || d.Schema.Properties["n"] == nil {
		t.Fatalf("desc %+v", d)
	}
}

// releaseConn models a recycled fiber connection: after release any use is a bug.
type releaseConn struct {
	released   atomic.Bool
	violations atomic.Int32
	inWrite    chan struct{}
	unblock    chan struct{}
}

func (r *releaseConn) WriteText([]byte, time.Duration) error {
	if r.released.Load() {
		r.violations.Add(1)
		return nil
	}
	select {
	case r.inWrite <- struct{}{}:
	default:
	}
	<-r.unblock // a write stuck on the network until Close interrupts it
	time.Sleep(20 * time.Millisecond)
	if r.released.Load() {
		r.violations.Add(1)
	}
	return nil
}

func (r *releaseConn) Close() {
	select {
	case <-r.unblock:
	default:
		close(r.unblock)
	}
}

// Serve must not return while the writer can still touch the connection, because fiber recycles
// the connection as soon as the handler returns.
func TestServeWaitsForWriterBeforeReturning(t *testing.T) {
	for i := 0; i < 20; i++ {
		h := New[string](Options{})
		conn := &releaseConn{inWrite: make(chan struct{}, 1), unblock: make(chan struct{})}
		h.Serve(conn, func(c *Client[string]) {
			h.Subscribe(c, "a")
			h.Publish("a", []byte("x"))
			h.Publish("a", []byte("y"))
			<-conn.inWrite // the writer is blocked inside WriteText
		})
		conn.released.Store(true) // the handler returned: fiber would recycle conn now
		time.Sleep(30 * time.Millisecond)
		if n := conn.violations.Load(); n != 0 {
			t.Fatalf("round %d: writer used the connection after Serve returned (%d times)", i, n)
		}
		h.Close()
		h.Join()
	}
}
