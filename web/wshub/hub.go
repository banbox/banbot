// Package wshub is the one WebSocket fan-out of every web server. A Hub[K] owns the connected
// clients and their subscriptions to topics keyed by K (an instrument sid, a topic name).
// Publishing never blocks: every client has its own bounded queue and writer goroutine, so a slow
// client only loses frames (oldest first) and is disconnected after its queue overflowed for too long,
// while healthy clients are unaffected. A frame is marshaled once and the same bytes are queued to
// every subscriber.
package wshub

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
)

// Conn is the socket as the hub sees it. WriteText is only ever called by the client's writer
// goroutine; Close must interrupt a write or read that is blocked on the network.
type Conn interface {
	WriteText(raw []byte, timeout time.Duration) error
	Close()
}

// Options tunes a hub; zero fields take the defaults.
type Options struct {
	// Queue bounds the frames queued per client (default 64). A full queue drops the oldest frame of
	// that client only: for state updates the newest wins.
	Queue int
	// WriteTimeout bounds one network write; a client that cannot accept a frame within it is
	// disconnected (default 5s).
	WriteTimeout time.Duration
	// SlowDisconnect is how long a client's queue may stay overflowing before the client is
	// disconnected (default 10s).
	SlowDisconnect time.Duration
}

func (o Options) withDefaults() Options {
	if o.Queue <= 0 {
		o.Queue = 64
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = 5 * time.Second
	}
	if o.SlowDisconnect <= 0 {
		o.SlowDisconnect = 10 * time.Second
	}
	return o
}

// Hub owns subscriptions and connected clients of one server. Closing admission precedes closing
// sockets, so Admit cannot race a Close.
type Hub[K comparable] struct {
	opts    Options
	mu      sync.RWMutex
	clients map[*Client[K]]bool
	subs    map[K]map[*Client[K]]bool
	closed  bool
	active  sync.WaitGroup
}

// New creates a hub.
func New[K comparable](opts Options) *Hub[K] {
	return &Hub[K]{opts: opts.withDefaults(), clients: make(map[*Client[K]]bool), subs: make(map[K]map[*Client[K]]bool)}
}

// Client is one connected socket with its bounded queue.
type Client[K comparable] struct {
	hub  *Hub[K]
	conn Conn
	subs map[K]bool // guarded by hub.mu

	queue      chan []byte
	stop       chan struct{}
	done       chan struct{} // closed when the writer goroutine has returned
	closeOnce  sync.Once
	closed     atomic.Bool
	overflowAt atomic.Int64 // unix nano when the queue started overflowing; 0 when healthy
}

// Admit registers a client and starts its writer; false when the hub is closed.
func (h *Hub[K]) Admit(conn Conn) (*Client[K], bool) {
	c := &Client[K]{hub: h, conn: conn, subs: make(map[K]bool),
		queue: make(chan []byte, h.opts.Queue), stop: make(chan struct{}), done: make(chan struct{})}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, false
	}
	h.clients[c] = true
	h.active.Add(1)
	goroutine.Detached("wshub.Hub[K].Admit", func() {
		defer h.active.Done()
		defer close(c.done)
		c.writeLoop()
	})
	return c, true
}

// Serve admits conn and runs handler (the read loop) for the client, closing the client when it
// returns and waits for the client's writer goroutine to exit, so conn is never used after Serve
// returns (fiber reuses the connection once its handler returns). The connection is closed right away
// when the hub is closed. Join waits for the handler.
func (h *Hub[K]) Serve(conn Conn, handler func(*Client[K])) {
	c, ok := h.Admit(conn)
	if !ok {
		conn.Close()
		return
	}
	// The writer's count is still held, so this Add cannot race Join.
	h.active.Add(1)
	defer h.active.Done()
	// The socket belongs to the server handler only until it returns (fiber recycles it afterwards),
	// so the writer must have stopped before Serve returns.
	defer func() {
		c.Close()
		<-c.done
	}()
	handler(c)
}

// Subscribe adds keys to the subscriptions of c; it does nothing once c or the hub is closed.
func (h *Hub[K]) Subscribe(c *Client[K], keys ...K) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || c.closed.Load() {
		return
	}
	for _, key := range keys {
		if h.subs[key] == nil {
			h.subs[key] = make(map[*Client[K]]bool)
		}
		h.subs[key][c] = true
		c.subs[key] = true
	}
}

// Unsubscribe removes keys from the subscriptions of c.
func (h *Hub[K]) Unsubscribe(c *Client[K], keys ...K) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, key := range keys {
		h.drop(c, key)
		delete(c.subs, key)
	}
}

func (h *Hub[K]) drop(c *Client[K], key K) {
	delete(h.subs[key], c)
	if len(h.subs[key]) == 0 {
		delete(h.subs, key)
	}
}

// Subscribed reports whether key has a subscriber; publishers use it to skip building a frame.
func (h *Hub[K]) Subscribed(key K) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return !h.closed && len(h.subs[key]) > 0
}

// Clients is the number of connected clients.
func (h *Hub[K]) Clients() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

// Publish queues frame to every subscriber of key without blocking.
func (h *Hub[K]) Publish(key K, frame []byte) {
	var slow []*Client[K]
	now := time.Now()
	h.mu.RLock()
	if !h.closed {
		for c := range h.subs[key] {
			if !c.offer(frame, now) {
				slow = append(slow, c)
			}
		}
	}
	h.mu.RUnlock()
	closeAll(slow)
}

// Broadcast queues frame to every connected client without blocking.
func (h *Hub[K]) Broadcast(frame []byte) {
	var slow []*Client[K]
	now := time.Now()
	h.mu.RLock()
	if !h.closed {
		for c := range h.clients {
			if !c.offer(frame, now) {
				slow = append(slow, c)
			}
		}
	}
	h.mu.RUnlock()
	closeAll(slow)
}

func closeAll[K comparable](slow []*Client[K]) {
	for _, c := range slow {
		goroutine.Detached("wshub.closeAll", func() { c.Close() })
	}
}

// Close refuses new clients and closes the connected ones.
func (h *Hub[K]) Close() {
	h.mu.Lock()
	h.closed = true
	clients := make([]*Client[K], 0, len(h.clients))
	for c := range h.clients {
		clients = append(clients, c)
	}
	h.mu.Unlock()
	for _, c := range clients {
		c.Close()
	}
}

// Join waits for every writer and handler to return.
func (h *Hub[K]) Join() { h.active.Wait() }

func (h *Hub[K]) remove(c *Client[K]) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for key := range c.subs {
		h.drop(c, key)
	}
	c.subs = nil
	delete(h.clients, c)
}

// Send queues frame to this client only, without blocking. It returns false once the client is
// closed or has overflowed for too long (then the client is being disconnected).
func (c *Client[K]) Send(frame []byte) bool {
	if c.closed.Load() {
		return false
	}
	if !c.offer(frame, time.Now()) {
		goroutine.Detached("wshub.Client[K].Send", func() { c.Close() })
		return false
	}
	return true
}

// offer queues one frame without blocking. A full queue drops that client's oldest frame. It
// returns false once the queue has overflowed for longer than SlowDisconnect.
func (c *Client[K]) offer(frame []byte, now time.Time) bool {
	select {
	case c.queue <- frame:
		c.overflowAt.Store(0)
		return true
	default:
	}
	select {
	case <-c.queue:
	default:
	}
	select {
	case c.queue <- frame:
	default:
	}
	first := c.overflowAt.Load()
	if first == 0 {
		c.overflowAt.CompareAndSwap(0, now.UnixNano())
		return true
	}
	return now.UnixNano()-first < int64(c.hub.opts.SlowDisconnect)
}

// writeLoop is the only sender of this client's queued frames.
func (c *Client[K]) writeLoop() {
	for {
		select {
		case <-c.stop:
			return
		case frame := <-c.queue:
			if c.closed.Load() {
				return
			}
			if err := c.conn.WriteText(frame, c.hub.opts.WriteTimeout); err != nil {
				c.Close()
				return
			}
		}
	}
}

// Closed reports whether the client was closed.
func (c *Client[K]) Closed() bool { return c.closed.Load() }

// Close disconnects the client and removes it from the hub. It is safe to call concurrently and
// repeatedly, and never waits for a stalled write.
func (c *Client[K]) Close() {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		close(c.stop)
		c.hub.remove(c)
		if c.conn != nil {
			c.conn.Close()
		}
	})
}
