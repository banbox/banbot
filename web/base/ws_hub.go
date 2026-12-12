package base

import (
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/contrib/websocket"
)

const (
	// wsClientQueue bounds the frames queued per client. A full queue drops the
	// oldest frame of that client only: for series updates the newest wins.
	wsClientQueue = 64
	// wsWriteTimeout bounds one network write; a client that cannot accept a frame
	// within it is disconnected.
	wsWriteTimeout = 5 * time.Second
	// wsSlowDisconnect is how long a client's queue may stay overflowing before the
	// client is disconnected.
	wsSlowDisconnect = 10 * time.Second
)

// WsHub owns subscriptions and connected clients for one API server.
// Closing admission precedes closing sockets, so Join cannot race an Add.
// Every client has its own bounded queue and writer goroutine, so Publish never
// blocks and a slow client only loses (or is disconnected for) its own frames.
type WsHub struct {
	deps          *data.RuntimeDeps
	mu            sync.RWMutex
	clients       map[*WsClient]bool
	subscriptions map[string]map[*WsClient]bool
	closed        bool
	active        sync.WaitGroup
}

func NewWsHub(deps *data.RuntimeDeps) *WsHub {
	return &WsHub{deps: deps, clients: make(map[*WsClient]bool), subscriptions: make(map[string]map[*WsClient]bool)}
}

func (h *WsHub) serve(conn *websocket.Conn) {
	c := newWsClient(h, conn)
	if !h.admit(c) {
		_ = conn.Close()
		return
	}
	// The writer's count is still held, so this Add cannot race Join.
	h.active.Add(1)
	defer h.active.Done()
	c.HandleForever()
}

// admit registers c and starts its writer; false when the hub is closed.
func (h *WsHub) admit(c *WsClient) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false
	}
	h.clients[c] = true
	h.active.Add(1)
	go func() {
		defer h.active.Done()
		c.writeLoop()
	}()
	return true
}

func (h *WsHub) setSubscription(c *WsClient, subscribe bool, keys ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if subscribe && (h.closed || c.closed.Load()) {
		return
	}
	for _, key := range keys {
		if subscribe {
			if h.subscriptions[key] == nil {
				h.subscriptions[key] = make(map[*WsClient]bool)
			}
			h.subscriptions[key][c] = true
			c.Subs[key] = true
		} else {
			delete(h.subscriptions[key], c)
			delete(c.Subs, key)
			if len(h.subscriptions[key]) == 0 {
				delete(h.subscriptions, key)
			}
		}
	}
}

func (h *WsHub) remove(c *WsClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for key := range c.Subs {
		delete(h.subscriptions[key], c)
		if len(h.subscriptions[key]) == 0 {
			delete(h.subscriptions, key)
		}
	}
	c.Subs = nil
	delete(h.clients, c)
}

func (h *WsHub) Close() {
	h.mu.Lock()
	h.closed = true
	clients := make([]*WsClient, 0, len(h.clients))
	for c := range h.clients {
		clients = append(clients, c)
	}
	h.mu.Unlock()
	for _, c := range clients {
		c.Close(true)
	}
}

func (h *WsHub) Join() { h.active.Wait() }

// Publish retains the complete DataSeries payload, including custom fields.
// It never blocks: the frame is built once and offered to each subscriber's own
// queue. Monitoring must not hold up the trading event loop; a client that cannot
// keep up misses updates and reloads history through the HTTP series endpoint.
func (h *WsHub) Publish(msg *data.SeriesMsg) {
	if msg == nil || len(msg.Rows) == 0 {
		return
	}
	key := sidKey(msg.Rows[0].Sid)
	h.mu.RLock()
	subscribed := !h.closed && len(h.subscriptions[key]) > 0
	h.mu.RUnlock()
	if !subscribed {
		return
	}
	rows, err := utils.Marshal(msg.Rows)
	if err != nil {
		return
	}
	raw := make([]byte, 0, len(rows)+64)
	raw = append(raw, `{"a":"subscribe","series":`...)
	raw = append(raw, rows...)
	raw = append(raw, `,"secs":`...)
	raw = strconv.AppendInt(raw, int64(msg.TFSecs), 10)
	raw = append(raw, `,"upd":`...)
	raw = strconv.AppendInt(raw, int64(msg.Interval), 10)
	raw = append(raw, '}')
	var slow []*WsClient
	now := time.Now()
	h.mu.RLock()
	for c := range h.subscriptions[key] {
		if !c.offer(raw, now) {
			slow = append(slow, c)
		}
	}
	h.mu.RUnlock()
	for _, c := range slow {
		go c.Close(true)
	}
}

func (c *WsClient) write(raw []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.Conn == nil || c.closed.Load() {
		return net.ErrClosed
	}
	_ = c.Conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	return c.Conn.WriteMessage(websocket.TextMessage, raw)
}

// seriesKey is the subscription key of an instrument: its sid, which is what Publish reads from the rows.
func (h *WsHub) seriesKey(exs *orm.Instrument) string {
	return sidKey(exs.ID)
}

func sidKey(sid int32) string {
	return strconv.FormatInt(int64(sid), 10)
}

func (h *WsHub) parseSymbol(ref InstrumentRef) (*orm.Instrument, *errs.Error) {
	if h.deps == nil || h.deps.Symbols == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "runtime symbol state is required")
	}
	return ResolveInstrument(h.deps.Symbols, ref)
}
