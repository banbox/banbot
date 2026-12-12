package base

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/contrib/websocket"
	"go.uber.org/zap"
	"sync"
	"sync/atomic"
	"time"
)

type WsClient struct {
	Conn      *websocket.Conn
	Subs      map[string]bool
	remote    string
	hub       *WsHub
	writeMu   sync.Mutex
	closeOnce sync.Once
	closed    atomic.Bool

	queue      chan []byte        // frames waiting for the writer goroutine
	stop       chan struct{}      // closed by Close; stops the writer
	sink       func([]byte) error // network write; c.write unless replaced in tests
	overflowAt atomic.Int64       // unix nano when the queue started overflowing; 0 when healthy
}

func newWsClient(h *WsHub, conn *websocket.Conn) *WsClient {
	c := &WsClient{Conn: conn, Subs: make(map[string]bool), hub: h,
		queue: make(chan []byte, wsClientQueue), stop: make(chan struct{})}
	if conn != nil {
		c.remote = conn.RemoteAddr().String()
	}
	c.sink = c.write
	return c
}

// offer queues one frame without blocking. A full queue drops that client's
// oldest frame. It returns false once the queue has overflowed for longer than
// wsSlowDisconnect, when the caller must disconnect the client.
func (c *WsClient) offer(raw []byte, now time.Time) bool {
	select {
	case c.queue <- raw:
		c.overflowAt.Store(0)
		return true
	default:
	}
	select {
	case <-c.queue:
	default:
	}
	select {
	case c.queue <- raw:
	default:
	}
	first := c.overflowAt.Load()
	if first == 0 {
		c.overflowAt.CompareAndSwap(0, now.UnixNano())
		return true
	}
	return now.UnixNano()-first < int64(wsSlowDisconnect)
}

// writeLoop is the only sender of queued frames of this client.
func (c *WsClient) writeLoop() {
	for {
		select {
		case <-c.stop:
			return
		case raw := <-c.queue:
			if err := c.sink(raw); err != nil {
				c.Close(true)
				return
			}
		}
	}
}

func (c *WsClient) HandleForever() {
	defer c.Close(true)
	log.Debug("ws client joined", zap.String("ip", c.remote))
	for {
		if c.Conn == nil {
			break
		}
		mt, data, err := c.Conn.ReadMessage()
		if err != nil {
			log.Warn("ws read fail", zap.Error(err))
			c.Close(true)
			break
		}
		if mt == websocket.CloseMessage {
			c.Close(true)
			break
		}
		if mt != websocket.TextMessage {
			continue
		}
		var msg = map[string]interface{}{}
		err = utils.Unmarshal(data, &msg, utils.JsonNumAuto)
		if err != nil {
			log.Info("unexpedted ws msg", zap.String("str", string(data)))
			continue
		}
		action, ok := msg["action"]
		if !ok {
			log.Info("no action ws msg", zap.String("str", string(data)))
			continue
		}
		switch action {
		case "subscribe":
			c.Subscribe(msg)
		case "unsubscribe":
			c.UnSubscribe(msg)
		default:
			c.WriteMsg(map[string]interface{}{"error": "unsupported action"})
		}
	}
}

func (c *WsClient) WriteMsg(msg map[string]interface{}) {
	if c.Conn == nil {
		return
	}
	data, err := utils.Marshal(msg)
	if err != nil {
		log.Warn("marshal ws msg fail", zap.Error(err))
		return
	}
	err = c.write(data)
	if err != nil {
		log.Warn("write ws msg fail", zap.Error(err))
	}
}

func (c *WsClient) Subscribe(msg map[string]interface{}) {
	exs := c.parseExSymbol(msg)
	if exs == nil {
		return
	}
	key := c.hub.seriesKey(exs)
	c.hub.setSubscription(c, true, key)
}

func (c *WsClient) parseExSymbol(msg map[string]interface{}) *orm.Instrument {
	// an instrument is named by its sid, or by a symbol (optionally within the market with the given label)
	ref := InstrumentRef{Market: utils.GetMapVal(msg, "market", ""), Symbol: utils.GetMapVal(msg, "symbol", "")}
	switch sid := msg["sid"].(type) {
	case float64:
		ref.SID = int32(sid)
	case int64:
		ref.SID = int32(sid)
	case int:
		ref.SID = int32(sid)
	}
	exs, err2 := c.hub.parseSymbol(ref)
	if err2 != nil {
		log.Info("invalid ws subscribe", zap.Int32("sid", ref.SID), zap.String("market", ref.Market), zap.String("pair", ref.Symbol))
		return nil
	}
	return exs
}

func (c *WsClient) UnSubscribe(msg map[string]interface{}) {
	exs := c.parseExSymbol(msg)
	if exs == nil {
		return
	}
	key := c.hub.seriesKey(exs)
	c.hub.setSubscription(c, false, key)
}

func (c *WsClient) Close(_ bool) {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		if c.stop != nil {
			close(c.stop)
		}
		c.hub.remove(c)
		// fasthttp/websocket permits Close concurrently with all methods.
		// Do not take writeMu: Close must interrupt a stalled network write.
		if c.Conn != nil {
			// fasthttp's default hijack wrapper defers the actual Close until
			// the handler returns. A network deadline also interrupts its reader.
			_ = c.Conn.NetConn().SetDeadline(time.Now())
			_ = c.Conn.Close()
		}
	})
}
