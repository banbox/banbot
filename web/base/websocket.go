package base

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/wshub"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/contrib/websocket"
	"go.uber.org/zap"
)

// serve runs the read loop of one series client: subscribe and unsubscribe actions per instrument.
func (h *WsHub) serve(conn *websocket.Conn) {
	remote := conn.RemoteAddr().String()
	h.hub.Serve(wshub.FiberConn{Conn: conn}, func(c *wshub.Client[int32]) {
		log.Debug("ws client joined", zap.String("ip", remote))
		for {
			mt, raw, err := conn.ReadMessage()
			if err != nil {
				log.Warn("ws read fail", zap.Error(err))
				return
			}
			if mt == websocket.CloseMessage {
				return
			}
			if mt != websocket.TextMessage {
				continue
			}
			var msg = map[string]interface{}{}
			if err = utils.Unmarshal(raw, &msg, utils.JsonNumAuto); err != nil {
				log.Info("unexpedted ws msg", zap.String("str", string(raw)))
				continue
			}
			switch msg["action"] {
			case "subscribe":
				if exs := h.parseExSymbol(msg); exs != nil {
					h.hub.Subscribe(c, exs.ID)
				}
			case "unsubscribe":
				if exs := h.parseExSymbol(msg); exs != nil {
					h.hub.Unsubscribe(c, exs.ID)
				}
			case nil:
				log.Info("no action ws msg", zap.String("str", string(raw)))
			default:
				c.Send(ErrorTopic.FrameRaw([]byte(`"unsupported action"`)))
			}
		}
	})
}

// ErrorTopic carries a request error back to the client that sent it.
var ErrorTopic = wshub.Topic[string]{Name: "error", Doc: "Why the last client request was rejected."}

func (h *WsHub) parseExSymbol(msg map[string]interface{}) *orm.Instrument {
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
	exs, err2 := h.parseSymbol(ref)
	if err2 != nil {
		log.Info("invalid ws subscribe", zap.Int32("sid", ref.SID), zap.String("market", ref.Market), zap.String("pair", ref.Symbol))
		return nil
	}
	return exs
}
