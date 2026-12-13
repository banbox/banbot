package common

import (
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/wshub"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/contrib/websocket"
	"go.uber.org/zap"
)

// ServerStatus is the build state of the developer server.
type ServerStatus struct {
	DirtyBin bool `json:"dirtyBin"`
	Building bool `json:"building"`
}

// HeavyProgress is the progress of the running data maintenance task; an empty name means none runs.
type HeavyProgress struct {
	Name     string  `json:"name"`
	Progress float64 `json:"progress"`
}

// BtProgress is the progress (0..1) of one backtest task.
type BtProgress struct {
	TaskID   int64   `json:"taskId"`
	Progress float64 `json:"progress"`
}

// The developer WebSocket topics. Every client receives every topic; "status" is also the reply to a
// {"action":"status","id":...} request.
var (
	TopicStatus = wshub.Topic[ServerStatus]{Name: "status", Doc: "Build state of the developer server."}
	TopicHeavy  = wshub.Topic[HeavyProgress]{Name: "heavyPrg", Doc: "Progress of the running data maintenance task."}
	TopicBtPrg  = wshub.Topic[BtProgress]{Name: "btPrg", Doc: "Progress of a backtest task."}
)

// WsTopics describes the developer WebSocket topics for the generated TypeScript types.
func WsTopics() []wshub.Desc {
	return []wshub.Desc{TopicStatus.Desc(), TopicHeavy.Desc(), TopicBtPrg.Desc()}
}

// publishWS queues a frame to every connected client without blocking; a marshal failure is logged.
func (s *Core) PublishWS(frame []byte, err error) {
	if s == nil || s.WsHub == nil {
		return
	}
	if err != nil {
		s.Logger().Warn("marshal ws msg fail", zap.Error(err))
		return
	}
	s.WsHub.Broadcast(frame)
}

func (s *Core) PublishHeavy(name string, progress float64) {
	s.PublishWS(TopicHeavy.Frame(HeavyProgress{Name: name, Progress: progress}))
}

func (s *Core) PublishBtProgress(taskID int64, progress float64) {
	s.PublishWS(TopicBtPrg.Frame(BtProgress{TaskID: taskID, Progress: progress}))
}

// serveWs runs the read loop of one dashboard client; it answers status requests.
func (s *Core) ServeWs(conn *websocket.Conn) {
	remote := conn.RemoteAddr().String()
	s.WsHub.Serve(wshub.FiberConn{Conn: conn}, func(c *wshub.Client[string]) {
		s.Logger().Debug("dev ws client joined", zap.String("ip", remote))
		for {
			mt, raw, err := conn.ReadMessage()
			if err != nil {
				s.Logger().Warn("ws read fail", zap.Error(err))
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
				s.Logger().Info("unexpedted ws msg", zap.String("str", string(raw)))
				continue
			}
			action, ok := msg["action"]
			if !ok {
				s.Logger().Info("no action ws msg", zap.String("str", string(raw)))
				continue
			}
			switch action {
			case "status":
				frame, err := TopicStatus.FrameID(utils.GetMapVal(msg, "id", ""), s.Status())
				if err == nil {
					c.Send(frame)
				}
			default:
				frame, _ := base.ErrorTopic.Frame("unsupported action")
				c.Send(frame)
			}
		}
	})
}

func (s *Core) Status() ServerStatus {
	if s == nil {
		return ServerStatus{}
	}
	s.WsMu.RLock()
	defer s.WsMu.RUnlock()
	return s.status
}

func (s *Core) SetStatus(status ServerStatus) {
	if s == nil {
		return
	}
	s.WsMu.Lock()
	s.status = status
	s.WsMu.Unlock()
}

func (s *Core) SetDirtyBin() {
	if s == nil {
		return
	}
	s.WsMu.Lock()
	s.status.DirtyBin = true
	s.WsMu.Unlock()
}

func (s *Core) BeginBuild() bool {
	if s == nil {
		return false
	}
	s.BuildMu.Lock()
	defer s.BuildMu.Unlock()
	s.WsMu.Lock()
	defer s.WsMu.Unlock()
	if s.status.Building {
		return false
	}
	s.status.DirtyBin = false
	s.status.Building = true
	return true
}

func (s *Core) FinishBuild() {
	if s == nil {
		return
	}
	s.BuildMu.Lock()
	s.WsMu.Lock()
	s.status.Building = false
	s.WsMu.Unlock()
	s.BuildMu.Unlock()
}

func (s *Core) BroadcastStatus() {
	s.PublishWS(TopicStatus.Frame(s.Status()))
}
