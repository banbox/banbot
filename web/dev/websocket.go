package dev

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
	topicStatus = wshub.Topic[ServerStatus]{Name: "status", Doc: "Build state of the developer server."}
	topicHeavy  = wshub.Topic[HeavyProgress]{Name: "heavyPrg", Doc: "Progress of the running data maintenance task."}
	topicBtPrg  = wshub.Topic[BtProgress]{Name: "btPrg", Doc: "Progress of a backtest task."}
)

// WsTopics describes the developer WebSocket topics for the generated TypeScript types.
func WsTopics() []wshub.Desc {
	return []wshub.Desc{topicStatus.Desc(), topicHeavy.Desc(), topicBtPrg.Desc()}
}

// publishWS queues a frame to every connected client without blocking; a marshal failure is logged.
func (s *DevServer) publishWS(frame []byte, err error) {
	if s == nil || s.wsHub == nil {
		return
	}
	if err != nil {
		s.logger().Warn("marshal ws msg fail", zap.Error(err))
		return
	}
	s.wsHub.Broadcast(frame)
}

func (s *DevServer) publishHeavy(name string, progress float64) {
	s.publishWS(topicHeavy.Frame(HeavyProgress{Name: name, Progress: progress}))
}

func (s *DevServer) publishBtProgress(taskID int64, progress float64) {
	s.publishWS(topicBtPrg.Frame(BtProgress{TaskID: taskID, Progress: progress}))
}

// serveWs runs the read loop of one dashboard client; it answers status requests.
func (s *DevServer) serveWs(conn *websocket.Conn) {
	remote := conn.RemoteAddr().String()
	s.wsHub.Serve(wshub.FiberConn{Conn: conn}, func(c *wshub.Client[string]) {
		s.logger().Debug("dev ws client joined", zap.String("ip", remote))
		for {
			mt, raw, err := conn.ReadMessage()
			if err != nil {
				s.logger().Warn("ws read fail", zap.Error(err))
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
				s.logger().Info("unexpedted ws msg", zap.String("str", string(raw)))
				continue
			}
			action, ok := msg["action"]
			if !ok {
				s.logger().Info("no action ws msg", zap.String("str", string(raw)))
				continue
			}
			switch action {
			case "status":
				frame, err := topicStatus.FrameID(utils.GetMapVal(msg, "id", ""), s.Status())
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

func (s *DevServer) Status() ServerStatus {
	if s == nil {
		return ServerStatus{}
	}
	s.wsMu.RLock()
	defer s.wsMu.RUnlock()
	return s.status
}

func (s *DevServer) SetStatus(status ServerStatus) {
	if s == nil {
		return
	}
	s.wsMu.Lock()
	s.status = status
	s.wsMu.Unlock()
}

func (s *DevServer) setDirtyBin() {
	if s == nil {
		return
	}
	s.wsMu.Lock()
	s.status.DirtyBin = true
	s.wsMu.Unlock()
}

func (s *DevServer) beginBuild() bool {
	if s == nil {
		return false
	}
	s.buildMu.Lock()
	defer s.buildMu.Unlock()
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	if s.status.Building {
		return false
	}
	s.status.DirtyBin = false
	s.status.Building = true
	return true
}

func (s *DevServer) finishBuild() {
	if s == nil {
		return
	}
	s.buildMu.Lock()
	s.wsMu.Lock()
	s.status.Building = false
	s.wsMu.Unlock()
	s.buildMu.Unlock()
}

func (s *DevServer) BroadcastStatus() {
	s.publishWS(topicStatus.Frame(s.Status()))
}
