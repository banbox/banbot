// Package devws holds the developer WebSocket feed: the topics, the build status and the dashboard read loop.
package devws

import (
	"sync"
	"sync/atomic"
	"time"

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

// Topics describes the developer WebSocket topics for the generated TypeScript types.
func Topics() []wshub.Desc {
	return []wshub.Desc{TopicStatus.Desc(), TopicHeavy.Desc(), TopicBtPrg.Desc()}
}

// Feed is the hub and build status of one developer server. WsMu also guards the admission of new clients.
type Feed struct {
	Log     func() *zap.Logger
	WsMu    sync.RWMutex
	WsHub   *wshub.Hub[string]
	BuildMu sync.Mutex
	status  ServerStatus
}

// Init creates the hub; log supplies the server logger.
func (f *Feed) Init(log func() *zap.Logger) {
	f.Log, f.WsHub = log, wshub.New[string](wshub.Options{})
}

// PublishWS queues a frame to every connected client without blocking; a marshal failure is logged.
func (f *Feed) PublishWS(frame []byte, err error) {
	if f == nil || f.WsHub == nil {
		return
	}
	if err != nil {
		f.Log().Warn("marshal ws msg fail", zap.Error(err))
		return
	}
	f.WsHub.Broadcast(frame)
}

func (f *Feed) PublishHeavy(name string, progress float64) {
	f.PublishWS(TopicHeavy.Frame(HeavyProgress{Name: name, Progress: progress}))
}

func (f *Feed) PublishBtProgress(taskID int64, progress float64) {
	f.PublishWS(TopicBtPrg.Frame(BtProgress{TaskID: taskID, Progress: progress}))
}

// ServeWs runs the read loop of one dashboard client; it answers status requests.
func (f *Feed) ServeWs(conn *websocket.Conn) {
	remote := conn.RemoteAddr().String()
	f.WsHub.Serve(wshub.NewFiberConn(conn), func(c *wshub.Client[string]) {
		f.Log().Debug("dev ws client joined", zap.String("ip", remote))
		for {
			mt, raw, err := conn.ReadMessage()
			if err != nil {
				f.Log().Warn("ws read fail", zap.Error(err))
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
				f.Log().Info("unexpedted ws msg", zap.String("str", string(raw)))
				continue
			}
			action, ok := msg["action"]
			if !ok {
				f.Log().Info("no action ws msg", zap.String("str", string(raw)))
				continue
			}
			switch action {
			case "status":
				frame, err := TopicStatus.FrameID(utils.GetMapVal(msg, "id", ""), f.Status())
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

func (f *Feed) Status() ServerStatus {
	f.WsMu.RLock()
	defer f.WsMu.RUnlock()
	return f.status
}

func (f *Feed) SetStatus(status ServerStatus) {
	f.WsMu.Lock()
	f.status = status
	f.WsMu.Unlock()
}

func (f *Feed) SetDirtyBin() {
	f.WsMu.Lock()
	f.status.DirtyBin = true
	f.WsMu.Unlock()
}

// BeginBuild admits one build at a time; false while another runs.
func (f *Feed) BeginBuild() bool {
	f.BuildMu.Lock()
	defer f.BuildMu.Unlock()
	f.WsMu.Lock()
	defer f.WsMu.Unlock()
	if f.status.Building {
		return false
	}
	f.status.DirtyBin, f.status.Building = false, true
	return true
}

func (f *Feed) FinishBuild() {
	f.BuildMu.Lock()
	f.WsMu.Lock()
	f.status.Building = false
	f.WsMu.Unlock()
	f.BuildMu.Unlock()
}

func (f *Feed) BroadcastStatus() { f.PublishWS(TopicStatus.Frame(f.Status())) }

// Serve admits one dashboard client unless the server is stopping and holds the wait group while it is served.
func (f *Feed) Serve(c *websocket.Conn, stopped *atomic.Bool, wg *sync.WaitGroup) {
	f.WsMu.Lock()
	if stopped.Load() {
		f.WsMu.Unlock()
		_ = c.NetConn().SetDeadline(time.Now())
		_ = c.Close()
		return
	}
	wg.Add(1)
	f.WsMu.Unlock()
	defer wg.Done()
	f.ServeWs(c)
}
