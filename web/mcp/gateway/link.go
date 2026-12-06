package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// Reverse registration protocol "banbot.node.v1": a robot dials out to the gateway,
// authenticates with a node token and answers req frames until either side leaves.
const (
	NodeWSPath   = "/api/node/ws"
	NodeProtocol = "banbot.node.v1"

	FrameHello = "hello"
	FrameReq   = "req"
	FrameRes   = "res"
	FramePing  = "ping"
	FramePong  = "pong"
	FrameBye   = "bye"

	// MaxFrameBytes bounds one text frame in either direction.
	MaxFrameBytes = 2 << 20

	helloTimeout   = 5 * time.Second
	writeTimeout   = 5 * time.Second
	maxLabelLength = 64
)

// PingInterval is how often the gateway pings; a node silent for OfflineAfter is offline.
// recheckPeriod is how often a connected node's token is validated again. Tests may shorten
// them through SetTimings before any connection exists.
var (
	PingInterval  = 15 * time.Second
	OfflineAfter  = 45 * time.Second
	recheckPeriod = 5 * time.Second
)

// Frame is the single JSON envelope of the protocol. Unused fields are omitted.
type Frame struct {
	Type string `json:"type"`
	ID   string `json:"id,omitempty"`

	// hello: sent by the node first, answered by the gateway.
	Version      int      `json:"v,omitempty"`
	NodeID       string   `json:"node_id,omitempty"`
	Label        string   `json:"label,omitempty"`
	Accounts     []string `json:"accounts,omitempty"`
	DashboardURL string   `json:"dashboard_url,omitempty"`
	BotVersion   string   `json:"bot_version,omitempty"`
	WriteActions []string `json:"write_actions,omitempty"`
	PingMS       int64    `json:"ping_interval_ms,omitempty"`
	OfflineMS    int64    `json:"offline_after_ms,omitempty"`
	MaxInflight  int      `json:"max_inflight,omitempty"`
	ServerTimeMS int64    `json:"server_time_ms,omitempty"`

	// req: sent by the gateway. Replies are matched by ID and may arrive out of order.
	Name          string          `json:"name,omitempty"`
	Arguments     json.RawMessage `json:"arguments,omitempty"`
	Subject       string          `json:"subject,omitempty"`
	Account       string          `json:"account,omitempty"`
	AuthorizeOnly bool            `json:"authorize_only,omitempty"`
	Write         bool            `json:"write,omitempty"`
	Deadline      string          `json:"deadline,omitempty"`
	Nonce         string          `json:"nonce,omitempty"`
	TS            int64           `json:"ts,omitempty"`

	// res: Status mirrors the HTTP read endpoint (200, 204 with Ack, 400, 403, 409, 413, 429, 500).
	Status int             `json:"status,omitempty"`
	Ack    bool            `json:"ack,omitempty"`
	Body   json.RawMessage `json:"body,omitempty"`

	// bye
	Code   string `json:"code,omitempty"`
	Reason string `json:"reason,omitempty"`
}

var errLinkDown = errors.New("node link is down")

// link is one live registration of a node.
type link struct {
	id, label, dashboardURL, botVersion, digest string
	accounts, writeActions                      []string
	conn                                        *websocket.Conn
	node                                        *node
	connectedAt                                 time.Time
	lastSeen                                    atomic.Int64 // unix ms of the latest frame

	prefix string
	seq    atomic.Uint64

	writeMu sync.Mutex
	mu      sync.Mutex
	pending map[string]chan Frame
	closed  bool
	done    chan struct{}
}

func newLink(conn *websocket.Conn) *link {
	var raw [6]byte
	_, _ = rand.Read(raw[:])
	l := &link{conn: conn, prefix: hex.EncodeToString(raw[:]), pending: make(map[string]chan Frame),
		done: make(chan struct{}), connectedAt: time.Now()}
	l.lastSeen.Store(l.connectedAt.UnixMilli())
	return l
}

func (l *link) send(f Frame) error {
	raw, err := json.Marshal(f)
	if err != nil || len(raw) > MaxFrameBytes {
		return errors.New("invalid frame")
	}
	l.writeMu.Lock()
	defer l.writeMu.Unlock()
	_ = l.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	return l.conn.WriteMessage(websocket.TextMessage, raw)
}

// call sends a req frame and waits for the matching res. Pending calls fail with
// errLinkDown when the link closes, so callers can map them to a retryable error.
func (l *link) call(ctx context.Context, f Frame) (reply, error) {
	f.ID = l.prefix + "-" + strconv.FormatUint(l.seq.Add(1), 10)
	var nonce [12]byte
	_, _ = rand.Read(nonce[:])
	f.Nonce, f.TS = hex.EncodeToString(nonce[:]), time.Now().UnixMilli()
	ch := make(chan Frame, 1)
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return reply{}, errLinkDown
	}
	l.pending[f.ID] = ch
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		delete(l.pending, f.ID)
		l.mu.Unlock()
	}()
	if err := l.send(f); err != nil {
		l.close("", "")
		return reply{}, errLinkDown
	}
	select {
	case res := <-ch:
		if len(res.Body) > maxNodeResponse {
			return reply{status: 500}, nil
		}
		return reply{status: res.Status, ack: res.Ack, body: res.Body}, nil
	case <-l.done:
		return reply{}, errLinkDown
	case <-ctx.Done():
		return reply{}, ctx.Err()
	}
}

// deliver routes a res frame to its waiter. Unknown IDs (late or forged) are dropped.
func (l *link) deliver(f Frame) {
	l.mu.Lock()
	ch := l.pending[f.ID]
	l.mu.Unlock()
	if ch != nil {
		select {
		case ch <- f:
		default:
		}
	}
}

// close is idempotent. It tells the peer why when the socket still works.
func (l *link) close(code, reason string) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed = true
	close(l.done)
	l.mu.Unlock()
	if code != "" {
		_ = l.send(Frame{Type: FrameBye, Code: code, Reason: reason})
	}
	_ = l.conn.Close()
}

func (l *link) online() bool {
	select {
	case <-l.done:
		return false
	default:
		return true
	}
}
