package gateway

import (
	"encoding/json"

	"net/http"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/gorilla/websocket"
)

// serveNodeWS upgrades an authenticated node connection. The listener's Read/WriteTimeout
// are only meant for plain requests: gorilla clears the connection deadlines on upgrade and
// this path applies its own read, write and heartbeat deadlines.
func (g *Gateway) serveNodeWS(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if g.nodeAuth == nil {
		http.NotFound(w, r)
		return
	}
	if len(r.Header.Values("Origin")) != 0 {
		http.Error(w, "Origin is not allowed", http.StatusForbidden)
		return
	}
	offered := websocket.Subprotocols(r)
	if !slices.Contains(offered, NodeProtocol) {
		http.Error(w, "unsupported protocol", http.StatusBadRequest)
		return
	}
	raw := ""
	if values := r.Header.Values("Authorization"); len(values) == 1 {
		if scheme, token, ok := strings.Cut(values[0], " "); ok && strings.EqualFold(scheme, "Bearer") {
			raw = token
		}
	} else if len(values) == 0 {
		// Proxies and browsers that cannot set headers may offer the token as a protocol.
		for _, protocol := range offered {
			if token, ok := strings.CutPrefix(protocol, "bearer."); ok {
				raw = token
			}
		}
	}
	record, ok := g.nodeAuth.authenticate(raw)
	if !ok || g.nodes[record.NodeID] != nil {
		w.Header().Set("WWW-Authenticate", `Bearer realm="banbot-node"`)
		http.Error(w, "invalid node token", http.StatusUnauthorized)
		return
	}
	upgrader := websocket.Upgrader{Subprotocols: []string{NodeProtocol}, ReadBufferSize: 8 << 10, WriteBufferSize: 8 << 10,
		HandshakeTimeout: helloTimeout, CheckOrigin: func(*http.Request) bool { return true }}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	_ = conn.UnderlyingConn().SetDeadline(time.Time{})
	g.runLink(conn, record, digestOf(raw))
}

func cleanLabel(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == ' ' || r == ' ' {
			return -1
		}
		return r
	}, strings.TrimSpace(s))
	if r := []rune(s); len(r) > maxLabelLength {
		s = string(r[:maxLabelLength])
	}
	return s
}

func (g *Gateway) runLink(conn *websocket.Conn, record nodeTokenRecord, digest string) {
	l := newLink(conn)
	defer l.close("", "")
	conn.SetReadLimit(MaxFrameBytes)
	_ = conn.SetReadDeadline(time.Now().Add(helloTimeout))
	_, raw, err := conn.ReadMessage()
	var hello Frame
	if err != nil || json.Unmarshal(raw, &hello) != nil || hello.Type != FrameHello || hello.Version != 1 ||
		hello.NodeID != record.NodeID || len(hello.Accounts) == 0 || len(hello.Accounts) > len(record.Accounts) ||
		len(hello.WriteActions) > len(g.contract.writes) || hello.DashboardURL != "" && !validDashboardURL(hello.DashboardURL) {
		l.close("rejected", "invalid hello")
		return
	}
	for _, account := range hello.Accounts {
		if !slices.Contains(record.Accounts, account) {
			l.close("rejected", "account is not bound to this node token")
			return
		}
	}
	l.id, l.digest, l.accounts = record.NodeID, digest, slices.Clone(hello.Accounts)
	l.label = cleanLabel(record.Label)
	if l.label == "" {
		l.label = cleanLabel(hello.Label)
	}
	l.dashboardURL = record.DashboardURL
	if l.dashboardURL == "" {
		l.dashboardURL = hello.DashboardURL
	}
	l.botVersion = cleanLabel(hello.BotVersion)
	for _, action := range hello.WriteActions {
		if g.contract.IsWriteAction(action) && !slices.Contains(l.writeActions, action) {
			l.writeActions = append(l.writeActions, action)
		}
	}
	inflight := 4
	if hello.MaxInflight > 0 && hello.MaxInflight < inflight {
		inflight = hello.MaxInflight
	}
	l.node = &node{id: l.id, label: l.label, link: l, timeout: 3 * time.Second, ttl: 2 * time.Second, pageSize: 100,
		slots: make(chan struct{}, inflight), cache: make(map[cacheKey]snapshot)}
	l.node.lastOK.Store(time.Now().UnixMilli())

	// A newer connection of the same node replaces the older one.
	g.mu.Lock()
	if g.links == nil {
		g.links, g.memo = make(map[string]*link), make(map[string]nodeMemo)
	}
	old := g.links[l.id]
	g.links[l.id] = l
	g.mu.Unlock()
	if old != nil {
		old.close("replaced", "a newer connection registered this node")
	}
	defer g.unregister(l)
	if l.send(Frame{Type: FrameHello, Version: 1, NodeID: l.id, Label: l.label, Accounts: l.accounts, PingMS: g.ping.Milliseconds(),
		OfflineMS: g.offline.Milliseconds(), MaxInflight: inflight, ServerTimeMS: time.Now().UnixMilli()}) != nil {
		return
	}
	goroutine.Detached("gateway.Gateway.runLink", func() { g.maintain(l) })
	for {
		_ = conn.SetReadDeadline(time.Now().Add(g.offline))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var f Frame
		if json.Unmarshal(raw, &f) != nil {
			l.close("protocol", "invalid frame")
			return
		}
		l.lastSeen.Store(time.Now().UnixMilli())
		switch f.Type {
		case FrameRes:
			l.deliver(f)
		case FramePing:
			if l.send(Frame{Type: FramePong, ID: f.ID}) != nil {
				return
			}
		case FramePong:
		case FrameBye:
			return
		default:
			l.close("protocol", "unexpected frame")
			return
		}
	}
}

// maintain pings the node and re-validates its token while it stays online.
func (g *Gateway) maintain(l *link) {
	store := *g.nodeAuth
	ping := time.NewTicker(g.ping)
	recheck := time.NewTicker(g.recheck)
	defer ping.Stop()
	defer recheck.Stop()
	for {
		select {
		case <-l.done:
			return
		case <-ping.C:
			if l.send(Frame{Type: FramePing, TS: time.Now().UnixMilli()}) != nil {
				l.close("", "")
				return
			}
		case <-recheck.C:
			if time.Since(time.UnixMilli(l.lastSeen.Load())) > g.offline {
				l.close("timeout", "heartbeat lost")
				return
			}
			if record, ok := store.lookup(l.digest); !ok || record.NodeID != l.id || !subset(l.accounts, record.Accounts) {
				l.close("revoked", "node token is no longer valid")
				return
			}
		}
	}
}

func subset(a, b []string) bool {
	for _, item := range a {
		if !slices.Contains(b, item) {
			return false
		}
	}
	return true
}

func (g *Gateway) unregister(l *link) {
	g.mu.Lock()
	if g.links[l.id] == l {
		delete(g.links, l.id)
	}
	g.memo[l.id] = nodeMemo{label: l.label, accounts: l.accounts, lastSeen: time.UnixMilli(l.lastSeen.Load()).UTC()}
	g.mu.Unlock()
	l.close("", "")
	l.node.mu.Lock()
	clear(l.node.cache)
	l.node.mu.Unlock()
}

func (g *Gateway) closeLinks(code string) {
	g.mu.Lock()
	links := make([]*link, 0, len(g.links))
	for _, l := range g.links {
		links = append(links, l)
	}
	g.mu.Unlock()
	for _, l := range links {
		l.close(code, "gateway is stopping")
	}
}

func (l *link) writeCapable() bool { return len(l.writeActions) > 0 }
