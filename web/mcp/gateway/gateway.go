package gateway

import (
	"context"
	"crypto/sha256"
	"errors"

	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/banbox/banbot/web/op"
)

type Gateway struct {
	listen                 string
	nodes                  map[string]*node // statically configured nodes the gateway pulls from
	auth                   tokenStore
	contract               Contract        // the tools robots must expose for forwarding
	nodeAuth               *nodeTokenStore // nil when reverse registration is disabled
	pairing                *pairing.Store  // nil when pairing-code tokens are disabled
	proxied                bool            // behind_trusted_proxy: trust the last X-Forwarded-For entry
	public                 string          // public origin used in pairing connection data
	adminDigest            [sha256.Size]byte
	ping, offline, recheck time.Duration

	mu    sync.Mutex
	links map[string]*link    // nodes currently registered over WebSocket
	memo  map[string]nodeMemo // last known facts of nodes that registered before
}

// Close disconnects every registered node. Serve does this on shutdown.
func (g *Gateway) Close() { g.closeLinks("shutdown") }

type nodeMemo struct {
	label    string
	accounts []string
	lastSeen time.Time
}

type principalKey struct{}

func (g *Gateway) Handler() http.Handler {
	registry := g.registry()
	readOnly, writable := registry.StatelessHTTP(mcp.Read), registry.StatelessHTTP(mcp.Operate)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == NodeWSPath && r.URL.RawPath == "" {
			g.serveNodeWS(w, r)
			return
		}
		if r.URL.Path == ExchangePath && r.URL.RawPath == "" && g.pairing != nil {
			g.serveExchange(w, r)
			return
		}
		if r.URL.Path == CodePath && r.URL.RawPath == "" && g.pairing != nil {
			g.serveCode(w, r)
			return
		}
		if r.URL.Path != mcp.HTTPPath || r.URL.RawPath != "" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		if len(r.Header.Values("Origin")) != 0 {
			http.Error(w, "Origin is not allowed", http.StatusForbidden)
			return
		}
		token, ok := g.authenticate(r)
		if !ok {
			w.Header().Set("WWW-Authenticate", `Bearer realm="banbot-mcp"`)
			http.Error(w, "invalid gateway token", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxNodeRequest)
		transport := readOnly
		if len(token.WriteActions) > 0 {
			transport = writable
		}
		transport.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, token)))
	})
}

func (g *Gateway) Serve(ctx context.Context) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", g.listen)
	if err != nil {
		return errors.New("cannot open gateway listener")
	}
	server := &http.Server{
		Handler: g.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 20 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	done := make(chan error, 1)
	goroutine.Go(ctx, "gateway.Gateway.Serve", func() { done <- server.Serve(listener) })
	defer func() {
		for _, n := range g.nodes {
			n.client.CloseIdleConnections()
		}
	}()
	// Hijacked WebSocket connections are not tracked by Server.Shutdown.
	defer g.closeLinks("shutdown")
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
		}
		<-done
		return nil
	}
}

type nodeInfo struct {
	Node           string     `json:"node"`
	Label          string     `json:"label"`
	Mode           string     `json:"mode"`
	Online         bool       `json:"online"`
	LastSeen       *time.Time `json:"last_seen"`
	Accounts       []string   `json:"accounts"`
	WriteActions   []string   `json:"write_actions"`
	TimeoutMS      int64      `json:"timeout_ms"`
	MaxConcurrency int        `json:"max_concurrency"`
	MaxPageSize    int        `json:"max_page_size"`
	CacheTTLMS     int64      `json:"cache_ttl_ms"`
}

// target resolves a node ID to its current transport. Static nodes are always present;
// a registered node is present only while its link is up.
func (g *Gateway) target(id string) (n *node, known bool) {
	if n := g.nodes[id]; n != nil {
		return n, true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if l := g.links[id]; l != nil && l.online() {
		return l.node, true
	}
	return nil, false
}

func (g *Gateway) listNodes(ctx context.Context, _ struct{}, _ *mcp.Source) (any, error) {
	token, _ := ctx.Value(principalKey{}).(tokenRecord)
	result := make([]nodeInfo, 0, len(token.Grants))
	for id, accounts := range token.Grants {
		accounts = slices.Clone(accounts)
		slices.Sort(accounts)
		accounts = slices.Compact(accounts)
		actions := slices.Clone(token.WriteActions[id])
		slices.Sort(actions)
		if actions == nil {
			actions = []string{}
		}
		if n := g.nodes[id]; n != nil {
			info := nodeInfo{Node: n.id, Label: n.label, Mode: "pull", Online: true, Accounts: accounts, WriteActions: []string{},
				TimeoutMS: n.timeout.Milliseconds(), MaxConcurrency: cap(n.slots), MaxPageSize: n.pageSize, CacheTTLMS: n.ttl.Milliseconds()}
			if ms := n.lastOK.Load(); ms > 0 {
				seen := time.UnixMilli(ms).UTC()
				info.LastSeen = &seen
			}
			result = append(result, info)
			continue
		}
		if g.nodeAuth == nil {
			continue
		}
		info := nodeInfo{Node: id, Mode: "link", Accounts: accounts, WriteActions: actions}
		g.mu.Lock()
		if l := g.links[id]; l != nil && l.online() {
			seen := time.UnixMilli(l.lastSeen.Load()).UTC()
			info.Label, info.Online, info.LastSeen = l.label, true, &seen
			info.Accounts = intersect(accounts, l.accounts)
			if !l.writeCapable() {
				info.WriteActions = []string{}
			}
			info.TimeoutMS, info.MaxConcurrency = l.node.timeout.Milliseconds(), cap(l.node.slots)
			info.MaxPageSize, info.CacheTTLMS = l.node.pageSize, l.node.ttl.Milliseconds()
		} else if m, ok := g.memo[id]; ok {
			seen := m.lastSeen
			info.Label, info.LastSeen = m.label, &seen
		}
		g.mu.Unlock()
		result = append(result, info)
	}
	slices.SortFunc(result, func(a, b nodeInfo) int {
		if a.Node < b.Node {
			return -1
		}
		if a.Node > b.Node {
			return 1
		}
		return 0
	})
	return result, nil
}

func intersect(a, b []string) []string {
	out := make([]string, 0, len(a))
	for _, item := range a {
		if slices.Contains(b, item) {
			out = append(out, item)
		}
	}
	return out
}

func (g *Gateway) registry() *mcp.Registry {
	r := mcp.NewRegistry(core.Version, "UTC")
	r.SetServerName(mcp.ServerFleet)
	op.MCP(r, op.Operation[*Gateway, struct{}, any]{
		Meta: op.Meta{Name: "list_nodes", Level: mcp.Read, Summary: "List authorized robot nodes (node IDs for every other tool) with label, online state, last_seen, accounts, " +
			"permitted write actions and request limits"},
		Handle: func(ctx context.Context, g *Gateway, _ struct{}) (any, error) {
			return g.listNodes(ctx, struct{}{}, nil)
		},
	}.Bind(g))
	registerTools(g, r)
	registerFleetTools(g, r)
	registerWriteTools(g, r)
	return r
}
