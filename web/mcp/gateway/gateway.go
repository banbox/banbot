package gateway

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
)

type Gateway struct {
	listen string
	nodes  map[string]*node
	auth   tokenStore
}

type principalKey struct{}

func (g *Gateway) Handler() http.Handler {
	transport := g.registry().StatelessHTTP(mcp.Read)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != mcp.HTTPPath || r.URL.RawPath != "" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		if len(r.Header.Values("Origin")) != 0 {
			http.Error(w, "Origin is not allowed", http.StatusForbidden)
			return
		}
		token, ok := g.auth.authenticate(r)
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
	go func() { done <- server.Serve(listener) }()
	defer func() {
		for _, n := range g.nodes {
			n.client.CloseIdleConnections()
		}
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
		}
		<-done
		return nil
	}
}

type nodeInfo struct {
	Node           string   `json:"node"`
	Accounts       []string `json:"accounts"`
	TimeoutMS      int64    `json:"timeout_ms"`
	MaxConcurrency int      `json:"max_concurrency"`
	MaxPageSize    int      `json:"max_page_size"`
	CacheTTLMS     int64    `json:"cache_ttl_ms"`
}

func (g *Gateway) listNodes(ctx context.Context, _ struct{}, _ *mcp.Source) (any, error) {
	token, _ := ctx.Value(principalKey{}).(tokenRecord)
	result := make([]nodeInfo, 0, len(token.Grants))
	for id, accounts := range token.Grants {
		if n := g.nodes[id]; n != nil {
			accounts = slices.Clone(accounts)
			slices.Sort(accounts)
			result = append(result, nodeInfo{n.id, slices.Compact(accounts), n.timeout.Milliseconds(), cap(n.slots), n.pageSize, n.ttl.Milliseconds()})
		}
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

func (g *Gateway) registry() *mcp.Registry {
	r := mcp.NewRegistry(core.Version, "UTC")
	mcp.Register(r, "list_nodes", "List authorized robot nodes and accounts with their request limits", mcp.Read, g.listNodes)
	registerTools(g, r)
	return r
}
