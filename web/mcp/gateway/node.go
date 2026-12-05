package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/banbox/banbot/web/mcp"
)

const (
	maxNodeRequest  = 16 << 10
	maxNodeResponse = 1 << 20
	maxCacheEntries = 8
)

type node struct {
	id, endpoint, secret string
	timeout, ttl         time.Duration
	pageSize             int
	slots                chan struct{}
	client               *http.Client
	mu                   sync.Mutex
	cache                map[cacheKey]snapshot
}

type cacheKey struct{ digest, subject, account, tool, arguments string }

type snapshot struct {
	result    nodeResult
	updatedAt time.Time
}

type nodeResult struct {
	Source json.RawMessage `json:"source"`
	Data   json.RawMessage `json:"data"`
	Error  *mcp.ToolError  `json:"error"`
}

type response struct {
	Node      string          `json:"node"`
	Account   string          `json:"account"`
	UpdatedAt time.Time       `json:"updated_at"`
	Cached    bool            `json:"cached"`
	Source    json.RawMessage `json:"source"`
	Data      json.RawMessage `json:"data"`
}

func nodeClient(concurrency int) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			MaxConnsPerHost: concurrency, MaxIdleConns: concurrency, MaxIdleConnsPerHost: concurrency,
			IdleConnTimeout: 30 * time.Second, MaxResponseHeaderBytes: 16 << 10,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func (n *node) read(ctx context.Context, token tokenRecord, account, tool string, args json.RawMessage) (any, error) {
	key := cacheKey{token.Digest, token.Subject, account, tool, string(args)}
	if n.ttl > 0 {
		n.mu.Lock()
		cached, ok := n.cache[key]
		n.mu.Unlock()
		if ok && time.Since(cached.updatedAt) < n.ttl {
			return n.response(account, cached, true), nil
		}
	}
	select {
	case n.slots <- struct{}{}:
		defer func() { <-n.slots }()
	default:
		return nil, toolError("busy", "node", "node concurrent request limit reached")
	}
	ctx, cancel := context.WithTimeout(ctx, n.timeout)
	defer cancel()
	body, err := json.Marshal(ReadRequest{tool, args})
	if err != nil || len(body) > maxNodeRequest {
		return nil, toolError("validation", "arguments", "invalid read arguments")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, unavailable()
	}
	req.Header.Set("Authorization", "Bearer "+n.secret)
	req.Header.Set(SubjectHeader, token.Subject)
	req.Header.Set(AccountHeader, account)
	req.Header.Set("Content-Type", "application/json")
	res, err := n.client.Do(req)
	if err != nil {
		return nil, nodeFailure(ctx)
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusOK:
	case http.StatusForbidden:
		return nil, toolError("authorization", "account", "node denied the subject or account")
	case http.StatusTooManyRequests:
		return nil, toolError("busy", "node", "node concurrent request limit reached")
	default:
		return nil, unavailable()
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxNodeResponse+1))
	if err != nil {
		return nil, nodeFailure(ctx)
	}
	var result nodeResult
	if len(raw) > maxNodeResponse || bytes.Contains(raw, []byte(n.secret)) || json.Unmarshal(raw, &result) != nil || !jsonObject(result.Source) {
		return nil, unavailable()
	}
	if result.Error != nil {
		if result.Error.Stage == "validation" {
			return nil, toolError("validation", "arguments", "node rejected read arguments")
		}
		return nil, toolError("execution", "node", "node could not complete the read")
	}
	if len(result.Data) == 0 {
		return nil, unavailable()
	}
	snap := snapshot{result, time.Now().UTC()}
	if n.ttl > 0 {
		n.store(key, snap)
	}
	return n.response(account, snap, false), nil
}

func jsonObject(raw json.RawMessage) bool { return len(raw) != 0 && raw[0] == '{' }

func (n *node) response(account string, snap snapshot, cached bool) response {
	return response{n.id, account, snap.updatedAt, cached, snap.result.Source, snap.result.Data}
}

func (n *node) store(key cacheKey, value snapshot) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, exists := n.cache[key]; !exists && len(n.cache) >= maxCacheEntries {
		oldest := key
		for candidate, snap := range n.cache {
			if oldest == key || snap.updatedAt.Before(n.cache[oldest].updatedAt) {
				oldest = candidate
			}
		}
		delete(n.cache, oldest)
	}
	n.cache[key] = value
}

func nodeFailure(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return toolError("timeout", "node", "node read exceeded its timeout")
	}
	return unavailable()
}

func unavailable() error {
	return toolError("unavailable", "node", "node read endpoint is unavailable")
}

func toolError(stage, field, reason string) *mcp.ToolError {
	return &mcp.ToolError{Stage: stage, Field: field, Reason: reason}
}
