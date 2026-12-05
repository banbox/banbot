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
	result      nodeResult
	updatedAt   time.Time
	nextOrderID *int
}

type nodeResult struct {
	Source json.RawMessage `json:"source"`
	Data   json.RawMessage `json:"data"`
	Error  *mcp.ToolError  `json:"error"`
}

type response struct {
	Node        string          `json:"node"`
	Account     string          `json:"account"`
	UpdatedAt   time.Time       `json:"updated_at"`
	Cached      bool            `json:"cached"`
	Source      json.RawMessage `json:"source"`
	Data        json.RawMessage `json:"data"`
	nextOrderID *int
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

func (n *node) read(ctx context.Context, token tokenRecord, account, tool string, args json.RawMessage) (response, error) {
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
		return response{}, nodeBusy()
	}
	ctx, cancel := context.WithTimeout(ctx, n.timeout)
	defer cancel()
	body, err := json.Marshal(ReadRequest{tool, args})
	if err != nil || len(body) > maxNodeRequest {
		return response{}, toolError("validation", "arguments", "invalid read arguments")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.endpoint, bytes.NewReader(body))
	if err != nil {
		return response{}, unavailable()
	}
	req.Header.Set("Authorization", "Bearer "+n.secret)
	req.Header.Set(SubjectHeader, token.Subject)
	req.Header.Set(AccountHeader, account)
	req.Header.Set("Content-Type", "application/json")
	res, err := n.client.Do(req)
	if err != nil {
		return response{}, nodeFailure(ctx)
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		return response{}, toolError("authorization", "account", "node denied the read")
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
		return response{}, toolError("validation", "arguments", "node rejected read arguments")
	case http.StatusTooManyRequests:
		return response{}, nodeBusy()
	default:
		return response{}, unavailable()
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxNodeResponse+1))
	if err != nil {
		return response{}, nodeFailure(ctx)
	}
	var result nodeResult
	if len(raw) > maxNodeResponse || bytes.Contains(raw, []byte(n.secret)) || json.Unmarshal(raw, &result) != nil {
		return response{}, unavailable()
	}
	if result.Error != nil {
		return response{}, nodeToolFailure(result.Error)
	}
	if !jsonObject(result.Source) || len(result.Data) == 0 {
		return response{}, unavailable()
	}
	snap := snapshot{result: result, updatedAt: time.Now().UTC()}
	if tool == listOrders {
		var page struct {
			NextCursor *int `json:"next_cursor"`
		}
		if err := json.Unmarshal(result.Source, &page); err != nil || page.NextCursor != nil && *page.NextCursor <= 0 {
			return response{}, unavailable()
		}
		snap.nextOrderID = page.NextCursor
	}
	if n.ttl > 0 {
		n.store(key, snap)
	}
	return n.response(account, snap, false), nil
}

func jsonObject(raw json.RawMessage) bool { return len(raw) != 0 && raw[0] == '{' }

func (n *node) response(account string, snap snapshot, cached bool) response {
	return response{n.id, account, snap.updatedAt, cached, snap.result.Source, snap.result.Data, snap.nextOrderID}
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
		return retryableUnavailable("timeout", "node read exceeded its timeout")
	}
	return unavailable()
}

func unavailable() error {
	return retryableUnavailable("unavailable", "node read endpoint is unavailable")
}

func retryableUnavailable(stage, reason string) *mcp.ToolError {
	return &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: stage, Field: "node", Reason: reason, Retryable: true, RetryAfterMS: 1000}
}

func nodeBusy() *mcp.ToolError {
	return toolError("rate_limit", "node", "node concurrent request limit reached")
}

func nodeToolFailure(failure *mcp.ToolError) *mcp.ToolError {
	switch {
	case failure.Code == mcp.CodeInvalidArgument || failure.Code == "" && failure.Stage == "validation":
		return toolError("validation", "arguments", "node rejected read arguments")
	case failure.Code == mcp.CodeForbidden:
		return toolError("authorization", "account", "node denied the read")
	case failure.Code == mcp.CodeRateLimited:
		return nodeBusy()
	case failure.Code == mcp.CodeUnavailable:
		return retryableUnavailable("execution", "node could not complete the read")
	default:
		return &mcp.ToolError{Code: mcp.CodeInternal, Stage: "execution", Field: "node", Reason: "node could not complete the read"}
	}
}

func toolError(stage, field, reason string) *mcp.ToolError {
	return &mcp.ToolError{Stage: stage, Field: field, Reason: reason}
}
