package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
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
	label                string
	link                 *link // non-nil for a node that registered over the reverse WebSocket
	lastOK               atomic.Int64
	timeout, ttl         time.Duration
	pageSize             int
	slots                chan struct{}
	client               *http.Client
	mu                   sync.Mutex
	cache                map[cacheKey]snapshot
	active               map[grantKey]*grantReads
}

type grantKey struct{ subject, account string }

type cacheKey struct {
	grantKey
	digest, tool, arguments string
}

type grantReads struct {
	count int
}

type snapshot struct {
	result      nodeResult
	updatedAt   time.Time
	nextCursor *string
}

type nodeResult struct {
	Source json.RawMessage `json:"source"`
	Data   json.RawMessage `json:"data"`
	DataAt *time.Time      `json:"data_at"`
	Error  *mcp.ToolError  `json:"error"`
}

type response struct {
	Node        string          `json:"node"`
	Account     string          `json:"account"`
	UpdatedAt   time.Time       `json:"updated_at"`
	DataAt      *time.Time      `json:"data_at"`
	Cached      bool            `json:"cached"`
	Source      json.RawMessage `json:"source"`
	Data        json.RawMessage `json:"data"`
	nextCursor *string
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
	key := cacheKey{grantKey{token.Subject, account}, token.Digest, tool, string(args)}
	n.mu.Lock()
	if n.active == nil {
		n.active = make(map[grantKey]*grantReads)
	}
	active := n.active[key.grantKey]
	if active == nil {
		active = &grantReads{}
		n.active[key.grantKey] = active
	}
	active.count++
	cached, ok := n.cache[key]
	probe := ok && time.Since(cached.updatedAt) < n.ttl
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		active.count--
		if active.count == 0 && n.active[key.grantKey] == active {
			delete(n.active, key.grantKey)
		}
		n.mu.Unlock()
	}()

	result, confirmed, failure := n.request(ctx, key.grantKey, body, probe)
	if confirmed && time.Since(cached.updatedAt) >= n.ttl {
		// The original TTL can expire while the authorization check is in flight.
		result, confirmed, failure = n.request(ctx, key.grantKey, body, false)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if failure != nil {
		if failure.Stage == "authorization" || probe && (failure.Code == mcp.CodeUnavailable || failure.Code == mcp.CodeInternal) {
			// A node grant covers all tools and upstream tokens for this subject and account.
			for entry := range n.cache {
				if entry.grantKey == key.grantKey {
					delete(n.cache, entry)
				}
			}
			delete(n.active, key.grantKey)
		}
		return response{}, failure
	}
	if n.active[key.grantKey] != active {
		return response{}, toolError("authorization", "account", "node authorization changed during the read")
	}
	if ctx.Err() != nil {
		return response{}, nodeFailure(ctx)
	}
	if confirmed {
		return n.response(account, cached, true), nil
	}
	snap := snapshot{result: result, updatedAt: time.Now().UTC()}
	if tool == listOrders {
		var page struct {
			NextCursor *string `json:"next_cursor"`
		}
		if err := json.Unmarshal(result.Source, &page); err != nil || page.NextCursor != nil && (*page.NextCursor == "" || len(*page.NextCursor) > 256) {
			return response{}, unavailable()
		}
		snap.nextCursor = page.NextCursor
	}
	if n.ttl > 0 {
		n.store(key, snap)
	}
	return n.response(account, snap, false), nil
}

// reply is a transport-independent node answer that mirrors the HTTP read endpoint.
type reply struct {
	status int
	ack    bool
	body   []byte
}

func (n *node) exchange(ctx context.Context, grant grantKey, body []byte, probe bool) (reply, error) {
	if n.link != nil {
		var request ReadRequest
		if err := json.Unmarshal(body, &request); err != nil {
			return reply{}, err
		}
		deadline, _ := ctx.Deadline()
		return n.link.call(ctx, Frame{Type: FrameReq, Name: request.Name, Arguments: request.Arguments,
			Subject: grant.subject, Account: grant.account, AuthorizeOnly: probe, Deadline: deadlineText(deadline)})
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.endpoint, bytes.NewReader(body))
	if err != nil {
		return reply{}, err
	}
	req.Header.Set("Authorization", "Bearer "+n.secret)
	req.Header.Set(SubjectHeader, grant.subject)
	req.Header.Set(AccountHeader, grant.account)
	req.Header.Set("Content-Type", "application/json")
	if deadline, ok := ctx.Deadline(); ok {
		req.Header.Set(DeadlineHeader, deadline.UTC().Format(time.RFC3339Nano))
	}
	if probe {
		req.Header.Set(AuthorizeOnlyHeader, "1")
		req.Header.Set("Cache-Control", "no-cache, no-store")
	}
	res, err := n.client.Do(req)
	if err != nil {
		return reply{}, err
	}
	defer res.Body.Close()
	out := reply{status: res.StatusCode}
	if values := res.Header.Values(AuthorizeOnlyHeader); len(values) == 1 && values[0] == "1" {
		out.ack = true
	}
	if res.StatusCode == http.StatusOK {
		out.body, err = io.ReadAll(io.LimitReader(res.Body, maxNodeResponse+1))
		if err != nil {
			return reply{}, err
		}
	}
	return out, nil
}

func deadlineText(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func (n *node) request(ctx context.Context, grant grantKey, body []byte, probe bool) (nodeResult, bool, *mcp.ToolError) {
	rep, err := n.exchange(ctx, grant, body, probe)
	if err != nil {
		return nodeResult{}, false, nodeFailure(ctx)
	}
	switch rep.status {
	case http.StatusOK:
		// Older nodes ignore the probe header and return a newly authorized read.
	case http.StatusNoContent:
		if probe && rep.ack {
			return nodeResult{}, true, nil
		}
		return nodeResult{}, false, unavailable()
	case http.StatusUnauthorized, http.StatusForbidden:
		return nodeResult{}, false, toolError("authorization", "account", "node denied the read")
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
		return nodeResult{}, false, toolError("validation", "arguments", "node rejected read arguments")
	case http.StatusTooManyRequests:
		return nodeResult{}, false, nodeBusy()
	default:
		return nodeResult{}, false, unavailable()
	}
	raw := rep.body
	var result nodeResult
	if len(raw) > maxNodeResponse || n.secret != "" && bytes.Contains(raw, []byte(n.secret)) || json.Unmarshal(raw, &result) != nil {
		return nodeResult{}, false, unavailable()
	}
	if result.Error != nil {
		return nodeResult{}, false, nodeToolFailure(result.Error)
	}
	if !jsonObject(result.Source) || len(result.Data) == 0 {
		return nodeResult{}, false, unavailable()
	}
	if result.DataAt != nil {
		if result.DataAt.IsZero() {
			return nodeResult{}, false, unavailable()
		}
		utc := result.DataAt.UTC()
		result.DataAt = &utc
	}
	n.lastOK.Store(time.Now().UnixMilli())
	return result, false, nil
}

func jsonObject(raw json.RawMessage) bool { return len(raw) != 0 && raw[0] == '{' }

func (n *node) response(account string, snap snapshot, cached bool) response {
	return response{n.id, account, snap.updatedAt, snap.result.DataAt, cached, snap.result.Source, snap.result.Data, snap.nextCursor}
}

// store is called with n.mu held.
func (n *node) store(key cacheKey, value snapshot) {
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

func nodeFailure(ctx context.Context) *mcp.ToolError {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return retryableUnavailable("timeout", "node read exceeded its timeout")
	}
	return unavailable()
}

func unavailable() *mcp.ToolError {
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
	case failure.Code == mcp.CodeForbidden || failure.Stage == "authorization":
		return toolError("authorization", "account", "node denied the read")
	case failure.Code == mcp.CodeInvalidArgument && failure.Stage == "read_limit":
		return PerformanceRowLimitError()
	case failure.Code == mcp.CodeInvalidArgument || failure.Code == "" && failure.Stage == "validation":
		return toolError("validation", "arguments", "node rejected read arguments")
	case failure.Code == mcp.CodeRateLimited:
		return nodeBusy()
	case failure.Code == mcp.CodeUnavailable && failure.Stage == "timeout":
		return retryableUnavailable("timeout", "node read exceeded its timeout")
	case failure.Code == mcp.CodeUnavailable:
		return retryableUnavailable("execution", "node could not complete the read")
	default:
		return &mcp.ToolError{Code: mcp.CodeInternal, Stage: "execution", Field: "node", Reason: "node could not complete the read"}
	}
}

func toolError(stage, field, reason string) *mcp.ToolError {
	return &mcp.ToolError{Stage: stage, Field: field, Reason: reason}
}

func offlineError() *mcp.ToolError {
	return retryableUnavailable("offline", "node is offline; it will be reachable again when the robot reconnects")
}
