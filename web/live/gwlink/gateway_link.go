package gwlink

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"

	"math/big"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/log"
	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

const (
	linkReadTimeout   = gatewayReadTimeout
	linkWriteTimeout  = 10 * time.Second
	linkClockSkew     = 60 * time.Second
	linkReplayTTL     = 2 * linkClockSkew
	linkReplayMax     = 4096
	linkMinBackoff    = time.Second
	linkMaxBackoff    = time.Minute
	linkStableSession = 30 * time.Second
	linkSlots         = 4
)

// RegisterGatewayLink starts the outbound fleet-gateway link of one robot and stops it when ctx ends.
// Writes forwarded by the gateway only file approval requests: the local approval rules and the
// dashboard administrator still decide.
func RegisterGatewayLink(ctx context.Context, deps *biz.RuntimeDeps, cfg config.GatewayLinkConfig) error {
	h := NewLink(deps)
	return h.StartGatewayLink(ctx, cfg, nil)
}

// startGatewayLink validates the configuration and runs the reconnect loop in the background.
// h supplies the approval store used for write requests.
func (h *Link) StartGatewayLink(ctx context.Context, cfg config.GatewayLinkConfig, market *common.DashboardMarket) error {
	l, err := h.NewGatewayLink(cfg, market)
	if err != nil {
		return err
	}
	l.Start(ctx)
	return nil
}

// AccountLink is a started gateway link whose accounts are bound as their runtimes come up.
type AccountLink interface {
	AddAccount(h *Link, market *common.DashboardMarket) error
	RemoveAccount(account string)
}

// StartGatewayLinkShell validates the link settings and starts a link that connects once its first account is
// bound (AddAccount); it stops when ctx ends.
func StartGatewayLinkShell(ctx context.Context, cfg config.GatewayLinkConfig, jwtSecret string) (AccountLink, error) {
	l, err := NewGatewayLinkShell(cfg, jwtSecret)
	if err != nil {
		return nil, err
	}
	l.Start(ctx)
	return l, nil
}

// Start runs the reconnect loop in the background until ctx ends. The loop begins when the link has an account to
// announce: a hello without accounts is rejected by the gateway for good.
func (l *gatewayLink) Start(ctx context.Context) {
	l.mu.Lock()
	l.ctx = ctx
	l.mu.Unlock()
	l.maybeRun()
}

func (l *gatewayLink) maybeRun() {
	l.mu.Lock()
	ctx := l.ctx
	ready := ctx != nil && len(l.members) > 0 && !l.running
	if ready {
		l.running = true
	}
	l.mu.Unlock()
	if ready {
		goroutine.Go(ctx, "gwlink.Link.StartGatewayLink", func() { l.run(ctx) })
	}
}

func (h *Link) NewGatewayLink(cfg config.GatewayLinkConfig, market *common.DashboardMarket) (*gatewayLink, error) {
	secret := ""
	if view := h.Deps.ConfigView(); view != nil && view.APIServer != nil {
		secret = view.APIServer.JWTSecretKey
	}
	l, err := NewGatewayLinkShell(cfg, secret)
	if err != nil {
		return nil, err
	}
	if err := l.AddAccount(h, market); err != nil {
		return nil, err
	}
	return l, nil
}

// NewGatewayLinkShell validates the link settings and returns a link that serves no account yet: AddAccount binds
// the account runtimes of the process, one per account, before or after the link runs. jwtSecret is the
// dashboard's signing key, which must not double as the node token.
func NewGatewayLinkShell(cfg config.GatewayLinkConfig, jwtSecret string) (*gatewayLink, error) {
	if !gateway.ValidIdentity(cfg.NodeID) {
		return nil, errors.New("gateway link requires a valid node_id")
	}
	endpoint, err := gatewayLinkURL(cfg.URL)
	if err != nil {
		return nil, err
	}
	secret, err := gateway.ReadSecret(cfg.TokenEnv, cfg.TokenFile)
	if err != nil || !strings.HasPrefix(secret, gateway.NodeTokenPrefix) {
		return nil, errors.New("gateway link requires a node token with the " + gateway.NodeTokenPrefix + " prefix")
	}
	if secret == jwtSecret && jwtSecret != "" {
		return nil, errors.New("gateway link requires a separate credential")
	}
	if cfg.DashboardURL != "" && !config.ValidDashboardURL(cfg.HelloDashboardURL()) {
		// the gateway rejects the hello of an origin that fails this rule, and the robot would reconnect forever
		return nil, errors.New("invalid gateway link dashboard_url: a bare https:// origin (http:// only for loopback) is required")
	}
	for subject, accounts := range cfg.Grants {
		if !gateway.ValidIdentity(subject) {
			return nil, errors.New("invalid gateway link grant subject")
		}
		for _, account := range accounts {
			if !gateway.ValidIdentity(account) {
				return nil, errors.New("invalid gateway link grant account")
			}
		}
	}
	var writes []string
	contract := gateway.NewContract()
	for _, action := range cfg.WriteActions {
		if !contract.IsWriteAction(action) {
			return nil, errors.New("unsupported gateway link write action")
		}
		if !slices.Contains(writes, action) {
			writes = append(writes, action)
		}
	}
	return &gatewayLink{cfg: cfg, endpoint: endpoint, writes: writes, members: map[string]*linkMember{},
		slots: make(chan struct{}, linkSlots), seen: make(map[string]time.Time)}, nil
}

// AddAccount binds the runtime of one account to the link: the node announces the account in its hello and the
// gateway's reads and filed write requests for it are answered from this runtime. When the link is already online
// it reconnects so the gateway learns the new account.
func (l *gatewayLink) AddAccount(h *Link, market *common.DashboardMarket) error {
	account := h.Deps.DefaultAccount
	if !gateway.ValidIdentity(account) {
		return errors.New("gateway link requires a bound runtime account")
	}
	// A dedicated handler set keeps the gateway-specific read behavior of the shared tools
	// while sharing the approval store of the main API server.
	lh := NewLink(h.Deps)
	lh.GatewayRead = true
	lh.Approvals = h.Approvals
	lh.Fleet = h.Fleet
	l.mu.Lock()
	l.members[account] = &linkMember{h: lh, registry: lh.LiveMCPRegistry(market)}
	l.mu.Unlock()
	l.maybeRun()
	if kick := l.kick.Load(); kick != nil {
		(*kick)()
	}
	return nil
}

// RemoveAccount unbinds an account when its runtime shuts down.
func (l *gatewayLink) RemoveAccount(account string) {
	l.mu.Lock()
	delete(l.members, account)
	l.mu.Unlock()
}

// linkMember is the handler set and tool registry of one bound account.
type linkMember struct {
	h        *Link
	registry *mcp.Registry
}

func (l *gatewayLink) member(account string) *linkMember {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.members[account]
}

func (l *gatewayLink) accounts() []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	names := make([]string, 0, len(l.members))
	for name := range l.members {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// granted reports whether the subject may read the account: every subject may when the link lists no grants.
func (l *gatewayLink) granted(subject, account string) bool {
	if len(l.cfg.Grants) == 0 {
		return true
	}
	return slices.Contains(l.cfg.Grants[subject], account)
}

func gatewayLinkURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" {
		return "", errors.New("gateway link url must be a bare wss:// origin")
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}
	ip, _ := netip.ParseAddr(u.Hostname())
	if u.Scheme != "wss" && !(u.Scheme == "ws" && (ip.IsLoopback() || u.Hostname() == "localhost")) {
		return "", errors.New("gateway link url must use wss:// (ws:// only for loopback)")
	}
	u.Path = gateway.NodeWSPath
	return u.String(), nil
}

type gatewayLink struct {
	cfg      config.GatewayLinkConfig
	endpoint string
	writes   []string
	slots    chan struct{}

	mu      sync.RWMutex
	members map[string]*linkMember
	ctx     context.Context
	running bool
	// kick closes the connection of the current session (nil offline) so that the link reconnects.
	kick atomic.Pointer[func()]

	seenMu sync.Mutex
	seen   map[string]time.Time
	skewMS atomic.Int64
}

func (l *gatewayLink) run(ctx context.Context) {
	backoff := linkMinBackoff
	for ctx.Err() == nil {
		started := time.Now()
		err := l.session(ctx)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) >= linkStableSession {
			backoff = linkMinBackoff
		}
		var bye *byeError
		if errors.As(err, &bye) && bye.permanent() {
			// the same hello is rejected every time: retrying only hammers the gateway
			log.Error("gateway link stopped: the gateway rejected this node's hello; fix the gateway_link settings or the node token and restart",
				zap.String("node", l.cfg.NodeID), zap.String("code", bye.code), zap.String("reason", bye.reason))
			return
		}
		log.Warn("gateway link disconnected", zap.String("node", l.cfg.NodeID), zap.String("reason", linkReason(err)))
		wait := backoff
		if n, rerr := rand.Int(rand.Reader, big.NewInt(int64(backoff/4)+1)); rerr == nil {
			wait += time.Duration(n.Int64())
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		backoff = min(backoff*2, linkMaxBackoff)
	}
}

// linkReason never includes URLs or credentials from the underlying error.
func linkReason(err error) string {
	var bye *byeError
	switch {
	case err == nil:
		return "closed"
	case errors.As(err, &bye):
		return "gateway said " + bye.code
	case errors.Is(err, errLinkAuth):
		return "unauthorized"
	default:
		return "connection lost"
	}
}

var errLinkAuth = errors.New("gateway rejected the node token")

type byeError struct{ code, reason string }

func (e *byeError) Error() string { return "gateway closed the link: " + e.code }

// permanent reports a rejection that repeats until the configuration changes ("rejected": the hello is invalid
// or the account is not bound to the node token). Other codes (replaced, timeout, revoked, protocol, shutdown)
// are transient.
func (e *byeError) permanent() bool { return e.code == "rejected" }

func (l *gatewayLink) session(ctx context.Context) error {
	secret, err := gateway.ReadSecret(l.cfg.TokenEnv, l.cfg.TokenFile)
	if err != nil {
		return err
	}
	dialer := websocket.Dialer{Proxy: http.ProxyFromEnvironment, HandshakeTimeout: 10 * time.Second, Subprotocols: []string{gateway.NodeProtocol}}
	header := http.Header{"Authorization": {"Bearer " + secret}}
	conn, res, err := dialer.DialContext(ctx, l.endpoint, header)
	if err != nil {
		if res != nil && (res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden) {
			return errLinkAuth
		}
		return err
	}
	conn.SetReadLimit(gateway.MaxFrameBytes)
	var writeMu sync.Mutex
	send := func(f gateway.Frame) error {
		raw, err := json.Marshal(f)
		if err != nil || len(raw) > gateway.MaxFrameBytes {
			return errors.New("invalid frame")
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		return conn.WriteMessage(websocket.TextMessage, raw)
	}
	stop := context.AfterFunc(ctx, func() {
		_ = send(gateway.Frame{Type: gateway.FrameBye, Code: "shutdown"})
		_ = conn.Close()
	})
	defer stop()
	defer conn.Close()
	reconnect := func() { _ = conn.Close() }
	l.kick.Store(&reconnect)
	defer l.kick.CompareAndSwap(&reconnect, nil)

	accounts := l.accounts()
	if len(accounts) == 0 {
		return errors.New("no account is bound to the link")
	}
	hello := gateway.Frame{Type: gateway.FrameHello, Version: 1, NodeID: l.cfg.NodeID, Label: l.cfg.Label, Accounts: accounts,
		DashboardURL: l.cfg.HelloDashboardURL(), BotVersion: core.Version, WriteActions: l.writes, MaxInflight: linkSlots}
	if err := send(hello); err != nil {
		return err
	}
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	var reply gateway.Frame
	if _, raw, err := conn.ReadMessage(); err != nil || json.Unmarshal(raw, &reply) != nil {
		return errors.New("no hello from gateway")
	}
	if reply.Type == gateway.FrameBye {
		return &byeError{clipCode(reply.Code), clipText(reply.Reason, 120)}
	}
	if reply.Type != gateway.FrameHello || reply.NodeID != l.cfg.NodeID {
		return errors.New("unexpected hello")
	}
	l.skewMS.Store(reply.ServerTimeMS - time.Now().UnixMilli())
	log.Info("gateway link online", zap.String("node", l.cfg.NodeID), zap.Strings("accounts", l.accounts()))
	for {
		// The gateway pings every 15 seconds; silence for 45 seconds means the link is dead.
		_ = conn.SetReadDeadline(time.Now().Add(gateway.OfflineAfter))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var f gateway.Frame
		if json.Unmarshal(raw, &f) != nil {
			return errors.New("invalid frame")
		}
		switch f.Type {
		case gateway.FramePing:
			if err := send(gateway.Frame{Type: gateway.FramePong, ID: f.ID}); err != nil {
				return err
			}
		case gateway.FramePong:
		case gateway.FrameBye:
			return &byeError{clipCode(f.Code), clipText(f.Reason, 120)}
		case gateway.FrameReq:
			select {
			case l.slots <- struct{}{}:
				goroutine.Go(ctx, "gwlink.gatewayLink.session", func() {
					defer func() { <-l.slots }()
					res := l.Handle(ctx, f)
					_ = send(res)
				})
			default:
				_ = send(linkError(f.ID, http.StatusTooManyRequests, mcp.CodeRateLimited, "rate_limit", "node is busy"))
			}
		default:
			return errors.New("unexpected frame")
		}
	}
}

func clipCode(s string) string { return clipText(s, 32) }

func clipText(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

func linkError(id string, status int, code, stage, reason string) gateway.Frame {
	failure := &mcp.ToolError{Code: code, Stage: stage, Reason: reason}
	if code == mcp.CodeRateLimited {
		failure.Retryable, failure.RetryAfterMS = true, 1000
	}
	body, _ := json.Marshal(mcp.Result{Error: failure})
	return gateway.Frame{Type: gateway.FrameRes, ID: id, Status: status, Body: body}
}

// remember records an ID once. It reports false for a replay or when the table is full.
func (l *gatewayLink) remember(key string, now time.Time) (fresh, full bool) {
	l.seenMu.Lock()
	defer l.seenMu.Unlock()
	if len(l.seen) >= linkReplayMax {
		for k, at := range l.seen {
			if now.Sub(at) > linkReplayTTL {
				delete(l.seen, k)
			}
		}
		if len(l.seen) >= linkReplayMax {
			return false, true
		}
	}
	if at, ok := l.seen[key]; ok && now.Sub(at) <= linkReplayTTL {
		return false, false
	}
	l.seen[key] = now
	return true, false
}

// handle answers one request frame. The checks mirror the HTTP gateway-read endpoint and add
// replay protection and the write allowlist.
func (l *gatewayLink) Handle(ctx context.Context, f gateway.Frame) (out gateway.Frame) {
	defer func() {
		if recover() != nil {
			out = linkError(f.ID, http.StatusInternalServerError, mcp.CodeInternal, "execution", "operation failed")
		}
	}()
	now := time.Now()
	if f.ID == "" || len(f.ID) > 64 || f.TS == 0 {
		return linkError(f.ID, http.StatusBadRequest, mcp.CodeInvalidArgument, "validation", "invalid request")
	}
	frameTime := time.UnixMilli(f.TS)
	adjusted := now.Add(time.Duration(l.skewMS.Load()) * time.Millisecond)
	if d := adjusted.Sub(frameTime); d > linkClockSkew || d < -linkClockSkew {
		return linkError(f.ID, http.StatusConflict, mcp.CodeForbidden, "replay", "request timestamp is outside the accepted window")
	}
	if f.Write && (len(f.Nonce) < 16 || len(f.Nonce) > 64) {
		return linkError(f.ID, http.StatusBadRequest, mcp.CodeInvalidArgument, "validation", "write requests require a nonce")
	}
	keys := []string{"id:" + f.ID}
	if f.Nonce != "" {
		keys = append(keys, "nonce:"+f.Nonce)
	}
	for _, key := range keys {
		fresh, full := l.remember(key, now)
		if full {
			return linkError(f.ID, http.StatusTooManyRequests, mcp.CodeRateLimited, "rate_limit", "node is busy")
		}
		if !fresh {
			return linkError(f.ID, http.StatusConflict, mcp.CodeForbidden, "replay", "request was already processed")
		}
	}
	member := l.member(f.Account)
	if !gateway.ValidIdentity(f.Subject) || member == nil || !l.granted(f.Subject, f.Account) {
		return linkError(f.ID, http.StatusForbidden, mcp.CodeForbidden, "authorization", "account unavailable")
	}
	if ledger := member.h.DashboardLedgerBinding(true); ledger.Mode != "" && ledger.Account.Account != f.Account {
		return linkError(f.ID, http.StatusForbidden, mcp.CodeForbidden, "authorization", "account unavailable")
	}
	if len(f.Arguments) == 0 || f.Arguments[0] != '{' || len(f.Arguments) > 64<<10 {
		return linkError(f.ID, http.StatusBadRequest, mcp.CodeInvalidArgument, "validation", "invalid request")
	}
	if f.Write {
		return l.handleWrite(ctx, f, member, now)
	}
	return l.handleRead(ctx, f, member, now)
}

func (l *gatewayLink) deadline(f gateway.Frame, now time.Time, limit time.Duration) (time.Time, bool) {
	deadline := now.Add(limit)
	if f.Deadline != "" {
		upstream, err := time.Parse(time.RFC3339Nano, f.Deadline)
		if err != nil {
			return time.Time{}, false
		}
		if upstream.Before(deadline) {
			deadline = upstream
		}
	}
	return deadline, true
}

func (l *gatewayLink) handleRead(ctx context.Context, f gateway.Frame, m *linkMember, now time.Time) gateway.Frame {
	if !m.registry.IsExposed(f.Name, mcp.ExposeGateway) {
		return linkError(f.ID, http.StatusForbidden, mcp.CodeForbidden, "authorization", "tool is unavailable")
	}
	if f.AuthorizeOnly {
		return gateway.Frame{Type: gateway.FrameRes, ID: f.ID, Status: http.StatusNoContent, Ack: true}
	}
	deadline, ok := l.deadline(f, now, linkReadTimeout)
	if !ok {
		return linkError(f.ID, http.StatusBadRequest, mcp.CodeInvalidArgument, "validation", "invalid read deadline")
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	identity := op.Principal{Account: f.Account, Actor: f.Subject, User: f.Subject, Level: mcp.Read}
	ctx = context.WithValue(ctx, op.PrincipalKey{}, identity)
	var result mcp.Result
	if ctx.Err() == nil {
		result = m.registry.Call(ctx, mcp.Read, f.Name, f.Arguments)
	}
	if ctx.Err() != nil {
		result.Data = nil
		result.Error = &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "timeout", Reason: "node read was interrupted", Retryable: true, RetryAfterMS: 1000}
		return l.reply(f.ID, http.StatusOK, result)
	}
	if result.Error != nil {
		failure := &mcp.ToolError{Code: result.Error.Code, Stage: "execution", Reason: "operation failed"}
		if failure.Code == mcp.CodeInvalidArgument {
			failure.Stage, failure.Field, failure.Reason = "validation", "arguments", "invalid arguments"
		}
		if f.Name == "get_performance" && failure.Code == mcp.CodeInvalidArgument && result.Error.Stage == "read_limit" {
			failure = gateway.PerformanceRowLimitError()
		}
		result.Error = failure
		return l.reply(f.ID, http.StatusOK, result)
	}
	body, err := json.Marshal(struct {
		mcp.Result
		DataAt time.Time `json:"data_at"`
	}{Result: result, DataAt: now.UTC()})
	if err != nil {
		return linkError(f.ID, http.StatusOK, mcp.CodeInternal, "execution", "operation failed")
	}
	return gateway.Frame{Type: gateway.FrameRes, ID: f.ID, Status: http.StatusOK, Body: body}
}

func (l *gatewayLink) handleWrite(ctx context.Context, f gateway.Frame, m *linkMember, now time.Time) gateway.Frame {
	allowed := slices.Contains(l.writes, f.Name) || len(l.writes) > 0 && (f.Name == "get_operation" || f.Name == "list_operations")
	if !allowed || !m.registry.IsExposed(f.Name, mcp.ExposeGatewayWrite) {
		return linkError(f.ID, http.StatusForbidden, mcp.CodeForbidden, "authorization", "action is not accepted from the gateway")
	}
	var probe map[string]json.RawMessage
	if json.Unmarshal(f.Arguments, &probe) != nil {
		return linkError(f.ID, http.StatusBadRequest, mcp.CodeInvalidArgument, "validation", "invalid request")
	}
	if raw, ok := probe["confirm"]; ok && !bytes.Equal(bytes.TrimSpace(raw), []byte("false")) {
		return linkError(f.ID, http.StatusForbidden, mcp.CodeForbidden, "confirmation", "approve through the dashboard")
	}
	deadline, ok := l.deadline(f, now, linkWriteTimeout)
	if !ok {
		return linkError(f.ID, http.StatusBadRequest, mcp.CodeInvalidArgument, "validation", "invalid request deadline")
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	// The applicant is a local principal derived from the gateway subject; local users and
	// approvals.rules decide whether it may file the request. Nothing here approves it.
	user := "gateway:" + f.Subject
	ctx = context.WithValue(ctx, op.PrincipalKey{}, op.Principal{Account: f.Account, Actor: user + "/" + l.cfg.NodeID, User: user, Level: mcp.Trade})
	result := m.registry.Call(ctx, mcp.Trade, f.Name, f.Arguments)
	return l.reply(f.ID, http.StatusOK, result)
}

func (l *gatewayLink) reply(id string, status int, result mcp.Result) gateway.Frame {
	body, err := json.Marshal(result)
	if err != nil || len(body) > gateway.MaxFrameBytes-4096 {
		return linkError(id, http.StatusOK, mcp.CodeInternal, "execution", "operation failed")
	}
	return gateway.Frame{Type: gateway.FrameRes, ID: id, Status: status, Body: body}
}
