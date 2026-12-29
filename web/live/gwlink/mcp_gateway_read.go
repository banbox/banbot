package gwlink

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

const gatewayReadTimeout = 3 * time.Second

// GatewayReadOption tunes one gateway read registration.
type GatewayReadOption func(*gatewayReadOptions)

type gatewayReadOptions struct{ timeout time.Duration }

// WithReadTimeout replaces the node-side read deadline (3s by default). The deadline an upstream caller sends is
// still honoured when it is earlier. Tests that read large result sets under -race use it so that the outcome
// does not depend on machine load.
func WithReadTimeout(d time.Duration) GatewayReadOption {
	return func(o *gatewayReadOptions) {
		if d > 0 {
			o.timeout = d
		}
	}
}

func newGatewayReadOptions(opts []GatewayReadOption) gatewayReadOptions {
	options := gatewayReadOptions{timeout: gatewayReadTimeout}
	for _, opt := range opts {
		opt(&options)
	}
	return options
}

// RegisterGatewayReadAPI mounts the dedicated gateway transport for one robot.
func RegisterGatewayReadAPI(router fiber.Router, deps *biz.RuntimeDeps, cfg config.GatewayReadConfig, opts ...GatewayReadOption) error {
	return RegisterGatewayRead(router, deps, cfg, nil, opts...)
}

// RegisterGatewayRead is RegisterGatewayReadAPI with the dashboard market feed of the API server.
func RegisterGatewayRead(router fiber.Router, deps *biz.RuntimeDeps, cfg config.GatewayReadConfig, market *common.DashboardMarket, opts ...GatewayReadOption) error {
	if deps == nil || !gateway.ValidIdentity(deps.DefaultAccount) {
		return errors.New("gateway reads require a bound runtime account")
	}
	jwtSecret := ""
	if view := deps.ConfigView(); view != nil && view.APIServer != nil {
		jwtSecret = view.APIServer.JWTSecretKey
	}
	mux, err := NewGatewayReadMux(router, cfg, jwtSecret, opts...)
	if err != nil {
		return err
	}
	return mux.Add(deps, market)
}

// GatewayReadMux is the one gateway read endpoint of a process: it authenticates the gateway and hands each request
// to the reader of the account named in the request, one per bound account runtime.
type GatewayReadMux struct {
	cfg     config.GatewayReadConfig
	options gatewayReadOptions
	secret  string
	mu      sync.RWMutex
	readers map[string]*gatewayReader
}

// NewGatewayReadMux validates the credential and mounts the read route on router. Add binds the accounts.
func NewGatewayReadMux(router fiber.Router, cfg config.GatewayReadConfig, jwtSecret string, opts ...GatewayReadOption) (*GatewayReadMux, error) {
	secret, err := gateway.ReadSecret(cfg.TokenEnv, cfg.TokenFile)
	if err != nil {
		return nil, err
	}
	if secret == jwtSecret && jwtSecret != "" {
		return nil, errors.New("gateway reads require a separate credential")
	}
	m := &GatewayReadMux{cfg: cfg, options: newGatewayReadOptions(opts), secret: secret, readers: map[string]*gatewayReader{}}
	router.Post(gateway.NodeReadPath, m.handle)
	return m, nil
}

// Add binds the runtime of one account to the endpoint.
func (m *GatewayReadMux) Add(deps *biz.RuntimeDeps, market *common.DashboardMarket) error {
	if deps == nil || !gateway.ValidIdentity(deps.DefaultAccount) {
		return errors.New("gateway reads require a bound runtime account")
	}
	boundAccount := deps.DefaultAccount
	subjects, err := gatewayGrantSubjects(m.cfg.Grants, boundAccount)
	if err != nil {
		return err
	}
	h := NewLink(deps)
	h.GatewayRead = true
	g := &gatewayReader{
		link:         h,
		registry:     h.LiveMCPRegistry(market),
		options:      m.options,
		secret:       m.secret,
		expected:     sha256.Sum256([]byte(m.secret)),
		boundAccount: boundAccount,
		subjects:     subjects,
		slots:        make(chan struct{}, 4),
	}
	m.mu.Lock()
	m.readers[boundAccount] = g
	m.mu.Unlock()
	return nil
}

// Remove unbinds an account when its runtime shuts down.
func (m *GatewayReadMux) Remove(account string) {
	m.mu.Lock()
	delete(m.readers, account)
	m.mu.Unlock()
}

// handle picks the reader of the requested account. A request for an account without a reader goes to any reader,
// whose own checks answer it exactly like a request for a foreign account (401 for a bad credential before 403).
func (m *GatewayReadMux) handle(c *fiber.Ctx) error {
	account := c.Get(gateway.AccountHeader)
	m.mu.RLock()
	g := m.readers[account]
	if g == nil {
		for _, name := range slices.Sorted(maps.Keys(m.readers)) {
			g = m.readers[name]
			break
		}
	}
	m.mu.RUnlock()
	if g == nil {
		c.Set(fiber.HeaderCacheControl, "no-store")
		return gatewayReadError(c, fiber.StatusForbidden, "authorization", "account unavailable")
	}
	return g.handle(c)
}

// gatewayGrantSubjects validates the grant table and reports, per subject, whether it may read the bound account.
func gatewayGrantSubjects(grants map[string][]string, boundAccount string) (map[string]bool, error) {
	subjects := make(map[string]bool)
	for subject, accounts := range grants {
		if !gateway.ValidIdentity(subject) {
			return nil, errors.New("invalid gateway grant subject")
		}
		for _, account := range accounts {
			if !gateway.ValidIdentity(account) {
				return nil, errors.New("invalid gateway grant account")
			}
		}
		subjects[subject] = slices.Contains(accounts, boundAccount)
	}
	return subjects, nil
}

// gatewayReader serves the node read endpoint for one bound account.
type gatewayReader struct {
	link         *Link
	registry     *mcp.Registry
	options      gatewayReadOptions
	secret       string
	expected     [sha256.Size]byte
	boundAccount string
	subjects     map[string]bool
	slots        chan struct{}
}

func (g *gatewayReader) handle(c *fiber.Ctx) (err error) {
	defer func() {
		if recover() != nil {
			err = gatewayReadError(c, fiber.StatusInternalServerError, "execution", "operation failed")
		}
	}()
	c.Set(fiber.HeaderCacheControl, "no-store")
	subject, ok, err := g.authenticate(c)
	if !ok {
		return err
	}
	// The gateway credential, subject and bound account were verified above.
	c.Locals("accounts", map[string]string{g.boundAccount: "read"})
	err = g.link.WithStatusAccount(c, func(account string) error {
		return g.serve(c, account, subject)
	})
	if err == nil {
		return nil
	}
	var httpErr *fiber.Error
	if errors.As(err, &httpErr) && httpErr.Code == fiber.StatusForbidden {
		return gatewayReadError(c, fiber.StatusForbidden, "authorization", "account unavailable")
	}
	return gatewayReadError(c, fiber.StatusInternalServerError, "execution", "operation failed")
}

// authenticate checks origin, credential, subject and account headers and returns the verified subject. When
// ok is false the error response was already written and err is the writer's result (nil on success).
func (g *gatewayReader) authenticate(c *fiber.Ctx) (subject string, ok bool, err error) {
	headers := &c.Request().Header
	if len(headers.PeekAll(fiber.HeaderOrigin)) != 0 {
		return "", false, gatewayReadError(c, fiber.StatusForbidden, "authorization", "origin is not allowed")
	}
	auth := headers.PeekAll(fiber.HeaderAuthorization)
	if len(auth) != 1 || !matchesGatewayCredential(auth[0], g.expected) {
		return "", false, gatewayReadError(c, fiber.StatusUnauthorized, "authorization", "unauthorized")
	}
	subject = strings.Clone(c.Get(gateway.SubjectHeader))
	if len(headers.PeekAll(gateway.SubjectHeader)) != 1 || len(headers.PeekAll(gateway.AccountHeader)) != 1 ||
		!g.subjects[subject] || c.Get(gateway.AccountHeader) != g.boundAccount {
		return "", false, gatewayReadError(c, fiber.StatusForbidden, "authorization", "account unavailable")
	}
	return subject, true, nil
}

// serve runs one authenticated read: request validation, deadline, tool call and result sanitising.
func (g *gatewayReader) serve(c *fiber.Ctx, account, subject string) error {
	if ledger := g.link.DashboardLedgerBinding(true); ledger.Mode != "" && ledger.Account.Account != account {
		return gatewayReadError(c, fiber.StatusForbidden, "authorization", "account unavailable")
	}
	headers := &c.Request().Header
	request, ok, err := g.parseRequest(c)
	if !ok {
		return err
	}
	if values := headers.PeekAll(gateway.AuthorizeOnlyHeader); len(values) != 0 {
		if len(values) != 1 || string(values[0]) != "1" {
			return gatewayReadError(c, fiber.StatusBadRequest, "validation", "invalid authorization check")
		}
		c.Set(gateway.AuthorizeOnlyHeader, "1")
		return c.Status(fiber.StatusNoContent).Send(nil)
	}
	select {
	case g.slots <- struct{}{}:
		defer func() { <-g.slots }()
	default:
		return gatewayReadError(c, fiber.StatusTooManyRequests, "rate_limit", "node is busy")
	}
	dataAt := time.Now().UTC()
	deadline, ok, err := g.readDeadline(c, dataAt)
	if !ok {
		return err
	}
	ctx, cancel := context.WithDeadline(c.UserContext(), deadline)
	defer cancel()
	ctx = context.WithValue(ctx, op.PrincipalKey{}, op.Principal{Account: account, Actor: subject, User: subject, Level: mcp.Read})
	var result mcp.Result
	if ctx.Err() == nil {
		result = g.registry.Call(ctx, mcp.Read, request.Name, request.Arguments)
	}
	if ctx.Err() != nil {
		result.Data = nil
		result.Error = &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "timeout", Reason: "node read was interrupted", Retryable: true, RetryAfterMS: 1000}
		return c.JSON(result)
	}
	if result.Error != nil {
		result.Error = sanitizeGatewayToolError(request.Name, result.Error)
		return c.JSON(result)
	}
	data, err := json.Marshal(struct {
		mcp.Result
		DataAt time.Time `json:"data_at"`
	}{Result: result, DataAt: dataAt})
	if err != nil || bytes.Contains(data, []byte(g.secret)) {
		return gatewayReadError(c, fiber.StatusOK, "execution", "operation failed")
	}
	c.Type("json")
	return c.Send(data)
}

// parseRequest decodes the strict JSON body and checks that the tool is exposed on the gateway. When ok is false
// the error response was already written and err is the writer's result (nil on success).
func (g *gatewayReader) parseRequest(c *fiber.Ctx) (request gateway.ReadRequest, ok bool, err error) {
	body := c.BodyRaw()
	if len(body) > 64<<10 {
		return request, false, gatewayReadError(c, fiber.StatusRequestEntityTooLarge, "validation", "request is too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&request) != nil || decoder.Decode(new(any)) != io.EOF ||
		len(request.Arguments) == 0 || request.Arguments[0] != '{' {
		return request, false, gatewayReadError(c, fiber.StatusBadRequest, "validation", "invalid request")
	}
	if !g.registry.IsExposed(request.Name, mcp.ExposeGateway) {
		return request, false, gatewayReadError(c, fiber.StatusForbidden, "authorization", "tool is unavailable")
	}
	return request, true, nil
}

// readDeadline is the node-side timeout, shortened to the upstream deadline header when that is earlier. When ok
// is false the error response was already written and err is the writer's result (nil on success).
func (g *gatewayReader) readDeadline(c *fiber.Ctx, dataAt time.Time) (deadline time.Time, ok bool, err error) {
	deadline = dataAt.Add(g.options.timeout)
	if values := c.Request().Header.PeekAll(gateway.DeadlineHeader); len(values) != 0 {
		upstream, parseErr := time.Parse(time.RFC3339Nano, string(values[0]))
		if len(values) != 1 || parseErr != nil {
			return deadline, false, gatewayReadError(c, fiber.StatusBadRequest, "validation", "invalid read deadline")
		}
		if upstream.Before(deadline) {
			deadline = upstream
		}
	}
	return deadline, true, nil
}

// sanitizeGatewayToolError hides tool error details from gateway callers, keeping only the code.
func sanitizeGatewayToolError(toolName string, toolErr *mcp.ToolError) *mcp.ToolError {
	failure := &mcp.ToolError{
		Code: toolErr.Code, Stage: "execution", Reason: "operation failed",
	}
	if failure.Code == mcp.CodeInvalidArgument {
		failure.Stage, failure.Field, failure.Reason = "validation", "arguments", "invalid arguments"
	}
	if toolName == "get_performance" && failure.Code == mcp.CodeInvalidArgument && toolErr.Stage == "read_limit" {
		failure = gateway.PerformanceRowLimitError()
	}
	return failure
}

func matchesGatewayCredential(header []byte, expected [sha256.Size]byte) bool {
	scheme, credential, ok := bytes.Cut(header, []byte(" "))
	supplied := sha256.Sum256(credential)
	return ok && strings.EqualFold(string(scheme), "Bearer") && subtle.ConstantTimeCompare(expected[:], supplied[:]) == 1
}

func gatewayReadError(c *fiber.Ctx, status int, stage, reason string) error {
	failure := &mcp.ToolError{Code: mcp.CodeInternal, Stage: stage, Reason: reason}
	switch stage {
	case "validation":
		failure.Code = mcp.CodeInvalidArgument
	case "authorization":
		failure.Code = mcp.CodeForbidden
	case "rate_limit":
		failure.Code, failure.Retryable, failure.RetryAfterMS = mcp.CodeRateLimited, true, 1000
	}
	return c.Status(status).JSON(mcp.Result{Error: failure})
}
