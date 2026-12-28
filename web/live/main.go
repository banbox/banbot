package live

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	dataspider "github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/pkg/sysx"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/credential"
	"github.com/banbox/banbot/web/live/advice"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/banbox/banbot/web/live/gwlink"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/ui"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/fiber/v2/middleware/recover"
	"github.com/valyala/fasthttp"
	"go.uber.org/zap"
)

type ServerLifecycle interface {
	OnClose(func())
	OnCloseWait(func())
}

// apiServer is the dashboard API server of one run. It binds one port and serves every account runtime attached
// to it: the shared routes (login, chart data, the public pairing exchange, the gateway read endpoint, the static UI)
// are mounted once, and every other /api route is dispatched to the handler set of the account named by the request
// (X-Account header; the `account` query of /api/inspect_result). Each account keeps the handler set, order state
// and approval journal of its own runtime, so the single-writer-per-account rule is untouched; authentication, the
// WebSocket hub, the gateway link and the process-wide user table are single.
type apiServer struct {
	root   *config.Config
	fleet  *common.Fleet
	mu     sync.Mutex
	built  bool
	failed *errs.Error
	cfg    *config.APIServerConfig

	app      *fiber.App
	hub      *base.WsHub
	front    *apiHandlers // the handler set of the first attached account: serves the shared routes
	gwRead   *gwlink.GatewayReadMux
	gwLink   gwlink.AccountLink
	members  map[string]*member
	primary  *member // answers the requests that name no account or an unknown one
	refs     int
	plainLog sync.Once

	done           chan struct{}
	shutdownDone   chan struct{}
	stopOnce       sync.Once
	shutdownFinish sync.Once
	stateMu        sync.Mutex
	listenFinished bool
	shutdownStart  bool
}

// ApiServer exposes the lifecycle owner without exposing its implementation fields.
type ApiServer = apiServer

// Server is the shared dashboard server of a run: robots attach their account runtimes to it.
type Server = apiServer

// member is one attached account runtime: its handler set, the private router that serves its account routes and
// the dispatcher's entry to it.
type member struct {
	account       string
	deps          *biz.RuntimeDeps
	handlers      *apiHandlers
	inner         *fiber.App
	serve         fasthttp.RequestHandler
	market        *common.DashboardMarket
	approvalClose sync.Once
	att           *Attachment
	detached      bool
}

// Attachment is the handle of one account runtime on the server: the publisher of its live series and its teardown.
type Attachment struct {
	server *apiServer
	member *member
	last   atomic.Bool
}

// NewServer returns the dashboard server of a run, started by the first Attach. root is the configuration of the
// whole process: its accounts and api_server users decide who may log in and which accounts a login is granted on,
// whichever account runtime answers. nil describes the process by the attached runtimes only.
func NewServer(root *config.Config) *Server {
	return &apiServer{root: root, fleet: common.NewFleet(root), members: map[string]*member{}}
}

func (s *apiServer) Stop() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		s.mu.Lock()
		built, hub, app := s.built, s.hub, s.app
		s.mu.Unlock()
		if !built {
			return
		}
		if hub != nil {
			hub.Close()
		}
		s.stateMu.Lock()
		if s.listenFinished {
			s.stateMu.Unlock()
			s.finishShutdown()
			return
		}
		s.shutdownStart = true
		s.stateMu.Unlock()
		goroutine.Detached("live.apiServer.Stop", func() {
			defer s.finishShutdown()
			if app != nil {
				_ = app.Shutdown()
			}
		})
	})
}

func (s *apiServer) Join() {
	if s == nil {
		return
	}
	s.mu.Lock()
	built, hub, done := s.built, s.hub, s.done
	s.mu.Unlock()
	if !built {
		return
	}
	<-done
	<-s.shutdownDone
	if hub != nil {
		hub.Join()
	}
}

func newAPIServerWithHub(app *fiber.App, listen func() error, hub *base.WsHub) *apiServer {
	server := &apiServer{members: map[string]*member{}, fleet: common.NewFleet(nil)}
	server.run(app, listen, hub)
	return server
}

// run starts serving: the listener goroutine ends when the listen function returns.
func (s *apiServer) run(app *fiber.App, listen func() error, hub *base.WsHub) {
	s.app, s.hub, s.built = app, hub, true
	s.done = make(chan struct{})
	s.shutdownDone = make(chan struct{})
	goroutine.Detached("live.newAPIServerWithHub", func() {
		defer close(s.done)
		if err := listen(); err != nil && !isShutdownError(err) {
			log.Error("run api fail", zap.Error(err))
		}
		s.stateMu.Lock()
		s.listenFinished = true
		shutdownStarted := s.shutdownStart
		s.stateMu.Unlock()
		if !shutdownStarted {
			if s.hub != nil {
				s.hub.Close()
			}
			s.finishShutdown()
		}
	})
}

func (s *apiServer) finishShutdown() {
	if s == nil {
		return
	}
	s.shutdownFinish.Do(func() { close(s.shutdownDone) })
}

func isShutdownError(err error) bool {
	return errors.Is(err, net.ErrClosed) || strings.Contains(err.Error(), "use of closed network connection")
}

// StartApi starts an API server for one runtime: the single-account case of a Server.
func StartApi(lifecycle ServerLifecycle, deps *biz.RuntimeDeps) (*apiServer, *errs.Error) {
	return startApiWithDeps(lifecycle, deps)
}

func startApiWithDeps(lifecycle ServerLifecycle, deps *biz.RuntimeDeps) (*apiServer, *errs.Error) {
	server := NewServer(nil)
	att, err := server.Attach(lifecycle, deps)
	if err != nil || att == nil {
		return nil, err
	}
	return server, nil
}

func validateAPIRuntimeDeps(deps *biz.RuntimeDeps) *errs.Error {
	if deps == nil || deps.Core == nil || deps.Clock == nil || deps.Symbols == nil || deps.Storage == nil || deps.Catalog == nil || deps.Markets.Len() == 0 || deps.Strategies == nil || deps.Orders == nil || deps.Trading == nil {
		return errs.NewMsg(core.ErrBadConfig, "runtime api requires core, clock, symbols, storage, catalog, markets, strategies, orders, and trading state")
	}
	return nil
}

// Attach binds the runtime of one account to the server. The first call starts the listener; later calls add their
// account to the running server. A disabled api_server attaches nothing and returns a nil Attachment. When
// lifecycle is set the attachment unbinds itself as the runtime shuts down and the last one stops the server.
func (s *apiServer) Attach(lifecycle ServerLifecycle, deps *biz.RuntimeDeps) (*Attachment, *errs.Error) {
	if deps == nil || deps.ConfigView() == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "runtime configuration is required")
	}
	cfg := deps.ConfigView().APIServer
	if cfg == nil || !cfg.Enable {
		return nil, nil
	}
	if err := validateAPIRuntimeDeps(deps); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return nil, s.failed
	}
	first := !s.built
	if first {
		// An empty HMAC key lets anyone forge valid JWTs, so refuse to start without one.
		if strings.TrimSpace(cfg.JWTSecretKey) == "" {
			s.failed = errs.NewMsg(core.ErrBadConfig, "api_server.jwt_secret_key is required when api_server.enable is true")
			return nil, s.failed
		}
		if err := cfg.Validate(); err != nil {
			s.failed = errs.New(core.ErrBadConfig, err)
			return nil, s.failed
		}
		cfg.LogSecurityWarnings()
		s.cfg = cfg
	}
	account := deps.DefaultAccount
	if s.members[account] != nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "account %q is already attached to the api server", account)
	}
	m := s.newMember(lifecycle, cfg, deps)
	if first {
		if err := s.start(m, cfg, deps); err != nil {
			s.failed = err
			return nil, err
		}
	} else {
		s.join(m, deps, false)
	}
	s.members[account] = m
	if s.primary == nil {
		s.primary = m
	}
	s.refs++
	m.att = &Attachment{server: s, member: m}
	if m.handlers.Approvals != nil {
		m.handlers.Approvals.StartReconciliation(approval.ReconcileInterval)
	}
	if lifecycle != nil {
		lifecycle.OnClose(m.att.detach)
		lifecycle.OnCloseWait(m.att.Join)
	}
	return m.att, nil
}

// newMember builds the handler set and the private router of one account runtime.
func (s *apiServer) newMember(lifecycle ServerLifecycle, cfg *config.APIServerConfig, deps *biz.RuntimeDeps) *member {
	h := newAPIHandlers(deps)
	h.Core.Fleet = s.fleet
	// refused entries are listed by the dashboard from the start of the account's runtime
	deps.Strategies.EnableRefusalLog()
	s.fleet.Add(deps.DefaultAccount, deps)
	if s.front != nil {
		h.Core.ConnectSvc = s.front.ConnectService()
	}
	h.InitApprovals(cfg.MCP)
	h.Lifecycle, _ = lifecycle.(common.DashboardLifecycle)
	s.plainLog.Do(func() {
		warnExposedPasswords(cfg.BindIPAddr, h.ApiUsers())
		for _, user := range h.ApiUsers() {
			if user != nil && user.Password != "" && user.PasswordHash == "" {
				log.Warn("api_server uses plaintext passwords. Migrate pwd credentials to bcrypt pwd_hash", zap.String("user", user.Username))
			}
		}
	})
	inner := fiber.New(fiber.Config{AppName: "banbot-account", Immutable: true, ErrorHandler: base.ErrHandler, JSONEncoder: utils.Marshal})
	m := &member{account: deps.DefaultAccount, deps: deps, handlers: h, inner: inner}
	m.market = h.mountAccount(inner, cfg, deps)
	m.serve = inner.Handler()
	return m
}

// warnExposedPasswords warns about logins anyone on the network can guess: the template password or none on a
// non-loopback bind. The server still starts, so existing deployments keep running.
func warnExposedPasswords(bind string, users []*config.UserConfig) {
	if base.IsLoopbackHost(bind) {
		return
	}
	for _, user := range users {
		if user == nil {
			continue
		}
		reason := credential.WeakPassword(user.Username, user.Password, user.PasswordHash)
		if reason == credential.PasswordIsEmpty || reason == credential.PasswordIsTemplate {
			log.Warn("SECURITY: the dashboard listens beyond this machine and a login password "+reason+
				": set api_server.users[].pwd_hash or bind api_server.bind_ip to 127.0.0.1",
				zap.String("user", user.Username), zap.String("bind_ip", bind))
		}
	}
}

// start mounts the shared routes on a new app built around the first account and starts listening.
func (s *apiServer) start(first *member, cfg *config.APIServerConfig, deps *biz.RuntimeDeps) *errs.Error {
	app := fiber.New(fiber.Config{
		AppName:      "banbot",
		Immutable:    true, // handlers keep request strings; see op.CloneStrings
		ErrorHandler: base.ErrHandler,
		JSONEncoder:  utils.Marshal,
	})
	app.Use(recover.New())
	app.Use(cors.New(cors.Config{
		AllowOrigins:     strings.Join(cfg.CORSOrigins, ", "),
		AllowMethods:     "*",
		AllowHeaders:     "*",
		AllowCredentials: len(cfg.CORSOrigins) > 0,
		ExposeHeaders:    "*",
	}))
	s.front = first.handlers
	s.primary = first
	s.members[first.account] = first
	hub := s.front.mountShared(app, cfg)
	if cfg.MCP.GatewayRead != nil {
		mux, err := gwlink.NewGatewayReadMux(app, *cfg.MCP.GatewayRead, cfg.JWTSecretKey)
		if err != nil {
			log.Warn("API gateway reads disabled", zap.Error(err))
		} else {
			s.gwRead = mux
		}
	}
	if link := cfg.MCP.GatewayLink; link != nil && link.Enable {
		linkCtx, stopLink := context.WithCancel(context.Background())
		app.Hooks().OnShutdown(func() error {
			stopLink()
			return nil
		})
		if l, err := gwlink.StartGatewayLinkShell(linkCtx, *link, cfg.JWTSecretKey); err != nil {
			stopLink()
			log.Warn("API gateway link disabled", zap.Error(err))
		} else {
			s.gwLink = l
		}
	}
	s.hub = hub
	s.app = app
	s.join(first, deps, true)
	app.Use("/api", s.dispatch)

	// 添加静态文件服务
	sysLang := ""
	if deps.Core != nil {
		sysLang = sysx.GetSystemLanguage()
	}
	// a trading process never downloads the dashboard assets: without them it serves the API only
	if err := ui.ServeStaticAt(app, deps.Config.DataDir(), sysLang, ui.Options{}); err != nil {
		log.Warn("dashboard assets are not installed; serving the API without the Web UI", zap.Error(err))
	}
	addr := fmt.Sprintf("%s:%v", cfg.BindIPAddr, cfg.Port)
	log.Info("serve bot api at", zap.String("addr", addr))
	s.run(app, func() error { return app.Listen(addr) }, hub)
	return nil
}

// join adds an account runtime to the shared pieces: the series hub, the gateway read endpoint and the gateway
// link.
func (s *apiServer) join(m *member, deps *biz.RuntimeDeps, first bool) {
	if s.hub != nil && !first {
		s.hub.AddDeps(deps.DataDeps())
	}
	if s.gwRead != nil {
		if err := s.gwRead.Add(deps, m.market); err != nil {
			log.Warn("API gateway reads disabled for the account", zap.String("account", m.account), zap.Error(err))
		}
	}
	if s.gwLink != nil {
		if err := s.gwLink.AddAccount(m.handlers.Link, m.market); err != nil {
			log.Warn("API gateway link disabled for the account", zap.String("account", m.account), zap.Error(err))
		}
	}
}

// dispatch hands an /api request to the handler set of the account it names. A request that names no account, or
// one this process does not run, goes to the primary account's set, whose own checks answer it exactly as they
// answer a foreign account (401 before 403), so the response never reveals which accounts the process runs.
func (s *apiServer) dispatch(c *fiber.Ctx) error {
	account := c.Get("X-Account")
	if account == "" && c.Path() == "/api/inspect_result" {
		account = c.Query("account")
	}
	s.mu.Lock()
	m := s.members[account]
	if m == nil {
		m = s.primary
	}
	s.mu.Unlock()
	if m == nil {
		return fiber.NewError(fiber.StatusServiceUnavailable, "no account is attached")
	}
	m.serve(c.Context())
	return nil
}

// Accounts lists the attached accounts, sorted.
func (s *apiServer) Accounts() []string { return s.fleet.Accounts() }

// PublishSeries publishes through the first attached account (the single-account server).
func (s *apiServer) PublishSeries(msg *dataspider.SeriesMsg) {
	if s == nil {
		return
	}
	s.mu.Lock()
	m := s.primary
	s.mu.Unlock()
	if m != nil && m.att != nil {
		m.att.PublishSeries(msg)
	}
}

// PublishSeries feeds one live row of the account's market data to the dashboard: its market-health tracker and
// the subscribers of the series socket.
func (a *Attachment) PublishSeries(msg *dataspider.SeriesMsg) {
	if a == nil || msg == nil {
		return
	}
	a.member.market.Observe(msg)
	if hub := a.server.hub; hub != nil {
		hub.PublishFrom(a.member.account, msg)
	}
}

// BindAdvice gives the dashboard and MCP reads of the account the advice service of its runtime.
func (a *Attachment) BindAdvice(svc advice.Service) {
	if a != nil {
		a.member.handlers.Advice.Bind(svc)
	}
}

// detach unbinds the account when its runtime shuts down; the last account stops the server.
func (a *Attachment) detach() {
	a.last.Store(a.server.detach(a.member))
}

// Join waits for the account's background work; for the account that stopped the server it waits for the server.
func (a *Attachment) Join() {
	a.member.closeApprovals()
	if a.last.Load() {
		a.server.Join()
	}
}

func (s *apiServer) detach(m *member) (last bool) {
	s.mu.Lock()
	if m.detached {
		s.mu.Unlock()
		return false
	}
	m.detached = true
	delete(s.members, m.account)
	s.fleet.Remove(m.account)
	s.refs--
	last = s.refs <= 0
	if s.primary == m {
		s.primary = nil
		for _, name := range slices.Sorted(maps.Keys(s.members)) {
			s.primary = s.members[name]
			break
		}
	}
	gwRead, gwLink := s.gwRead, s.gwLink
	s.mu.Unlock()
	if gwRead != nil {
		gwRead.Remove(m.account)
	}
	if gwLink != nil {
		gwLink.RemoveAccount(m.account)
	}
	_ = m.inner.Shutdown() // not listening: runs the shutdown hooks of the private router
	if last {
		s.Stop()
	}
	return last
}

func (m *member) closeApprovals() { m.approvalClose.Do(m.handlers.Approvals.Close) }

// mountShared registers the routes that name no account on app: the chart data and series socket, the public
// operations (ping, login options, login, the strategy callback) and the public pairing exchange.
func (h *apiHandlers) mountShared(app *fiber.App, cfg *config.APIServerConfig) *base.WsHub {
	app.Use(op.PlainBody) // first, so that it covers the account routes as well
	auth := h.AuthMiddleware(cfg.JWTSecretKey)
	hub := h.RegChartAPI(app, auth, cfg)
	// the browser's account and bearer arrive as WebSocket sub-protocols: translate them before the dispatcher reads X-Account
	app.Use("/api/bot/ws", dashboard.WebSocketCredentials)
	h.RegApiPub(app.Group("/api"))
	h.regMCPShared(app, cfg.MCP)
	return hub
}

// mountAccount registers the account-scoped routes of one runtime on its private router.
func (h *apiHandlers) mountAccount(app *fiber.App, cfg *config.APIServerConfig, deps *biz.RuntimeDeps) *common.DashboardMarket {
	auth := h.AuthMiddleware(cfg.JWTSecretKey)
	dashboard.RegisterDashboardCredentials(app)
	market := dashboard.RegisterDashboardMarket(app, deps)
	h.RegAuthenticatedBotAPI(app, auth)
	h.RegInspectAPI(app, auth)
	h.regMCP(app, auth, cfg.MCP, market)
	return market
}

// RegisterBotAPI mounts the account dashboard routes of one runtime on router
// without authentication. The caller owns access control; StartApi
// is the authenticated server used by robots.
func RegisterBotAPI(router fiber.Router, deps *biz.RuntimeDeps) {
	newAPIHandlers(deps).RegApiBiz(router.Group("", func(c *fiber.Ctx) error {
		c.Locals(common.DelegatedAccessKey{}, true)
		return c.Next()
	}))
}
