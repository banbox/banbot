package live

import (
	"context"
	"errors"
	"fmt"

	"net"
	"strings"
	"sync"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	dataspider "github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/pkg/sysx"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/banbox/banbot/web/live/gwlink"
	"github.com/banbox/banbot/web/ui"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/fiber/v2/middleware/recover"
	"go.uber.org/zap"
)

type ServerLifecycle interface {
	OnClose(func())
	OnCloseWait(func())
}

type apiServer struct {
	app            *fiber.App
	hub            *base.WsHub
	marketFeed     *common.DashboardMarket
	approvals      *approval.Service
	approvalClose  sync.Once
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

func (s *apiServer) Stop() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		if s.hub != nil {
			s.hub.Close()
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
			if s.app != nil {
				_ = s.app.Shutdown()
			}
		})
	})
}

func (s *apiServer) Join() {
	if s != nil {
		<-s.done
		<-s.shutdownDone
		if s.hub != nil {
			s.hub.Join()
		}
		s.approvalClose.Do(s.approvals.Close)
	}
}

func newAPIServerWithHub(app *fiber.App, listen func() error, hub *base.WsHub) *apiServer {
	server := &apiServer{
		app:          app,
		hub:          hub,
		done:         make(chan struct{}),
		shutdownDone: make(chan struct{}),
	}
	goroutine.Detached("live.newAPIServerWithHub", func() {
		defer close(server.done)
		if err := listen(); err != nil && !isShutdownError(err) {
			log.Error("run api fail", zap.Error(err))
		}
		server.stateMu.Lock()
		server.listenFinished = true
		shutdownStarted := server.shutdownStart
		server.stateMu.Unlock()
		if !shutdownStarted {
			if server.hub != nil {
				server.hub.Close()
			}
			server.finishShutdown()
		}
	})
	return server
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

// StartApi starts an API server whose routes use one explicit
// runtime.
func StartApi(lifecycle ServerLifecycle, deps *biz.RuntimeDeps) (*apiServer, *errs.Error) {
	return startApiWithDeps(lifecycle, deps)
}

func startApiWithDeps(lifecycle ServerLifecycle, deps *biz.RuntimeDeps) (*apiServer, *errs.Error) {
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
	return startAPIServer(lifecycle, cfg, deps)
}

func validateAPIRuntimeDeps(deps *biz.RuntimeDeps) *errs.Error {
	if deps == nil || deps.Core == nil || deps.Clock == nil || deps.Symbols == nil || deps.Storage == nil || deps.Catalog == nil || deps.Markets.Len() == 0 || deps.Strategies == nil || deps.Orders == nil || deps.Trading == nil {
		return errs.NewMsg(core.ErrBadConfig, "runtime api requires core, clock, symbols, storage, catalog, markets, strategies, orders, and trading state")
	}
	return nil
}

func startAPIServer(lifecycle ServerLifecycle, cfg *config.APIServerConfig, deps *biz.RuntimeDeps) (*apiServer, *errs.Error) {
	// An empty HMAC key lets anyone forge valid JWTs, so refuse to start without one.
	if strings.TrimSpace(cfg.JWTSecretKey) == "" {
		return nil, errs.NewMsg(core.ErrBadConfig, "api_server.jwt_secret_key is required when api_server.enable is true")
	}
	if err := cfg.Validate(); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	cfg.LogSecurityWarnings()
	app := fiber.New(fiber.Config{
		AppName:      "banbot",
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

	handlers := newAPIHandlers(deps)
	handlers.InitApprovals(cfg.MCP)
	handlers.Lifecycle, _ = lifecycle.(common.DashboardLifecycle)
	for _, user := range handlers.ApiUsers() {
		if user != nil && user.Password != "" && user.PasswordHash == "" {
			log.Warn("api_server uses plaintext passwords. Migrate pwd credentials to bcrypt pwd_hash", zap.String("user", user.Username))
		}
	}
	hub, dashboard := handlers.mountRoutes(app, cfg, deps)
	if cfg.MCP.GatewayRead != nil {
		if err := gwlink.RegisterGatewayRead(app, deps, *cfg.MCP.GatewayRead, dashboard); err != nil {
			log.Warn("API gateway reads disabled", zap.Error(err))
		}
	}
	if link := cfg.MCP.GatewayLink; link != nil && link.Enable {
		linkCtx, stopLink := context.WithCancel(context.Background())
		app.Hooks().OnShutdown(func() error {
			stopLink()
			return nil
		})
		if err := handlers.StartGatewayLink(linkCtx, *link, dashboard); err != nil {
			stopLink()
			log.Warn("API gateway link disabled", zap.Error(err))
		}
	}

	// 添加静态文件服务
	var err_ error
	sysLang := ""
	if deps.Core != nil {
		sysLang = sysx.GetSystemLanguage()
	}
	err_ = ui.ServeStaticAt(app, deps.Config.DataDir(), sysLang)
	if err_ != nil {
		handlers.Approvals.Close()
		if hub != nil {
			hub.Close()
			hub.Join()
		}
		return nil, errs.New(errs.CodeRunTime, err_)
	}

	addr := fmt.Sprintf("%s:%v", cfg.BindIPAddr, cfg.Port)
	log.Info("serve bot api at", zap.String("addr", addr))
	if handlers.Approvals != nil {
		handlers.Approvals.StartReconciliation(approval.ReconcileInterval)
	}
	server := newAPIServerWithHub(app, func() error { return app.Listen(addr) }, hub)
	server.marketFeed = dashboard
	server.approvals = handlers.Approvals
	if lifecycle != nil {
		lifecycle.OnClose(server.Stop)
		lifecycle.OnCloseWait(server.Join)
	}
	return server, nil
}

func (s *apiServer) PublishSeries(msg *dataspider.SeriesMsg) {
	if s != nil {
		s.marketFeed.Observe(msg)
	}
	if s != nil && s.hub != nil {
		s.hub.Publish(msg)
	}
}

// mountRoutes registers every route of the authenticated API server on app: the authentication middleware wraps
// each group here, so the route table the audit test walks is the one the server serves.
func (h *apiHandlers) mountRoutes(app *fiber.App, cfg *config.APIServerConfig, deps *biz.RuntimeDeps) (*base.WsHub, *common.DashboardMarket) {
	auth := h.AuthMiddleware(cfg.JWTSecretKey)
	hub := h.RegChartAPI(app, auth, cfg)
	dashboard.RegisterDashboardCredentials(app)
	market := dashboard.RegisterDashboardMarket(app, deps)
	h.RegAuthenticatedBotAPI(app, auth)
	h.RegApiPub(app.Group("/api"))
	h.RegInspectAPI(app, auth)
	h.regMCP(app, auth, cfg.MCP, market)
	return hub, market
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
