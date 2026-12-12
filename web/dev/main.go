package dev

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"

	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"

	"github.com/banbox/banbot/utils"

	"github.com/banbox/banbot/web/ui"
	"github.com/gofiber/fiber/v2/middleware/basicauth"
	"github.com/gofiber/fiber/v2/middleware/recover"

	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
	"github.com/spf13/cobra"
)

// ServerFactory is implemented by the entry layer. It owns runtime/session
// construction and returns a cleanup function for borrowed resources.
type ServerFactory func(*CmdArgs) (*DevServer, func(), error)

// Run executes the developer Web command. Supplying a factory keeps all
// runtime ownership explicit; the optional form preserves the historical API
// while returning a clear error when no runtime factory is available.
func Run(args []string, factories ...ServerFactory) error {
	if args == nil {
		args = os.Args[1:]
	}
	command := NewCommand(factories...)
	command.SetArgs(args)
	return command.Execute()
}

// NewCommand preserves the public command-construction API. Embedders should
// pass one typed factory so each command invocation owns an isolated runtime.
func NewCommand(factories ...ServerFactory) *cobra.Command {
	return newCommand(firstServerFactory(factories))
}

// NewCommandWithFactory constructs the developer Web command without using
// package-global runtime setup. Entry supplies the explicit server runtime.
func NewCommandWithFactory(factory ServerFactory) *cobra.Command {
	return newCommand(factory)
}

func firstServerFactory(factories []ServerFactory) ServerFactory {
	if len(factories) > 1 {
		panic("at most one dev server factory may be supplied")
	}
	if len(factories) == 1 {
		return factories[0]
	}
	return nil
}

func newCommand(factory ServerFactory) *cobra.Command {
	isDocker := utils.IsDocker()
	ag := &CmdArgs{}
	defHost := "127.0.0.1"
	if isDocker {
		defHost = "0.0.0.0"
	}
	command := &cobra.Command{
		Use:   "web",
		Short: "run the Web UI",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if factory == nil {
				return fmt.Errorf("typed dev server factory is required")
			}
			// MCP is on by default; a busy default port only warns, an explicit choice still fails.
			ag.MCPOptional = ag.MCP && !cmd.Flags().Changed("mcp") && !cmd.Flags().Changed("mcp-port")
			return runWebWithFactory(ag, factory)
		},
	}
	command.Flags().IntVar(&ag.Port, "port", 8000, "port to listen on")
	command.Flags().StringVar(&ag.Host, "host", defHost, "host IP to bind")
	command.Flags().StringVar(&ag.LogLevel, "level", "info", "logging level")
	command.Flags().StringVar(&ag.TimeZone, "tz", "", "IANA display timezone; defaults to the host timezone")
	command.Flags().StringVar(&ag.DataDir, "datadir", "", "path to the data directory")
	command.Flags().StringVar(&ag.Password, "password", "", "password required to access the Web UI")
	command.Flags().StringVar(&ag.ConfigData, "config-data", "", "inline YAML config")
	command.Flags().StringArrayVar((*[]string)(&ag.Configs), "config", nil, "config path; may be repeated")
	command.Flags().StringVar(&ag.LogFile, "logfile", "", "log file path; defaults to the system temp directory")
	command.Flags().BoolVar(&ag.MCP, "mcp", true, "serve the developer MCP HTTP endpoint (use --mcp=false to disable)")
	command.Flags().BoolVar(&ag.MCPWrite, "mcp-write", true, "allow MCP source editing and builds (use --mcp-write=false for read/run only)")
	command.Flags().BoolVar(&ag.FactorResearch, "factor-research", false, "enable archive research jobs in the developer Web UI (requires --password)")
	command.Flags().IntVar(&ag.MCPPort, "mcp-port", 8001, "MCP HTTP port on 127.0.0.1")
	command.Flags().BoolVar(&ag.OpenBrowser, "open", true, "open the Web UI in the default browser after startup (loopback hosts on a desktop only; use --open=false to disable)")
	return command
}

func runWebWithFactory(ag *CmdArgs, factory ServerFactory) error {
	if err := validateWebAuth(ag.Host, ag.Password); err != nil {
		return err
	}
	if ag.FactorResearch && ag.Password == "" {
		return fmt.Errorf("--factor-research requires --password")
	}
	server, cleanup, err := factory(ag)
	if err != nil {
		return err
	}
	if server == nil || server.Data == nil {
		if cleanup != nil {
			cleanup()
		}
		return fmt.Errorf("typed dev server and data dependencies are required")
	}
	defer func() {
		server.Stop()
		server.Join()
		if cleanup != nil {
			cleanup()
		}
	}()
	server.agentWrite = ag.MCPWrite
	server.webBasic = ag.Password != ""
	server.factorResearch.enabled = !server.setupOnly && ag.FactorResearch
	server.deployment.enabled = !server.setupOnly && ag.Password != "" && isDeployLoopback(ag.Host)
	if server.deployment.enabled {
		revision, err := deployBinaryRevision()
		if err != nil {
			server.logger().Warn("managed deployment binary revision is unavailable")
		}
		server.deployment.runs.revision = revision
		if err := server.deployment.runs.load(server.DataDir()); err != nil {
			server.logger().Warn("managed deployment history is unavailable")
		}
	}
	if !server.setupOnly {
		if err := server.RecoverTaskExecutions(); err != nil {
			return err
		}
		if err := server.collectBtResults(); err != nil {
			return err
		}
		server.startBtTaskScheduler()
	}

	app := newDevHTTPApp(ag.Password)
	if !server.setupOnly {
		base.RegApiKlineWithRuntimeDeps(app.Group("/api/kline"), *server.Data)
		base.RegApiCsvAt(app.Group("/api/kline"), server.DataDir())
		hub := base.NewWsHub(server.Data)
		defer func() { hub.Close(); hub.Join() }()
		base.RegApiWebsocketWithHub(app.Group("/api/ws"), hub)
	}
	server.RegAPI(app.Group("/api/dev"))
	if err := server.serveStatic(app); err != nil {
		if !server.setupOnly {
			return err
		}
		server.logger().Warn("setup API is available without Web UI assets", zap.Error(err))
	}
	if ag.MCP && !server.setupOnly {
		stopMCP, err := server.listenMCP(ag)
		if err != nil && ag.MCPOptional {
			server.logger().Warn("default MCP HTTP endpoint unavailable; continuing without it", zap.Error(err))
		} else if err != nil {
			return err
		} else {
			defer stopMCP()
		}
	}
	if openURL := webOpenURL(ag, utils.IsDocker(), hasDesktopSession(), utils.GetSystemLanguage()); openURL != "" {
		// Only after the listener is up: a failed bind must not leave a dead tab behind.
		app.Hooks().OnListen(func(fiber.ListenData) error {
			go func() {
				if err := openBrowser(openURL); err != nil {
					server.logger().Warn("open browser fail", zap.String("url", openURL), zap.Error(err))
				}
			}()
			return nil
		})
	}
	return listenWithContext(server.ctx, app, net.JoinHostPort(strings.Trim(ag.Host, "[]"), strconv.Itoa(ag.Port)))
}

var openBrowser = utils.OpenBrowser

// webOpenURL returns the address to open in the local browser, or "" when the
// Web UI must not open one: disabled by flag, running in a container, bound to a
// non-loopback host (a server reached from elsewhere), or no desktop session.
func webOpenURL(ag *CmdArgs, docker, desktop bool, lang string) string {
	if !ag.OpenBrowser || docker || !desktop {
		return ""
	}
	host := strings.Trim(ag.Host, "[]")
	if !strings.EqualFold(host, "localhost") && !net.ParseIP(host).IsLoopback() {
		return ""
	}
	openURL := "http://" + net.JoinHostPort(host, strconv.Itoa(ag.Port))
	if lang == "zh-CN" {
		openURL += "/zh-CN"
	}
	return openURL
}

// hasDesktopSession reports whether a browser can be shown: always on Windows
// and macOS, on other systems only inside a graphical session.
func hasDesktopSession() bool {
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		return true
	}
	return os.Getenv("DISPLAY") != "" || os.Getenv("WAYLAND_DISPLAY") != ""
}

func newDevHTTPApp(password string) *fiber.App {
	app := newWebApp()
	if password != "" {
		// The UI is served from this origin, so no CORS is offered: a credentialed
		// wildcard policy would let any site drive the Basic-authenticated session.
		app.Use(webBasicAuth(password))
		app.Use(webSameOriginWrites)
	} else {
		app.Use(webLoopbackOnly)
	}
	app.Get("/api/dev/openapi.json", devOpenAPI(password != ""))
	return app
}

// webWriteRequest reports whether the request can change state: any method other
// than GET/HEAD/OPTIONS, or a WebSocket upgrade.
func webWriteRequest(c *fiber.Ctx) bool {
	switch c.Method() {
	case fiber.MethodGet, fiber.MethodHead, fiber.MethodOptions:
		return strings.EqualFold(c.Get(fiber.HeaderUpgrade), "websocket")
	}
	return true
}

// webSameOriginWrites enforces the same-origin rule globally for every write and
// WebSocket upgrade, so a route cannot be exposed by forgetting a per-route check.
// No route is exempt: public read-only endpoints are GETs.
func webSameOriginWrites(c *fiber.Ctx) error {
	if webWriteRequest(c) && !sameOriginDevRequest(c) {
		return fiber.ErrForbidden
	}
	return c.Next()
}

func webLoopbackOnly(c *fiber.Ctx) error {
	host := string(c.Context().Host())
	authority, err := url.Parse("http://" + host)
	if err != nil || authority.Host != host || authority.User != nil ||
		!isDeployLoopback(authority.Hostname()) || devOriginPort(authority) == 0 {
		return fiber.ErrForbidden
	}
	return webSameOriginWrites(c)
}

func webBasicAuth(password string) fiber.Handler {
	expected := sha256.Sum256([]byte(password))
	return basicauth.New(basicauth.Config{
		ContextUsername: devWebAuthUserKey{},
		Unauthorized: func(c *fiber.Ctx) error {
			c.Set(fiber.HeaderWWWAuthenticate, `Basic realm="BanBot WebUI"`)
			return c.SendStatus(fiber.StatusUnauthorized)
		},
		Authorizer: func(user, supplied string) bool {
			hash := sha256.Sum256([]byte(supplied))
			return subtle.ConstantTimeCompare(expected[:], hash[:]) == 1 && user == "banbot"
		},
	})
}

func newWebApp() *fiber.App {
	app := fiber.New(fiber.Config{AppName: "banbot", ErrorHandler: errHandler, JSONEncoder: utils2.Marshal})
	app.Use(recover.New())
	return app
}

func (server *DevServer) serveStatic(app *fiber.App) error {
	sysLang := ""
	if server.Data.Core != nil {
		sysLang = server.Data.Core.SysLang
	}
	return ui.ServeStaticAt(app, server.DataDir(), sysLang)
}

func listenWithContext(ctx context.Context, app *fiber.App, address string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	stopped := make(chan struct{})
	defer close(stopped)
	go func() {
		select {
		case <-ctx.Done():
			_ = app.Shutdown()
		case <-stopped:
		}
	}()
	return app.Listen(address)
}

// errHandler answers a request the runtime's markets cannot serve (a venue without the capability, an operation
// that needs one market on a runtime with several) as a client error; every other error as base.ErrHandler does.
func errHandler(c *fiber.Ctx, err error) error {
	var typed *errs.Error
	if errors.As(err, &typed) && typed != nil && typed.Code == errs.CodeNotSupport {
		err = fiber.NewError(fiber.StatusBadRequest, typed.Short())
	}
	return base.ErrHandler(c, err)
}
