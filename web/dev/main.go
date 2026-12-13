package dev

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/sysx"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/ui"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/gofiber/fiber/v2"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
)

// ServerFactory is implemented by the entry layer. It owns runtime/session construction and returns a cleanup
// function for borrowed resources.
type ServerFactory func(*CmdArgs) (*DevServer, func(), error)

// Run executes the developer Web command with at most one runtime factory.
func Run(args []string, factories ...ServerFactory) error {
	if args == nil {
		args = os.Args[1:]
	}
	command := NewCommand(factories...)
	command.SetArgs(args)
	return command.Execute()
}

// NewCommand constructs the developer Web command; each invocation owns an isolated runtime built by the factory.
func NewCommand(factories ...ServerFactory) *cobra.Command {
	if len(factories) > 1 {
		panic("at most one dev server factory may be supplied")
	}
	if len(factories) == 1 {
		return NewCommandWithFactory(factories[0])
	}
	return NewCommandWithFactory(nil)
}

// NewCommandWithFactory constructs the developer Web command over the runtime the factory supplies.
func NewCommandWithFactory(factory ServerFactory) *cobra.Command {
	return devapi.WebCommand(func(ag *CmdArgs) error {
		if factory == nil {
			return fmt.Errorf("typed dev server factory is required")
		}
		return runWebWithFactory(ag, factory)
	})
}

func runWebWithFactory(ag *CmdArgs, factory ServerFactory) error {
	if err := devapi.ValidateWebAuth(ag.Host, ag.Password); err != nil {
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
	server.AgentWrite = ag.MCPWrite
	server.WebBasic = ag.Password != ""
	if !server.SetupOnly && ag.FactorResearch {
		server.research.EnableFactorResearch()
	}
	if !server.SetupOnly && ag.Password != "" && base.IsLoopbackHost(ag.Host) {
		server.deploy.EnableManaged()
	}
	if !server.SetupOnly {
		if err := server.RecoverTaskExecutions(); err != nil {
			return err
		}
		if err := server.backtest.CollectBtResults(); err != nil {
			return err
		}
		server.Sched.Start()
	}

	app := base.NewGuardedApp(ag.Password)
	if !server.SetupOnly {
		base.RegApiKline(app.Group("/api/kline"), *server.Data, op.FiberOptions{})
		base.RegApiCsvAt(app.Group("/api/kline"), server.DataDir(), op.FiberOptions{})
		hub := base.NewWsHub(server.Data)
		defer func() { hub.Close(); hub.Join() }()
		base.RegApiWebsocketWithHub(app.Group("/api/ws"), hub)
	}
	server.RegAPI(app.Group("/api/dev"))
	if err := server.serveStatic(app); err != nil {
		if !server.SetupOnly {
			return err
		}
		server.Logger().Warn("setup API is available without Web UI assets", zap.Error(err))
	}
	if ag.MCP && !server.SetupOnly {
		stopMCP, err := server.listenMCP(ag)
		if err != nil && ag.MCPOptional {
			server.Logger().Warn("default MCP HTTP endpoint unavailable; continuing without it", zap.Error(err))
		} else if err != nil {
			return err
		} else {
			defer stopMCP()
		}
	}
	if openURL := base.OpenURL(ag.OpenBrowser, ag.Host, ag.Port, sysx.IsDocker(), base.HasDesktopSession(), sysx.GetSystemLanguage()); openURL != "" {
		// Only after the listener is up: a failed bind must not leave a dead tab behind.
		app.Hooks().OnListen(func(fiber.ListenData) error {
			go func() {
				if err := openBrowser(openURL); err != nil {
					server.Logger().Warn("open browser fail", zap.String("url", openURL), zap.Error(err))
				}
			}()
			return nil
		})
	}
	return base.ListenWithContext(server.Ctx, app, net.JoinHostPort(strings.Trim(ag.Host, "[]"), strconv.Itoa(ag.Port)))
}

var openBrowser = cliui.OpenBrowser

func (server *DevServer) serveStatic(app *fiber.App) error {
	sysLang := ""
	if server.Data.Core != nil {
		sysLang = sysx.GetSystemLanguage()
	}
	return ui.ServeStaticAt(app, server.DataDir(), sysLang)
}
