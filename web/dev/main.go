package dev

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/pkg/sysx"
	"github.com/banbox/banbot/web/base"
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
	return NewCommandWithFactory(append(factories, nil)[0])
}

// NewCommandWithFactory constructs the developer Web command over the runtime the factory supplies.
func NewCommandWithFactory(factory ServerFactory) *cobra.Command {
	if factory == nil {
		return devapi.WebCommand(func(*CmdArgs) error { return fmt.Errorf("typed dev server factory is required") })
	}
	return devapi.WebCommand(func(ag *CmdArgs) error { return runWebWithFactory(ag, factory) })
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
	if ag.Ctx != nil {
		// The server context only derives from the runtime's; the setup-only server has no runtime.
		defer context.AfterFunc(ag.Ctx, server.Cancel)()
	}
	server.AgentWrite = ag.MCPWrite
	server.WebBasic = ag.Password != ""
	if !server.SetupOnly {
		if ag.FactorResearch {
			server.research.EnableFactorResearch()
		}
		if ag.Password != "" && base.IsLoopbackHost(ag.Host) {
			server.deploy.EnableManaged()
		}
		if err := server.RecoverTaskExecutions(); err != nil {
			return err
		}
		if err := server.backtest.CollectBtResults(); err != nil {
			return err
		}
		if err := server.Sched.ScrubStoredSecrets(); err != nil {
			server.Logger().Warn("remove credentials from stored task configurations", zap.Error(err))
		}
		server.Sched.Start()
	}
	server.McpWrites.Confirms.SetBaseURL(selfURL(ag.Host, ag.Port))
	app := base.NewGuardedApp(ag.Password)
	if !server.SetupOnly {
		defer devapi.MountMarket(app, server.Data, server.DataDir())()
	}
	regPing(app, func() string { return server.McpURL })
	server.RegAPI(app.Group("/api/dev"))
	if err := server.serveStatic(app); err != nil {
		// the API and the MCP endpoint do not need the UI, so start without it
		server.Logger().Warn("Web UI assets are not installed; serving the API and MCP without the UI: run `bot tool install-ui`",
			zap.Error(err))
		ui.ServeMissing(app)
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
		devapi.OpenOnListen(app, openURL, openBrowser, server.Logger())
	}
	return base.ListenWithContext(server.Ctx, app, net.JoinHostPort(strings.Trim(ag.Host, "[]"), strconv.Itoa(ag.Port)))
}

// selfURL is the address of this server's Web UI as its listen settings give it.
func selfURL(host string, port int) string {
	host = strings.Trim(host, "[]")
	if ip := net.ParseIP(host); host == "" || ip.IsUnspecified() {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, strconv.Itoa(port))
}

var openBrowser = cliui.OpenBrowser

// regPing answers the address a bot also answers, so the overview page can tell the two apart without a
// failed request. The status differs from a bot's "pong", which the deployment health check requires.
// `mcp connect` reads "mcp" to name the right port when it is pointed at the Web UI.
func regPing(app *fiber.App, mcpURL func() string) {
	app.Get("/api/ping", func(c *fiber.Ctx) error {
		out := fiber.Map{"status": "dev"}
		if url := mcpURL(); url != "" {
			out["mcp"] = url
		}
		return c.JSON(out)
	})
}

func (server *DevServer) serveStatic(app *fiber.App) error {
	sysLang := ""
	if server.Data.Core != nil {
		sysLang = sysx.GetSystemLanguage()
	}
	// `bot web` is the interactive command whose purpose is the UI: it may fetch the assets, unless the network is off
	download := server.Data.Core == nil || !server.Data.Core.NetDisabled()
	return ui.ServeStaticAt(app, server.DataDir(), sysLang, ui.Options{Download: download})
}
