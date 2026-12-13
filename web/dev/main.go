package dev

import (
	"fmt"
	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/sysx"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/ui"
	"github.com/banbox/banbot/web/workspace/deploy"
	"github.com/gofiber/fiber/v2"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
	"net"
	"os"
	"strconv"
	"strings"
)

// ServerFactory is implemented by the entry layer. It owns runtime/session
// construction and returns a cleanup function for borrowed resources.
type ServerFactory func(*common.CmdArgs) (*DevServer, func(), error)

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
	isDocker := sysx.IsDocker()
	ag := &common.CmdArgs{}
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

func runWebWithFactory(ag *common.CmdArgs, factory ServerFactory) error {
	if err := common.ValidateWebAuth(ag.Host, ag.Password); err != nil {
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
	server.factorResearch.enabled = !server.SetupOnly && ag.FactorResearch
	server.deployment.Enabled = !server.SetupOnly && ag.Password != "" && base.IsLoopbackHost(ag.Host)
	if server.deployment.Enabled {
		revision, err := deploy.BinaryRevision()
		if err != nil {
			server.Logger().Warn("managed deployment binary revision is unavailable")
		}
		server.deployment.Runs.Revision = revision
		if err := server.deployment.Runs.Load(server.DataDir()); err != nil {
			server.Logger().Warn("managed deployment history is unavailable")
		}
	}
	if !server.SetupOnly {
		if err := server.RecoverTaskExecutions(); err != nil {
			return err
		}
		if err := server.collectBtResults(); err != nil {
			return err
		}
		server.Sched.Start()
	}

	app := base.NewGuardedApp(ag.Password)
	if !server.SetupOnly {
		base.RegApiKline(app.Group("/api/kline"), *server.Data, op.FiberOptions{})
		base.RegApiCsvAt(app.Group("/api/kline"), server.DataDir())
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
