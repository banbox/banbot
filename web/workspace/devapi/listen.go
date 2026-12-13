package devapi

import (
	"context"
	"errors"
	"fmt"

	"maps"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

// ListenMCP serves handler on the loopback MCP port. It returns the endpoint URL and the function that
// shuts the listener down.
func ListenMCP(parent context.Context, port int, handler http.Handler, log *zap.Logger) (string, func(), error) {
	if port <= 0 || port > 65535 {
		return "", nil, fmt.Errorf("MCP port must be between 1 and 65535")
	}
	listener, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		return "", nil, fmt.Errorf("listen for MCP HTTP: %w", err)
	}
	ctx, cancel := context.WithCancel(parent)
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	done := make(chan struct{})
	goroutine.Go(parent, "devapi.ListenMCP", func() {
		defer close(done)
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("MCP HTTP listener stopped", zap.Error(err))
		}
	})
	url := listener.Addr().String() + mcp.HTTPPath
	log.Info("MCP HTTP listening", zap.String("address", url))
	return "http://" + url, func() {
		cancel()
		ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		if server.Shutdown(ctx) != nil {
			_ = server.Close()
		}
		<-done
	}, nil
}

// McpLevel is the tool level the MCP endpoints serve: editing with write access, otherwise read and run.
func McpLevel(write bool) mcp.Level {
	if write {
		return mcp.Edit
	}
	return mcp.Run
}

// CloneSetupArgs copies the setup command arguments so the server owns them.
func CloneSetupArgs(a *config.LoadOptions) *config.LoadOptions {
	if a == nil {
		return nil
	}
	c := *a
	c.Configs = slices.Clone(c.Configs)
	c.ExplicitFlags = maps.Clone(c.ExplicitFlags)
	c.Pairs = slices.Clone(c.Pairs)
	c.TimeFrames = slices.Clone(c.TimeFrames)
	return &c
}

// MountMarket serves the kline, CSV and series WebSocket routes of a data runtime; the returned function
// closes the WebSocket hub.
func MountMarket(app *fiber.App, deps *data.RuntimeDeps, dataDir string) func() {
	base.RegApiKline(app.Group("/api/kline"), *deps, op.FiberOptions{})
	base.RegApiCsvAt(app.Group("/api/kline"), dataDir, op.FiberOptions{})
	hub := base.NewWsHub(deps)
	base.RegApiWebsocketWithHub(app.Group("/api/ws"), hub)
	return func() { hub.Close(); hub.Join() }
}

// OpenOnListen opens url with open once the listener is up: a failed bind must not leave a dead tab behind.
func OpenOnListen(app *fiber.App, url string, open func(string) error, log *zap.Logger) {
	app.Hooks().OnListen(func(fiber.ListenData) error {
		goroutine.Detached("devapi.OpenOnListen", func() {
			if err := open(url); err != nil {
				log.Warn("open browser fail", zap.String("url", url), zap.Error(err))
			}
		})
		return nil
	})
}

// CheckRuntime verifies the data runtime a dev server needs: configuration and data directory, plus the full
// dependency set unless the server runs setup-only.
func CheckRuntime(deps *data.RuntimeDeps, setupOnly bool) *errs.Error {
	if deps == nil || deps.Config == nil || deps.Config.DataDir() == "" {
		return errs.NewMsg(errs.CodeParamRequired, "dev runtime configuration and data directory are required")
	}
	if !setupOnly && (deps.Storage == nil || deps.Symbols == nil || deps.Core == nil || deps.Clock == nil || deps.Catalog == nil || deps.Markets.Len() == 0) {
		return errs.NewMsg(errs.CodeParamRequired, "complete dev runtime dependencies are required")
	}
	return nil
}
