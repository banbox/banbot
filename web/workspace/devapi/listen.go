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
	"github.com/banbox/banbot/web/mcp"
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
	go func() {
		defer close(done)
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("MCP HTTP listener stopped", zap.Error(err))
		}
	}()
	url := listener.Addr().String() + mcp.HTTPPath
	log.Info("MCP HTTP listening", zap.String("address", url))
	return "http://" + url, func() {
		cancel()
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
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
func CloneSetupArgs(a *config.CmdArgs) *config.CmdArgs {
	if a == nil {
		return nil
	}
	c := *a
	c.Configs = slices.Clone(c.Configs)
	c.ExplicitFlags = maps.Clone(c.ExplicitFlags)
	c.Pairs = slices.Clone(c.Pairs)
	c.TimeFrames = slices.Clone(c.TimeFrames)
	c.Tables = slices.Clone(c.Tables)
	return &c
}
