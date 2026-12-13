package dev

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"go.uber.org/zap"
)

func mcpLevel(write bool) mcp.Level {
	if write {
		return mcp.Edit
	}
	return mcp.Run
}

func (s *DevServer) RunMCPStdio(ctx context.Context, in io.ReadCloser, out io.Writer, write bool) error {
	if err := s.RecoverTaskExecutions(); err != nil {
		return err
	}
	s.Sched.Start()
	if s.Data != nil && s.Data.Storage != nil {
		s.Sched.StartOptimize()
	}
	err := s.MCPRegistry().RunStdio(ctx, in, out, mcpLevel(write))
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return nil
	}
	return err
}

func (s *DevServer) listenMCP(args *common.CmdArgs) (func(), error) {
	if args.MCPPort <= 0 || args.MCPPort > 65535 {
		return nil, fmt.Errorf("MCP port must be between 1 and 65535")
	}
	listener, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", args.MCPPort))
	if err != nil {
		return nil, fmt.Errorf("listen for MCP HTTP: %w", err)
	}
	s.McpURL = "http://" + listener.Addr().String() + mcp.HTTPPath
	ctx, cancel := context.WithCancel(s.Ctx)
	server := &http.Server{
		Handler:           s.deploy.ConnectService().WithExchange(s.mcpHTTPHandler(mcpLevel(args.MCPWrite), args.Password)),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.Logger().Error("MCP HTTP listener stopped", zap.Error(err))
		}
	}()
	s.Logger().Info("MCP HTTP listening", zap.String("address", listener.Addr().String()+mcp.HTTPPath))
	return func() {
		cancel()
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if server.Shutdown(ctx) != nil {
			_ = server.Close()
		}
		<-done
	}, nil
}
