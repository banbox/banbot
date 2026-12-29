package dev

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/devapi"
)

// MCPRegistry is the research tool, resource and prompt registry of this server.
func (s *DevServer) MCPRegistry() *mcp.Registry {
	location := time.Local
	if s.Data != nil && s.Data.Clock != nil {
		location = s.Data.Clock.DisplayLocation()
	}
	r := mcp.NewRegistry(core.Version, location.String())
	r.SetServerName(mcp.ServerResearch)
	s.editor.RegisterMCPStrategy(r)
	s.backtest.RegisterMCPBacktest(r)
	s.research.RegisterMCPResearchTasks(r)
	s.tasks.RegisterMCPTaskCenter(r)
	op.MCP(r, s.btOps()...)
	s.data.RegisterMCPData(r)
	s.backtest.RegisterArtifactTools(r)
	devapi.RegisterResources(r, devapi.ReportReaders{
		BacktestSummary: func(ctx context.Context, id int64, source *mcp.Source) (any, error) {
			return s.backtest.Report.ReportSnapshot(ctx, id, 0, source)
		},
		BacktestConfig: func(ctx context.Context, id int64, source *mcp.Source) (any, error) {
			return s.backtest.Report.ConfigSnapshot(ctx, id, source)
		},
		OptimizeTrials: s.research.McpOptimizeTrialsResource,
	})
	op.MCP(r, devapi.KnowledgeOps()...)
	op.MCP(r, devapi.StrategyResearchGuideOp())
	s.research.RegisterResearchWorkflow(r)
	s.editor.RegisterMCPScript(r)
	// The tools that bring the MCP surface level with the research Web UI.
	s.data.RegisterMCPKline(r)
	s.data.RegisterMCPDataMaintenance(r)
	s.backtest.RegisterMCPBacktestManagement(r)
	s.deploy.RegisterMCPSetup(r)
	s.research.RegisterMCPFactor(r)
	s.deploy.RegisterMCPPackageStatus(r)
	r.LabelDescriptions("[research]")
	return r
}

func (s *DevServer) mcpHTTPHandler(level mcp.Level, password string) http.Handler {
	registry := s.MCPRegistry()
	verifier := s.deploy.ConnectService().TokenVerifier(pairing.AudienceResearch)
	labels := s.deploy.ConnectService().TokenLabels(pairing.AudienceResearch)
	registry.SetKeyLabels(labels)
	if password == "" || !s.deploy.ManagedReady() {
		return registry.LocalHTTPWithTokens(level, password, nil, verifier)
	}
	local := s.MCPRegistry()
	local.SetKeyLabels(labels)
	s.deploy.RegisterMCPDeployments(local)
	return registry.LocalHTTPWithTokens(level, password, local, verifier)
}

func (s *DevServer) RunMCPStdio(ctx context.Context, in io.ReadCloser, out io.Writer, write bool) error {
	if err := s.RecoverTaskExecutions(); err != nil {
		return err
	}
	s.Sched.Start()
	if s.Data != nil && s.Data.Storage != nil {
		s.Sched.StartOptimize()
	}
	err := s.MCPRegistry().RunStdio(ctx, in, out, devapi.McpLevel(write))
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return nil
	}
	return err
}

func (s *DevServer) listenMCP(args *CmdArgs) (func(), error) {
	handler := s.deploy.ConnectService().WithExchange(s.mcpHTTPHandler(devapi.McpLevel(args.MCPWrite), args.Password))
	url, stop, err := devapi.ListenMCP(s.Ctx, args.MCPPort, handler, s.Logger())
	if err == nil {
		s.McpURL = url
	}
	return stop, err
}
