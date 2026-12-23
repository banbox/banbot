package dev

import (
	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/dev/common"
	ddata "github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/devws"
	"github.com/banbox/banbot/web/wshub"
)

// Types and values of the domain packages that the entry layer and the generators use through this package.
type (
	CmdArgs            = devapi.CmdArgs
	StrategyInspection = common.StrategyInspection
	ResolvedValue      = common.ResolvedValue
	PreflightIssue     = common.PreflightIssue
	BacktestInspection = common.BacktestInspection
	DataToolsRunner    = ddata.DataToolsRunner
	DataToolsArgs      = ddata.DataToolsArgs
)

// Maintenance stage names of the data tools.
const (
	MaintenanceDownloading    = common.MaintenanceDownloading
	MaintenanceImporting      = common.MaintenanceImporting
	MaintenanceExporting      = common.MaintenanceExporting
	MaintenanceUpdatingRanges = common.MaintenanceUpdatingRanges
)

// WsTopics describes the developer WebSocket topics for the generated TypeScript types.
func WsTopics() []wshub.Desc { return devws.Topics() }

// SetResearchRoot allows research runs below root in addition to the run that owns this server's workspace.
func (s *DevServer) SetResearchRoot(root string) error { return s.research.SetResearchRoot(root) }

// ResearchBackend is the backtest backend of the research workflow.
func (s *DevServer) ResearchBackend() research.BacktestBackend { return s.research.ResearchBackend() }

// ResearchBarSource reads the bars of the research workflow.
func (s *DevServer) ResearchBarSource() research.BarSource { return s.research.ResearchBarSource() }

// StartResearchBacktests attaches the persistent scheduler to a foreground CLI session.
func (s *DevServer) StartResearchBacktests() error { return s.research.StartResearchBacktests() }
