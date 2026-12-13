package dev

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/artifact"
	"time"
)

func (s *DevServer) MCPRegistry() *mcp.Registry {
	location := time.Local
	if s.Data != nil && s.Data.Clock != nil {
		location = s.Data.Clock.DisplayLocation()
	}
	r := mcp.NewRegistry(core.Version, location.String())
	r.SetServerName(mcp.ServerResearch)
	s.registerMCPStrategy(r)
	s.registerMCPBacktest(r)
	s.registerMCPResearchTasks(r)
	s.registerMCPTaskCenter(r)
	op.MCP(r, s.btOps()...)
	s.registerMCPData(r)
	s.registerArtifactTools(r)
	registerMCPKnowledge(r)
	s.registerMCPResources(r)
	registerMCPStrategyResearch(r)
	s.registerResearchWorkflow(r)
	s.registerMCPScript(r)
	s.registerMCPCoverage(r)
	r.LabelDescriptions("[research]")
	return r
}

// mcpPreflightIn is the editor YAML of a preflight.
type mcpPreflightIn struct{ preflightArgs }

func (in *mcpPreflightIn) Validate() error {
	return artifactErr(artifact.ValidateConfigs(in.Configs, in.Paths))
}

type mcpBacktestSubmitIn struct {
	preflightArgs
	Separate bool   `json:"separate,omitempty"`
	Key      string `json:"idempotency_key" validate:"required,max=128" jsonschema:"Caller-chosen key; replaying it with the same arguments returns the first task"`
}

func (in *mcpBacktestSubmitIn) Validate() error {
	return artifactErr(artifact.ValidateConfigs(in.Configs, in.Paths))
}

type mcpGetTaskIn struct {
	TaskID int64 `json:"task_id" validate:"required,gt=0" jsonschema:"Persistent research task ID"`
	WaitMS int64 `json:"wait_ms,omitempty" validate:"min=0,max=5000" jsonschema:"Wait up to this many milliseconds (0 to 5000) when a progress token is supplied"`
}

type mcpBacktestListIn struct {
	Strategy string `json:"strategy,omitempty" validate:"max=200"`
	Period   string `json:"period,omitempty" validate:"max=100"`
	op.PageIn
}

type mcpLogIn struct {
	common.McpTaskArgs
	Query string `json:"query,omitempty" validate:"max=500" jsonschema:"Literal substring a line must contain"`
	op.PageIn
}
