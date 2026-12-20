package research

import (
	"context"
	"encoding/json"

	fresearch "github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/gofiber/fiber/v2"
)

// factorParamsIn is the inline backtest YAML plus the parameter edit to apply.
type factorParamsIn struct {
	wresearch.ParamsArgs
}

func (in *factorParamsIn) Validate() error { return devapi.WorkspaceError(in.Check()) }

type factorJobIn wresearch.FactorJobIn

func (in *factorJobIn) Validate() error { return devapi.WorkspaceError(wresearch.CheckJobID(in.ID)) }

type factorArtifactIn wresearch.FactorArtifactIn

func (in *factorArtifactIn) Validate() error {
	return devapi.WorkspaceError(wresearch.CheckJobID(in.ID))
}

// factorJobs is the factor job runner, built on first use.
func (s *Handlers) factorJobs() *wresearch.FactorJobs {
	return s.factorResearch.Jobs(wresearch.FactorDeps{DataDir: s.DataDir, Context: s.Ctx,
		Admit: func() (func(), bool) { return wresearch.AdmitWork(&s.WsMu, &s.Stopped, &s.Wg) }})
}

// factorAuthOps are the factor workbench operations that need the password-authenticated session.
func (s *Handlers) factorAuthOps() []op.Op {
	return []op.Op{
		devapi.Bind(s, op.Meta{Name: "factor_validate", Method: "POST", Path: "/factor_validate", Level: op.Read, Idempotent: true,
			Summary: "Compile a factor expression spec and report its inputs, outputs, warmup and hash without running it"},
			func(_ context.Context, in wresearch.FactorValidateIn) (map[string]any, error) {
				return fwb(wresearch.ValidateExpression(in.Spec))
			}),
		devapi.Bind(s, op.Meta{Name: "factor_draft", Method: "POST", Path: "/factor_draft", Level: op.Read, Idempotent: true,
			Summary: "Edit fields of one policy in a factor research YAML and return the updated YAML and field values. It only returns text and never saves"},
			func(_ context.Context, in wresearch.FactorDraftIn) (*wresearch.Draft, error) {
				return fwb(wresearch.EditDraft(wresearch.DraftRequest{Config: in.Config, Index: in.Index, Changes: in.Changes}))
			}),
		devapi.Bind(s, op.Meta{Name: "factor_research_status", Path: "/factor_research/id", Level: op.Read, Idempotent: true,
			Summary: "Read the state of a factor research job: running, done or failed"},
			func(_ context.Context, in factorJobIn) (wresearch.FactorStatus, error) {
				return fwb(s.factorJobs().Status(in.ID))
			}),
		devapi.Bind(s, op.Meta{Name: "factor_research_artifact", Path: "/factor_research/artifact", Level: op.Read, Idempotent: true,
			Paging:  &op.Paging{Max: wresearch.FactorArtifactPageRows, Default: wresearch.FactorArtifactPageRows},
			Summary: "Read one page of a finished factor research result (summary, evaluation, portfolio or panel)"},
			func(_ context.Context, in factorArtifactIn) (op.Page[json.RawMessage], error) {
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[json.RawMessage]{}, err
				}
				return fwb(s.factorJobs().Page(in.ID, in.Kind, int(offset)))
			}),
	}
}

// fwb maps a workbench failure to the shared API error.
func fwb[T any](v T, err error) (T, error) {
	v, err = wresearch.Workbench(v, err)
	return v, devapi.WorkspaceError(err)
}

// factorAnalysisOp serves the single-factor analysis of a finished job to the page; it is not an MCP tool, the
// results stay in the browser.
func (s *Handlers) factorAnalysisOp() op.Op {
	return devapi.Bind(s, op.Meta{Name: "get_factor_research_analysis", Path: "/factor_research/analysis", Level: op.Read, Idempotent: true,
		Summary: "Read the single-factor analysis (IC, layered backtest, decay, groups, redundancy, factor returns) of a finished factor research job"},
		func(_ context.Context, in factorJobIn) (*fresearch.Analysis, error) {
			return fwb(s.factorJobs().Analysis(in.ID))
		})
}

// factorStateOp tells the page whether research may be submitted; it is not an MCP tool.
func (s *Handlers) factorStateOp() op.Op {
	return devapi.Bind(s, op.Meta{Name: "get_factor_research_state", Path: "/factor_research", Level: op.Read, Idempotent: true,
		Summary: "Tell whether factor research jobs may be submitted on this server"},
		func(context.Context, struct{}) (wresearch.FactorEnabledOut, error) {
			return wresearch.FactorEnabledOut{Enabled: s.factorResearch.Enabled}, nil
		})
}

// factorSubmitOp starts a research job; REST adds the same-origin check on top.
func (s *Handlers) factorSubmitOp() op.Op {
	return devapi.Bind(s, op.Meta{Name: "factor_research_submit", Method: "POST", Path: "/factor_research", Level: op.Run,
		Summary: "Start a factor research job on archived data. Requires the research switch (--factor-research) on the Web server; one job runs at a time. Poll factor_research_status, then read results with factor_research_artifact"},
		func(_ context.Context, in wresearch.FactorSubmitIn) (wresearch.FactorStatus, error) {
			if !s.factorResearch.Enabled {
				return wresearch.FactorStatus{}, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "factor_research", Reason: "factor research is disabled; start the Web server with the research switch"}
			}
			submit := func() (wresearch.FactorStatus, error) { return fwb(s.factorJobs().Submit(in.Config)) }
			if in.Key == "" {
				return submit()
			}
			out, err := s.McpWrites.Do("factor_research_submit", in.Key, wresearch.FactorSubmitIn{Config: in.Config}, func() (any, error) { return submit() })
			status, _ := out.(wresearch.FactorStatus)
			return status, err
		})
}

// factorParamsOp edits factor strategy parameters of the inline backtest YAML (no workbench session needed).
func (s *Handlers) factorParamsOp() op.Op {
	return devapi.Bind(s, op.Meta{Name: "factor_params_draft", Method: "POST", Path: "/factor_params_draft", Level: op.Read, Idempotent: true,
		Summary: "Change parameters of a factor strategy in the inline backtest YAML and return the updated YAML. It only returns text and never saves"},
		func(_ context.Context, in factorParamsIn) (*wresearch.ParamsResult, error) {
			return fwb(wresearch.EditParams(&in.ParamsArgs))
		})
}

// FactorRESTOps lists the factor operations with a route, for the OpenAPI document and generated types.
func (s *Handlers) FactorRESTOps() []op.Op {
	return append(s.factorOps(), s.factorStateOp(), s.factorAnalysisOp())
}

func (s *Handlers) factorOps() []op.Op {
	return append(s.factorAuthOps(), s.factorSubmitOp(), s.factorParamsOp())
}

// RegFactorResearchAPI mounts the factor workbench behind the developer session check; the research
// submission also checks the request origin.
func (s *Handlers) RegFactorResearchAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Principal: wresearch.WorkbenchCaller, Before: []fiber.Handler{wresearch.RequireWorkbenchAuth}}, append(s.factorAuthOps(), s.factorStateOp(), s.factorAnalysisOp())...)
	op.Fiber(api, op.FiberOptions{Principal: wresearch.WorkbenchCaller, Before: []fiber.Handler{wresearch.RequireWorkbenchAuth, s.factorResearch.RequireEnabled, wresearch.RequireOrigin}}, s.factorSubmitOp())
	op.Fiber(api, op.FiberOptions{Principal: wresearch.WorkbenchCaller}, s.factorParamsOp())
}

// RegisterMCPFactor registers the factor tools of the research MCP server.
func (s *Handlers) RegisterMCPFactor(r *mcp.Registry) { op.MCP(r, s.factorOps()...) }
