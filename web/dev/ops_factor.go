package dev

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"path/filepath"
	"sync"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/fail"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/gofiber/fiber/v2"
)

const (
	factorTextLimit = 128 << 10
	// factorArtifactPageRows is the number of result rows one artifact page holds at most.
	factorArtifactPageRows = 25
)

type factorValidateIn struct {
	Spec string `json:"spec" validate:"required,max=131072" jsonschema:"Factor expression spec YAML"`
}

type factorDraftIn struct {
	Config  string             `json:"config" validate:"required,max=131072" jsonschema:"Factor research configuration YAML"`
	Index   *int               `json:"index,omitempty" jsonschema:"Policy index to edit"`
	Changes map[string]*string `json:"changes,omitempty" validate:"max=16" jsonschema:"Field to new text; null clears the field"`
}

// factorParamsIn is the inline backtest YAML plus the parameter edit to apply.
type factorParamsIn struct {
	preflightArgs
	Definition string                     `json:"definition,omitempty"`
	Index      *int                       `json:"index,omitempty"`
	Changes    map[string]json.RawMessage `json:"changes,omitempty" validate:"max=32"`
}

func (in *factorParamsIn) Validate() error {
	if len(in.Configs) == 0 {
		return op.Invalid("configs", "provide inline YAML keyed by a project-relative filename")
	}
	for path := range in.Configs {
		ext := filepath.Ext(path)
		if filepath.IsAbs(path) || hasParentPathComponent(path) || (ext != ".yml" && ext != ".yaml") {
			return op.Invalid("configs", "use relative YAML filenames within the project")
		}
	}
	for _, path := range in.Paths {
		if _, ok := in.Configs[path]; !ok {
			return op.Invalid("paths", "every path must name an inline configuration")
		}
	}
	return nil
}

type factorEnabledOut struct {
	Enabled bool `json:"enabled"`
}

type factorSubmitIn struct {
	Config string `json:"config" validate:"required,max=131072" jsonschema:"Research YAML with 1 to 8 factor policies and archive data"`
	// Key makes a repeated submission return the first result; research agents set it.
	Key string `json:"idempotency_key,omitempty"`
}

type factorJobIn struct {
	ID string `json:"id" query:"id" validate:"required" jsonschema:"Research job ID returned by factor_research_submit"`
}

func (in *factorJobIn) Validate() error {
	if !mcpFactorJobID.MatchString(in.ID) {
		return op.Invalid("id", "expected a research job ID")
	}
	return nil
}

type factorArtifactIn struct {
	op.PageIn
	ID   string `json:"id" query:"id" validate:"required"`
	Kind string `json:"kind" query:"kind" validate:"required,oneof=summary evaluation portfolio panel" jsonschema:"summary, evaluation, portfolio or panel"`
}

func (in *factorArtifactIn) Validate() error {
	if !mcpFactorJobID.MatchString(in.ID) {
		return op.Invalid("id", "expected a research job ID")
	}
	return nil
}

// workbenchFailure maps a workbench failure to an API error that keeps the status it chose; a plain error is
// a bad argument.
func workbenchFailure(err error) error {
	if err == nil {
		return nil
	}
	var failure *fail.Error
	if !errors.As(err, &failure) {
		te := statusToolError(fiber.StatusBadRequest, err.Error())
		te.Status = fiber.StatusBadRequest
		return te
	}
	te := statusToolError(failure.Status, failure.Reason)
	te.Status = failure.Status
	return te
}

// factorResearchService is the factor research job runner of the server; the research switch is set at start.
type factorResearchService struct {
	enabled bool
	once    sync.Once
	jobs    *wresearch.FactorJobs
}

// admitWork registers one unit of background work in the server's wait group; ok is false while it stops.
func (s *DevServer) admitWork() (release func(), ok bool) {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	if s.stopped.Load() {
		return nil, false
	}
	s.wg.Add(1)
	return s.wg.Done, true
}

// factorJobs builds the job runner on first use, after the research switch was set.
func (s *DevServer) factorJobs() *wresearch.FactorJobs {
	s.factorResearch.once.Do(func() {
		s.factorResearch.jobs = wresearch.NewFactorJobs(s.factorResearch.enabled, wresearch.FactorDeps{
			DataDir: s.DataDir, Admit: s.admitWork, Context: s.ctx, ConfigureProcess: configureOptimizeProcess,
		})
	})
	return s.factorResearch.jobs
}

// requireFactorWorkbenchAuth admits only the password-authenticated developer session.
func requireFactorWorkbenchAuth(c *fiber.Ctx) error {
	// Set by the developer Basic Auth middleware after credential verification.
	if c.Locals(devWebAuthUserKey{}) != "banbot" {
		return fiber.NewError(fiber.StatusForbidden, "start the developer Web server with --password to use the factor workbench")
	}
	return c.Next()
}

// requireResearchEnabled refuses submissions while the research switch is off.
func (s *DevServer) requireResearchEnabled(c *fiber.Ctx) error {
	if !s.factorResearch.enabled {
		return fiber.NewError(fiber.StatusForbidden, "developer factor research is disabled")
	}
	return c.Next()
}

// requireResearchOrigin rejects a cross-origin research submission.
func requireResearchOrigin(c *fiber.Ctx) error {
	if origin := c.Get(fiber.HeaderOrigin); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || u.Host != c.Hostname() || (u.Scheme != "http" && u.Scheme != "https") {
			return fiber.NewError(fiber.StatusForbidden, "research requests must come from the developer Web origin")
		}
	}
	return c.Next()
}

// factorAuthOps are the factor workbench operations that need the password-authenticated session.
func (s *DevServer) factorAuthOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, factorValidateIn, map[string]any]{
			Meta: op.Meta{Name: "factor_validate", Method: "POST", Path: "/factor_validate", Level: op.Read, Idempotent: true,
				Summary: "Compile a factor expression spec and report its inputs, outputs, warmup and hash without running it"},
			Handle: func(_ context.Context, _ *DevServer, in factorValidateIn) (map[string]any, error) {
				out, err := wresearch.ValidateExpression(in.Spec)
				return out, workbenchFailure(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, factorDraftIn, *wresearch.Draft]{
			Meta: op.Meta{Name: "factor_draft", Method: "POST", Path: "/factor_draft", Level: op.Read, Idempotent: true,
				Summary: "Edit fields of one policy in a factor research YAML and return the updated YAML and field values. It only returns text and never saves"},
			Handle: func(_ context.Context, _ *DevServer, in factorDraftIn) (*wresearch.Draft, error) {
				out, err := wresearch.EditDraft(wresearch.DraftRequest{Config: in.Config, Index: in.Index, Changes: in.Changes})
				return out, workbenchFailure(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, factorJobIn, wresearch.FactorStatus]{
			Meta: op.Meta{Name: "factor_research_status", Path: "/factor_research/id", Level: op.Read, Idempotent: true,
				Summary: "Read the state of a factor research job: running, done or failed"},
			Handle: func(_ context.Context, s *DevServer, in factorJobIn) (wresearch.FactorStatus, error) {
				out, err := s.factorJobs().Status(in.ID)
				return out, workbenchFailure(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, factorArtifactIn, op.Page[json.RawMessage]]{
			Meta: op.Meta{Name: "factor_research_artifact", Path: "/factor_research/artifact", Level: op.Read, Idempotent: true,
				Paging:  &op.Paging{Max: factorArtifactPageRows, Default: factorArtifactPageRows},
				Summary: "Read one page of a finished factor research result (summary, evaluation, portfolio or panel)"},
			Handle: func(_ context.Context, s *DevServer, in factorArtifactIn) (op.Page[json.RawMessage], error) {
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[json.RawMessage]{}, err
				}
				page, err := s.factorJobs().Artifact(in.ID, in.Kind, int(offset))
				if err != nil {
					return op.Page[json.RawMessage]{}, workbenchFailure(err)
				}
				out := op.Page[json.RawMessage]{Items: page.Rows}
				if page.Next > 0 {
					out.NextCursor = op.IntCursor(int64(page.Next))
				}
				return out, nil
			},
		}.Bind(s),
	}
}

// factorStateOp tells the page whether research may be submitted; it is not an MCP tool.
func (s *DevServer) factorStateOp() op.Op {
	return op.Operation[*DevServer, struct{}, factorEnabledOut]{
		Meta: op.Meta{Name: "get_factor_research_state", Path: "/factor_research", Level: op.Read, Idempotent: true,
			Summary: "Tell whether factor research jobs may be submitted on this server"},
		Handle: func(_ context.Context, s *DevServer, _ struct{}) (factorEnabledOut, error) {
			return factorEnabledOut{Enabled: s.factorResearch.enabled}, nil
		},
	}.Bind(s)
}

// factorSubmitOp starts a research job; REST adds the same-origin check on top.
func (s *DevServer) factorSubmitOp() op.Op {
	return op.Operation[*DevServer, factorSubmitIn, wresearch.FactorStatus]{
		Meta: op.Meta{Name: "factor_research_submit", Method: "POST", Path: "/factor_research", Level: op.Run,
			Summary: "Start a factor research job on archived data. Requires the research switch (--factor-research) on the Web server; one job runs at a time. Poll factor_research_status, then read results with factor_research_artifact"},
		Handle: func(_ context.Context, s *DevServer, in factorSubmitIn) (wresearch.FactorStatus, error) {
			if !s.factorResearch.enabled {
				return wresearch.FactorStatus{}, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "factor_research", Reason: "factor research is disabled; start the Web server with the research switch"}
			}
			run := func() (any, error) {
				status, err := s.factorJobs().Submit(in.Config)
				return status, workbenchFailure(err)
			}
			if in.Key == "" {
				out, err := run()
				status, _ := out.(wresearch.FactorStatus)
				return status, err
			}
			out, err := s.mcpWrites.do("factor_research_submit", in.Key, factorSubmitIn{Config: in.Config}, run)
			status, _ := out.(wresearch.FactorStatus)
			return status, err
		},
	}.Bind(s)
}

// factorParamsOp edits factor strategy parameters of the inline backtest YAML (no workbench session needed).
func (s *DevServer) factorParamsOp() op.Op {
	return op.Operation[*DevServer, factorParamsIn, *wresearch.ParamsResult]{
		Meta: op.Meta{Name: "factor_params_draft", Method: "POST", Path: "/factor_params_draft", Level: op.Read, Idempotent: true,
			Summary: "Change parameters of a factor strategy in the inline backtest YAML and return the updated YAML. It only returns text and never saves"},
		Handle: func(_ context.Context, _ *DevServer, in factorParamsIn) (*wresearch.ParamsResult, error) {
			out, err := wresearch.EditParams(&wresearch.ParamsArgs{Configs: in.Configs, Paths: in.Paths,
				Definition: in.Definition, Index: in.Index, Changes: in.Changes})
			return out, workbenchFailure(err)
		},
	}.Bind(s)
}

// factorOps lists every factor workbench operation.
func (s *DevServer) factorOps() []op.Op {
	return append(s.factorAuthOps(), s.factorSubmitOp(), s.factorParamsOp())
}

// factorRESTOps lists the factor operations with a route, for the OpenAPI document and generated types.
func (s *DevServer) factorRESTOps() []op.Op {
	return append(s.factorOps(), s.factorStateOp())
}

// regFactorResearchAPI mounts the factor workbench behind the developer session check; the research
// submission also checks the request origin.
func (s *DevServer) regFactorResearchAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{requireFactorWorkbenchAuth}}, append(s.factorAuthOps(), s.factorStateOp())...)
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{requireFactorWorkbenchAuth, s.requireResearchEnabled, requireResearchOrigin}}, s.factorSubmitOp())
	op.Fiber(api, op.FiberOptions{}, s.factorParamsOp())
}

// registerMCPFactor registers the factor tools of the research MCP server.
func (s *DevServer) registerMCPFactor(r *mcp.Registry) {
	op.MCP(r, s.factorOps()...)
}
