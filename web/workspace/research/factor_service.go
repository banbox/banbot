package research

import (
	"encoding/json"
	"errors"
	"net/url"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/gofiber/fiber/v2"
)

// FactorArtifactPageRows is the number of result rows one artifact page holds at most.
const FactorArtifactPageRows = 25

// Wire shapes of the factor workbench operations.
type (
	FactorValidateIn struct {
		Spec string `json:"spec" validate:"required,max=131072" jsonschema:"Factor expression spec YAML"`
	}
	FactorDraftIn struct {
		Config  string             `json:"config" validate:"required,max=131072" jsonschema:"Factor research configuration YAML"`
		Index   *int               `json:"index,omitempty" jsonschema:"Policy index to edit"`
		Changes map[string]*string `json:"changes,omitempty" validate:"max=16" jsonschema:"Field to new text; null clears the field"`
	}
	FactorEnabledOut struct {
		Enabled bool `json:"enabled"`
	}
	FactorSubmitIn struct {
		Config string `json:"config" validate:"required,max=131072" jsonschema:"Research YAML with 1 to 8 factor policies and archive data"`
		// Key makes a repeated submission return the first result; research agents set it.
		Key string `json:"idempotency_key,omitempty"`
	}
	FactorJobIn struct {
		ID string `json:"id" query:"id" validate:"required" jsonschema:"Research job ID returned by factor_research_submit"`
	}
	FactorArtifactIn struct {
		op.PageIn
		ID   string `json:"id" query:"id" validate:"required"`
		Kind string `json:"kind" query:"kind" validate:"required,oneof=summary evaluation portfolio panel" jsonschema:"summary, evaluation, portfolio or panel"`
	}
)

// Workbench keeps the status of a workbench failure; any other error is a bad argument.
func Workbench[T any](v T, err error) (T, error) {
	var failure *fail.Error
	if err != nil && !errors.As(err, &failure) {
		err = fail.WithStatus(fiber.StatusBadRequest, err.Error())
	}
	return v, err
}

// Page reads one page of a finished job's output as an op page starting at the row offset.
func (j *FactorJobs) Page(id, kind string, offset int) (op.Page[json.RawMessage], error) {
	page, err := j.Artifact(id, kind, offset)
	out := op.Page[json.RawMessage]{Items: page.Rows}
	if page.Next > 0 {
		out.NextCursor = op.IntCursor(int64(page.Next))
	}
	return out, err
}

// FactorService is the factor research job runner of a server; the research switch is set at start.
type FactorService struct {
	Enabled bool
	once    sync.Once
	jobs    *FactorJobs
}

// Jobs builds the job runner on first use, after the research switch was set.
func (f *FactorService) Jobs(deps FactorDeps) *FactorJobs {
	f.once.Do(func() { f.jobs = NewFactorJobs(f.Enabled, deps) })
	return f.jobs
}

// AdmitWork registers one unit of background work in wg; ok is false once the server stopped.
func AdmitWork(mu sync.Locker, stopped *atomic.Bool, wg *sync.WaitGroup) (release func(), ok bool) {
	mu.Lock()
	defer mu.Unlock()
	if stopped.Load() {
		return nil, false
	}
	wg.Add(1)
	return wg.Done, true
}

// RequireWorkbenchAuth admits only the password-authenticated developer session.
func RequireWorkbenchAuth(c *fiber.Ctx) error {
	// Set by the developer Basic Auth middleware after credential verification.
	if c.Locals(base.AuthUserKey{}) != "banbot" {
		return fiber.NewError(fiber.StatusForbidden, "start the developer Web server with --password to use the factor workbench")
	}
	return c.Next()
}

// RequireEnabled refuses submissions while the research switch is off.
func (f *FactorService) RequireEnabled(c *fiber.Ctx) error {
	if !f.Enabled {
		return fiber.NewError(fiber.StatusForbidden, "developer factor research is disabled")
	}
	return c.Next()
}

// RequireOrigin rejects a cross-origin research submission.
func RequireOrigin(c *fiber.Ctx) error {
	if origin := c.Get(fiber.HeaderOrigin); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || u.Host != c.Hostname() || (u.Scheme != "http" && u.Scheme != "https") {
			return fiber.NewError(fiber.StatusForbidden, "research requests must come from the developer Web origin")
		}
	}
	return c.Next()
}

// WorkbenchCaller is the caller of a workbench route: the developer session that RequireWorkbenchAuth admitted,
// or a request that needs no session.
func WorkbenchCaller(*fiber.Ctx) (op.Principal, error) { return op.Principal{Level: mcp.Trade}, nil }
