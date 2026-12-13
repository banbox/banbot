package data

import (
	"context"
	"net"
	"net/url"
	"slices"
	"strings"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/gofiber/fiber/v2"
)

// auditReader reads the audit reports of this server's data directory.
func (s *Handlers) auditReader() *wdata.AuditReader {
	s.lazy.mu.Lock()
	defer s.lazy.mu.Unlock()
	if s.lazy.audit == nil {
		s.lazy.audit = wdata.NewAuditReader(s.DataDir)
	}
	return s.lazy.audit
}

// dataAuditListIn filters stored audit reports; start and end bound the data range a report covers.
type dataAuditListIn struct {
	op.PageIn
	Archive string `json:"archive,omitempty" query:"archive" jsonschema:"Refresh archive file name"`
	Start   *int64 `json:"start,omitempty" query:"start" validate:"omitempty,gte=0" jsonschema:"Only reports ending after this millisecond"`
	End     *int64 `json:"end,omitempty" query:"end" validate:"omitempty,gte=0" jsonschema:"Only reports starting before this millisecond"`
}

func (in *dataAuditListIn) Validate() error {
	if in.Archive != "" && !wdata.ValidArchiveName(in.Archive) {
		return op.Invalid("archive", "invalid audit archive name")
	}
	if in.Start != nil && in.End != nil && *in.Start >= *in.End {
		return op.Invalid("end", "audit time range must have start before end")
	}
	return nil
}

type dataAuditIDIn struct {
	ID string `json:"id" query:"id" validate:"required" jsonschema:"Audit report ID from the list"`
}

func (in *dataAuditIDIn) Validate() error {
	if !wdata.ValidAuditID(in.ID) {
		return op.Invalid("id", "invalid data audit report ID")
	}
	return nil
}

// derivedDiagnosticIn inspects one derived-series declaration, either as an expression or as a JSON spec.
type derivedDiagnosticIn struct {
	Expression string `json:"expression,omitempty" query:"expression"`
	Timeframe  string `json:"timeframe,omitempty" query:"timeframe"`
	WarmupBars string `json:"warmup_bars,omitempty" query:"warmup_bars"`
	Spec       string `json:"spec,omitempty" query:"spec"`
	JobSymbol  string `json:"job_symbol,omitempty" query:"job_symbol"`
}

// AuditOps are the data audit report and derived diagnostic reads under /api/dev. They sit behind the local
// same-origin guard and reject duplicate or unknown query parameters (see mountStrict).
func (s *Handlers) AuditOps() []strictOp {
	read := func(name, path, summary string, paging *op.Paging) op.Meta {
		return op.Meta{Name: name, Path: path, Level: op.Read, Idempotent: true, NoStore: true, Paging: paging, Summary: summary}
	}
	return []strictOp{
		{[]string{"archive", "start", "end", "cursor", "limit"}, common.WsBind(s, read("list_data_audit_reports", "/data_audit_reports", "List stored data audit reports, newest first",
			&op.Paging{Max: wdata.AuditMaxEntries, Default: 100}),
			func(_ context.Context, s *Handlers, in dataAuditListIn) (op.Page[wdata.AuditSummary], error) {
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[wdata.AuditSummary]{}, err
				}
				reports, err := s.auditReader().ListFrom(wdata.AuditFilter{Archive: in.Archive, Start: in.Start, End: in.End}, offset)
				// reports are sorted; the cursor is the offset of the first report of the next page
				return op.NewPage(reports, in.Limit, func(wdata.AuditSummary) string { return op.IntCursor(offset + int64(in.Limit)) }), err
			})},
		{[]string{"id"}, common.WsBind(s, read("get_data_audit_report", "/data_audit_report", "Read one stored data audit report", nil),
			func(_ context.Context, s *Handlers, in dataAuditIDIn) (wdata.AuditDetail, error) {
				return s.auditReader().ReadReport(in.ID)
			})},
		{[]string{"expression", "timeframe", "warmup_bars", "spec", "job_symbol"}, common.WsBind(s, read("get_data_derived_diagnostics", "/data_derived_diagnostics",
			"Compile and bind a derived-series declaration and report its input requirements", nil),
			func(_ context.Context, s *Handlers, in derivedDiagnosticIn) (*wdata.DerivedResult, error) {
				return wdata.PreviewDerivedFields(s.Data, map[string]string{"expression": in.Expression, "timeframe": in.Timeframe,
					"warmup_bars": in.WarmupBars, "spec": in.Spec, "job_symbol": in.JobSymbol})
			})},
	}
}

// strictOp is an operation whose query accepts exactly the listed parameters, each at most once.
type strictOp struct {
	allowed []string
	op      op.Op
}

// strictQuery rejects a request whose query repeats a parameter or names one outside allowed.
func strictQuery(allowed []string) fiber.Handler {
	return func(c *fiber.Ctx) error {
		c.Set(fiber.HeaderCacheControl, "no-store")
		if len(c.BodyRaw()) != 0 {
			return fiber.NewError(fiber.StatusBadRequest, "use query parameters")
		}
		values, err := url.ParseQuery(string(c.Context().URI().QueryString()))
		if err != nil {
			return fiber.NewError(fiber.StatusBadRequest, "invalid query")
		}
		for name, items := range values {
			if len(items) != 1 || items[0] == "" || !slices.Contains(allowed, name) {
				return fiber.NewError(fiber.StatusBadRequest, "invalid query")
			}
		}
		return c.Next()
	}
}

// MountStrictWith is mountStrict with the given guards ahead of the query check.
func MountStrictWith(api fiber.Router, ops []strictOp, guards ...fiber.Handler) {
	for _, item := range ops {
		before := append(append([]fiber.Handler(nil), guards...), strictQuery(item.allowed))
		op.Fiber(api, op.FiberOptions{Before: before}, item.op)
	}
}

// StrictOps lists the operations of ops for the OpenAPI document.
func StrictOps(ops []strictOp) []op.Op {
	out := make([]op.Op, len(ops))
	for i, item := range ops {
		out[i] = item.op
	}
	return out
}

// DiagnosticOps are the data diagnostics reads. They sit behind the local same-origin guard.
func (s *Handlers) DiagnosticOps() []op.Op {
	read := func(name, path, summary string) op.Meta {
		return op.Meta{Name: name, Path: path, Level: op.Read, Idempotent: true, Summary: summary}
	}
	return []op.Op{
		common.WsBind(s, read("get_data_source_capabilities", "/data_source_capabilities", "List the data sources, their timeframes and whether they can be downloaded"),
			func(_ context.Context, s *Handlers, _ struct{}) (wdata.SourceCapabilitiesOut, error) {
				return wdata.SourceCapabilities(s.Data)
			}),
		common.WsBind(s, read("get_data_series_diagnostics", "/data_series_diagnostics", "Read the schema, coverage and a page of values of one stored series"),
			func(ctx context.Context, s *Handlers, in diagnosticSeriesIn) (*wdata.SeriesResult, error) {
				return wdata.SeriesDiagnostics(ctx, s.Data, wdata.SeriesArgs(in))
			}),
		s.seriesDownloadOp(),
	}
}

// diagnosticSeriesIn is the series diagnostics selector; its cross-field bounds live in the data service.
type diagnosticSeriesIn wdata.SeriesArgs

func (in *diagnosticSeriesIn) Validate() error {
	return common.WorkspaceError(wdata.ValidateSeriesArgs(wdata.SeriesArgs(*in)))
}

// The production dev listener requires Basic Auth off loopback. Apply an
// origin check as well so a different site cannot use the local browser's
// credentials or the password-free loopback listener.
func sameOriginDataDiagnostic(next fiber.Handler) fiber.Handler {
	return func(c *fiber.Ctx) error {
		host := string(c.Request().Header.Host())
		if c.Locals(base.AuthUserKey{}) != "banbot" && !localDiagnosticHost(host) {
			return fiber.ErrUnauthorized
		}
		c.Set(fiber.HeaderCacheControl, "no-store")
		if !base.SameOrigin(c) {
			return fiber.ErrForbidden
		}
		return next(c)
	}
}

// DiagnosticGuard is sameOriginDataDiagnostic as route middleware.
func DiagnosticGuard() fiber.Handler {
	return sameOriginDataDiagnostic(func(c *fiber.Ctx) error { return c.Next() })
}

func localDiagnosticHost(host string) bool {
	name, _, err := net.SplitHostPort(host)
	if err != nil {
		name = strings.Trim(host, "[]")
	}
	return strings.EqualFold(name, "localhost") || net.ParseIP(name).IsLoopback()
}
