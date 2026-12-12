package dev

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"net/url"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/gofiber/fiber/v2"
)

// wsFailure maps a workspace service failure to the shared API error; other errors pass through.
func wsFailure(err error) error {
	var failure *fail.Error
	if !errors.As(err, &failure) {
		return err
	}
	out := &mcp.ToolError{Stage: failure.Stage, Field: failure.Field, Reason: failure.Reason}
	switch failure.Kind {
	case fail.KindInvalid:
		out.Code, out.Stage = mcp.CodeInvalidArgument, "validation"
	case fail.KindNotFound:
		out.Code, out.Stage = mcp.CodeNotFound, "lookup"
	case fail.KindUnavailable:
		out.Code, out.Stage = mcp.CodeUnavailable, "execution"
	case fail.KindConflict:
		out.Code, out.Stage = mcp.CodeConflict, "conflict"
	case fail.KindBusy:
		out.Code, out.Stage, out.Retryable, out.RetryAfterMS = mcp.CodeInProgress, "submission", true, 1000
	}
	return out
}

// auditFailure maps an audit report read failure to the status the page expects.
func auditFailure(err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return fiber.NewError(fiber.StatusNotFound, "data audit report not found")
	case errors.Is(err, wdata.ErrAuditInvalid):
		return fiber.NewError(fiber.StatusUnprocessableEntity, wdata.ErrAuditInvalid.Error())
	case errors.Is(err, wdata.ErrAuditLimit):
		return fiber.NewError(fiber.StatusServiceUnavailable, wdata.ErrAuditLimit.Error())
	case errors.Is(err, wdata.ErrAuditBusy):
		return fiber.NewError(fiber.StatusServiceUnavailable, wdata.ErrAuditBusy.Error())
	default:
		return fiber.NewError(fiber.StatusInternalServerError, "failed to read data audit reports")
	}
}

// auditReader reads the audit reports of this server's data directory.
func (s *DevServer) auditReader() *wdata.AuditReader {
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

// auditOps are the data audit report and derived diagnostic reads under /api/dev. They sit behind the local
// same-origin guard and reject duplicate or unknown query parameters (see mountStrict).
func (s *DevServer) auditOps() []strictOp {
	return []strictOp{
		{[]string{"archive", "start", "end", "cursor", "limit"}, op.Operation[*DevServer, dataAuditListIn, op.Page[wdata.AuditSummary]]{
			Meta: op.Meta{Name: "list_data_audit_reports", Path: "/data_audit_reports", Level: op.Read, Idempotent: true, NoStore: true,
				Paging:  &op.Paging{Max: wdata.AuditMaxEntries, Default: 100},
				Summary: "List stored data audit reports, newest first"},
			Handle: func(_ context.Context, s *DevServer, in dataAuditListIn) (op.Page[wdata.AuditSummary], error) {
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[wdata.AuditSummary]{}, err
				}
				reports, err := s.auditReader().List(wdata.AuditFilter{Archive: in.Archive, Start: in.Start, End: in.End})
				if err != nil {
					return op.Page[wdata.AuditSummary]{}, auditFailure(err)
				}
				if int64(len(reports)) > offset {
					reports = reports[offset:]
				} else {
					reports = nil
				}
				// reports are sorted; the cursor is the offset of the first report of the next page
				page := op.NewPage(reports, in.Limit, func(wdata.AuditSummary) string { return op.IntCursor(offset + int64(in.Limit)) })
				return page, nil
			},
		}.Bind(s)},
		{[]string{"id"}, op.Operation[*DevServer, dataAuditIDIn, wdata.AuditDetail]{
			Meta: op.Meta{Name: "get_data_audit_report", Path: "/data_audit_report", Level: op.Read, Idempotent: true, NoStore: true,
				Summary: "Read one stored data audit report"},
			Handle: func(_ context.Context, s *DevServer, in dataAuditIDIn) (wdata.AuditDetail, error) {
				report, err := s.auditReader().Read(in.ID)
				if err != nil {
					return wdata.AuditDetail{}, auditFailure(err)
				}
				return report, nil
			},
		}.Bind(s)},
		{[]string{"expression", "timeframe", "warmup_bars", "spec", "job_symbol"}, op.Operation[*DevServer, derivedDiagnosticIn, *wdata.DerivedResult]{
			Meta: op.Meta{Name: "get_data_derived_diagnostics", Path: "/data_derived_diagnostics", Level: op.Read, Idempotent: true, NoStore: true,
				Summary: "Compile and bind a derived-series declaration and report its input requirements"},
			Handle: func(_ context.Context, s *DevServer, in derivedDiagnosticIn) (*wdata.DerivedResult, error) {
				query := url.Values{}
				for key, value := range map[string]string{"expression": in.Expression, "timeframe": in.Timeframe,
					"warmup_bars": in.WarmupBars, "spec": in.Spec, "job_symbol": in.JobSymbol} {
					if value != "" {
						query.Set(key, value)
					}
				}
				if len(query.Encode()) > wdata.MaxDerivedQuery {
					return nil, fiber.NewError(fiber.StatusRequestURITooLong, "derived diagnostic query is too large")
				}
				result, err := wdata.PreviewDerived(s.Data, query)
				if err != nil {
					return nil, op.Invalid("query", err.Error())
				}
				return result, nil
			},
		}.Bind(s)},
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
			if len(items) != 1 || items[0] == "" || !containsString(allowed, name) {
				return fiber.NewError(fiber.StatusBadRequest, "invalid query")
			}
		}
		return c.Next()
	}
}

func containsString(list []string, item string) bool {
	for _, v := range list {
		if v == item {
			return true
		}
	}
	return false
}

// mountStrict mounts the operations with the same-origin guard and their strict query check.
func (s *DevServer) mountStrict(api fiber.Router, ops []strictOp) {
	mountStrictWith(api, ops, diagnosticGuard())
}

// mountStrictWith is mountStrict with the given guards ahead of the query check.
func mountStrictWith(api fiber.Router, ops []strictOp, guards ...fiber.Handler) {
	for _, item := range ops {
		before := append(append([]fiber.Handler(nil), guards...), strictQuery(item.allowed))
		op.Fiber(api, op.FiberOptions{Before: before}, item.op)
	}
}

// strictOps lists the operations of ops for the OpenAPI document.
func strictOps(ops []strictOp) []op.Op {
	out := make([]op.Op, len(ops))
	for i, item := range ops {
		out[i] = item.op
	}
	return out
}

// diagnosticOps are the data diagnostics reads. They sit behind the local same-origin guard.
func (s *DevServer) diagnosticOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, struct{}, wdata.SourceCapabilitiesOut]{
			Meta: op.Meta{Name: "get_data_source_capabilities", Path: "/data_source_capabilities", Level: op.Read, Idempotent: true,
				Summary: "List the data sources, their timeframes and whether they can be downloaded"},
			Handle: func(_ context.Context, s *DevServer, _ struct{}) (wdata.SourceCapabilitiesOut, error) {
				out, err := wdata.SourceCapabilities(s.Data)
				return out, wsFailure(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, diagnosticSeriesIn, *wdata.SeriesResult]{
			Meta: op.Meta{Name: "get_data_series_diagnostics", Path: "/data_series_diagnostics", Level: op.Read, Idempotent: true,
				Summary: "Read the schema, coverage and a page of values of one stored series"},
			Handle: func(ctx context.Context, s *DevServer, in diagnosticSeriesIn) (*wdata.SeriesResult, error) {
				out, err := wdata.SeriesDiagnostics(ctx, s.Data, wdata.SeriesArgs(in))
				return out, wsFailure(err)
			},
		}.Bind(s),
		s.seriesDownloadOp(),
	}
}

// diagnosticSeriesIn is the series diagnostics selector; its cross-field bounds live in the data service.
type diagnosticSeriesIn wdata.SeriesArgs

func (in *diagnosticSeriesIn) Validate() error {
	return wsFailure(wdata.ValidateSeriesArgs(wdata.SeriesArgs(*in)))
}

// The production dev listener requires Basic Auth off loopback. Apply an
// origin check as well so a different site cannot use the local browser's
// credentials or the password-free loopback listener.
func sameOriginDataDiagnostic(next fiber.Handler) fiber.Handler {
	return func(c *fiber.Ctx) error {
		host := string(c.Request().Header.Host())
		if c.Locals(devWebAuthUserKey{}) != "banbot" && !localDiagnosticHost(host) {
			return fiber.ErrUnauthorized
		}
		c.Set(fiber.HeaderCacheControl, "no-store")
		if !sameOriginDevRequest(c) {
			return fiber.ErrForbidden
		}
		return next(c)
	}
}

// diagnosticGuard is sameOriginDataDiagnostic as route middleware.
func diagnosticGuard() fiber.Handler {
	return sameOriginDataDiagnostic(func(c *fiber.Ctx) error { return c.Next() })
}

type devWebAuthUserKey struct{}

func localDiagnosticHost(host string) bool {
	name, _, err := net.SplitHostPort(host)
	if err != nil {
		name = strings.Trim(host, "[]")
	}
	return strings.EqualFold(name, "localhost") || net.ParseIP(name).IsLoopback()
}
