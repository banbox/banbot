package dev

import (
	"context"
	"net/url"

	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// dataAuditListIn filters stored audit reports; start and end bound the data range a report covers.
type dataAuditListIn struct {
	op.PageIn
	Archive string `json:"archive,omitempty" query:"archive" jsonschema:"Refresh archive file name"`
	Start   *int64 `json:"start,omitempty" query:"start" validate:"omitempty,gte=0" jsonschema:"Only reports ending after this millisecond"`
	End     *int64 `json:"end,omitempty" query:"end" validate:"omitempty,gte=0" jsonschema:"Only reports starting before this millisecond"`
}

func (in *dataAuditListIn) Validate() error {
	if in.Archive != "" && !dataAuditArchivePattern.MatchString(in.Archive) {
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
	if !validDataAuditID(in.ID) {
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

// acquireDataAuditSlot admits one concurrent audit read; the release function frees the slot.
func acquireDataAuditSlot() (release func(), ok bool) {
	select {
	case dataAuditReadSlots <- struct{}{}:
		return func() { <-dataAuditReadSlots }, true
	default:
		return nil, false
	}
}

// auditOps are the data audit report and derived diagnostic reads under /api/dev. They sit behind the local
// same-origin guard and reject duplicate or unknown query parameters (see mountStrict).
func (s *DevServer) auditOps() []strictOp {
	return []strictOp{
		{[]string{"archive", "start", "end", "cursor", "limit"}, op.Operation[*DevServer, dataAuditListIn, op.Page[dataAuditReportSummary]]{
			Meta: op.Meta{Name: "list_data_audit_reports", Path: "/data_audit_reports", Level: op.Read, Idempotent: true, NoStore: true,
				Paging:  &op.Paging{Max: dataAuditMaxEntries, Default: 100},
				Summary: "List stored data audit reports, newest first"},
			Handle: func(_ context.Context, s *DevServer, in dataAuditListIn) (op.Page[dataAuditReportSummary], error) {
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[dataAuditReportSummary]{}, err
				}
				release, ok := acquireDataAuditSlot()
				if !ok {
					return op.Page[dataAuditReportSummary]{}, fiber.NewError(fiber.StatusServiceUnavailable, "data audit report reader is busy")
				}
				defer release()
				reports, err := listDataAuditReports(s.DataDir(), dataAuditFilter{archive: in.Archive, start: in.Start, end: in.End})
				if err != nil {
					return op.Page[dataAuditReportSummary]{}, dataAuditHTTPError(err)
				}
				if int64(len(reports)) > offset {
					reports = reports[offset:]
				} else {
					reports = nil
				}
				// reports are sorted; the cursor is the offset of the first report of the next page
				page := op.NewPage(reports, in.Limit, func(dataAuditReportSummary) string { return op.IntCursor(offset + int64(in.Limit)) })
				return page, nil
			},
		}.Bind(s)},
		{[]string{"id"}, op.Operation[*DevServer, dataAuditIDIn, dataAuditReportDetail]{
			Meta: op.Meta{Name: "get_data_audit_report", Path: "/data_audit_report", Level: op.Read, Idempotent: true, NoStore: true,
				Summary: "Read one stored data audit report"},
			Handle: func(_ context.Context, s *DevServer, in dataAuditIDIn) (dataAuditReportDetail, error) {
				release, ok := acquireDataAuditSlot()
				if !ok {
					return dataAuditReportDetail{}, fiber.NewError(fiber.StatusServiceUnavailable, "data audit report reader is busy")
				}
				defer release()
				root, err := openDataAuditRoot(s.DataDir())
				if err != nil {
					return dataAuditReportDetail{}, dataAuditHTTPError(err)
				}
				defer root.Close()
				budget := int64(dataAuditMaxFileBytes)
				report, err := readDataAuditReport(root, in.ID, &budget)
				if err != nil {
					return dataAuditReportDetail{}, dataAuditHTTPError(err)
				}
				return report, nil
			},
		}.Bind(s)},
		{[]string{"expression", "timeframe", "warmup_bars", "spec", "job_symbol"}, op.Operation[*DevServer, derivedDiagnosticIn, *derivedDiagnosticResult]{
			Meta: op.Meta{Name: "get_data_derived_diagnostics", Path: "/data_derived_diagnostics", Level: op.Read, Idempotent: true, NoStore: true,
				Summary: "Compile and bind a derived-series declaration and report its input requirements"},
			Handle: func(_ context.Context, s *DevServer, in derivedDiagnosticIn) (*derivedDiagnosticResult, error) {
				query := url.Values{}
				for key, value := range map[string]string{"expression": in.Expression, "timeframe": in.Timeframe,
					"warmup_bars": in.WarmupBars, "spec": in.Spec, "job_symbol": in.JobSymbol} {
					if value != "" {
						query.Set(key, value)
					}
				}
				if len(query.Encode()) > maxDerivedDiagnosticQuery {
					return nil, fiber.NewError(fiber.StatusRequestURITooLong, "derived diagnostic query is too large")
				}
				result, err := s.previewDerivedDiagnostic(query)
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
