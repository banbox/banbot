package data

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/web/op"
	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/banbox/banbot/web/workspace/httpguard"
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

// AuditOps are the data audit report and derived diagnostic reads under /api/dev. They sit behind the local
// same-origin guard and reject duplicate or unknown query parameters (see httpguard.MountStrict).
func (s *Handlers) AuditOps() []httpguard.StrictOp {
	read := func(name, path, summary string, paging *op.Paging) op.Meta {
		return op.Meta{Name: name, Path: path, Level: op.Read, Idempotent: true, NoStore: true, Paging: paging, Summary: summary}
	}
	return []httpguard.StrictOp{
		{Allowed: []string{"archive", "start", "end", "cursor", "limit"}, Op: devapi.WsBind(s, read("list_data_audit_reports", "/data_audit_reports", "List stored data audit reports, newest first",
			&op.Paging{Max: wdata.AuditMaxEntries, Default: 100}),
			func(_ context.Context, s *Handlers, in wdata.AuditListIn) (op.Page[wdata.AuditSummary], error) {
				return s.auditReader().Page(in)
			})},
		{Allowed: []string{"id"}, Op: devapi.WsBind(s, read("get_data_audit_report", "/data_audit_report", "Read one stored data audit report", nil),
			func(_ context.Context, s *Handlers, in wdata.AuditIDIn) (wdata.AuditDetail, error) {
				return s.auditReader().ReadReport(in.ID)
			})},
		{Allowed: []string{"expression", "timeframe", "warmup_bars", "spec", "job_symbol"}, Op: devapi.WsBind(s, read("get_data_derived_diagnostics", "/data_derived_diagnostics",
			"Compile and bind a derived-series declaration and report its input requirements", nil),
			func(_ context.Context, s *Handlers, in wdata.DerivedIn) (*wdata.DerivedResult, error) {
				return in.Preview(s.Data)
			})},
	}
}

// DiagnosticOps are the data diagnostics reads. They sit behind the local same-origin guard.
func (s *Handlers) DiagnosticOps() []op.Op {
	read := func(name, path, summary string) op.Meta {
		return op.Meta{Name: name, Path: path, Level: op.Read, Idempotent: true, Summary: summary}
	}
	return []op.Op{
		devapi.WsBind(s, read("get_data_source_capabilities", "/data_source_capabilities", "List the data sources, their timeframes and whether they can be downloaded"),
			func(_ context.Context, s *Handlers, _ struct{}) (wdata.SourceCapabilitiesOut, error) {
				return wdata.SourceCapabilities(s.Data)
			}),
		devapi.WsBind(s, read("get_data_series_diagnostics", "/data_series_diagnostics", "Read the schema, coverage and a page of values of one stored series"),
			func(ctx context.Context, s *Handlers, in diagnosticSeriesIn) (*wdata.SeriesResult, error) {
				return wdata.SeriesDiagnostics(ctx, s.Data, wdata.SeriesArgs(in))
			}),
		s.seriesDownloadOp(),
	}
}

// diagnosticSeriesIn is the series diagnostics selector; its cross-field bounds live in the data service.
type diagnosticSeriesIn wdata.SeriesArgs

func (in *diagnosticSeriesIn) Validate() error {
	return devapi.WorkspaceError(wdata.ValidateSeriesArgs(wdata.SeriesArgs(*in)))
}
