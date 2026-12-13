package data

import (
	bdata "github.com/banbox/banbot/data"
	"github.com/banbox/banbot/web/op"
)

// AuditListIn filters stored audit reports; start and end bound the data range a report covers.
type AuditListIn struct {
	op.PageIn
	Archive string `json:"archive,omitempty" query:"archive" jsonschema:"Refresh archive file name"`
	Start   *int64 `json:"start,omitempty" query:"start" validate:"omitempty,gte=0" jsonschema:"Only reports ending after this millisecond"`
	End     *int64 `json:"end,omitempty" query:"end" validate:"omitempty,gte=0" jsonschema:"Only reports starting before this millisecond"`
}

func (in *AuditListIn) Validate() error {
	if in.Archive != "" && !ValidArchiveName(in.Archive) {
		return op.Invalid("archive", "invalid audit archive name")
	}
	if in.Start != nil && in.End != nil && *in.Start >= *in.End {
		return op.Invalid("end", "audit time range must have start before end")
	}
	return nil
}

// AuditIDIn names one stored audit report.
type AuditIDIn struct {
	ID string `json:"id" query:"id" validate:"required" jsonschema:"Audit report ID from the list"`
}

func (in *AuditIDIn) Validate() error {
	if !ValidAuditID(in.ID) {
		return op.Invalid("id", "invalid data audit report ID")
	}
	return nil
}

// Page reads the page of reports the filter selects, newest first. The cursor is the offset of the first
// report of the next page.
func (r *AuditReader) Page(in AuditListIn) (op.Page[AuditSummary], error) {
	offset, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return op.Page[AuditSummary]{}, err
	}
	reports, err := r.ListFrom(AuditFilter{Archive: in.Archive, Start: in.Start, End: in.End}, offset)
	return op.NewPage(reports, in.Limit, func(AuditSummary) string { return op.IntCursor(offset + int64(in.Limit)) }), err
}

// DerivedIn inspects one derived-series declaration, either as an expression or as a JSON spec.
type DerivedIn struct {
	Expression string `json:"expression,omitempty" query:"expression"`
	Timeframe  string `json:"timeframe,omitempty" query:"timeframe"`
	WarmupBars string `json:"warmup_bars,omitempty" query:"warmup_bars"`
	Spec       string `json:"spec,omitempty" query:"spec"`
	JobSymbol  string `json:"job_symbol,omitempty" query:"job_symbol"`
}

// Preview compiles and binds the declaration.
func (in DerivedIn) Preview(deps *bdata.RuntimeDeps) (*DerivedResult, error) {
	return PreviewDerivedFields(deps, map[string]string{"expression": in.Expression, "timeframe": in.Timeframe,
		"warmup_bars": in.WarmupBars, "spec": in.Spec, "job_symbol": in.JobSymbol})
}
