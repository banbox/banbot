package backtest

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/web/op"
)

// btFactorTimelineIn pages the factor decisions of a backtest; line selects one decision for inspection.
type btFactorTimelineIn struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"required,gt=0"`
	Result int   `json:"result,omitempty" query:"result" validate:"min=0" jsonschema:"Zero-based result index"`
	Line   int   `json:"line,omitempty" query:"line" validate:"min=0" jsonschema:"Decision line from the timeline to inspect"`
	op.PageIn
}

func (s *Handlers) GetFactorTimelinePage(ctx context.Context, in btFactorTimelineIn) (factorTimelineOut, error) {
	offset, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return factorTimelineOut{}, err
	}
	tl, err := s.Reports().FactorTimeline(ctx, in.TaskID, in.Result, int(offset), in.Line)
	if err != nil {
		return factorTimelineOut{}, devapi.ReportErr(err)
	}
	return pageFactorTimeline(tl, int(offset), in.Limit), nil
}
