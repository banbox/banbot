package backtest

import (
	"context"

	"github.com/banbox/banbot/web/op"
)

// btFactorTimelineIn pages the factor decisions of a backtest; line selects one decision for inspection.
type btFactorTimelineIn struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"required,gt=0"`
	Result int   `json:"result,omitempty" query:"result" validate:"min=0" jsonschema:"Zero-based result index"`
	Line   int   `json:"line,omitempty" query:"line" validate:"min=0" jsonschema:"Decision line from the timeline to inspect"`
	op.PageIn
}

// factorTimelineIn is the position of one timeline read.
type factorTimelineIn struct {
	TaskID       int64
	Result, Line int
	Offset       int
}

func (s *Handlers) GetFactorTimelinePage(ctx context.Context, in btFactorTimelineIn) (factorTimelineOut, error) {
	offset, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return factorTimelineOut{}, err
	}
	report, err := s.getFactorTimeline(ctx, factorTimelineIn{TaskID: in.TaskID, Result: in.Result, Line: in.Line, Offset: int(offset)})
	if err != nil {
		return factorTimelineOut{}, err
	}
	return pageFactorTimeline(report, int(offset), in.Limit), nil
}
