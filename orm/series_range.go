package orm

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

func ValidateSeriesInfo(info *SeriesInfo) *errs.Error {
	return validateSeriesInfo(info)
}

func seriesCoverageHoles(sid int32, startMS, endMS int64, rows []*DataRecord) ([]MSRange, *errs.Error) {
	covered := make([]MSRange, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		if row.Sid != 0 && row.Sid != sid {
			return nil, errs.NewMsg(core.ErrBadConfig, "series row sid %d does not match target sid %d", row.Sid, sid)
		}
		if row.EndMS <= row.TimeMS {
			return nil, errs.NewMsg(core.ErrBadConfig, "series row end_ms must be greater than time_ms")
		}
		curStart := max(startMS, row.TimeMS)
		curEnd := min(endMS, row.EndMS)
		if curEnd > curStart {
			covered = append(covered, MSRange{Start: curStart, Stop: curEnd})
		}
	}
	return subtractMSRanges(MSRange{Start: startMS, Stop: endMS}, mergeMSRanges(covered)), nil
}
