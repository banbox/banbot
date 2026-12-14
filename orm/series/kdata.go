package series

import (
	"github.com/banbox/banbot/market/calendar"

	"github.com/banbox/banbot/core"
)

func ParseDownArgsAt(tfMSecs int64, startMS, endMS int64, limit int, withUnFinish bool, nowMS int64) (int64, int64) {
	return ParseDownArgsCal(calendar.FullDay, tfMSecs, startMS, endMS, limit, withUnFinish, nowMS)
}

// parseDownArgsCal turns a (start, end, limit) request into the range of bar labels [start, end) it reads on
// the instrument's calendar: start moves up to the first bar that begins at or after it, end is the label of
// the bar that is open at end (one bar later with withUnFinish when that bar has begun), and a limit counts
// trading bars forward from start or back from end.
func ParseDownArgsCal(cal *calendar.Calendar, tfMSecs int64, startMS, endMS int64, limit int, withUnFinish bool, nowMS int64) (int64, int64) {
	if startMS > 0 && startMS != core.MSMinStamp {
		startMS = cal.Bind(tfMSecs).First(startMS)
		if limit > 0 && endMS == 0 {
			endMS = cal.Bind(tfMSecs).Ahead(startMS, limit)
		}
	}
	if endMS == 0 {
		endMS = nowMS
	}
	alignEndMS := cal.Bind(tfMSecs).Align(endMS)
	if withUnFinish {
		if cal.Full() {
			if endMS%tfMSecs > 0 {
				alignEndMS += tfMSecs
			}
		} else if alignEndMS < endMS {
			alignEndMS = cal.Bind(tfMSecs).Next(alignEndMS)
		}
	}
	endMS = alignEndMS
	if startMS == 0 && limit > 0 {
		startMS = cal.Bind(tfMSecs).Back(endMS, limit)
	}
	return startMS, endMS
}
