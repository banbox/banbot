package runner

import (
	"fmt"

	finput "github.com/banbox/banbot/factor/input"
)

// sourceDecisionGrid selects a real closed observation, never a synthetic
// periodic tick. A single publication batch containing several source grids
// cannot provide independent PIT snapshots for them, so fails explicitly.
func sourceDecisionGrid(source, timeFrame string, batch finput.HistoricalBatch) (int64, error) {
	var grid int64
	for _, r := range batch.Records {
		if r.Series.Source != source || r.Series.TimeFrame != timeFrame || !r.Series.Closed {
			continue
		}
		if r.EventTime <= 0 || r.EventTime > batch.AtMS || r.AvailableAt > batch.AtMS || r.IngestedAt > batch.AtMS {
			return 0, fmt.Errorf("runner: source decision record %s/%s is not observable at batch time", source, timeFrame)
		}
		if grid != 0 && grid != r.EventTime {
			return 0, fmt.Errorf("runner: ambiguous source decision batch for %s/%s: grids %d and %d published together", source, timeFrame, grid, r.EventTime)
		}
		grid = r.EventTime
	}
	return grid, nil
}
