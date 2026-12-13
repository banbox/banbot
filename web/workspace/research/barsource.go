package research

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	bresearch "github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/base"
)

// BarSource reads the stored execution bar a research audit compares fills against.
func BarSource(deps *data.RuntimeDeps) bresearch.BarSource {
	return func(ctx context.Context, key bresearch.BarKey, step int64) (*bresearch.ExecutionBar, error) {
		if key.SID <= 0 || key.SID > math.MaxInt32 || deps == nil {
			return nil, fmt.Errorf("research data source is unavailable")
		}
		query, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		result, err := base.QuerySeries(query, deps, base.SeriesArgs{
			Source: orm.SeriesSourceKline, SID: int32(key.SID), TimeFrame: key.Timeframe, Fields: "low,high",
			StartMS: key.OpenMS, EndMS: key.OpenMS + step, Limit: 1,
		})
		if ctxErr := query.Err(); ctxErr != nil {
			return nil, fmt.Errorf("query execution bar for SID %d at %d (%s): %w", key.SID, key.OpenMS, key.Timeframe, ctxErr)
		}
		if err != nil {
			return nil, err
		}
		if len(result.Data) == 0 || result.Data[0].TimeMS != key.OpenMS || !result.Data[0].Closed {
			return nil, nil
		}
		low, lowOK := result.Data[0].Values["low"].(float64)
		high, highOK := result.Data[0].Values["high"].(float64)
		if !lowOK || !highOK {
			return nil, fmt.Errorf("research K-line row has invalid price fields")
		}
		return &bresearch.ExecutionBar{BarKey: key, Low: low, High: high}, nil
	}
}
