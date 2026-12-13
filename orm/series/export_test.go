package series

import (
	"context"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// Internals the external tests of this package (package series_test) reach.
var IsOHLCVTransaction = isOHLCVTransaction

func (q Store) InsertOHLCVSeriesPg(fam *orm.BarFamily, timeFrame string, rows []*orm.DataSeries) (int64, *errs.Error) {
	return q.insertOHLCVSeriesPgContext(context.Background(), fam, timeFrame, rows)
}
