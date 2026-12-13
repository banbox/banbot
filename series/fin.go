package series

import (
	"context"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/fin"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// FinLoadFunc reads the timelines of one statement view (ormStorage.Queries.LoadFinTimelines).
type FinLoadFunc func(ctx context.Context, opts fin.FinLoadOptions) (map[int32]*fin.FinTimeline, *errs.Error)

// FinDemand is the fundamentals a runtime reads for one instrument.
type FinDemand struct {
	Ins        *orm.Instrument
	Statements []string
}

// FinSyncFunc brings the stored fundamentals of the given instruments up to date before they are loaded. It is
// best effort: what cannot be downloaded is read as stored.
type FinSyncFunc func(ctx context.Context, demands []FinDemand)

// FinStorageLoader returns the loader that reads timelines from a storage.
func FinStorageLoader(storage *ormStorage.Storage) FinLoadFunc {
	return func(ctx context.Context, opts fin.FinLoadOptions) (map[int32]*fin.FinTimeline, *errs.Error) {
		if storage == nil {
			return nil, errs.NewMsg(core.ErrDbConnFail, "fundamentals need a storage")
		}
		if ctx == nil {
			ctx = context.Background()
		}
		sess, conn, err := storage.Conn(ctx)
		if err != nil {
			return nil, err
		}
		defer conn.Release()
		return fin.On(sess).LoadFinTimelines(ctx, opts)
	}
}
