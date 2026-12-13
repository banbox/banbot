package series

import (
	"context"

	"github.com/banbox/banbot/core"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// EnsureTimescaleCompressionWithStorage keeps compression setup on the
// caller-owned database.
func EnsureTimescaleCompressionWithStorage(ctx context.Context, storage *ormStorage.Storage) *errs.Error {
	if storage == nil {
		return errs.NewMsg(core.ErrDbConnFail, "storage is not configured")
	}
	return SeriesBackendOf(storage).EnsureCompression(ctx)
}
