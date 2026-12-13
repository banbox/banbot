package catalog

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/orm/storage"
)

func reconcilePendingExSymbolMarkers(ctx context.Context, q *storage.Queries, state *Catalog, root string) error {
	if state == nil {
		return fmt.Errorf("reconcile exsymbol recovery markers: symbol state is nil")
	}
	allocator := state.SidAllocator()
	unlockEnsure := allocator.LockEnsure()
	defer unlockEnsure()
	return reconcilePendingExSymbolMarkersLocked(ctx, q, state, root)
}

func (a *SIDAllocator) reserveSID(key string, id int32) int32 {
	if a == nil || key == "" || id <= 0 {
		return 0
	}
	if err := a.reserveSIDBatch([]sidReservation{{key: key, id: id}}); err != nil {
		return 0
	}
	return id
}
