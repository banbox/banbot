package download

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
)

func resolveEnsuredSymbol(allocator *catalog.SIDAllocator, state *catalog.Catalog, target *orm.Instrument) (*orm.Instrument, error) {
	if allocator == nil && state != nil {
		allocator = state.SidAllocator()
	}
	unlockEnsure := allocator.LockEnsure()
	defer unlockEnsure()
	return catalog.ResolveEnsuredSymbolLocked(allocator, state, target)
}
