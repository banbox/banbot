package catalog

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// LoadVenue loads what the master knows about a venue into the catalog: the instruments scoped to the venue,
// the venue's aliases and the instruments they point to (listed instruments are scoped to their exchange).
func (q Store) LoadVenue(ctx context.Context, venue string) *errs.Error {
	state, err := q.requireSymbolState()
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	return q.loadExgSymbols(ctx, state, venue)
}

func (q *CatalogQueries) LoadVenue(ctx context.Context, venue string) *errs.Error {
	if q == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.SymbolState()
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "explicit storage requires an explicit instrument catalog")
	}
	return On(q.Queries).loadExgSymbols(ctx, state, venue)
}

// LoadAll loads every live instrument and alias of the master into the catalog.
func (q *CatalogQueries) LoadAll(ctx context.Context) *errs.Error {
	if q == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.SymbolState()
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "explicit storage requires an explicit instrument catalog")
	}
	return On(q.Queries).loadExgSymbols(ctx, state, "")
}

func (q Store) loadExgSymbols(ctx context.Context, state *Catalog, venue string) *errs.Error {
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "instrument catalog is required")
	}
	unlockEnsure := state.SidAllocator().LockEnsure()
	defer unlockEnsure()
	return q.loadExgSymbolsLocked(ctx, state, venue)
}

// loadExgSymbolsLocked is used by catalog operations that already own the
// allocator ensure lock. Keeping the database read and cache publication in a
// separate call shape avoids recursive locking in EnsureInstruments.
// venue is a scope or an alias source; "" loads everything.
func (q Store) loadExgSymbolsLocked(ctx context.Context, state *Catalog, venue string) *errs.Error {
	exsList, err := q.ListInstruments(ctx, venue)
	if err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	aliases, err := q.ListAliases(ctx, venue)
	if err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	if venue != "" && len(aliases) > 0 {
		have := make(map[int32]bool, len(exsList))
		for _, exs := range exsList {
			have[exs.ID] = true
		}
		var missing []int32
		for _, a := range aliases {
			if !have[a.Sid] {
				have[a.Sid] = true
				missing = append(missing, a.Sid)
			}
		}
		more, err := q.ListInstrumentsByIDs(ctx, missing)
		if err != nil {
			return storage.NewDbErr(core.ErrDbReadFail, err)
		}
		exsList = append(exsList, more...)
	}
	if err := cacheExgSymbolsForState(state, exsList); err != nil {
		return errs.New(core.ErrBadConfig, fmt.Errorf("cache instrument: %w", err))
	}
	for _, a := range aliases {
		state.CacheAlias(a)
	}
	return nil
}

// kindMismatch is 1 for a row whose market contradicts its symbol: spot under a contract symbol or the reverse.
func kindMismatch(ins *orm.Instrument) int {
	if (ins.Kind == orm.KindSpot) == strings.Contains(ins.Symbol, ":") {
		return 1
	}
	return 0
}

// cacheExgSymbolsForState publishes stored rows in the catalog and advances the shared SID allocator past them.
func cacheExgSymbolsForState(state *Catalog, exsList []*orm.Instrument) error {
	// The first row of a (scope, symbol) owns the identity. A QuestDB carry-over of exsymbol can leave two rows of
	// different markets under one: the row whose market matches its symbol (contracts carry ':') goes first.
	exsList = slices.Clone(exsList)
	slices.SortStableFunc(exsList, func(a, b *orm.Instrument) int {
		return cmp.Compare(kindMismatch(a), kindMismatch(b))
	})
	owners := make(map[string]int32, len(exsList))
	for _, exs := range exsList {
		key := exs.Key()
		if owner, ok := owners[key]; ok && owner != exs.ID {
			log.Warn("two instruments share an identity, the later one is reachable by sid only", zap.String("key", key),
				zap.Int32("owner", owner), zap.Int32("sid", exs.ID), zap.String("kind", exs.Kind))
			continue
		}
		owners[key] = exs.ID
	}
	if state == nil {
		return fmt.Errorf("instrument catalog is required")
	}
	for _, exs := range exsList {
		if exs == nil {
			continue
		}
		state.ObserveSID(exs.ID)
		if err := state.cacheExSymbolChecked(exs); err != nil {
			return err
		}
	}
	return nil
}

// EnsureInstruments resolves and persists symbols using this runtime's symbol
// indexes. The database handle is bound to the same state for every cache
// update made by this operation.
func (s *Catalog) EnsureInstruments(ctx context.Context, symbols []*orm.Instrument, exchanges ...string) *errs.Error {
	if s == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol state is required")
	}
	allocator := s.SidAllocator()
	unlockEnsure := allocator.LockEnsure()
	defer unlockEnsure()

	var err *errs.Error
	var exgNames = make(map[string]bool)
	for _, exs := range symbols {
		if exs == nil {
			return errs.NewMsg(core.ErrBadConfig, "symbol is required")
		}
		if exs.Scope == "" || exs.Symbol == "" {
			return errs.NewMsg(core.ErrBadConfig, "instrument needs a scope and a symbol")
		}
		exs.Normalize()
		exgNames[exs.Scope] = true
	}
	for _, name := range exchanges {
		exgNames[name] = true
	}
	pq, conn2, err2 := s.Conn(ctx)
	if err2 != nil {
		return err2
	}
	defer conn2.Release()
	spq := newEnsureSymbolQueries(On(pq).WithSeriesCatalog(s), s)
	if s.SymbolCount() == 0 {
		// Not yet loaded, load the information of all the underlying assets of the specified exchange
		// 尚未加载，加载指定交易所所有标的信息
		for exgId := range exgNames {
			err = On(spq.Queries).loadExgSymbolsLocked(ctx, s, exgId)
			if err != nil {
				return err
			}
		}
	}
	if err := reserveStateSymbols(allocator, s, exgNames); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	// Check symbols that need to be inserted
	// 检查需要插入的标的
	adds := map[string]*orm.Instrument{}
	for _, exs := range symbols {
		key := orm.InstrumentKey(exs.Scope, exs.Symbol)
		item, resolveErr := ResolveEnsuredSymbolLocked(allocator, s, exs)
		if resolveErr != nil {
			return errs.New(core.ErrBadConfig, resolveErr)
		}
		if item == nil {
			adds[key] = exs
		}
	}
	if len(adds) == 0 {
		return nil
	}
	// Reload and add under the allocator-owned ensure reservation. Runtimes
	// created by one Process share this boundary; independent legacy states do
	// not, and cross-process uniqueness still depends on storage constraints.
	for exgId := range exgNames {
		err = On(spq.Queries).loadExgSymbolsLocked(ctx, s, exgId)
		if err != nil {
			return err
		}
	}
	if err := reserveStateSymbols(allocator, s, exgNames); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	argList := make([]*orm.Instrument, 0, len(adds))
	for _, item := range adds {
		resolved, resolveErr := ResolveEnsuredSymbolLocked(allocator, s, item)
		if resolveErr != nil {
			return errs.New(core.ErrBadConfig, resolveErr)
		}
		if resolved != nil {
			continue
		}
		argList = append(argList, item.Clone())
	}
	_, err_ := On(spq.Queries).addSymbolsLocked(ctx, s, argList)
	if err_ != nil {
		errMsg := err_.Error()
		if strings.Contains(errMsg, "SQLSTATE 22001") {
			log.Error("save fail, data too lang", zap.Error(err_), zap.Any("data", argList))
		}
		return storage.NewDbErr(core.ErrDbExecFail, err_)
	}
	// QuestDB may not expose the inserted WAL rows to the reload below before
	// timeout. Keep the allocator reservation until a later visibility pass.
	if err := reserveStateSymbols(allocator, s, exgNames); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	for exgId := range exgNames {
		err = On(spq.Queries).loadExgSymbolsLocked(ctx, s, exgId)
		if err != nil {
			return err
		}
	}
	if err := reserveStateSymbols(allocator, s, exgNames); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	// 刷新Sid
	for _, exs := range symbols {
		if _, err := ResolveEnsuredSymbolLocked(allocator, s, exs); err != nil {
			return errs.New(core.ErrBadConfig, err)
		}
	}
	return nil
}

func newEnsureSymbolQueries(q *storage.Queries, state *Catalog) *CatalogQueries {
	return NewCatalogQueries(q, state)
}

func reserveStateSymbols(allocator *SIDAllocator, state *Catalog, exchanges map[string]bool) error {
	if allocator == nil || state == nil {
		return nil
	}
	reservations := make([]sidReservation, 0)
	for _, item := range state.ListVenue("") {
		if item == nil || item.ID <= 0 || len(exchanges) != 0 && !exchanges[item.Scope] {
			continue
		}
		reservations = append(reservations, sidReservation{
			key: orm.InstrumentKey(item.Scope, item.Symbol),
			id:  item.ID,
		})
	}
	if err := allocator.reserveSIDBatch(reservations); err != nil {
		return fmt.Errorf("reserve cached exchange symbol SIDs: %w", err)
	}
	return nil
}

// resolveEnsuredSymbolLocked resolves a symbol while the caller owns the
// allocator's ensure lock. Keeping this form separate avoids recursive lock
// acquisition in EnsureSymbols while preserving a safe wrapper for callers
// that do not already hold the lock.
func ResolveEnsuredSymbolLocked(allocator *SIDAllocator, state *Catalog, target *orm.Instrument) (*orm.Instrument, error) {
	if target == nil {
		return nil, nil
	}
	if state == nil {
		return nil, fmt.Errorf("resolve exchange symbol: symbol state is nil")
	}
	key := orm.InstrumentKey(target.Scope, target.Symbol)
	item := state.Get(target.Scope, target.Symbol)
	if id := allocator.ReservedSID(key); id > 0 {
		if item != nil && item.ID != id {
			return nil, fmt.Errorf("logical symbol %s is cached as sid %d, reserved as sid %d", key, item.ID, id)
		}
		if item == nil {
			reserved := *target
			reserved.ID = id
			if err := state.cacheExSymbolChecked(&reserved); err != nil {
				return nil, err
			}
			item = state.Get(target.Scope, target.Symbol)
		}
	}
	if item != nil {
		*target = *CloneExSymbol(item)
	}
	return item, nil
}

// ParseShort resolves a display symbol using only this symbol catalog.
// ParseShort resolves what a user typed for venue: a symbol of the venue, or the display name (ToShort) of one
// of its instruments. The catalog is loaded from storage once when it knows nothing about the venue.
func (state *Catalog) ParseShort(ctx context.Context, exgName, short string) (*orm.Instrument, *errs.Error) {
	if state == nil {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "instrument catalog is required")
	}
	find := func() *orm.Instrument {
		if item := state.ResolveVenue(exgName, short); item != nil {
			return item
		}
		var found *orm.Instrument
		for _, item := range state.ListVenue(exgName) {
			if item.ToShort() == short && (found == nil || item.ID < found.ID) {
				found = item
			}
		}
		return found
	}
	if item := find(); item != nil {
		return item, nil
	}
	if state.MarketCount(exgName) == 0 {
		pq2, conn2, err2 := state.Conn(ctx)
		if err2 != nil {
			return nil, err2
		}
		err := On(pq2).WithCatalog(state).LoadVenue(ctx, exgName)
		conn2.Release()
		if err != nil {
			return nil, err
		}
		if item := find(); item != nil {
			return item, nil
		}
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s not exist in %d cache for %s", short, state.MarketCount(exgName), exgName)
}
