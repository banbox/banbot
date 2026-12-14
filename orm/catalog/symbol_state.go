package catalog

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	exgmarket "github.com/banbox/banbot/exg/market"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banbot/orm"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// SIDAllocator coordinates symbol IDs for runtimes that share one storage
// identity. It is deliberately separate from Catalog: resetting a runtime
// must not make a later runtime reuse an ID.
type SIDAllocator struct {
	identityMu      sync.RWMutex
	namespace       string
	reservationRoot string
	max             atomic.Int32
	registryMu      sync.RWMutex
	registry        *SymbolSIDRegistry

	ensureMu            sync.Mutex
	reserveMu           sync.RWMutex
	reservations        map[string]int32
	pendingReservations map[string]int32
	reservationKeys     map[int32]string
	rootMu              sync.RWMutex
	recoveryRoots       map[string]struct{}
}

// NewSIDAllocator creates an allocator with no storage namespace: it hands out ids in memory only. It is what
// catalogs that are not bound to storage use; BindStorage of the owning catalog (or NewSIDAllocatorForStorage)
// gives an allocator its namespace.
func NewSIDAllocator() *SIDAllocator {
	return newSIDAllocator("", "")
}

// NewSIDAllocatorForNamespace creates an allocator whose reservations are
// owned by one storage namespace. Its process lease and pending ledger are
// derived from that namespace, not from the current runtime DataDir.
func NewSIDAllocatorForNamespace(namespace string) *SIDAllocator {
	return newSIDAllocator(namespace, "")
}

// NewSIDAllocatorForStorage binds an allocator to the Runtime's immutable
// storage snapshot instead of package-global configuration. dataDir remains
// the recovery-marker root; the SID coordination root is identity-derived.
func NewSIDAllocatorForStorage(namespace, dataDir string) *SIDAllocator {
	return newSIDAllocator(namespace, dataDir)
}

// NewSIDAllocatorForStorageWithRegistry binds the allocator to an explicit
// shared registry. The registry is a low-frequency symbol metadata dependency;
// no registry lookup occurs on data or strategy hot paths.
func NewSIDAllocatorForStorageWithRegistry(namespace, dataDir string, registry *SymbolSIDRegistry) *SIDAllocator {
	allocator := newSIDAllocator(namespace, dataDir)
	allocator.registry = registry
	return allocator
}

func newSIDAllocator(namespace, dataDir string) *SIDAllocator {
	namespace = strings.TrimSpace(namespace)
	return &SIDAllocator{
		namespace:           namespace,
		reservationRoot:     sidReservationRoot(dataDir, namespace),
		reservations:        make(map[string]int32),
		pendingReservations: make(map[string]int32),
		reservationKeys:     make(map[int32]string),
		recoveryRoots:       make(map[string]struct{}),
	}
}

func (a *SIDAllocator) Namespace() string {
	if a == nil {
		return ""
	}
	a.identityMu.RLock()
	namespace := a.namespace
	a.identityMu.RUnlock()
	return namespace
}

// BindSIDRegistry attaches the process-owned registry to this allocator. A
// second, different registry is rejected because mixing authorities can split
// one storage identity into two SID spaces.
func (a *SIDAllocator) BindSIDRegistry(registry *SymbolSIDRegistry) error {
	if a == nil || registry == nil {
		return nil
	}
	a.registryMu.Lock()
	defer a.registryMu.Unlock()
	if a.registry != nil && a.registry != registry && a.registry.URL() != registry.URL() {
		return fmt.Errorf("SID allocator %q is already bound to registry %q", a.Namespace(), a.registry.URL())
	}
	if a.registry == nil {
		a.reserveMu.RLock()
		hasReservations := len(a.reservations) > 0 || len(a.pendingReservations) > 0
		a.reserveMu.RUnlock()
		if hasReservations {
			return fmt.Errorf("SID allocator %q cannot switch to a registry after local SID reservations exist", a.Namespace())
		}
	}
	a.registry = registry
	return nil
}

func (a *SIDAllocator) SIDRegistry() *SymbolSIDRegistry {
	if a == nil {
		return nil
	}
	a.registryMu.RLock()
	registry := a.registry
	a.registryMu.RUnlock()
	return registry
}

func (a *SIDAllocator) bindStorage(dataDir string) {
	if a == nil {
		return
	}
	base := strings.TrimSpace(dataDir)
	a.identityMu.Lock()
	if a.namespace == "" && base != "" {
		a.namespace = "data-dir:" + ormStorage.AbsoluteStoragePath(base)
	}
	if a.reservationRoot == "" {
		a.reservationRoot = sidReservationRoot(base, a.namespace)
	}
	a.identityMu.Unlock()
}

func (a *SIDAllocator) SharedReservationRoot() string {
	if a == nil {
		return ""
	}
	a.identityMu.RLock()
	root := a.reservationRoot
	a.identityMu.RUnlock()
	return root
}

func sidReservationRoot(_ string, namespace string) string {
	return ormStorage.SharedStorageCoordinationRoot(namespace)
}

// registerRecoveryRoot records a recovery directory known to this process and
// storage namespace. It is metadata for low-frequency symbol reconciliation;
// SID allocation itself remains protected by ensureMu and reserveMu.
func (a *SIDAllocator) registerRecoveryRoot(root string) {
	if a == nil || strings.TrimSpace(root) == "" {
		return
	}
	a.rootMu.Lock()
	if a.recoveryRoots == nil {
		a.recoveryRoots = make(map[string]struct{})
	}
	a.recoveryRoots[root] = struct{}{}
	a.rootMu.Unlock()
}

func (a *SIDAllocator) recoveryRootSnapshot() []string {
	if a == nil {
		return nil
	}
	a.rootMu.RLock()
	roots := make([]string, 0, len(a.recoveryRoots))
	for root := range a.recoveryRoots {
		roots = append(roots, root)
	}
	a.rootMu.RUnlock()
	return roots
}

// Catalog is the instrument catalog of one runtime: the in-memory view of the instrument master. It holds
// instruments of any number of scopes and venues at once and answers, without touching storage:
//
//   - BySID(sid): a slice index (sids are hot-path keys);
//   - Get(scope, symbol): the logical identity;
//   - ByAlias(source, rawID): an id in a source's own spelling (a venue's symbols are its aliases);
//   - RuleSet(sid): the instrument's resolved *rule.RuleSet, cached until the instrument changes;
//   - CalendarOf(sid): its calendar id and time zone.
//
// Cached instruments are immutable snapshots: writers publish a replacement pointer for a new version, readers
// keep the pointer they got. There is no process-wide catalog: every runtime owns and passes its own instance.
//
// The optional venue is only the default source of Resolve(symbol), for runtimes that still trade one venue;
// nothing else in the catalog is tied to it.
type Catalog struct {
	mu          sync.RWMutex
	lifecycleMu sync.RWMutex
	storage     *ormStorage.Storage

	venue        string
	recoveryMu   sync.RWMutex
	recoveryRoot string

	keySymbols map[string]*orm.Instrument
	idSymbols  map[int32]*orm.Instrument
	sidIndex   []*orm.Instrument // idSymbols for sid < catalogSIDIndexLimit, indexed by sid
	ruleSets   []*rule.RuleSet   // parallel to sidIndex, resolved on first use
	ruleExtra  map[int32]*rule.RuleSet
	aliases    map[string][]*orm.SymbolAlias // source + "\x00" + raw id, by StartMs
	sourceSids map[string]map[int32]int      // source -> sid -> number of aliases
	maxSID     int32
	allocator  *SIDAllocator
	generation uint64

	ruleMu    sync.RWMutex
	resolver  *rule.Resolver
	profileOf func(*orm.Instrument) string

	// markets are the runtime's market contexts (BindMarkets); marketOf caches sid -> *exgmarket.MarketCtx.
	markets  atomic.Pointer[exgmarket.Markets]
	marketOf sync.Map

	// attachments are per-catalog memos of packages above orm (Attachment); they live as long as the catalog.
	attachments sync.Map

	// masterVenues memoize UsesStoredMaster per venue and market type (key "<id>|<type>", value bool).
	masterVenues sync.Map

	TryListMu  sync.Mutex
	TryListIDs map[int32]bool

	subMu     sync.RWMutex
	pairs     map[int32]*orm.Instrument // instruments subscribed on 1m (by sid)
	hourPairs map[int32]*orm.Instrument // instruments subscribed on hour timeframes only (by sid)

	calendars atomic.Pointer[orm.Calendars] // the runtime's calendar service, see Catalog.Calendars

	Factors orm.FactorCache // adjustment lines read through this catalog, see Queries.GetFactorLine

	rollRules atomic.Pointer[func(*orm.Instrument) orm.RollRule] // roll rule of continuous instruments, see SetRollRules

	ruleHist atomic.Pointer[ruleHistory] // dated rule versions of a backtest, see LoadRuleHistory
}

// catalogSIDIndexLimit bounds the slice index; larger sids (sequence gaps) fall back to the map.
const catalogSIDIndexLimit = 1 << 20

// NewCatalog creates an in-memory catalog that is not bound to storage: it resolves and caches instruments but
// cannot persist; BindStorage (or NewCatalogWithStorage) attaches the persistence owner.
func NewCatalog() *Catalog {
	return newCatalog(nil, "")
}

// NewCatalogWithAllocator creates a catalog with an optional shared SID allocator. A nil allocator creates an
// allocator local to this catalog. Runtime composition roots should pass their Process-owned allocator when
// several runtimes can write to the same instrument master.
func NewCatalogWithAllocator(allocator *SIDAllocator) *Catalog {
	return newCatalog(allocator, "")
}

// NewCatalogForVenue creates a catalog whose Resolve(symbol) looks symbols up on venue.
func NewCatalogForVenue(venue string) *Catalog {
	return newCatalog(nil, venue)
}

// NewCatalogWithAllocatorForVenue combines a process-owned SID allocator with a default venue.
func NewCatalogWithAllocatorForVenue(allocator *SIDAllocator, venue string) *Catalog {
	return newCatalog(allocator, venue)
}

func newCatalog(allocator *SIDAllocator, venue string) *Catalog {
	if allocator == nil {
		allocator = newSIDAllocator("", "")
	}
	return &Catalog{
		venue:      venue,
		keySymbols: make(map[string]*orm.Instrument),
		idSymbols:  make(map[int32]*orm.Instrument),
		aliases:    make(map[string][]*orm.SymbolAlias),
		sourceSids: make(map[string]map[int32]int),
		TryListIDs: make(map[int32]bool),
		pairs:      make(map[int32]*orm.Instrument),
		hourPairs:  make(map[int32]*orm.Instrument),
		allocator:  allocator,
	}
}

// NewCatalogWithStorage creates a catalog whose persistence path is owned by the supplied Storage. The
// allocator should normally be shared by the Process that owns the Storage so sibling runtimes coordinate SIDs.
func NewCatalogWithStorage(storage *ormStorage.Storage, allocator *SIDAllocator, venue string) *Catalog {
	if allocator == nil && storage != nil {
		allocator = NewSIDAllocatorForStorage(storage.Identity(), "")
	}
	state := NewCatalogWithAllocatorForVenue(allocator, venue)
	if err := state.BindStorage(storage); err != nil {
		panic(err)
	}
	return state
}

// Venue is the default venue of Resolve, "" when the catalog has none.
func (s *Catalog) Venue() string {
	if s == nil {
		return ""
	}
	return s.venue
}

// BindStorage attaches the immutable persistence owner to this catalog. A catalog cannot switch storage after
// it has been used, because doing so would make its in-memory SID catalog ambiguous.
func (s *Catalog) BindStorage(storage *ormStorage.Storage) error {
	if s == nil || storage == nil {
		return nil
	}
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.storage != nil && s.storage != storage {
		if s.storage.Identity() != storage.Identity() || !s.storage.SameEngine(storage) {
			return fmt.Errorf("instrument catalog is already bound to %s", s.storage)
		}
	}
	if allocator := s.allocator; allocator != nil {
		namespace := strings.TrimSpace(allocator.Namespace())
		identity := strings.TrimSpace(storage.Identity())
		if namespace != "" && identity != "" && namespace != identity {
			return fmt.Errorf("instrument catalog allocator identity %q does not match storage identity %q", namespace, identity)
		}
	}
	s.storage = storage
	return nil
}

func (s *Catalog) Storage() *ormStorage.Storage {
	if s == nil {
		return nil
	}
	s.lifecycleMu.RLock()
	storage := s.storage
	s.lifecycleMu.RUnlock()
	return storage
}

// SIDAllocator returns the process-owned allocator bound to this catalog.
func (s *Catalog) SIDAllocator() *SIDAllocator {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	allocator := s.allocator
	s.mu.RUnlock()
	return allocator
}

// SetInstruments replaces the in-memory instruments and drops every alias. It does not read or write storage.
func (s *Catalog) SetInstruments(items []*orm.Instrument) error {
	if s == nil {
		return fmt.Errorf("nil Catalog")
	}
	allocator := s.SidAllocator()
	unlockEnsure := allocator.LockEnsure()
	defer unlockEnsure()
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	keys := make(map[string]*orm.Instrument, len(items))
	ids := make(map[int32]*orm.Instrument, len(items))
	var maxSID int32
	reservations := make([]sidCachedReservation, 0, len(items))
	for _, item := range items {
		if item == nil || item.ID <= 0 || item.Scope == "" || item.Symbol == "" {
			return fmt.Errorf("invalid frozen instrument")
		}
		if ids[item.ID] != nil {
			return fmt.Errorf("duplicate frozen instrument: sid=%d", item.ID)
		}
		itemCopy := item.Clone()
		itemCopy.Normalize()
		key := itemCopy.Key()
		if current := keys[key]; current != nil {
			return fmt.Errorf("duplicate frozen instrument %s: sid=%d and sid=%d", key, current.ID, item.ID)
		}
		ids[itemCopy.ID] = itemCopy
		keys[key] = itemCopy
		maxSID = max(maxSID, itemCopy.ID)
		reservations = append(reservations, sidCachedReservation{key: key, canonicalID: item.ID, physicalID: item.ID})
	}
	s.mu.Lock()
	if err := allocator.reserveCachedSIDBatch(reservations); err != nil {
		s.mu.Unlock()
		return fmt.Errorf("set instrument catalog: %w", err)
	}
	s.keySymbols = keys
	s.idSymbols = ids
	s.sidIndex, s.ruleSets, s.ruleExtra = nil, nil, nil
	for _, item := range ids {
		s.indexLocked(item)
	}
	s.aliases = make(map[string][]*orm.SymbolAlias)
	s.sourceSids = make(map[string]map[int32]int)
	s.maxSID = maxSID
	s.generation++
	s.mu.Unlock()
	s.TryListMu.Lock()
	s.TryListIDs = make(map[int32]bool)
	s.TryListMu.Unlock()
	s.ResetSubSymbol()
	allocator.observeSID(maxSID)
	return nil
}

// indexLocked publishes item in the sid index and drops the rule set cached for its sid.
func (s *Catalog) indexLocked(item *orm.Instrument) {
	// Attach the calendar handle: catalog items are fresh clones that readers have not seen yet.
	s.Calendars().Bind(item)
	id := int(item.ID)
	if id <= 0 || id >= catalogSIDIndexLimit {
		delete(s.ruleExtra, item.ID)
		return
	}
	if id >= len(s.sidIndex) {
		size := max(id+1, 2*len(s.sidIndex), 256)
		grown := make([]*orm.Instrument, size)
		copy(grown, s.sidIndex)
		rules := make([]*rule.RuleSet, size)
		copy(rules, s.ruleSets)
		s.sidIndex, s.ruleSets = grown, rules
	}
	s.sidIndex[id], s.ruleSets[id] = item, nil
}

// Cache publishes an instrument snapshot; see CacheChecked.
func (s *Catalog) Cache(exs *orm.Instrument) {
	_ = s.CacheChecked(exs)
}

// CacheChecked publishes a copy of exs in the catalog. Instruments of any scope are accepted; it fails when the
// sid is already cached for another (scope, symbol) or the identity is reserved for another sid. A newer version
// (higher Ver) of a cached sid may carry a new identity: the instrument was re-scoped and the entry moves.
func (s *Catalog) CacheChecked(exs *orm.Instrument) error {
	if s == nil {
		return nil
	}
	allocator := s.SidAllocator()
	unlockEnsure := allocator.LockEnsure()
	defer unlockEnsure()
	return s.cacheExSymbolChecked(exs)
}

func (s *Catalog) cacheExSymbolChecked(exs *orm.Instrument) error {
	if s == nil || exs == nil {
		return nil
	}
	item := exs.Clone()
	item.Normalize()
	key := item.Key()
	allocator := s.SidAllocator()
	s.mu.Lock()
	defer s.mu.Unlock()
	if current := s.idSymbols[item.ID]; current != nil && current.Key() != key {
		// A newer version of the sid under another identity is a re-scope written by another catalog (the master
		// is append-only, versions only grow); anything else is a sid collision.
		other := s.keySymbols[key]
		if item.Ver <= current.Ver || other != nil && other.ID != item.ID {
			return fmt.Errorf("sid %d is already cached for instrument %s, cannot cache %s", item.ID, current.Key(), key)
		}
		oldKey := current.Key()
		if err := allocator.moveSID(oldKey, key, item.ID); err != nil {
			return err
		}
		if s.keySymbols[oldKey] == current {
			delete(s.keySymbols, oldKey)
		}
		s.keySymbols[key] = item
		s.replaceSymbolLocked(item.ID, item)
		return nil
	}
	canonicalID := item.ID
	if canonical := s.keySymbols[key]; canonical != nil {
		canonicalID = canonical.ID
	}
	if item.ID > 0 {
		if canonicalID <= 0 {
			canonicalID = item.ID
		}
		if err := allocator.reserveCachedSID(key, canonicalID, item.ID, 0); err != nil {
			return err
		}
	}
	s.cacheExSymbolLocked(item)
	return nil
}

func (s *Catalog) cacheExSymbolLocked(exs *orm.Instrument) {
	if exs == nil {
		return
	}
	if exs.ID > s.maxSID {
		s.maxSID = exs.ID
	}
	if s.allocator != nil {
		s.allocator.observeSID(exs.ID)
	}
	old := s.idSymbols[exs.ID]
	s.idSymbols[exs.ID] = exs
	s.indexLocked(exs)
	key := exs.Key()
	if cur, ok := s.keySymbols[key]; ok && cur != old && cur.ID != exs.ID {
		// another sid already owns the identity; this row stays reachable by sid only
		return
	}
	s.keySymbols[key] = exs
}

// publish makes next the current version of its sid. base is used as the template when the catalog has no entry.
func (s *Catalog) publish(next, base *orm.Instrument) error {
	if s == nil || next == nil {
		return nil
	}
	allocator := s.SidAllocator()
	unlockEnsure := allocator.LockEnsure()
	defer unlockEnsure()
	item := next.Clone()
	item.Normalize()
	s.mu.Lock()
	old := s.idSymbols[item.ID]
	if old == nil {
		s.mu.Unlock()
		return s.cacheExSymbolChecked(item)
	}
	defer s.mu.Unlock()
	if oldKey, key := old.Key(), item.Key(); oldKey != key {
		// the identity moved (a venue reports the listing MIC where it reported an exchange code)
		if other := s.keySymbols[key]; other != nil && other.ID != item.ID {
			return fmt.Errorf("instrument %s already belongs to sid %d, cannot move sid %d to it", key, other.ID, item.ID)
		}
		if err := allocator.moveSID(oldKey, key, item.ID); err != nil {
			return err
		}
		if s.keySymbols[oldKey] == old {
			delete(s.keySymbols, oldKey)
		}
		s.keySymbols[key] = item
	}
	s.replaceSymbolLocked(item.ID, item)
	return nil
}

// forget drops an instrument from the in-memory indexes (after it was deleted from the master).
func (s *Catalog) forget(sid int32) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if old := s.idSymbols[sid]; old != nil {
		delete(s.idSymbols, sid)
		if s.keySymbols[old.Key()] == old {
			delete(s.keySymbols, old.Key())
		}
		if int(sid) < len(s.sidIndex) {
			s.sidIndex[sid], s.ruleSets[sid] = nil, nil
		}
		delete(s.ruleExtra, sid)
	}
	s.mu.Unlock()
}

// BySID returns the current version of an instrument: a slice index under a read lock.
func (s *Catalog) BySID(id int32) *orm.Instrument {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	var item *orm.Instrument
	if id > 0 && int(id) < len(s.sidIndex) {
		item = s.sidIndex[id]
	} else {
		item = s.idSymbols[id]
	}
	s.mu.RUnlock()
	return item
}

// Get returns the instrument with the logical identity (scope, symbol).
func (s *Catalog) Get(scope, symbol string) *orm.Instrument {
	if s == nil {
		return nil
	}
	// Build the key in a stack buffer; the map lookup with string(buf) does not allocate.
	var stack [96]byte
	buf := append(stack[:0], scope...)
	buf = append(buf, ':')
	buf = append(buf, symbol...)
	s.mu.RLock()
	item := s.keySymbols[string(buf)]
	s.mu.RUnlock()
	return item
}

func aliasKey(source, rawID string) string {
	return source + "\x00" + rawID
}

// ByAlias returns the instrument a source currently calls rawID: its open-ended alias, else the latest one.
func (s *Catalog) ByAlias(source, rawID string) *orm.Instrument {
	return s.byAlias(source, rawID, -1)
}

// ByAliasAt returns the instrument a source called rawID at atMS (codes are renamed and reused over time).
func (s *Catalog) ByAliasAt(source, rawID string, atMS int64) *orm.Instrument {
	return s.byAlias(source, rawID, atMS)
}

func (s *Catalog) byAlias(source, rawID string, atMS int64) *orm.Instrument {
	if s == nil {
		return nil
	}
	var stack [96]byte
	buf := append(stack[:0], source...)
	buf = append(buf, 0)
	buf = append(buf, rawID...)
	s.mu.RLock()
	defer s.mu.RUnlock()
	list := s.aliases[string(buf)]
	if atMS < 0 {
		for i := len(list) - 1; i >= 0; i-- {
			if list[i].EndMs == 0 {
				return s.idSymbols[list[i].Sid]
			}
		}
		if len(list) > 0 {
			return s.idSymbols[list[len(list)-1].Sid]
		}
		return nil
	}
	for i := len(list) - 1; i >= 0; i-- {
		if a := list[i]; a.StartMs <= atMS && (a.EndMs == 0 || atMS < a.EndMs) {
			return s.idSymbols[a.Sid]
		}
	}
	return nil
}

// ResolveVenue returns the instrument a venue trades or quotes as symbol: the venue's alias (a venue's banexg
// symbols are its aliases), else the instrument scoped to the venue itself (OTC, crypto, frozen catalogs).
func (s *Catalog) ResolveVenue(venue, symbol string) *orm.Instrument {
	if item := s.ByAlias(venue, symbol); item != nil {
		return item
	}
	return s.Get(venue, symbol)
}

// Resolve looks a canonical symbol up in the runtime's markets (BindMarkets): it is Lookup without a market label,
// so a symbol that two markets list is an ambiguity error. Code that knows the market passes it to Lookup or
// carries the instrument itself. A catalog without markets falls back to its default venue (NewCatalogForVenue).
func (s *Catalog) Resolve(symbol string) (*orm.Instrument, *errs.Error) {
	return s.Lookup(symbol)
}

// ResolveExchange looks symbol up on the venue of exchange. Database loading remains an explicit composition
// concern; callers should populate the catalog before entering a running data path.
func (s *Catalog) ResolveExchange(exchange banexg.Venue, symbol string) (*orm.Instrument, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "instrument catalog is required to resolve %s", symbol)
	}
	if exchange == nil || exchange.Info() == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	if item := s.ResolveVenue(exchange.Info().ID, symbol); item != nil {
		return item, nil
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s not exist in %d cache", symbol, s.SymbolCount())
}

// hasAlias reports whether exactly this alias row is cached.
func (s *Catalog) hasAlias(a *orm.SymbolAlias) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, cur := range s.aliases[aliasKey(a.Source, a.RawID)] {
		if *cur == *a {
			return true
		}
	}
	return false
}

// CacheAlias publishes an alias in memory (storage is written by CatalogQueries.SaveAliases).
func (s *Catalog) CacheAlias(a *orm.SymbolAlias) {
	if s != nil && a != nil {
		s.applyAlias(a, false)
	}
}

// SetAliases replaces the in-memory aliases.
func (s *Catalog) SetAliases(list []*orm.SymbolAlias) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.aliases = make(map[string][]*orm.SymbolAlias)
	s.sourceSids = make(map[string]map[int32]int)
	s.mu.Unlock()
	for _, a := range list {
		s.CacheAlias(a)
	}
}

func (s *Catalog) applyAlias(a *orm.SymbolAlias, del bool) {
	key := aliasKey(a.Source, a.RawID)
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.aliases[key]
	sids := s.sourceSids[a.Source]
	for i, cur := range list {
		if cur.StartMs == a.StartMs {
			list = append(list[:i:i], list[i+1:]...)
			if sids[cur.Sid]--; sids[cur.Sid] <= 0 {
				delete(sids, cur.Sid)
			}
			break
		}
	}
	if !del {
		cp := *a
		list = append(list, &cp)
		slices.SortFunc(list, func(x, y *orm.SymbolAlias) int { return cmp.Compare(x.StartMs, y.StartMs) })
		if sids == nil {
			sids = make(map[int32]int)
			s.sourceSids[a.Source] = sids
		}
		sids[a.Sid]++
	}
	if len(list) == 0 {
		delete(s.aliases, key)
	} else {
		s.aliases[key] = list
	}
}

// Aliases returns the cached aliases of one instrument (sid > 0) or of every instrument, ordered.
func (s *Catalog) Aliases(sid int32) []*orm.SymbolAlias {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	var out []*orm.SymbolAlias
	for _, list := range s.aliases {
		for _, a := range list {
			if sid <= 0 || a.Sid == sid {
				cp := *a
				out = append(out, &cp)
			}
		}
	}
	s.mu.RUnlock()
	slices.SortFunc(out, func(x, y *orm.SymbolAlias) int {
		return cmp.Or(cmp.Compare(x.Source, y.Source), cmp.Compare(x.RawID, y.RawID), cmp.Compare(x.StartMs, y.StartMs))
	})
	return out
}

// VenueOf names the venue an instrument is reached through, for the code that still asks an instrument for
// "its exchange": the catalog's default venue when it lists the instrument, else the first venue with an alias,
// else the scope (OTC and crypto instruments are scoped to their venue). Runtimes with a market context per
// instrument should not need it.
func (s *Catalog) VenueOf(ins *orm.Instrument) string {
	if ins == nil {
		return ""
	}
	if s == nil {
		return ins.Scope
	}
	if market := s.MarketOf(ins); market != nil {
		return market.DataVenueID()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.venue != "" && (ins.Scope == s.venue || s.sourceSids[s.venue][ins.ID] > 0) {
		return s.venue
	}
	best := ""
	for source, sids := range s.sourceSids {
		if sids[ins.ID] > 0 && (best == "" || source < best) {
			best = source
		}
	}
	if best == "" {
		best = ins.Scope
	}
	return best
}

// OnVenue reports whether venue lists the instrument: it is scoped to the venue or has an alias there.
func (s *Catalog) OnVenue(ins *orm.Instrument, venue string) bool {
	if s == nil || ins == nil {
		return false
	}
	if ins.Scope == venue {
		return true
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sourceSids[venue][ins.ID] > 0
}

func (s *Catalog) onVenueLocked(ins *orm.Instrument, venue string) bool {
	return venue == "" || ins.Scope == venue || s.sourceSids[venue][ins.ID] > 0
}

// ListVenue returns the instruments a venue lists (scoped to it or aliased by it), by sid; venue "" = every
// instrument. A caller that wants the instruments of one configured market uses ListMarket.
func (s *Catalog) ListVenue(venue string) map[int32]*orm.Instrument {
	res := make(map[int32]*orm.Instrument)
	if s == nil {
		return res
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for id, exs := range s.idSymbols {
		if s.onVenueLocked(exs, venue) {
			res[id] = exs
		}
	}
	return res
}

// ListSession returns the instruments a banexg session lists: those of venue whose contract form is listed under
// marketType (spot / linear / inverse / option, "" = every form). It is only for callers that hold a banexg
// session (exchange id + ExgInfo.MarketType); everything else selects by market (ListMarket) or by kind.
func (s *Catalog) ListSession(venue, marketType string) map[int32]*orm.Instrument {
	res := s.ListVenue(venue)
	if marketType == "" {
		return res
	}
	for id, ins := range res {
		if exgmarket.MarketTypeOf(ins.Kind, ins.Inverse) != marketType {
			delete(res, id)
		}
	}
	return res
}

// SelectVenue returns the instruments of venue picked by selector: "" = all, a label of a bound market = the
// instruments of that market, else a contract form (spot / perp / future / option).
func (s *Catalog) SelectVenue(venue, selector string) map[int32]*orm.Instrument {
	res := s.ListVenue(venue)
	if selector == "" {
		return res
	}
	market := s.markets.Load().Get(selector)
	for id, ins := range res {
		if market != nil && !s.InMarket(ins, market) || market == nil && ins.Kind != selector {
			delete(res, id)
		}
	}
	return res
}

// VenueSymbols is ListVenue keyed by symbol.
func (s *Catalog) VenueSymbols(venue string) map[string]*orm.Instrument {
	res := make(map[string]*orm.Instrument)
	if s == nil {
		return res
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, exs := range s.keySymbols {
		if s.onVenueLocked(exs, venue) {
			res[exs.Symbol] = exs
		}
	}
	return res
}

func (s *Catalog) SymbolCount() int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	count := len(s.keySymbols)
	s.mu.RUnlock()
	return count
}

// MarketCount is len(ListVenue(venue)).
func (s *Catalog) MarketCount(venue string) int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	count := 0
	for _, exs := range s.idSymbols {
		if s.onVenueLocked(exs, venue) {
			count++
		}
	}
	return count
}

var embeddedRuleResolver = sync.OnceValues(profile.NewResolver)

// Attachment returns the value a package above orm keeps per catalog (one per runtime), creating it with create
// on first use; key is a comparable type private to that package. The value is released with the catalog.
func (s *Catalog) Attachment(key any, create func() any) any {
	if v, ok := s.attachments.Load(key); ok {
		return v
	}
	v, _ := s.attachments.LoadOrStore(key, create())
	return v
}

// EmbeddedRuleResolver is the process-wide resolver of the embedded rule profiles, built once (parsing every
// profile costs milliseconds per runtime otherwise). It is shared between catalogs: never Load into it, build a
// resolver of its own (profile.NewResolver) for overlays and pass it to SetRuleProfiles.
func EmbeddedRuleResolver() (*rule.Resolver, error) { return embeddedRuleResolver() }

// SetRuleProfiles sets how RuleSet resolves rules: the resolver holding the profiles and the function that
// names the profile of an instrument. nil keeps the default of either (profile.NewResolver with the embedded
// profiles, DefaultRuleProfile). Cached rule sets are dropped, and so are the compiled rule sets of a loaded rule
// history; the history's stored versions stay, so binding markets or profiles after LoadRuleHistory can never turn
// a backtest's dated rules back into today's.
func (s *Catalog) SetRuleProfiles(resolver *rule.Resolver, profileOf func(*orm.Instrument) string) {
	if s == nil {
		return
	}
	s.ruleMu.Lock()
	if resolver != nil {
		s.resolver = resolver
	}
	if profileOf != nil {
		s.profileOf = profileOf
	}
	s.ruleMu.Unlock()
	s.mu.Lock()
	clear(s.ruleSets)
	s.ruleExtra = nil
	s.mu.Unlock()
	if hist := s.ruleHist.Load(); hist != nil {
		s.ruleHist.Store(hist.recompiled())
	}
}

// RuleSet returns the resolved rules of an instrument. The first call per instrument version compiles them
// (rule.Resolver, profile chosen by the profile function); later calls are a slice lookup.
func (s *Catalog) RuleSet(sid int32) (*rule.RuleSet, error) {
	if s == nil {
		return nil, fmt.Errorf("instrument catalog is required")
	}
	idx := sid > 0 && int(sid) < catalogSIDIndexLimit
	s.mu.RLock()
	var item *orm.Instrument
	var rs *rule.RuleSet
	if idx && int(sid) < len(s.sidIndex) {
		item, rs = s.sidIndex[sid], s.ruleSets[sid]
	} else if !idx {
		item, rs = s.idSymbols[sid], s.ruleExtra[sid]
	}
	s.mu.RUnlock()
	if rs != nil {
		return rs, nil
	}
	if item == nil {
		return nil, fmt.Errorf("rule set: sid %d is not in the instrument catalog", sid)
	}
	rs, err := s.compileRuleSet(item)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if idx {
		if int(sid) < len(s.sidIndex) && s.sidIndex[sid] == item {
			s.ruleSets[sid] = rs
		}
	} else if s.idSymbols[sid] == item {
		if s.ruleExtra == nil {
			s.ruleExtra = make(map[int32]*rule.RuleSet)
		}
		s.ruleExtra[sid] = rs
	}
	s.mu.Unlock()
	return rs, nil
}

// compileRuleSet resolves the rules of one instrument version: its profile, its facts (Instrument.Spec) and the
// market's own rule patches. Nothing is cached here.
func (s *Catalog) compileRuleSet(item *orm.Instrument) (*rule.RuleSet, error) {
	s.ruleMu.Lock()
	if s.resolver == nil {
		resolver, err := EmbeddedRuleResolver()
		if err != nil {
			s.ruleMu.Unlock()
			return nil, err
		}
		s.resolver = resolver
	}
	resolver, profileOf := s.resolver, s.profileOf
	s.ruleMu.Unlock()
	if profileOf == nil {
		profileOf = DefaultRuleProfile
	}
	profile := profileOf(item)
	if profile == "" {
		return nil, fmt.Errorf("rule set: no rule profile for instrument %s (asset %s, kind %s)", item.Key(), item.Asset, item.Kind)
	}
	spec, err := item.Spec()
	if err != nil {
		return nil, err
	}
	// the market's own rule patches (`markets.<label>.rules`): class < the instrument's stored overrides < symbol
	if market := s.MarketOf(item); market != nil {
		if class, own := market.RulePatches(item.Symbol); class != nil || own != nil {
			spec.Override = rule.MergePatches(class, spec.Override, own)
		}
	}
	rs, err := resolver.Resolve(profile, &spec)
	if err != nil {
		return nil, fmt.Errorf("rule set of %s: %w", item.Key(), err)
	}
	return rs, nil
}

// ResolveRules resolves the rule set of every cached instrument (start-up warm-up) and returns the first error
// per failing instrument joined; instruments without a profile are reported, not skipped silently.
func (s *Catalog) ResolveRules() error {
	var errList []error
	for sid := range s.ListVenue("") {
		if _, err := s.RuleSet(sid); err != nil {
			errList = append(errList, err)
		}
	}
	return errors.Join(errList...)
}

// CalendarOf returns the calendar id and time zone of an instrument (calendarsync.CalendarRefOf at the time it was
// synced); ok is false when the instrument is unknown or has no calendar yet.
func (s *Catalog) CalendarOf(sid int32) (id, tz string, ok bool) {
	item := s.BySID(sid)
	if item == nil || item.CalendarID == "" {
		return "", "", false
	}
	return item.CalendarID, item.TZ, true
}

// defaultRuleProfileAssets names the embedded rule profile of an asset class that is the same in every market.
// Stocks and futures are not listed: their rules (lots, T+N, fees, taxes, margin) differ by market, and a market
// is not derivable from the pricing currency (one currency spans several markets, one market several currencies),
// so they take the profile of their configured market (`markets.<label>.profile`).
var defaultRuleProfileAssets = map[string]string{
	banexg.AssetCrypto: "crypto", banexg.AssetForex: "forex", banexg.AssetCFD: "forex", banexg.AssetBond: "bond",
}

// DefaultRuleProfile is the fallback rule profile of an instrument that belongs to no configured market: the
// profile of its asset class when that class has one profile everywhere (crypto, forex, bond). "" means none:
// the instrument's market must name one (config markets.<label>.profile, orm.Catalog.BindMarkets) or the caller
// must configure it (SetRuleProfiles). The pricing currency is never used to guess a market.
func DefaultRuleProfile(ins *orm.Instrument) string {
	if ins == nil {
		return ""
	}
	asset := ins.Asset
	if asset == "" {
		asset = banexg.AssetCrypto
	}
	return defaultRuleProfileAssets[asset]
}

func (s *Catalog) MaxSID() int32 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	id := s.maxSID
	s.mu.RUnlock()
	return id
}

func (s *Catalog) ObserveSID(id int32) {
	if s == nil {
		return
	}
	s.SidAllocator().observeSID(id)
	s.mu.Lock()
	if id > s.maxSID {
		s.maxSID = id
	}
	s.mu.Unlock()
}

func (s *Catalog) NextSID() int32 {
	if s == nil {
		return 0
	}
	allocator := s.SidAllocator()
	unlock := allocator.LockEnsure()
	defer unlock()
	return nextSymbolSID(allocator, s)
}

func (s *Catalog) SetMaxSID(id int32) {
	if s == nil {
		return
	}
	s.SidAllocator().observeSID(id)
	s.mu.Lock()
	s.maxSID = id
	s.mu.Unlock()
}

func (s *Catalog) SidAllocator() *SIDAllocator {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.allocator == nil {
		s.allocator = newSIDAllocator("", "")
	}
	allocator := s.allocator
	s.mu.Unlock()
	return allocator
}

func (s *Catalog) replaceSymbolLocked(id int32, next *orm.Instrument) {
	old := s.idSymbols[id]
	s.idSymbols[id] = next
	s.indexLocked(next)
	for key, item := range s.keySymbols {
		if item == old || item != nil && item.ID == id {
			s.keySymbols[key] = next
		}
	}
	s.subMu.Lock()
	for sid, item := range s.hourPairs {
		if item != nil && item.ID == id {
			s.hourPairs[sid] = next
		}
	}
	s.subMu.Unlock()
}

func (s *Catalog) Reset() {
	if s == nil {
		return
	}
	allocator := s.SidAllocator()
	unlockEnsure := allocator.LockEnsure()
	defer unlockEnsure()
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	s.mu.Lock()
	s.keySymbols = make(map[string]*orm.Instrument)
	s.idSymbols = make(map[int32]*orm.Instrument)
	s.sidIndex, s.ruleSets, s.ruleExtra = nil, nil, nil
	s.aliases = make(map[string][]*orm.SymbolAlias)
	s.sourceSids = make(map[string]map[int32]int)
	s.maxSID = 0
	s.generation++
	s.mu.Unlock()
	s.TryListMu.Lock()
	s.TryListIDs = make(map[int32]bool)
	s.TryListMu.Unlock()
	s.ResetSubSymbol()
}

func (s *Catalog) AddHourSymbol(exs *orm.Instrument) {
	if s == nil || exs == nil {
		return
	}
	// Prefer the canonical immutable snapshot already owned by this catalog. If
	// the caller has not cached the symbol yet, keep an isolated copy here.
	s.mu.RLock()
	canonical := s.idSymbols[exs.ID]
	if canonical == nil {
		canonical = s.keySymbols[exs.Key()]
	}
	s.mu.RUnlock()
	if canonical == nil {
		canonical = exs.Clone()
	}
	s.subMu.Lock()
	if s.hourPairs == nil {
		s.hourPairs = make(map[int32]*orm.Instrument)
	}
	s.hourPairs[canonical.ID] = canonical
	s.subMu.Unlock()
}

func (s *Catalog) Sub1mSymbol(exs *orm.Instrument) {
	if s == nil || exs == nil {
		return
	}
	s.subMu.Lock()
	s.pairs[exs.ID] = nil
	s.subMu.Unlock()
}

func (s *Catalog) ResetSubSymbol() {
	if s == nil {
		return
	}
	s.subMu.Lock()
	s.hourPairs = make(map[int32]*orm.Instrument)
	s.pairs = make(map[int32]*orm.Instrument)
	s.subMu.Unlock()
}

func (s *Catalog) GetHourOnlySymbols() map[int32]*orm.Instrument {
	res := make(map[int32]*orm.Instrument)
	if s == nil {
		return res
	}
	s.subMu.RLock()
	defer s.subMu.RUnlock()
	for _, exs := range s.hourPairs {
		if exs == nil {
			continue
		}
		if _, ok := s.pairs[exs.ID]; !ok {
			res[exs.ID] = exs
		}
	}
	return res
}

func CloneExSymbol(exs *orm.Instrument) *orm.Instrument {
	return exs.Clone()
}

type sidReservation struct {
	key string
	id  int32
}

type sidCachedReservation struct {
	key         string
	canonicalID int32
	physicalID  int32
	replacedID  int32
}

func sameExSymbolSnapshot(a, b *orm.Instrument) bool {
	return a != nil && b != nil && orm.SameInstrument(a, b)
}

func (s *Catalog) validateReservedSymbol(item *orm.Instrument) error {
	if s == nil || item == nil {
		return nil
	}
	key := item.Key()
	s.mu.RLock()
	canonical := s.keySymbols[key]
	byID := s.idSymbols[item.ID]
	s.mu.RUnlock()
	if canonical != nil && canonical.ID != item.ID {
		return fmt.Errorf("instrument %s is already cached as sid %d, cannot reserve sid %d", key, canonical.ID, item.ID)
	}
	if byID != nil && byID.Key() != key {
		return fmt.Errorf("sid %d is already cached for instrument %s, cannot reserve %s", item.ID, byID.Key(), key)
	}
	if canonical != nil && !sameExSymbolSnapshot(canonical, item) {
		return fmt.Errorf("reservation for instrument %s sid %d conflicts with canonical metadata", key, item.ID)
	}
	if byID != nil && !sameExSymbolSnapshot(byID, item) {
		return fmt.Errorf("reservation for instrument %s sid %d conflicts with cached metadata", key, item.ID)
	}
	return nil
}

func (s *Catalog) reserveCanonicalSIDs(allocator *SIDAllocator) error {
	if s == nil || allocator == nil {
		return nil
	}
	s.mu.RLock()
	reservations := make([]sidReservation, 0, len(s.keySymbols))
	for _, item := range s.keySymbols {
		if item == nil || item.ID <= 0 {
			continue
		}
		reservations = append(reservations, sidReservation{key: item.Key(), id: item.ID})
	}
	s.mu.RUnlock()
	if err := allocator.reserveSIDBatch(reservations); err != nil {
		return fmt.Errorf("reserve cached instruments: %w", err)
	}
	return nil
}

func (a *SIDAllocator) LockEnsure() func() {
	if a == nil {
		return func() {}
	}
	a.ensureMu.Lock()
	return a.ensureMu.Unlock
}

// Reservations close QuestDB's WAL visibility window. Pending reservations
// remain unconfirmed until the database row is visible. Cross-host SID
// allocation is provided by SIDRegistry; the local pending ledger is only a
// compatibility recovery fence for single-writer deployments.
func (a *SIDAllocator) ReservedSID(key string) int32 {
	if a == nil {
		return 0
	}
	a.reserveMu.RLock()
	id := a.reservations[key]
	a.reserveMu.RUnlock()
	return id
}

func (a *SIDAllocator) PendingSID(key string) int32 {
	if a == nil {
		return 0
	}
	a.reserveMu.RLock()
	id := a.pendingReservations[key]
	a.reserveMu.RUnlock()
	return id
}

func (a *SIDAllocator) reservationSID(key string) int32 {
	if a == nil {
		return 0
	}
	a.reserveMu.RLock()
	id := a.reservations[key]
	if id <= 0 {
		id = a.pendingReservations[key]
	}
	a.reserveMu.RUnlock()
	return id
}

func (a *SIDAllocator) reserveSIDBatch(items []sidReservation) error {
	return a.reserveSIDBatchState(items, true)
}

func (a *SIDAllocator) reservePendingSIDBatch(items []sidReservation) error {
	return a.reserveSIDBatchState(items, false)
}

func (a *SIDAllocator) markSIDConfirmed(key string, id int32) error {
	return a.reserveSIDBatch([]sidReservation{{key: key, id: id}})
}

func (a *SIDAllocator) reserveSIDBatchState(items []sidReservation, confirmed bool) error {
	if a == nil || len(items) == 0 {
		return nil
	}
	a.reserveMu.Lock()
	defer a.reserveMu.Unlock()
	reservations := cloneSIDReservations(a.reservations)
	pendingReservations := cloneSIDReservations(a.pendingReservations)
	reservationKeys := cloneSIDReservationKeys(a.reservationKeys)
	if err := reconcileSIDMaps(reservations, pendingReservations, reservationKeys); err != nil {
		return err
	}
	pendingKeys := make(map[string]int32, len(items))
	pendingIDs := make(map[int32]string, len(items))
	for _, item := range items {
		if item.key == "" || item.id <= 0 {
			return fmt.Errorf("invalid SID reservation: key=%q sid=%d", item.key, item.id)
		}
		if current := pendingKeys[item.key]; current != 0 && current != item.id {
			return fmt.Errorf("logical symbol %s is reserved for both sid %d and sid %d", item.key, current, item.id)
		}
		if owner := pendingIDs[item.id]; owner != "" && owner != item.key {
			return fmt.Errorf("sid %d is reserved for both logical symbols %s and %s", item.id, owner, item.key)
		}
		if current := reservations[item.key]; current != 0 && current != item.id {
			return fmt.Errorf("logical symbol %s is already reserved as sid %d, cannot reserve sid %d", item.key, current, item.id)
		}
		if current := pendingReservations[item.key]; current != 0 && current != item.id {
			return fmt.Errorf("logical symbol %s is pending as sid %d, cannot reserve sid %d", item.key, current, item.id)
		}
		if owner := reservationKeys[item.id]; owner != "" && owner != item.key {
			return fmt.Errorf("sid %d is already reserved for logical symbol %s, cannot reserve %s", item.id, owner, item.key)
		}
		pendingKeys[item.key] = item.id
		pendingIDs[item.id] = item.key
	}
	for key, id := range pendingKeys {
		if confirmed {
			delete(pendingReservations, key)
			reservations[key] = id
		} else if reservations[key] == 0 {
			pendingReservations[key] = id
		}
		reservationKeys[id] = key
	}
	a.reservations = reservations
	a.pendingReservations = pendingReservations
	a.reservationKeys = reservationKeys
	for _, item := range items {
		a.observeSID(item.id)
	}
	return nil
}

// reconcileSIDMaps rebuilds the sid -> key index from the confirmed and pending reservations, rejecting a sid
// reserved for two keys or a key confirmed and pending as different sids, and drops pending entries a confirmed
// reservation already covers.
func reconcileSIDMaps(reservations, pendingReservations map[string]int32, reservationKeys map[int32]string) error {
	for key, id := range reservations {
		if id <= 0 {
			continue
		}
		if owner := reservationKeys[id]; owner != "" && owner != key {
			return fmt.Errorf("sid %d is reserved for both logical symbols %s and %s", id, owner, key)
		}
		reservationKeys[id] = key
	}
	for key, id := range pendingReservations {
		if id <= 0 {
			continue
		}
		if owner := reservationKeys[id]; owner != "" && owner != key {
			return fmt.Errorf("sid %d is reserved for both logical symbols %s and %s", id, owner, key)
		}
		reservationKeys[id] = key
		if confirmedID := reservations[key]; confirmedID != 0 {
			if confirmedID != id {
				return fmt.Errorf("logical symbol %s is confirmed as sid %d and pending as sid %d", key, confirmedID, id)
			}
			delete(pendingReservations, key)
		}
	}
	return nil
}

func cloneSIDReservations(src map[string]int32) map[string]int32 {
	if len(src) == 0 {
		return make(map[string]int32)
	}
	dst := make(map[string]int32, len(src))
	for key, id := range src {
		dst[key] = id
	}
	return dst
}

func cloneSIDReservationKeys(src map[int32]string) map[int32]string {
	if len(src) == 0 {
		return make(map[int32]string)
	}
	dst := make(map[int32]string, len(src))
	for id, key := range src {
		dst[id] = key
	}
	return dst
}

// reserveCachedSID publishes a confirmed canonical identity and records every
// cached physical SID under that identity. A generic row may replace a
// non-empty ExgReal row as the canonical lookup entry; the old physical SID
// remains fenced so a later cache cannot reuse it for another identity.
func (a *SIDAllocator) reserveCachedSID(key string, canonicalID, physicalID, replacedID int32) error {
	return a.reserveCachedSIDBatch([]sidCachedReservation{{
		key:         key,
		canonicalID: canonicalID,
		physicalID:  physicalID,
		replacedID:  replacedID,
	}})
}

func (a *SIDAllocator) reserveCachedSIDBatch(items []sidCachedReservation) error {
	if a == nil || len(items) == 0 {
		return nil
	}
	a.reserveMu.Lock()
	defer a.reserveMu.Unlock()
	reservations := cloneSIDReservations(a.reservations)
	pendingReservations := cloneSIDReservations(a.pendingReservations)
	reservationKeys := cloneSIDReservationKeys(a.reservationKeys)
	for _, item := range items {
		if err := reserveCachedSIDOnMaps(reservations, pendingReservations, reservationKeys,
			item.key, item.canonicalID, item.physicalID, item.replacedID); err != nil {
			return err
		}
	}
	a.reservations = reservations
	a.pendingReservations = pendingReservations
	a.reservationKeys = reservationKeys
	for _, item := range items {
		a.observeSID(item.canonicalID)
		a.observeSID(item.physicalID)
	}
	return nil
}

func reserveCachedSIDOnMaps(reservations, pendingReservations map[string]int32, reservationKeys map[int32]string,
	key string, canonicalID, physicalID, replacedID int32) error {
	if key == "" || canonicalID <= 0 || physicalID <= 0 {
		return nil
	}
	if err := reconcileSIDMaps(reservations, pendingReservations, reservationKeys); err != nil {
		return err
	}
	currentID := reservations[key]
	if currentID == 0 {
		currentID = pendingReservations[key]
	}
	if replacedID > 0 {
		if currentID != 0 && currentID != replacedID {
			return fmt.Errorf("logical symbol %s is reserved as sid %d, cannot replace sid %d", key, currentID, replacedID)
		}
	} else if currentID != 0 && currentID != canonicalID {
		return fmt.Errorf("logical symbol %s is already reserved as sid %d, cannot reserve sid %d", key, currentID, canonicalID)
	}
	for _, id := range []int32{canonicalID, physicalID, replacedID} {
		if id <= 0 {
			continue
		}
		if owner := reservationKeys[id]; owner != "" && owner != key {
			return fmt.Errorf("sid %d is already reserved for logical symbol %s, cannot reserve %s", id, owner, key)
		}
	}
	delete(pendingReservations, key)
	reservations[key] = canonicalID
	reservationKeys[canonicalID] = key
	reservationKeys[physicalID] = key
	return nil
}

// moveSID re-keys the reservation of a sid whose logical identity changed (an instrument was re-scoped): the
// sid now belongs to newKey and oldKey is free again.
func (a *SIDAllocator) moveSID(oldKey, newKey string, id int32) error {
	if a == nil || id <= 0 || newKey == "" || oldKey == newKey {
		return nil
	}
	a.reserveMu.Lock()
	defer a.reserveMu.Unlock()
	for _, reserved := range []map[string]int32{a.reservations, a.pendingReservations} {
		if cur := reserved[newKey]; cur != 0 && cur != id {
			return fmt.Errorf("logical symbol %s is already reserved as sid %d, cannot move sid %d to it", newKey, cur, id)
		}
	}
	if owner := a.reservationKeys[id]; owner != "" && owner != oldKey && owner != newKey {
		return fmt.Errorf("sid %d is reserved for logical symbol %s, cannot move it from %s to %s", id, owner, oldKey, newKey)
	}
	reservations := cloneSIDReservations(a.reservations)
	pendingReservations := cloneSIDReservations(a.pendingReservations)
	reservationKeys := cloneSIDReservationKeys(a.reservationKeys)
	if reservations[oldKey] == id {
		delete(reservations, oldKey)
	}
	if pendingReservations[oldKey] == id {
		delete(pendingReservations, oldKey)
	}
	delete(pendingReservations, newKey)
	reservations[newKey] = id
	reservationKeys[id] = newKey
	a.reservations, a.pendingReservations, a.reservationKeys = reservations, pendingReservations, reservationKeys
	return nil
}

func (a *SIDAllocator) observeSID(id int32) {
	if a == nil || id <= 0 {
		return
	}
	for {
		current := a.max.Load()
		if id <= current || a.max.CompareAndSwap(current, id) {
			return
		}
	}
}

func (s *Catalog) CatalogGeneration() uint64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	generation := s.generation
	s.mu.RUnlock()
	return generation
}

func (s *Catalog) HasCatalogGeneration(generation uint64) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	matches := s.generation == generation
	s.mu.RUnlock()
	return matches
}

func (s *Catalog) LockCatalogGeneration(generation uint64) (func(), bool) {
	if s == nil {
		return func() {}, false
	}
	s.lifecycleMu.RLock()
	if !s.HasCatalogGeneration(generation) {
		s.lifecycleMu.RUnlock()
		return func() {}, false
	}
	return s.lifecycleMu.RUnlock, true
}

func prepareSymbolSIDAllocation(allocator *SIDAllocator, state *Catalog, dbMax int32) {
	if allocator == nil || state == nil {
		return
	}
	state.ObserveSID(dbMax)
	stateMax := state.MaxSID()
	allocator.observeSID(stateMax)
	if allocatorMax := allocator.max.Load(); stateMax < allocatorMax {
		state.SetMaxSID(allocatorMax)
	}
}

func nextSymbolSID(allocator *SIDAllocator, state *Catalog) int32 {
	if allocator == nil || state == nil {
		return 0
	}
	// Keep the allocator counter authoritative even for internal callers that
	// already hold, or intentionally do not hold, the ensure lock. The atomic
	// increment prevents two states sharing an allocator from returning the same
	// SID while their local catalogs are still empty.
	state.mu.Lock()
	allocator.observeSID(state.maxSID)
	id := allocator.max.Add(1)
	state.maxSID = max(state.maxSID, id)
	state.mu.Unlock()
	return id
}
