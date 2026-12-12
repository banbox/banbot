package orm

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/rule"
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
	legacyConfig    bool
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

func NewSIDAllocator() *SIDAllocator {
	allocator := newSIDAllocator(defaultSIDAllocatorNamespace(), config.GetDataDirSafe())
	allocator.legacyConfig = true
	return allocator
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

// configuredSIDRegistry is used only by legacy facades. Explicit Runtime
// allocators are bound during construction and never consult package config.
func (a *SIDAllocator) configuredSIDRegistry() (*SymbolSIDRegistry, error) {
	if registry := a.SIDRegistry(); registry != nil {
		return registry, nil
	}
	if a == nil || !a.legacyConfig {
		return nil, nil
	}
	dbCfg := defaultDatabase()
	if dbCfg == nil || strings.TrimSpace(dbCfg.SIDRegistryURL) == "" {
		return nil, nil
	}
	registry, err := NewSymbolSIDRegistry(dbCfg.SIDRegistryURL, dbCfg.AutoCreate)
	if err != nil {
		return nil, err
	}
	if err := a.BindSIDRegistry(registry); err != nil {
		registry.Close()
		return nil, err
	}
	return a.SIDRegistry(), nil
}

func (a *SIDAllocator) bindStorage(dataDir string) {
	if a == nil {
		return
	}
	base := strings.TrimSpace(dataDir)
	if base == "" {
		base = config.GetDataDirSafe()
	}
	a.identityMu.Lock()
	if a.namespace == "" {
		a.namespace = CanonicalStorageIdentityForType("", databaseURL(), base, databaseType())
		if a.namespace == "" && base != "" {
			a.namespace = "data-dir:" + absoluteStoragePath(base)
		}
	}
	if a.reservationRoot == "" {
		a.reservationRoot = sidReservationRoot(base, a.namespace)
	}
	a.identityMu.Unlock()
}

func (a *SIDAllocator) sharedReservationRoot() string {
	if a == nil {
		return ""
	}
	a.identityMu.RLock()
	root := a.reservationRoot
	a.identityMu.RUnlock()
	return root
}

func defaultSIDAllocatorNamespace() string {
	dataDir := config.GetDataDirSafe()
	namespace := CanonicalStorageIdentityForType("", databaseURL(), dataDir, databaseType())
	if namespace == "" && strings.TrimSpace(dataDir) != "" {
		namespace = "data-dir:" + absoluteStoragePath(dataDir)
	}
	return namespace
}

func sidReservationRoot(_ string, namespace string) string {
	return sharedStorageCoordinationRoot(namespace)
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
	mu              sync.RWMutex
	lifecycleMu     sync.RWMutex
	storage         *Storage
	allowLegacyConn bool

	venue        string
	recoveryMu   sync.RWMutex
	recoveryRoot string

	keySymbols map[string]*Instrument
	idSymbols  map[int32]*Instrument
	sidIndex   []*Instrument   // idSymbols for sid < catalogSIDIndexLimit, indexed by sid
	ruleSets   []*rule.RuleSet // parallel to sidIndex, resolved on first use
	ruleExtra  map[int32]*rule.RuleSet
	aliases    map[string][]*SymbolAlias // source + "\x00" + raw id, by StartMs
	sourceSids map[string]map[int32]int  // source -> sid -> number of aliases
	maxSID     int32
	allocator  *SIDAllocator
	generation uint64

	ruleMu    sync.RWMutex
	resolver  *rule.Resolver
	profileOf func(*Instrument) string

	// markets are the runtime's market contexts (BindMarkets); marketOf caches sid -> *exg.MarketCtx.
	markets  atomic.Pointer[exg.Markets]
	marketOf sync.Map

	tryListMu  sync.Mutex
	tryListIDs map[int32]bool

	subMu     sync.RWMutex
	pairs     map[int32]*Instrument // instruments subscribed on 1m (by sid)
	hourPairs map[int32]*Instrument // instruments subscribed on hour timeframes only (by sid)

	calendars atomic.Pointer[Calendars] // the runtime's calendar service, see Catalog.Calendars

	factors factorCache // adjustment lines read through this catalog, see Queries.GetFactorLine

	rollRules atomic.Pointer[func(*Instrument) RollRule] // roll rule of continuous instruments, see SetRollRules

	ruleHist atomic.Pointer[ruleHistory] // dated rule versions of a backtest, see LoadRuleHistory
}

// catalogSIDIndexLimit bounds the slice index; larger sids (sequence gaps) fall back to the map.
const catalogSIDIndexLimit = 1 << 20

func NewCatalog() *Catalog {
	return newCatalog(nil, "", true)
}

// NewCatalogWithAllocator creates a catalog with an optional shared SID allocator. A nil allocator creates an
// allocator local to this catalog. Runtime composition roots should pass their Process-owned allocator when
// several runtimes can write to the same instrument master.
func NewCatalogWithAllocator(allocator *SIDAllocator) *Catalog {
	return newCatalog(allocator, "", false)
}

// NewCatalogForVenue creates a catalog whose Resolve(symbol) looks symbols up on venue.
func NewCatalogForVenue(venue string) *Catalog {
	return newCatalog(nil, venue, false)
}

// NewCatalogWithAllocatorForVenue combines a process-owned SID allocator with a default venue.
func NewCatalogWithAllocatorForVenue(allocator *SIDAllocator, venue string) *Catalog {
	return newCatalog(allocator, venue, false)
}

func newCatalog(allocator *SIDAllocator, venue string, allowLegacyConn bool) *Catalog {
	if allocator == nil {
		if allowLegacyConn {
			allocator = NewSIDAllocator()
		} else {
			allocator = newSIDAllocator("", "")
		}
	}
	return &Catalog{
		allowLegacyConn: allowLegacyConn,
		venue:           venue,
		keySymbols:      make(map[string]*Instrument),
		idSymbols:       make(map[int32]*Instrument),
		aliases:         make(map[string][]*SymbolAlias),
		sourceSids:      make(map[string]map[int32]int),
		tryListIDs:      make(map[int32]bool),
		pairs:           make(map[int32]*Instrument),
		hourPairs:       make(map[int32]*Instrument),
		allocator:       allocator,
	}
}

// NewCatalogWithStorage creates a catalog whose persistence path is owned by the supplied Storage. The
// allocator should normally be shared by the Process that owns the Storage so sibling runtimes coordinate SIDs.
func NewCatalogWithStorage(storage *Storage, allocator *SIDAllocator, venue string) *Catalog {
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
func (s *Catalog) BindStorage(storage *Storage) error {
	if s == nil || storage == nil {
		return nil
	}
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.storage != nil && s.storage != storage {
		if s.storage.Identity() != storage.Identity() || s.storage.IsQuestDB() != storage.IsQuestDB() {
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

func (s *Catalog) Storage() *Storage {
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
func (s *Catalog) SetInstruments(items []*Instrument) error {
	if s == nil {
		return fmt.Errorf("nil Catalog")
	}
	allocator := s.sidAllocator()
	unlockEnsure := allocator.lockEnsure()
	defer unlockEnsure()
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	keys := make(map[string]*Instrument, len(items))
	ids := make(map[int32]*Instrument, len(items))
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
		itemCopy.normalize()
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
	s.aliases = make(map[string][]*SymbolAlias)
	s.sourceSids = make(map[string]map[int32]int)
	s.maxSID = maxSID
	s.generation++
	s.mu.Unlock()
	s.tryListMu.Lock()
	s.tryListIDs = make(map[int32]bool)
	s.tryListMu.Unlock()
	s.ResetSubSymbol()
	allocator.observeSID(maxSID)
	return nil
}

// indexLocked publishes item in the sid index and drops the rule set cached for its sid.
func (s *Catalog) indexLocked(item *Instrument) {
	// Attach the calendar handle: catalog items are fresh clones that readers have not seen yet.
	s.Calendars().Bind(item)
	id := int(item.ID)
	if id <= 0 || id >= catalogSIDIndexLimit {
		delete(s.ruleExtra, item.ID)
		return
	}
	if id >= len(s.sidIndex) {
		size := max(id+1, 2*len(s.sidIndex), 256)
		grown := make([]*Instrument, size)
		copy(grown, s.sidIndex)
		rules := make([]*rule.RuleSet, size)
		copy(rules, s.ruleSets)
		s.sidIndex, s.ruleSets = grown, rules
	}
	s.sidIndex[id], s.ruleSets[id] = item, nil
}

// Cache publishes an instrument snapshot; see CacheChecked.
func (s *Catalog) Cache(exs *Instrument) {
	_ = s.CacheChecked(exs)
}

// CacheChecked publishes a copy of exs in the catalog. Instruments of any scope are accepted; it fails when the
// sid is already cached for another (scope, symbol) or the identity is reserved for another sid. A newer version
// (higher Ver) of a cached sid may carry a new identity: the instrument was re-scoped and the entry moves.
func (s *Catalog) CacheChecked(exs *Instrument) error {
	if s == nil {
		return nil
	}
	allocator := s.sidAllocator()
	unlockEnsure := allocator.lockEnsure()
	defer unlockEnsure()
	return s.cacheExSymbolChecked(exs)
}

func (s *Catalog) cacheExSymbolChecked(exs *Instrument) error {
	if s == nil || exs == nil {
		return nil
	}
	item := exs.Clone()
	item.normalize()
	key := item.Key()
	allocator := s.sidAllocator()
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

func (s *Catalog) cacheExSymbolLocked(exs *Instrument) {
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
func (s *Catalog) publish(next, base *Instrument) error {
	if s == nil || next == nil {
		return nil
	}
	allocator := s.sidAllocator()
	unlockEnsure := allocator.lockEnsure()
	defer unlockEnsure()
	item := next.Clone()
	item.normalize()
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
func (s *Catalog) BySID(id int32) *Instrument {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	var item *Instrument
	if id > 0 && int(id) < len(s.sidIndex) {
		item = s.sidIndex[id]
	} else {
		item = s.idSymbols[id]
	}
	s.mu.RUnlock()
	return item
}

// Get returns the instrument with the logical identity (scope, symbol).
func (s *Catalog) Get(scope, symbol string) *Instrument {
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
func (s *Catalog) ByAlias(source, rawID string) *Instrument {
	return s.byAlias(source, rawID, -1)
}

// ByAliasAt returns the instrument a source called rawID at atMS (codes are renamed and reused over time).
func (s *Catalog) ByAliasAt(source, rawID string, atMS int64) *Instrument {
	return s.byAlias(source, rawID, atMS)
}

func (s *Catalog) byAlias(source, rawID string, atMS int64) *Instrument {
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
func (s *Catalog) ResolveVenue(venue, symbol string) *Instrument {
	if item := s.ByAlias(venue, symbol); item != nil {
		return item
	}
	return s.Get(venue, symbol)
}

// Resolve looks a canonical symbol up in the runtime's markets (BindMarkets): it is Lookup without a market label,
// so a symbol that two markets list is an ambiguity error. Code that knows the market passes it to Lookup or
// carries the instrument itself. A catalog without markets falls back to its default venue (NewCatalogForVenue).
func (s *Catalog) Resolve(symbol string) (*Instrument, *errs.Error) {
	return s.Lookup(symbol)
}

// ResolveExchange looks symbol up on the venue of exchange. Database loading remains an explicit composition
// concern; callers should populate the catalog before entering a running data path.
func (s *Catalog) ResolveExchange(exchange banexg.BanExchange, symbol string) (*Instrument, *errs.Error) {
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
func (s *Catalog) hasAlias(a *SymbolAlias) bool {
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
func (s *Catalog) CacheAlias(a *SymbolAlias) {
	if s != nil && a != nil {
		s.applyAlias(a, false)
	}
}

// SetAliases replaces the in-memory aliases.
func (s *Catalog) SetAliases(list []*SymbolAlias) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.aliases = make(map[string][]*SymbolAlias)
	s.sourceSids = make(map[string]map[int32]int)
	s.mu.Unlock()
	for _, a := range list {
		s.CacheAlias(a)
	}
}

func (s *Catalog) applyAlias(a *SymbolAlias, del bool) {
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
		slices.SortFunc(list, func(x, y *SymbolAlias) int { return cmp.Compare(x.StartMs, y.StartMs) })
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
func (s *Catalog) Aliases(sid int32) []*SymbolAlias {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	var out []*SymbolAlias
	for _, list := range s.aliases {
		for _, a := range list {
			if sid <= 0 || a.Sid == sid {
				cp := *a
				out = append(out, &cp)
			}
		}
	}
	s.mu.RUnlock()
	slices.SortFunc(out, func(x, y *SymbolAlias) int {
		return cmp.Or(cmp.Compare(x.Source, y.Source), cmp.Compare(x.RawID, y.RawID), cmp.Compare(x.StartMs, y.StartMs))
	})
	return out
}

// VenueOf names the venue an instrument is reached through, for the code that still asks an instrument for
// "its exchange": the catalog's default venue when it lists the instrument, else the first venue with an alias,
// else the scope (OTC and crypto instruments are scoped to their venue). Runtimes with a market context per
// instrument should not need it.
func (s *Catalog) VenueOf(ins *Instrument) string {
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
func (s *Catalog) OnVenue(ins *Instrument, venue string) bool {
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

func (s *Catalog) onVenueLocked(ins *Instrument, venue string) bool {
	return venue == "" || ins.Scope == venue || s.sourceSids[venue][ins.ID] > 0
}

// ListVenue returns the instruments a venue lists (scoped to it or aliased by it), by sid; venue "" = every
// instrument. A caller that wants the instruments of one configured market uses ListMarket.
func (s *Catalog) ListVenue(venue string) map[int32]*Instrument {
	res := make(map[int32]*Instrument)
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
func (s *Catalog) ListSession(venue, marketType string) map[int32]*Instrument {
	res := s.ListVenue(venue)
	if marketType == "" {
		return res
	}
	for id, ins := range res {
		if exg.MarketTypeOf(ins.Kind, ins.Inverse) != marketType {
			delete(res, id)
		}
	}
	return res
}

// SelectVenue returns the instruments of venue picked by selector: "" = all, a label of a bound market = the
// instruments of that market, else a contract form (spot / perp / future / option).
func (s *Catalog) SelectVenue(venue, selector string) map[int32]*Instrument {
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
func (s *Catalog) VenueSymbols(venue string) map[string]*Instrument {
	res := make(map[string]*Instrument)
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

var embeddedRuleResolver = sync.OnceValues(rule.NewResolver)

// EmbeddedRuleResolver is the process-wide resolver of the embedded rule profiles, built once (parsing every
// profile costs milliseconds per runtime otherwise). It is shared between catalogs: never Load into it, build a
// resolver of its own (rule.NewResolver) for overlays and pass it to SetRuleProfiles.
func EmbeddedRuleResolver() (*rule.Resolver, error) { return embeddedRuleResolver() }

// SetRuleProfiles sets how RuleSet resolves rules: the resolver holding the profiles and the function that
// names the profile of an instrument. nil keeps the default of either (rule.NewResolver with the embedded
// profiles, DefaultRuleProfile). Cached rule sets are dropped.
func (s *Catalog) SetRuleProfiles(resolver *rule.Resolver, profileOf func(*Instrument) string) {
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
	s.ruleHist.Store(nil)
}

// RuleSet returns the resolved rules of an instrument. The first call per instrument version compiles them
// (rule.Resolver, profile chosen by the profile function); later calls are a slice lookup.
func (s *Catalog) RuleSet(sid int32) (*rule.RuleSet, error) {
	if s == nil {
		return nil, fmt.Errorf("instrument catalog is required")
	}
	idx := sid > 0 && int(sid) < catalogSIDIndexLimit
	s.mu.RLock()
	var item *Instrument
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
func (s *Catalog) compileRuleSet(item *Instrument) (*rule.RuleSet, error) {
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

// CalendarOf returns the calendar id and time zone of an instrument (exg.CalendarRefOf at the time it was
// synced); ok is false when the instrument is unknown or has no calendar yet.
func (s *Catalog) CalendarOf(sid int32) (id, tz string, ok bool) {
	item := s.BySID(sid)
	if item == nil || item.CalendarID == "" {
		return "", "", false
	}
	return item.CalendarID, item.TZ, true
}

// defaultRuleProfiles names the embedded rule profile of an asset family by the currency its instruments are
// priced in: data, until the markets configuration assigns profiles explicitly.
var defaultRuleProfiles = map[string]map[string]string{
	banexg.AssetStock:  {"CNY": "cn_stock", "HKD": "hk_stock", "USD": "us_stock"},
	banexg.AssetFuture: {"CNY": "cn_future", "USD": "us_future"},
}

var defaultRuleProfileAssets = map[string]string{
	banexg.AssetCrypto: "crypto", banexg.AssetForex: "forex", banexg.AssetCFD: "forex", banexg.AssetBond: "bond",
}

var defaultRuleProfileFamilies = map[string]string{
	banexg.AssetStock: banexg.AssetStock, banexg.AssetETF: banexg.AssetStock, banexg.AssetIndex: banexg.AssetStock,
	banexg.AssetFuture: banexg.AssetFuture,
}

// DefaultRuleProfile derives a rule profile from the instrument's asset class and pricing currency. "" means
// none is known: the caller must configure one (SetRuleProfiles).
func DefaultRuleProfile(ins *Instrument) string {
	if ins == nil {
		return ""
	}
	asset := ins.Asset
	if asset == "" {
		asset = banexg.AssetCrypto
	}
	if profile := defaultRuleProfileAssets[asset]; profile != "" {
		return profile
	}
	byCurrency := defaultRuleProfiles[defaultRuleProfileFamilies[asset]]
	if profile := byCurrency[ins.Quote]; profile != "" {
		return profile
	}
	return byCurrency[ins.Settle]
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
	s.sidAllocator().observeSID(id)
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
	allocator := s.sidAllocator()
	unlock := allocator.lockEnsure()
	defer unlock()
	return nextSymbolSID(allocator, s)
}

func (s *Catalog) SetMaxSID(id int32) {
	if s == nil {
		return
	}
	s.sidAllocator().observeSID(id)
	s.mu.Lock()
	s.maxSID = id
	s.mu.Unlock()
}

func (s *Catalog) sidAllocator() *SIDAllocator {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.allocator == nil {
		if s.allowLegacyConn {
			s.allocator = NewSIDAllocator()
		} else {
			s.allocator = newSIDAllocator("", "")
		}
	}
	allocator := s.allocator
	s.mu.Unlock()
	return allocator
}

func (s *Catalog) replaceSymbolLocked(id int32, next *Instrument) {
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
	allocator := s.sidAllocator()
	unlockEnsure := allocator.lockEnsure()
	defer unlockEnsure()
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	s.mu.Lock()
	s.keySymbols = make(map[string]*Instrument)
	s.idSymbols = make(map[int32]*Instrument)
	s.sidIndex, s.ruleSets, s.ruleExtra = nil, nil, nil
	s.aliases = make(map[string][]*SymbolAlias)
	s.sourceSids = make(map[string]map[int32]int)
	s.maxSID = 0
	s.generation++
	s.mu.Unlock()
	s.tryListMu.Lock()
	s.tryListIDs = make(map[int32]bool)
	s.tryListMu.Unlock()
	s.ResetSubSymbol()
}

func (s *Catalog) AddHourSymbol(exs *Instrument) {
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
		s.hourPairs = make(map[int32]*Instrument)
	}
	s.hourPairs[canonical.ID] = canonical
	s.subMu.Unlock()
}

func (s *Catalog) Sub1mSymbol(exs *Instrument) {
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
	s.hourPairs = make(map[int32]*Instrument)
	s.pairs = make(map[int32]*Instrument)
	s.subMu.Unlock()
}

func (s *Catalog) GetHourOnlySymbols() map[int32]*Instrument {
	res := make(map[int32]*Instrument)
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

func cloneExSymbol(exs *Instrument) *Instrument {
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

func sameExSymbolSnapshot(a, b *Instrument) bool {
	return a != nil && b != nil && sameInstrument(a, b)
}

func (s *Catalog) validateReservedSymbol(item *Instrument) error {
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

func (a *SIDAllocator) lockEnsure() func() {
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
func (a *SIDAllocator) reservedSID(key string) int32 {
	if a == nil {
		return 0
	}
	a.reserveMu.RLock()
	id := a.reservations[key]
	a.reserveMu.RUnlock()
	return id
}

func (a *SIDAllocator) pendingSID(key string) int32 {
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

func (a *SIDAllocator) reserveSID(key string, id int32) int32 {
	if a == nil || key == "" || id <= 0 {
		return 0
	}
	if err := a.reserveSIDBatch([]sidReservation{{key: key, id: id}}); err != nil {
		return 0
	}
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
	for reservedKey, id := range reservations {
		if id <= 0 {
			continue
		}
		if owner := reservationKeys[id]; owner != "" && owner != reservedKey {
			return fmt.Errorf("sid %d is reserved for both logical symbols %s and %s", id, owner, reservedKey)
		}
		reservationKeys[id] = reservedKey
	}
	for pendingKey, id := range pendingReservations {
		if id <= 0 {
			continue
		}
		if owner := reservationKeys[id]; owner != "" && owner != pendingKey {
			return fmt.Errorf("sid %d is reserved for both logical symbols %s and %s", id, owner, pendingKey)
		}
		reservationKeys[id] = pendingKey
		if confirmedID := reservations[pendingKey]; confirmedID != 0 {
			if confirmedID != id {
				return fmt.Errorf("logical symbol %s is confirmed as sid %d and pending as sid %d", pendingKey, confirmedID, id)
			}
			delete(pendingReservations, pendingKey)
		}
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

func (s *Catalog) catalogGeneration() uint64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	generation := s.generation
	s.mu.RUnlock()
	return generation
}

func (s *Catalog) hasCatalogGeneration(generation uint64) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	matches := s.generation == generation
	s.mu.RUnlock()
	return matches
}

func (s *Catalog) lockCatalogGeneration(generation uint64) (func(), bool) {
	if s == nil {
		return func() {}, false
	}
	s.lifecycleMu.RLock()
	if !s.hasCatalogGeneration(generation) {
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
