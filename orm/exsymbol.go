package orm

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/exg"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

var (
	aggRulesMu sync.RWMutex
	aggRules   = map[string]AggRuleFunc{
		"min":   aggMin,
		"max":   aggMax,
		"last":  aggLast,
		"first": aggFirst,
		"sum":   aggSum,
		"avg":   aggAvg,
		"mid":   aggMid,
	}
	fieldAggRulesMu sync.RWMutex
	fieldAggRules   = map[string]string{}
)

type AggRuleFunc func(rows []*DataRecord, field SeriesField) (any, error)

// RegisterFieldAggRule registers the default resampling aggregation rule name
// (such as "last") for a series field when ExSymbol.AggRules has no override.
func RegisterFieldAggRule(field, rule string) bool {
	field = strings.TrimSpace(field)
	rule = strings.ToLower(strings.TrimSpace(rule))
	if field == "" || rule == "" {
		return false
	}
	if _, ok := GetAggRuleFunc(rule); !ok {
		return false
	}
	fieldAggRulesMu.Lock()
	fieldAggRules[field] = rule
	fieldAggRulesMu.Unlock()
	return true
}

func GetFieldAggRule(field string) (string, bool) {
	fieldAggRulesMu.RLock()
	rule, ok := fieldAggRules[strings.TrimSpace(field)]
	fieldAggRulesMu.RUnlock()
	return rule, ok
}

// LoadVenue loads what the master knows about a venue into the catalog: the instruments scoped to the venue,
// the venue's aliases and the instruments they point to (listed instruments are scoped to their exchange).
func (q *Queries) LoadVenue(venue string) *errs.Error {
	state, err := q.requireSymbolState()
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	return q.loadExgSymbols(state, venue)
}

func (q *CatalogQueries) LoadVenue(venue string) *errs.Error {
	if q == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.symbolState()
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "explicit storage requires an explicit instrument catalog")
	}
	return q.Queries.loadExgSymbols(state, venue)
}

// LoadAll loads every live instrument and alias of the master into the catalog.
func (q *CatalogQueries) LoadAll() *errs.Error {
	if q == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.symbolState()
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "explicit storage requires an explicit instrument catalog")
	}
	return q.Queries.loadExgSymbols(state, "")
}

func (q *Queries) loadExgSymbols(state *Catalog, venue string) *errs.Error {
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "instrument catalog is required")
	}
	unlockEnsure := state.sidAllocator().lockEnsure()
	defer unlockEnsure()
	return q.loadExgSymbolsLocked(state, venue)
}

// loadExgSymbolsLocked is used by catalog operations that already own the
// allocator ensure lock. Keeping the database read and cache publication in a
// separate call shape avoids recursive locking in EnsureInstruments.
// venue is a scope or an alias source; "" loads everything.
func (q *Queries) loadExgSymbolsLocked(state *Catalog, venue string) *errs.Error {
	ctx := context.Background()
	exsList, err := q.ListInstruments(ctx, venue)
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	aliases, err := q.ListAliases(ctx, venue)
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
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
			return NewDbErr(core.ErrDbReadFail, err)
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

// cacheExgSymbolsForState publishes stored rows in the catalog and advances the shared SID allocator past them.
func cacheExgSymbolsForState(state *Catalog, exsList []*Instrument) error {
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

// EnsureCurSymbolsWithSymbolState registers the current exchange markets in
// an explicit symbol state. Market/exchange sessions remain an external
// capability; the resulting catalog and ID updates stay in state.
func EnsureCurSymbolsWithSymbolState(state *Catalog, exchange banexg.BanExchange, symbols []string) *errs.Error {
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol state is required")
	}
	if exchange == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	exInfo := exchange.Info()
	return ensureCurSymbolsWithRuntimeConfig(state, exchange, exInfo.ID, symbols,
		DefaultConfig(), config.GetDataDir(), nil, false, false, nil)
}

// EnsureCurSymbolsWithRuntimeConfig registers current markets using the
// caller's immutable Config and Core state. Explicit pair refresh must use this
// entrypoint when market snapshots or contract reloads are configured per run.
func EnsureCurSymbolsWithRuntimeConfig(state *Catalog, exchange banexg.BanExchange, symbols []string,
	cfg *config.Config, dataDir string, runtimeCore *core.State,
) *errs.Error {
	return EnsureCurSymbolsWithRuntimeConfigRetired(state, exchange, symbols, cfg, dataDir, runtimeCore, false)
}

// EnsureCurSymbolsWithRuntimeConfigRetired is EnsureCurSymbolsWithRuntimeConfig for factor Weights backtests:
// with allowRetired, symbols missing from the current market table are resolved from the stored catalog when
// RetiredSymbolReplayable holds (see there). Every other caller keeps the strict behaviour.
func EnsureCurSymbolsWithRuntimeConfigRetired(state *Catalog, exchange banexg.BanExchange, symbols []string,
	cfg *config.Config, dataDir string, runtimeCore *core.State, allowRetired bool,
) *errs.Error {
	if state == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime symbol state is required")
	}
	if exchange == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	exInfo := exchange.Info()
	if exInfo == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange info is required")
	}
	return ensureCurSymbolsWithRuntimeConfig(state, exchange, exInfo.ID, symbols,
		cfg, dataDir, runtimeCore, true, allowRetired, nil)
}

// EnsureCurSymbolsSkippingUnavailable is EnsureCurSymbolsWithRuntimeConfigRetired(allowRetired=true) for factor Weights
// backtests with the PIT rule for pool members that have no data in this run: a symbol missing from the exchange's
// market table whose catalog identity is known but whose stored kline ranges do not overlap the backtest window (it
// delisted before the window, or lists after it) is not an error; it is left out of the registration and returned in
// skipped (the caller drops it from the pool). Symbols the catalog does not know still fail with ErrInvalidSymbol, and
// so does a pool in which no member is available at all. Pools whose members all have data behave exactly as before.
func EnsureCurSymbolsSkippingUnavailable(state *Catalog, exchange banexg.BanExchange, symbols []string,
	cfg *config.Config, dataDir string, runtimeCore *core.State,
) (skipped []SkippedPair, err *errs.Error) {
	if state == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required")
	}
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	exInfo := exchange.Info()
	if exInfo == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange info is required")
	}
	err = ensureCurSymbolsWithRuntimeConfig(state, exchange, exInfo.ID, symbols,
		cfg, dataDir, runtimeCore, true, true, &skipped)
	return skipped, err
}

func ensureCurSymbols(state *Catalog, exchange banexg.BanExchange, exchangeName string, symbols []string) *errs.Error {
	return ensureCurSymbolsWithRuntimeConfig(state, exchange, exchangeName, symbols,
		DefaultConfig(), config.GetDataDir(), nil, false, false, nil)
}

// SkippedPair is a pool member left out of a run because it has no stored data inside the window (run.json skipped_pairs).
type SkippedPair struct {
	Symbol string `json:"symbol"`
	// Reason: data_ends_before_window (retired / data stops before the window starts), data_starts_after_window (lists after
	// the window ends) or no_stored_data.
	Reason string `json:"reason"`
	// Pair is set for a statarb pair skipped because one of its legs is unavailable (Reason "leg_unavailable", Symbol is
	// that leg, Pair is "Y/X" as the strategy names it); empty for pool-level entries.
	Pair string `json:"pair,omitempty"`
}

// retiredWindowReason says why a catalog-known symbol has no stored data inside cfg.TimeRange.
func retiredWindowReason(state *Catalog, exchangeName, symbol string, cfg *config.Config) string {
	item := state.ResolveVenue(exchangeName, symbol)
	if item == nil {
		var err error
		if item, err = catalogSymbolLookup(state, exchangeName, symbol); err != nil || item == nil {
			return "no_stored_data"
		}
	}
	var lo, hi int64
	for _, tf := range retiredRangeTimeFrames {
		a, b, err := klineRangeLookup(state, item.ID, tf)
		if err != nil || b <= 0 {
			continue
		}
		if lo == 0 || a < lo {
			lo = a
		}
		hi = max(hi, b)
	}
	switch {
	case hi <= 0:
		return "no_stored_data"
	case hi < cfg.TimeRange.StartMS:
		return "data_ends_before_window"
	case cfg.TimeRange.EndMS > 0 && lo >= cfg.TimeRange.EndMS:
		return "data_starts_after_window"
	}
	return "no_stored_data"
}

// resolveEnsureList turns the requested symbols into the identities to register: markets of the exchange's current
// table, stored identities of retired symbols (allowRetired), and, when skipped is given, retired symbols the catalog
// knows but that have no stored data inside the window are left out and appended to *skipped (a pool in which every
// symbol is unavailable is an ErrInvalidSymbol).
func resolveEnsureList(state *Catalog, exInfo *banexg.ExgInfo, marMap banexg.MarketMap, exchangeName string, symbols []string,
	cfg *config.Config, allowRetired bool, skipped *[]SkippedPair,
) ([]*Instrument, *errs.Error) {
	exsList := make([]*Instrument, 0, len(symbols))
	for _, symbol := range symbols {
		mar, ok := marMap[symbol]
		if !ok {
			// Factor Weights backtests may pin instruments the exchange no longer lists (delisted perpetuals dropped
			// from the current market table) when the catalog has their history inside the backtest window.
			var stored *Instrument
			known := false
			if allowRetired {
				var storedErr *errs.Error
				stored, known, storedErr = storedRetiredLookup(state, exchangeName, symbol, cfg)
				if storedErr != nil {
					return nil, storedErr
				}
			}
			if stored == nil && known && skipped != nil {
				*skipped = append(*skipped, SkippedPair{Symbol: symbol, Reason: retiredWindowReason(state, exchangeName, symbol, cfg)}) // known to the catalog, no stored data in this window: unavailable, not an error
				continue
			}
			if stored == nil {
				return nil, errs.NewMsg(core.ErrInvalidSymbol, "symbol %s not found in the exchange market table (symbols removed from the exchange are only supported by factor Weights backtests with stored data inside the time range)", symbol)
			}
			exsList = append(exsList, stored)
			continue
		}
		ins, insErr := NewInstrument(exchangeName, exInfo, mar)
		if insErr != nil {
			return nil, errs.New(core.ErrInvalidSymbol, insErr)
		}
		exsList = append(exsList, ins)
	}
	if skipped != nil && len(symbols) > 0 && len(*skipped) == len(symbols) {
		names := make([]string, len(*skipped))
		for i, sp := range *skipped {
			names[i] = sp.Symbol
		}
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "no pool member has stored data inside the backtest window (unavailable: %s)", strings.Join(names, ","))
	}
	return exsList, nil
}

func ensureCurSymbolsWithRuntimeConfig(state *Catalog, exchange banexg.BanExchange, exchangeName string,
	symbols []string, cfg *config.Config, dataDir string, runtimeCore *core.State, explicit, allowRetired bool, skipped *[]SkippedPair,
) *errs.Error {
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol state is required")
	}
	if exchange == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	marMap, err := loadMarketsWithRuntimeConfig(state, exchange, false, cfg, dataDir, runtimeCore, explicit)
	if err != nil {
		return err
	}
	exsList, resErr := resolveEnsureList(state, exchange.Info(), marMap, exchangeName, symbols, cfg, allowRetired, skipped)
	if resErr != nil {
		return resErr
	}
	return state.ensureVenueInstruments(exchangeName, exsList)
}

// catalogSymbolLookup reads one symbol identity from the stored catalog (exsymbol); nil = the catalog does not know it.
// Replaced in tests.
var catalogSymbolLookup = func(state *Catalog, exchangeName, symbol string) (*Instrument, error) {
	q, conn, cerr := state.Conn(nil)
	if cerr != nil {
		return nil, cerr
	}
	defer conn.Release()
	ctx := context.Background()
	list, err := q.ListInstruments(ctx, exchangeName)
	if err != nil {
		return nil, err
	}
	for _, exs := range list {
		if exs != nil && exs.Symbol == symbol && !exs.Combined {
			return exs, nil
		}
	}
	// a listed instrument is scoped to its exchange: find it through the venue's alias
	aliases, err := q.ListAliases(ctx, exchangeName)
	if err != nil {
		return nil, err
	}
	for i := len(aliases) - 1; i >= 0; i-- {
		if a := aliases[i]; a.RawID == symbol {
			found, err := q.ListInstrumentsByIDs(ctx, []int32{a.Sid})
			if err != nil || len(found) == 0 || found[0].Combined {
				return nil, err
			}
			return found[0], nil
		}
	}
	return nil, nil
}

// retiredRangeTimeFrames are the stored timeframes whose range metadata proves a retired symbol has data.
var retiredRangeTimeFrames = []string{"1d", "1h", "15m", "5m", "1m"}

// klineRangeLookup returns the stored [start, stop) range of a symbol/timeframe (0, 0 = none). Replaced in tests.
var klineRangeLookup = func(state *Catalog, sid int32, timeFrame string) (int64, int64, error) {
	q, conn, err := state.Conn(nil)
	if err != nil {
		return 0, 0, err
	}
	defer conn.Release()
	start, stop := q.GetKlineRange(sid, timeFrame)
	return start, stop, nil
}

// RetiredSymbolReplayable reports whether a symbol missing from the exchange's current market table can still be
// replayed: the catalog knows it and its stored kline range (range metadata of the common timeframes, not the
// possibly synthetic DelistMs) overlaps the backtest window cfg.TimeRange. A symbol whose data ends before the
// window starts is not replayable (it would be dropped from every decision grid and only dilute the pool).
func RetiredSymbolReplayable(state *Catalog, exchangeName, symbol string, cfg *config.Config) bool {
	exs, err := storedRetiredSymbol(state, exchangeName, symbol, cfg)
	return err == nil && exs != nil
}

// storedRetiredSymbol returns a copy of the stored identity (listing/delisting times kept, so ensuring it never
// rewrites the catalog row) of a symbol that the catalog knows and whose stored data overlaps the backtest window;
// nil = not replayable.
func storedRetiredSymbol(state *Catalog, exchangeName, symbol string, cfg *config.Config) (*Instrument, *errs.Error) {
	item, _, err := storedRetiredLookup(state, exchangeName, symbol, cfg)
	return item, err
}

// storedRetiredLookup is storedRetiredSymbol that also says whether the catalog knows the symbol at all (known with a
// nil item = known, but no stored data inside the window).
func storedRetiredLookup(state *Catalog, exchangeName, symbol string, cfg *config.Config) (*Instrument, bool, *errs.Error) {
	if state == nil || cfg == nil || cfg.TimeRange == nil || cfg.TimeRange.StartMS <= 0 {
		return nil, false, nil
	}
	if state.SymbolCount() == 0 {
		// load the stored catalog without inserting anything
		if err := state.EnsureInstruments(nil, exchangeName); err != nil {
			return nil, false, err
		}
	}
	item := state.ResolveVenue(exchangeName, symbol)
	if item == nil || item.ID <= 0 {
		// the runtime state may hold only the symbols registered so far (it is not necessarily empty): ask the stored catalog
		// itself, without touching the state
		var err error
		if item, err = catalogSymbolLookup(state, exchangeName, symbol); err != nil {
			return nil, false, errs.New(core.ErrDbReadFail, err)
		}
		if item == nil || item.ID <= 0 {
			return nil, false, nil
		}
	}
	startMS, endMS := cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	for _, tf := range retiredRangeTimeFrames {
		lo, hi, err := klineRangeLookup(state, item.ID, tf)
		if err != nil {
			return nil, true, errs.New(core.ErrDbReadFail, err)
		}
		if hi > 0 && hi >= startMS && (endMS <= 0 || lo < endMS) {
			cp := *item
			return &cp, true, nil
		}
	}
	return nil, true, nil
}

// EnsureSymbols resolves and persists symbols using this runtime's symbol
// indexes. The database handle is bound to the same state for every cache
// update made by this operation.
func (s *Catalog) EnsureInstruments(symbols []*Instrument, exchanges ...string) *errs.Error {
	if s == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol state is required")
	}
	allocator := s.sidAllocator()
	unlockEnsure := allocator.lockEnsure()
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
		exs.normalize()
		exgNames[exs.Scope] = true
	}
	for _, name := range exchanges {
		exgNames[name] = true
	}
	pq, conn2, err2 := s.Conn(nil)
	if err2 != nil {
		return err2
	}
	defer conn2.Release()
	spq := newEnsureSymbolQueries(pq.WithSeriesCatalog(s), s)
	if s.SymbolCount() == 0 {
		// Not yet loaded, load the information of all the underlying assets of the specified exchange
		// 尚未加载，加载指定交易所所有标的信息
		for exgId := range exgNames {
			err = spq.Queries.loadExgSymbolsLocked(s, exgId)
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
	adds := map[string]*Instrument{}
	for _, exs := range symbols {
		key := instrumentKey(exs.Scope, exs.Symbol)
		item, resolveErr := resolveEnsuredSymbolLocked(allocator, s, exs)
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
		err = spq.Queries.loadExgSymbolsLocked(s, exgId)
		if err != nil {
			return err
		}
	}
	if err := reserveStateSymbols(allocator, s, exgNames); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	argList := make([]*Instrument, 0, len(adds))
	for _, item := range adds {
		resolved, resolveErr := resolveEnsuredSymbolLocked(allocator, s, item)
		if resolveErr != nil {
			return errs.New(core.ErrBadConfig, resolveErr)
		}
		if resolved != nil {
			continue
		}
		argList = append(argList, item.Clone())
	}
	_, err_ := spq.Queries.addSymbolsLocked(context.Background(), s, argList)
	if err_ != nil {
		errMsg := err_.Error()
		if strings.Contains(errMsg, "SQLSTATE 22001") {
			log.Error("save fail, data too lang", zap.Error(err_), zap.Any("data", argList))
		}
		return NewDbErr(core.ErrDbExecFail, err_)
	}
	// QuestDB may not expose the inserted WAL rows to the reload below before
	// timeout. Keep the allocator reservation until a later visibility pass.
	if err := reserveStateSymbols(allocator, s, exgNames); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	for exgId := range exgNames {
		err = spq.Queries.loadExgSymbolsLocked(s, exgId)
		if err != nil {
			return err
		}
	}
	if err := reserveStateSymbols(allocator, s, exgNames); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	// 刷新Sid
	for _, exs := range symbols {
		if _, err := resolveEnsuredSymbolLocked(allocator, s, exs); err != nil {
			return errs.New(core.ErrBadConfig, err)
		}
	}
	return nil
}

func newEnsureSymbolQueries(q *Queries, state *Catalog) *CatalogQueries {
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
			key: instrumentKey(item.Scope, item.Symbol),
			id:  item.ID,
		})
	}
	if err := allocator.reserveSIDBatch(reservations); err != nil {
		return fmt.Errorf("reserve cached exchange symbol SIDs: %w", err)
	}
	return nil
}

func resolveEnsuredSymbol(allocator *SIDAllocator, state *Catalog, target *Instrument) (*Instrument, error) {
	if allocator == nil && state != nil {
		allocator = state.sidAllocator()
	}
	unlockEnsure := allocator.lockEnsure()
	defer unlockEnsure()
	return resolveEnsuredSymbolLocked(allocator, state, target)
}

// resolveEnsuredSymbolLocked resolves a symbol while the caller owns the
// allocator's ensure lock. Keeping this form separate avoids recursive lock
// acquisition in EnsureSymbols while preserving a safe wrapper for callers
// that do not already hold the lock.
func resolveEnsuredSymbolLocked(allocator *SIDAllocator, state *Catalog, target *Instrument) (*Instrument, error) {
	if target == nil {
		return nil, nil
	}
	if state == nil {
		return nil, fmt.Errorf("resolve exchange symbol: symbol state is nil")
	}
	key := instrumentKey(target.Scope, target.Symbol)
	item := state.Get(target.Scope, target.Symbol)
	if id := allocator.reservedSID(key); id > 0 {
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
		*target = *cloneExSymbol(item)
	}
	return item, nil
}

/*
GetAllExSymbols
Gets all the objects that have been loaded into the cache
获取已加载到缓存的所有标的
*/

func (s *Instrument) GetValidStart(startMS int64) int64 {
	return max(s.ListMs, startMS)
}

// ToShort is the display name of the instrument: "BASE/QUOTE.P" for a perpetual settled in its quote currency,
// "BASE/QUOTE.YYMMDD" for a dated contract settled in its quote currency, the symbol otherwise. It is built
// from the instrument's fields, never by taking the symbol apart.
func (s *Instrument) ToShort() string {
	if s.Base == "" || s.Quote == "" || s.Inverse || s.Settle != s.Quote {
		return s.Symbol
	}
	switch s.Kind {
	case KindPerp:
		return s.Base + "/" + s.Quote + ".P"
	case KindFuture:
		if s.Expiry > 0 {
			return s.Base + "/" + s.Quote + "." + time.UnixMilli(s.Expiry).UTC().Format("060102")
		}
	}
	return s.Symbol
}

func (s *Instrument) AggRule(col string) string {
	rules := s.AggRuleMap()
	if rule, ok := rules[col]; ok {
		return normalizeAggRule(rule)
	}
	return "last"
}

func (s *Instrument) AggRuleMap() map[string]string {
	if s == nil || strings.TrimSpace(s.AggRules) == "" {
		return nil
	}
	var rules map[string]string
	if err := json.Unmarshal([]byte(s.AggRules), &rules); err != nil {
		return nil
	}
	for col, rule := range rules {
		rules[col] = normalizeAggRule(rule)
	}
	return rules
}

func (s *Instrument) SetAggRules(rules map[string]string) error {
	if len(rules) == 0 {
		s.AggRules = ""
		return nil
	}
	clean := make(map[string]string, len(rules))
	for col, rule := range rules {
		col = strings.TrimSpace(col)
		if col == "" {
			continue
		}
		rule = strings.ToLower(strings.TrimSpace(rule))
		if rule == "" {
			rule = "last"
		}
		clean[col] = rule
	}
	data, err := json.Marshal(clean)
	if err != nil {
		return err
	}
	s.AggRules = string(data)
	return nil
}

func normalizeAggRule(rule string) string {
	rule = strings.ToLower(strings.TrimSpace(rule))
	aggRulesMu.RLock()
	_, ok := aggRules[rule]
	aggRulesMu.RUnlock()
	if ok {
		return rule
	}
	return "last"
}

func RegisterAggRule(name string, fn AggRuleFunc) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" || fn == nil {
		return false
	}
	aggRulesMu.Lock()
	aggRules[name] = fn
	aggRulesMu.Unlock()
	return true
}

func GetAggRuleFunc(name string) (AggRuleFunc, bool) {
	raw := strings.ToLower(strings.TrimSpace(name))
	name = normalizeAggRule(raw)
	if name != raw {
		return nil, false
	}
	aggRulesMu.RLock()
	fn, ok := aggRules[name]
	aggRulesMu.RUnlock()
	return fn, ok
}

func aggFirst(rows []*DataRecord, field SeriesField) (any, error) {
	return aggEdge(rows, field, true)
}

func aggLast(rows []*DataRecord, field SeriesField) (any, error) {
	return aggEdge(rows, field, false)
}

func aggEdge(rows []*DataRecord, field SeriesField, first bool) (any, error) {
	for i := 0; i < len(rows); i++ {
		idx := i
		if !first {
			idx = len(rows) - 1 - i
		}
		if rows[idx] == nil || rows[idx].Values == nil {
			continue
		}
		if val, ok := rows[idx].Values[field.Name]; ok {
			return val, nil
		}
	}
	return nil, fmt.Errorf("series field %q has no values", field.Name)
}

func aggMin(rows []*DataRecord, field SeriesField) (any, error) {
	val, ok, hasNull, err := aggFloatSeed(rows, field)
	if err != nil {
		return nil, err
	}
	if !ok {
		if hasNull {
			return nil, nil
		}
		return nil, fmt.Errorf("series field %q has no values", field.Name)
	}
	for _, row := range rows {
		cur, _, ok, err := aggFloatValue(row, field)
		if err != nil {
			return nil, err
		}
		if ok && cur < val {
			val = cur
		}
	}
	return aggNumericResult(field, val), nil
}

func aggMax(rows []*DataRecord, field SeriesField) (any, error) {
	val, ok, hasNull, err := aggFloatSeed(rows, field)
	if err != nil {
		return nil, err
	}
	if !ok {
		if hasNull {
			return nil, nil
		}
		return nil, fmt.Errorf("series field %q has no values", field.Name)
	}
	for _, row := range rows {
		cur, _, ok, err := aggFloatValue(row, field)
		if err != nil {
			return nil, err
		}
		if ok && cur > val {
			val = cur
		}
	}
	return aggNumericResult(field, val), nil
}

func aggSum(rows []*DataRecord, field SeriesField) (any, error) {
	total := 0.0
	seen := false
	hasNull := false
	for _, row := range rows {
		val, present, ok, err := aggFloatValue(row, field)
		if err != nil {
			return nil, err
		}
		if present && !ok {
			hasNull = true
			continue
		}
		if ok {
			total += val
			seen = true
		}
	}
	if !seen {
		if hasNull {
			return nil, nil
		}
		return nil, fmt.Errorf("series field %q has no values", field.Name)
	}
	return aggNumericResult(field, total), nil
}

func aggAvg(rows []*DataRecord, field SeriesField) (any, error) {
	total := 0.0
	count := 0
	hasNull := false
	for _, row := range rows {
		val, present, ok, err := aggFloatValue(row, field)
		if err != nil {
			return nil, err
		}
		if present && !ok {
			hasNull = true
			continue
		}
		if ok {
			total += val
			count++
		}
	}
	if count == 0 {
		if hasNull {
			return nil, nil
		}
		return nil, fmt.Errorf("series field %q has no values", field.Name)
	}
	return aggNumericResult(field, total/float64(count)), nil
}

func aggMid(rows []*DataRecord, field SeriesField) (any, error) {
	minVal, ok, hasNull, err := aggFloatSeed(rows, field)
	if err != nil {
		return nil, err
	}
	if !ok {
		if hasNull {
			return nil, nil
		}
		return nil, fmt.Errorf("series field %q has no values", field.Name)
	}
	maxVal := minVal
	for _, row := range rows {
		val, _, ok, err := aggFloatValue(row, field)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		if val < minVal {
			minVal = val
		}
		if val > maxVal {
			maxVal = val
		}
	}
	return aggNumericResult(field, (minVal+maxVal)/2), nil
}

func aggFloatSeed(rows []*DataRecord, field SeriesField) (float64, bool, bool, error) {
	hasNull := false
	for _, row := range rows {
		val, present, ok, err := aggFloatValue(row, field)
		if err != nil {
			return 0, false, hasNull, err
		}
		if present && !ok {
			hasNull = true
			continue
		}
		if ok {
			return val, true, hasNull, nil
		}
	}
	return 0, false, hasNull, nil
}

func aggFloatValue(row *DataRecord, field SeriesField) (float64, bool, bool, error) {
	if row == nil || row.Values == nil {
		return 0, false, false, nil
	}
	val, ok := row.Values[field.Name]
	if !ok {
		return 0, false, false, nil
	}
	if val == nil {
		return 0, true, false, nil
	}
	num, err := utils.ToFloat64(val)
	if err != nil {
		return 0, true, false, err
	}
	return num, true, true, nil
}

func aggNumericResult(field SeriesField, val float64) any {
	if field.Type == "int" {
		return int64(val)
	}
	return val
}

// InitListDatesWithExchange initializes listing metadata using an explicit
// exchange, avoiding process-global exchange lookup for runtime-owned states.
func InitListDatesWithExchange(state *Catalog, exchange banexg.BanExchange) *errs.Error {
	if exchange == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol state is required")
	}
	pq, conn2, err2 := state.Conn(nil)
	if err2 != nil {
		return err2
	}
	defer conn2.Release()
	spq := NewCatalogQueries(pq, state)
	exInfo := exchange.Info()
	exsList := state.ListVenue(exInfo.ID)
	marketMap := exchange.GetCurMarkets()
	for _, exs := range exsList {
		if exs.ListMs > 0 && exs.DelistMs > 0 {
			continue
		}
		mar, ok := marketMap[exs.Symbol]
		if !ok {
			continue
		}
		listMS, delistMS := exs.ListMs, exs.DelistMs
		changed := false
		if delistMS == 0 && mar.Expiry > 0 {
			delistMS = mar.Expiry
			changed = true
		}
		if listMS == 0 && mar.Created > 0 {
			// 只有合约有Created字段，现货需从k线计算
			listMS = mar.Created
			changed = true
		}
		if changed {
			err_ := spq.SetListMS(context.Background(), SetListMSParams{
				ID:       exs.ID,
				ListMs:   listMS,
				DelistMs: delistMS,
			})
			if err_ != nil {
				return NewDbErr(core.ErrDbExecFail, err_)
			}
		}
	}
	return nil
}

func EnsureListDates(sess *Queries, exchange banexg.BanExchange, exsMap map[int32]*Instrument, exsList []*Instrument) *errs.Error {
	return EnsureListDatesWithStateAndOptions(sess, nil, exchange, exsMap, exsList, LegacyKlineRuntimeOptions())
}

// EnsureListDatesWithState keeps listing-date discovery on an explicit symbol
// state while retaining the old helper as a legacy facade.
func EnsureListDatesWithState(sess *Queries, state *Catalog, exchange banexg.BanExchange,
	exsMap map[int32]*Instrument, exsList []*Instrument) *errs.Error {
	return EnsureListDatesWithStateAndOptions(sess, state, exchange, exsMap, exsList, LegacyKlineRuntimeOptions())
}

// EnsureListDatesWithStateAndOptions performs low-frequency listing-date
// discovery with an explicit download/network policy. The supplied query and
// symbol state remain the only mutable owners touched by this operation.
func EnsureListDatesWithStateAndOptions(sess *Queries, state *Catalog, exchange banexg.BanExchange,
	exsMap map[int32]*Instrument, exsList []*Instrument, options KlineRuntimeOptions) *errs.Error {
	if err := validateKlineRuntimeOptions(options); err != nil {
		return err
	}
	canDownload := options.allowDownload()
	if exchange == nil {
		if !canDownload {
			return klineDownloadDisabledError("EnsureListDates")
		}
		return errs.NewMsg(core.ErrBadConfig, "EnsureListDates: exchange is required")
	}
	if !canDownload {
		// Listing time unknown: a strict replay cannot be audited without it; a plain no-download backtest reads
		// what the library holds for the symbol and only warns.
		check := func(exs *Instrument) *errs.Error {
			if exs != nil && exs.ListMs != 0 {
				return nil
			}
			if options.StrictReplay {
				return klineDownloadDisabledError("EnsureListDates")
			}
			if exs != nil {
				log.Warn("listing time unknown, reading the stored klines as they are", zap.String("symbol", exs.Symbol))
			}
			return nil
		}
		for _, exs := range exsMap {
			if err := check(exs); err != nil {
				return err
			}
		}
		for _, exs := range exsList {
			if err := check(exs); err != nil {
				return err
			}
		}
		return nil
	}
	exInfo := exchange.Info()
	if exInfo.MarketType != banexg.MarketSpot {
		return nil
	}
	var stateErr error
	state, stateErr = resolveQuerySymbolState(sess, state)
	if stateErr != nil {
		return errs.New(core.ErrBadConfig, stateErr)
	}
	generation := state.catalogGeneration()
	state.tryListMu.Lock()
	if state.tryListIDs == nil {
		state.tryListIDs = make(map[int32]bool)
	}
	candidates := make([]*Instrument, 0, (len(exsMap)+len(exsList))/4)
	addCandidate := func(v *Instrument) {
		if v == nil || v.ListMs != 0 {
			return
		}
		if state.tryListIDs[v.ID] {
			return
		}
		state.tryListIDs[v.ID] = true
		candidates = append(candidates, cloneExSymbol(v))
	}
	for _, v := range exsMap {
		addCandidate(v)
	}
	for _, v := range exsList {
		addCandidate(v)
	}
	state.tryListMu.Unlock()
	if len(candidates) == 0 {
		return nil
	}
	hasFetch := !options.NetDisable && exchange.HasApi(banexg.ApiFetchOHLCV, exInfo.MarketType)
	var prgBar *utils.PrgBar
	cacheNum := len(candidates)
	if cacheNum > 10 && hasFetch {
		costSecs := float64(cacheNum) / 6
		log.Info("calculating listDates for new symbols", zap.Int("num", cacheNum),
			zap.Int("secs", int(costSecs)))
		prgBar = utils.NewPrgBar(cacheNum, "InitListDates")
		defer prgBar.Close()
	}
	var err *errs.Error
	for i, exs := range candidates {
		if !state.hasCatalogGeneration(generation) {
			return nil
		}
		if prgBar != nil {
			prgBar.Add(1)
		}
		startMS := core.MSMinStamp
		var listMS int64
		if hasFetch {
			var klines []*banexg.Kline
			klines, err = exchange.FetchOHLCV(exs.Symbol, "1m", startMS, 1, nil)
			if len(klines) > 0 {
				listMS = klines[0].Time
			}
		} else {
			var rows []*DataSeries
			rows, err = sess.QuerySeries(exs, "1m", startMS, 0, 1, false)
			if len(rows) > 0 {
				listMS = rows[0].TimeMS
			}
		}
		if err != nil {
			return err
		}
		if listMS > 0 {
			unlockCatalog, current := state.lockCatalogGeneration(generation)
			if !current {
				return nil
			}
			err_ := sess.setListMS(context.Background(), state, SetListMSParams{
				ID:       exs.ID,
				ListMs:   listMS,
				DelistMs: exs.DelistMs,
			}, exs)
			unlockCatalog()
			if err_ != nil {
				return NewDbErr(core.ErrDbExecFail, err_)
			}
			if latest := state.BySID(exs.ID); latest != nil {
				exs = latest
				candidates[i] = latest
			}
		}
	}
	// Metadata updates use copy-on-write snapshots. Refresh caller-owned
	// containers so filters and setup code observe the new snapshot without
	// mutating an object that may already be read by another goroutine.
	for id := range exsMap {
		if item := state.BySID(id); item != nil {
			exsMap[id] = item
		}
	}
	for i, item := range exsList {
		if item != nil {
			if latest := state.BySID(item.ID); latest != nil {
				exsList[i] = latest
			}
		}
	}
	return nil
}

// ParseShort resolves a display symbol using only this symbol catalog.
// ParseShort resolves what a user typed for venue: a symbol of the venue, or the display name (ToShort) of one
// of its instruments. The catalog is loaded from storage once when it knows nothing about the venue.
func (state *Catalog) ParseShort(exgName, short string) (*Instrument, *errs.Error) {
	if state == nil {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "instrument catalog is required")
	}
	find := func() *Instrument {
		if item := state.ResolveVenue(exgName, short); item != nil {
			return item
		}
		var found *Instrument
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
		pq2, conn2, err2 := state.Conn(nil)
		if err2 != nil {
			return nil, err2
		}
		err := pq2.WithCatalog(state).LoadVenue(exgName)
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

// LookupVenueMarket returns a venue's metadata of a symbol from its whole market table, whatever market type the
// session is set to: a session set to a contract type would otherwise rewrite a spot BASE/QUOTE symbol into
// BASE/QUOTE:SETTLE. It falls back to the session's own lookup.
func LookupVenueMarket(exchange banexg.BanExchange, symbol string) (*banexg.Market, *errs.Error) {
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	if markets := exg.AllMarkets(exchange); markets != nil {
		if mar := markets[symbol]; mar != nil && mar.Type != "" {
			return mar, nil
		}
	}
	return exchange.GetMarket(symbol)
}
