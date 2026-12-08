package orm

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

var (
	defaultSymbolState   = NewSymbolState()
	defaultSymbolStateMu sync.RWMutex
	aggRulesMu           sync.RWMutex
	aggRules             = map[string]AggRuleFunc{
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

func cacheExSymbol(exs *ExSymbol) {
	loadDefaultSymbolState().CacheExSymbol(exs)
}

func exSymbolKey(exchange, market, symbol string, _ ...string) string {
	return exchange + ":" + market + ":" + symbol
}

func findExSymbol(exchange, market, symbol string) *ExSymbol {
	return loadDefaultSymbolState().GetExSymbol2(exchange, market, symbol)
}

func (q *Queries) LoadExgSymbols(exgName string) *errs.Error {
	state, err := q.requireSymbolState()
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	return q.loadExgSymbols(state, exgName)
}

func (q *SymbolQueries) LoadExgSymbols(exgName string) *errs.Error {
	if q == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.symbolState()
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "explicit storage requires an explicit symbol state")
	}
	return q.Queries.loadExgSymbols(state, exgName)
}

func (q *Queries) loadExgSymbols(state *SymbolState, exgName string) *errs.Error {
	state = symbolStateOrDefault(state)
	unlockEnsure := state.sidAllocator().lockEnsure()
	defer unlockEnsure()
	return q.loadExgSymbolsLocked(state, exgName)
}

// loadExgSymbolsLocked is used by catalog operations that already own the
// allocator ensure lock. Keeping the database read and cache publication in a
// separate call shape avoids recursive locking in EnsureSymbols.
func (q *Queries) loadExgSymbolsLocked(state *SymbolState, exgName string) *errs.Error {
	ctx := context.Background()
	exsList, err := q.ListSymbols(ctx, exgName)
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if err := cacheExgSymbolsForState(state, exsList); err != nil {
		return errs.New(core.ErrBadConfig, fmt.Errorf("cache exchange symbol: %w", err))
	}
	return nil
}

// cacheExgSymbolsForState publishes only symbols owned by state. ListSymbols
// is exchange-scoped, while explicit SymbolState instances are market-scoped.
// All rows still advance the shared SID allocator so a filtered market cannot
// cause a later symbol allocation to reuse a physical database SID.
func cacheExgSymbolsForState(state *SymbolState, exsList []*ExSymbol) error {
	state = symbolStateOrDefault(state)
	for _, exs := range exsList {
		if exs == nil {
			continue
		}
		state.ObserveSID(exs.ID)
		if !state.acceptsIdentity(exs.Exchange, exs.Market) {
			continue
		}
		if err := state.cacheExSymbolChecked(exs); err != nil {
			return err
		}
	}
	return nil
}

func GetExSymbols(exgName, market string) map[int32]*ExSymbol {
	return loadDefaultSymbolState().GetExSymbols(exgName, market)
}

func GetExSymbolMap(exgName, market string) map[string]*ExSymbol {
	return loadDefaultSymbolState().GetExSymbolMap(exgName, market)
}

func GetSymbolByID(id int32) *ExSymbol {
	return loadDefaultSymbolState().GetSymbolByID(id)
}

func GetExSymbolCur(symbol string) (*ExSymbol, *errs.Error) {
	if exg.Default == nil {
		state := loadDefaultSymbolState()
		item := state.GetExSymbol2(core.ExgName, core.Market, symbol)
		if item == nil {
			return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s not exist in %d cache", symbol, state.SymbolCount())
		}
		return item, nil
	}
	return GetExSymbol(exg.Default, symbol)
}

func GetExSymbol(exchange banexg.BanExchange, symbol string) (*ExSymbol, *errs.Error) {
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	market, err := exchange.GetMarket(symbol)
	// It is not immediately exited here, it may be delisted, and it is returned empty, but there is historical data, you can try to get it from the cache below
	// 这里不立即退出，可能退市了这里返回空，但有历史数据，可尝试从下面缓存获取
	exgInfo := exchange.Info()
	var marketType = exgInfo.MarketType
	if market != nil {
		marketType = market.Type
	}
	state := loadDefaultSymbolState()
	item := state.GetExSymbol2(exgInfo.ID, marketType, symbol)
	if item == nil {
		if err == nil {
			err = errs.NewMsg(core.ErrInvalidSymbol, "%s not exist in %d cache", symbol, state.SymbolCount())
		}
		return nil, err
	}
	return item, nil
}

// InferUnifiedSymbolMarket classifies a canonical CCXT symbol into its market
// type ("spot", "linear", or "inverse"). Non-slash symbols return fallback.
func InferUnifiedSymbolMarket(symbol, fallback string) string {
	slashIdx := strings.IndexByte(symbol, '/')
	if slashIdx <= 0 || slashIdx+1 >= len(symbol) {
		return fallback
	}
	rest := symbol[slashIdx+1:]
	colonIdx := strings.IndexByte(rest, ':')
	if colonIdx < 0 {
		if dotIdx := strings.IndexByte(rest, '.'); dotIdx > 0 {
			return banexg.MarketLinear
		}
		return banexg.MarketSpot
	}
	quote := rest[:colonIdx]
	settle := rest[colonIdx+1:]
	if dashIdx := strings.IndexByte(settle, '-'); dashIdx > 0 {
		settle = settle[:dashIdx]
	}
	if quote != "" && strings.HasPrefix(settle, quote) {
		return banexg.MarketLinear
	}
	return banexg.MarketInverse
}

// LookupExchangeMarket resolves symbol metadata without letting a contract-mode
// exchange rewrite a spot BASE/QUOTE symbol into BASE/QUOTE:SETTLE when the
// symbol state explicitly permits multi-market resolution.
func LookupExchangeMarket(exchange banexg.BanExchange, symbol string, state *SymbolState) (*banexg.Market, *errs.Error) {
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	if state != nil && len(state.ExtraMarkets()) > 0 {
		if info := exchange.Info(); info != nil && info.Markets != nil {
			if mar := info.Markets[symbol]; mar != nil && mar.Type != "" && state.acceptsIdentity(info.ID, mar.Type) {
				return mar, nil
			}
		}
	}
	return exchange.GetMarket(symbol)
}

// LookupExchangeMarketForConfig resolves symbol metadata honoring explicit
// cfg.ExtraMarkets when no SymbolState pointer is threaded into a filter helper.
func LookupExchangeMarketForConfig(exchange banexg.BanExchange, symbol string, cfg *config.Config) (*banexg.Market, *errs.Error) {
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	if cfg != nil && len(cfg.ExtraMarkets) > 0 {
		if info := exchange.Info(); info != nil && info.Markets != nil {
			if mar := info.Markets[symbol]; mar != nil && mar.Type != "" {
				if mar.Type == cfg.MarketType {
					return mar, nil
				}
				for _, extra := range cfg.ExtraMarkets {
					if mar.Type == extra {
						return mar, nil
					}
				}
			}
		}
	}
	return exchange.GetMarket(symbol)
}

func resolveStateMarketForSymbol(state *SymbolState, exchangeName, defaultMarket, symbol string) string {
	if state != nil && len(state.ExtraMarkets()) > 0 {
		inferred := InferUnifiedSymbolMarket(symbol, defaultMarket)
		if inferred != "" && state.acceptsIdentity(exchangeName, inferred) {
			return inferred
		}
	}
	return defaultMarket
}

// GetExSymbolCur resolves a symbol from this state without consulting the
// package-level legacy cache. It is intentionally a low-frequency lookup used
// while constructing feeders; event processing keeps the resolved pointer.
func (s *SymbolState) GetExSymbolCur(symbol string) (*ExSymbol, *errs.Error) {
	if s == nil {
		return GetExSymbolCur(symbol)
	}
	if s.identitySet {
		extra := s.extraMarkets.Load()
		if extra == nil || len(*extra) == 0 {
			item := s.GetExSymbol2(s.identityExchange, s.identityMarket, symbol)
			if item == nil {
				return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s not exist in %d cache", symbol, s.SymbolCount())
			}
			return item, nil
		}
		inferred := InferUnifiedSymbolMarket(symbol, s.identityMarket)
		if s.acceptsIdentity(s.identityExchange, inferred) {
			if item := s.GetExSymbol2(s.identityExchange, inferred, symbol); item != nil {
				return item, nil
			}
		}
		if item := s.GetExSymbol2(s.identityExchange, s.identityMarket, symbol); item != nil {
			return item, nil
		}
		for _, m := range s.ExtraMarkets() {
			if item := s.GetExSymbol2(s.identityExchange, m, symbol); item != nil {
				return item, nil
			}
		}
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s not exist in %d cache", symbol, s.SymbolCount())
	}
	if exg.Default == nil {
		item := s.GetExSymbol2(core.ExgName, core.Market, symbol)
		if item == nil {
			return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s not exist in %d cache", symbol, s.SymbolCount())
		}
		return item, nil
	}
	return s.GetExSymbol(exg.Default, symbol)
}

// GetExSymbol resolves a symbol from this state using the exchange's market
// classification. Database loading remains an explicit composition concern;
// callers should populate the state before entering a running data path.
func (s *SymbolState) GetExSymbol(exchange banexg.BanExchange, symbol string) (*ExSymbol, *errs.Error) {
	if s == nil {
		return GetExSymbol(exchange, symbol)
	}
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	market, err := LookupExchangeMarket(exchange, symbol, s)
	exgInfo := exchange.Info()
	marketType := resolveStateMarketForSymbol(s, exgInfo.ID, exgInfo.MarketType, symbol)
	if market != nil && market.Type != "" {
		marketType = market.Type
	}
	if !s.acceptsIdentity(exgInfo.ID, marketType) {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange %s market %s does not match symbol state identity %s:%s",
			exgInfo.ID, marketType, s.identityExchange, s.identityMarket)
	}
	item := s.GetExSymbol2(exgInfo.ID, marketType, symbol)
	if item == nil {
		if err == nil {
			err = errs.NewMsg(core.ErrInvalidSymbol, "%s not exist in %d cache", symbol, s.SymbolCount())
		}
		return nil, err
	}
	return item, nil
}

func GetExSymbol2(exgName, market, symbol string, exgReal ...string) *ExSymbol {
	return loadDefaultSymbolState().GetExSymbol2(exgName, market, symbol, exgReal...)
}

func EnsureExSymbol(exchange, market, symbol string, exgReal ...string) (*ExSymbol, error) {
	if exchange == "" {
		return nil, fmt.Errorf("exchange is required")
	}
	if market == "" {
		return nil, fmt.Errorf("market is required")
	}
	if symbol == "" {
		return nil, fmt.Errorf("symbol is required")
	}
	if item := GetExSymbol2(exchange, market, symbol, exgReal...); item != nil {
		return item, nil
	}
	exs := &ExSymbol{
		Exchange: exchange,
		Market:   market,
		Symbol:   symbol,
	}
	if len(exgReal) > 0 {
		exs.ExgReal = exgReal[0]
	}
	if err := EnsureSymbols([]*ExSymbol{exs}, exchange); err != nil {
		return nil, err
	}
	if item := GetExSymbol2(exchange, market, symbol, exgReal...); item != nil {
		return item, nil
	}
	return nil, fmt.Errorf("ensure exsymbol failed for %s:%s:%s", exchange, market, symbol)
}

func makeExSymbolFromAdd(id int32, item AddSymbolsParams) *ExSymbol {
	return &ExSymbol{
		ID:       id,
		Exchange: item.Exchange,
		ExgReal:  item.ExgReal,
		Market:   item.Market,
		Symbol:   item.Symbol,
		Combined: item.Combined,
		ListMs:   item.ListMs,
		DelistMs: item.DelistMs,
		AggRules: item.AggRules,
	}
}

func EnsureExgSymbols(exchange banexg.BanExchange) *errs.Error {
	_, err := LoadMarkets(exchange, false)
	if err != nil {
		return err
	}
	exInfo := exchange.Info()
	exgId := exInfo.ID
	marMap := registrationMarkets(exInfo, exchange.GetCurMarkets(), hasConfiguredMarketSnapshot())
	exsList := make([]*ExSymbol, 0, len(marMap))
	for symbol, market := range marMap {
		delistMS := market.Expiry
		if !market.Active && delistMS == 0 {
			delistMS = btime.UTCStamp()
		}
		exsList = append(exsList, &ExSymbol{
			Exchange: exgId,
			Market:   market.Type,
			Symbol:   symbol,
			Combined: market.Combined,
			ListMs:   market.Created,
			DelistMs: delistMS,
		})
	}
	err = EnsureSymbols(exsList, exgId)
	if err != nil {
		return err
	}
	if len(exInfo.Markets) == 0 {
		// China Futures needs to call LoadMarkets again after EnsureSymbols to pass in symbols for the loading to be successful
		// 中国期货需要在EnsureSymbols后再次调用LoadMarkets传入symbols才能加载成功
		_, err = LoadMarkets(exchange, false)
	} else {
		editList := listingEdits(loadDefaultSymbolState().GetExSymbolsByID(exInfo.ID, exInfo.MarketType),
			exInfo.ID, exInfo.MarketType, exInfo.Markets, btime.UTCStamp())
		if len(editList) > 0 {
			pq, conn2, err2 := Conn(nil)
			if err2 != nil {
				return err2
			}
			defer conn2.Release()
			for _, exs := range editList {
				err_ := pq.SetListMS(context.Background(), SetListMSParams{
					ID:       exs.ID,
					ListMs:   exs.ListMs,
					DelistMs: exs.DelistMs,
				})
				if err_ != nil {
					return NewDbErr(core.ErrDbExecFail, err_)
				}
			}
		}
	}
	return err
}

// listingEdits returns the catalog rows whose delist time no longer matches the
// exchange market table: symbols the exchange stopped returning are marked as
// delisted, and a delist mark is cleared once the exchange lists the symbol as
// tradable again. Without the second case a symbol that was missing or inactive
// in one market snapshot would stay cut off from downloads and feeds forever.
func listingEdits(rows map[int32]*ExSymbol, exgID, marketType string, markets banexg.MarketMap, nowMS int64) []*ExSymbol {
	var edits []*ExSymbol
	for _, exs := range rows {
		if exs.Exchange != exgID || exs.Market != marketType {
			continue
		}
		market, listed := markets[exs.Symbol]
		delistMS := exs.DelistMs
		if delistMS == 0 && !listed {
			delistMS = nowMS
		} else if delistMS > 0 && listed && market.Active && market.Expiry == 0 {
			delistMS = 0
			log.Warn("symbol is tradable again, clear its delist time", zap.Int32("sid", exs.ID),
				zap.String("exchange", exgID), zap.String("market", marketType), zap.String("symbol", exs.Symbol))
		}
		if delistMS != exs.DelistMs {
			item := *exs
			item.DelistMs = delistMS
			edits = append(edits, &item)
		}
	}
	return edits
}

func registrationMarkets(exInfo *banexg.ExgInfo, current banexg.MarketMap, includeSnapshot bool) banexg.MarketMap {
	if !includeSnapshot {
		return current
	}
	for symbol, market := range exInfo.Markets {
		if market.Type == exInfo.MarketType {
			current[symbol] = market
		}
	}
	return current
}

func EnsureCurSymbols(symbols []string) *errs.Error {
	return ensureCurSymbols(loadDefaultSymbolState(), exg.Default, config.Exchange.Name, core.Market, symbols)
}

// EnsureCurSymbolsWithSymbolState registers the current exchange markets in
// an explicit symbol state. Market/exchange sessions remain an external
// capability; the resulting catalog and ID updates stay in state.
func EnsureCurSymbolsWithSymbolState(state *SymbolState, exchange banexg.BanExchange, symbols []string) *errs.Error {
	if state == nil {
		return EnsureCurSymbols(symbols)
	}
	if exchange == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	exInfo := exchange.Info()
	if !state.acceptsIdentity(exInfo.ID, exInfo.MarketType) {
		return errs.NewMsg(core.ErrBadConfig, "exchange %s market %s does not match symbol state identity %s:%s",
			exInfo.ID, exInfo.MarketType, state.identityExchange, state.identityMarket)
	}
	return ensureCurSymbolsWithRuntimeConfig(state, exchange, exInfo.ID, exInfo.MarketType, symbols,
		&config.Data, config.GetDataDir(), nil, false, false, nil)
}

// EnsureCurSymbolsWithRuntimeConfig registers current markets using the
// caller's immutable Config and Core state. Explicit pair refresh must use this
// entrypoint when market snapshots or contract reloads are configured per run.
func EnsureCurSymbolsWithRuntimeConfig(state *SymbolState, exchange banexg.BanExchange, symbols []string,
	cfg *config.Config, dataDir string, runtimeCore *core.State,
) *errs.Error {
	return EnsureCurSymbolsWithRuntimeConfigRetired(state, exchange, symbols, cfg, dataDir, runtimeCore, false)
}

// EnsureCurSymbolsWithRuntimeConfigRetired is EnsureCurSymbolsWithRuntimeConfig for factor Weights backtests:
// with allowRetired, symbols missing from the current market table are resolved from the stored catalog when
// RetiredSymbolReplayable holds (see there). Every other caller keeps the strict behaviour.
func EnsureCurSymbolsWithRuntimeConfigRetired(state *SymbolState, exchange banexg.BanExchange, symbols []string,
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
	if !state.acceptsIdentity(exInfo.ID, exInfo.MarketType) {
		return errs.NewMsg(core.ErrBadConfig, "exchange %s market %s does not match symbol state identity %s:%s",
			exInfo.ID, exInfo.MarketType, state.identityExchange, state.identityMarket)
	}
	return ensureCurSymbolsWithRuntimeConfig(state, exchange, exInfo.ID, exInfo.MarketType, symbols,
		cfg, dataDir, runtimeCore, true, allowRetired, nil)
}

// EnsureCurSymbolsSkippingUnavailable is EnsureCurSymbolsWithRuntimeConfigRetired(allowRetired=true) for factor Weights
// backtests with the PIT rule for pool members that have no data in this run: a symbol missing from the exchange's
// market table whose catalog identity is known but whose stored kline ranges do not overlap the backtest window (it
// delisted before the window, or lists after it) is not an error; it is left out of the registration and returned in
// skipped (the caller drops it from the pool). Symbols the catalog does not know still fail with ErrInvalidSymbol, and
// so does a pool in which no member is available at all. Pools whose members all have data behave exactly as before.
func EnsureCurSymbolsSkippingUnavailable(state *SymbolState, exchange banexg.BanExchange, symbols []string,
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
	if !state.acceptsIdentity(exInfo.ID, exInfo.MarketType) {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange %s market %s does not match symbol state identity %s:%s",
			exInfo.ID, exInfo.MarketType, state.identityExchange, state.identityMarket)
	}
	err = ensureCurSymbolsWithRuntimeConfig(state, exchange, exInfo.ID, exInfo.MarketType, symbols,
		cfg, dataDir, runtimeCore, true, true, &skipped)
	return skipped, err
}

func ensureCurSymbols(state *SymbolState, exchange banexg.BanExchange, exchangeName, marketType string, symbols []string) *errs.Error {
	return ensureCurSymbolsWithRuntimeConfig(state, exchange, exchangeName, marketType, symbols,
		&config.Data, config.GetDataDir(), nil, false, false, nil)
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
func retiredWindowReason(state *SymbolState, exchangeName, marketType, symbol string, cfg *config.Config) string {
	marketType = resolveStateMarketForSymbol(state, exchangeName, marketType, symbol)
	item := state.GetExSymbol2(exchangeName, marketType, symbol)
	if item == nil {
		var err error
		if item, err = catalogSymbolLookup(state, exchangeName, marketType, symbol); err != nil || item == nil {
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
func resolveEnsureList(state *SymbolState, marMap banexg.MarketMap, exchangeName, marketType string, symbols []string,
	cfg *config.Config, allowRetired bool, skipped *[]SkippedPair,
) ([]*ExSymbol, *errs.Error) {
	exsList := make([]*ExSymbol, 0, len(symbols))
	for _, symbol := range symbols {
		mar, ok := marMap[symbol]
		if !ok {
			// Factor Weights backtests may pin instruments the exchange no longer lists (delisted perpetuals dropped
			// from the current market table) when the catalog has their history inside the backtest window.
			var stored *ExSymbol
			known := false
			if allowRetired {
				var storedErr *errs.Error
				stored, known, storedErr = storedRetiredLookup(state, exchangeName, marketType, symbol, cfg)
				if storedErr != nil {
					return nil, storedErr
				}
			}
			if stored == nil && known && skipped != nil {
				*skipped = append(*skipped, SkippedPair{Symbol: symbol, Reason: retiredWindowReason(state, exchangeName, marketType, symbol, cfg)}) // known to the catalog, no stored data in this window: unavailable, not an error
				continue
			}
			if stored == nil {
				return nil, errs.NewMsg(core.ErrInvalidSymbol, "symbol %s not found in the exchange market table (symbols removed from the exchange are only supported by factor Weights backtests with stored data inside the time range)", symbol)
			}
			exsList = append(exsList, stored)
			continue
		}
		symMarket := resolveStateMarketForSymbol(state, exchangeName, marketType, symbol)
		if mar != nil && mar.Type != "" {
			symMarket = mar.Type
		}
		exsList = append(exsList, &ExSymbol{
			Exchange: exchangeName,
			Market:   symMarket,
			Symbol:   symbol,
			Combined: mar.Combined,
			ListMs:   mar.Created,
			DelistMs: mar.Expiry,
		})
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

func ensureCurSymbolsWithRuntimeConfig(state *SymbolState, exchange banexg.BanExchange, exchangeName, marketType string,
	symbols []string, cfg *config.Config, dataDir string, runtimeCore *core.State, explicit, allowRetired bool, skipped *[]SkippedPair,
) *errs.Error {
	if state == nil {
		state = loadDefaultSymbolState()
	}
	if exchange == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	marMap, err := loadMarketsWithRuntimeConfig(state, exchange, false, cfg, dataDir, runtimeCore, explicit)
	if err != nil {
		return err
	}
	exsList, resErr := resolveEnsureList(state, marMap, exchangeName, marketType, symbols, cfg, allowRetired, skipped)
	if resErr != nil {
		return resErr
	}
	return state.EnsureSymbols(exsList, exchangeName)
}

// catalogSymbolLookup reads one symbol identity from the stored catalog (exsymbol); nil = the catalog does not know it.
// Replaced in tests.
var catalogSymbolLookup = func(state *SymbolState, exchangeName, marketType, symbol string) (*ExSymbol, error) {
	q, conn, cerr := state.Conn(nil)
	if cerr != nil {
		return nil, cerr
	}
	defer conn.Release()
	list, err := q.ListSymbols(context.Background(), exchangeName)
	if err != nil {
		return nil, err
	}
	for _, exs := range list {
		if exs != nil && exs.Market == marketType && exs.Symbol == symbol && !exs.Combined {
			cp := *exs
			return &cp, nil
		}
	}
	return nil, nil
}

// retiredRangeTimeFrames are the stored timeframes whose range metadata proves a retired symbol has data.
var retiredRangeTimeFrames = []string{"1d", "1h", "15m", "5m", "1m"}

// klineRangeLookup returns the stored [start, stop) range of a symbol/timeframe (0, 0 = none). Replaced in tests.
var klineRangeLookup = func(state *SymbolState, sid int32, timeFrame string) (int64, int64, error) {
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
func RetiredSymbolReplayable(state *SymbolState, exchangeName, marketType, symbol string, cfg *config.Config) bool {
	exs, err := storedRetiredSymbol(state, exchangeName, marketType, symbol, cfg)
	return err == nil && exs != nil
}

// storedRetiredSymbol returns a copy of the stored identity (listing/delisting times kept, so ensuring it never
// rewrites the catalog row) of a symbol that the catalog knows and whose stored data overlaps the backtest window;
// nil = not replayable.
func storedRetiredSymbol(state *SymbolState, exchangeName, marketType, symbol string, cfg *config.Config) (*ExSymbol, *errs.Error) {
	item, _, err := storedRetiredLookup(state, exchangeName, marketType, symbol, cfg)
	return item, err
}

// storedRetiredLookup is storedRetiredSymbol that also says whether the catalog knows the symbol at all (known with a
// nil item = known, but no stored data inside the window).
func storedRetiredLookup(state *SymbolState, exchangeName, marketType, symbol string, cfg *config.Config) (*ExSymbol, bool, *errs.Error) {
	if state == nil || cfg == nil || cfg.TimeRange == nil || cfg.TimeRange.StartMS <= 0 {
		return nil, false, nil
	}
	marketType = resolveStateMarketForSymbol(state, exchangeName, marketType, symbol)
	if state.SymbolCount() == 0 {
		// load the stored catalog without inserting anything
		if err := state.EnsureSymbols(nil, exchangeName); err != nil {
			return nil, false, err
		}
	}
	item := state.GetExSymbol2(exchangeName, marketType, symbol)
	if item == nil || item.ID <= 0 {
		// the runtime state may hold only the symbols registered so far (it is not necessarily empty): ask the stored catalog
		// itself, without touching the state
		var err error
		if item, err = catalogSymbolLookup(state, exchangeName, marketType, symbol); err != nil {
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

func EnsureSymbols(symbols []*ExSymbol, exchanges ...string) *errs.Error {
	return loadDefaultSymbolState().EnsureSymbols(symbols, exchanges...)
}

// EnsureSymbols resolves and persists symbols using this runtime's symbol
// indexes. The database handle is bound to the same state for every cache
// update made by this operation.
func (s *SymbolState) EnsureSymbols(symbols []*ExSymbol, exchanges ...string) *errs.Error {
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
		if !s.acceptsIdentity(exs.Exchange, exs.Market) {
			return errs.NewMsg(core.ErrBadConfig, "symbol %s:%s:%s does not match symbol state identity %s:%s",
				exs.Exchange, exs.Market, exs.Symbol, s.identityExchange, s.identityMarket)
		}
		exgNames[exs.Exchange] = true
	}
	for _, name := range exchanges {
		exgNames[name] = true
	}
	pq, conn2, err2 := s.Conn(nil)
	if err2 != nil {
		return err2
	}
	defer conn2.Release()
	spq := newEnsureSymbolQueries(pq.WithSeriesSymbolState(s), s)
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
	adds := map[string]*ExSymbol{}
	for _, exs := range symbols {
		key := exSymbolKey(exs.Exchange, exs.Market, exs.Symbol)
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
	argList := make([]AddSymbolsParams, 0, len(adds))
	for _, item := range adds {
		resolved, resolveErr := resolveEnsuredSymbolLocked(allocator, s, item)
		if resolveErr != nil {
			return errs.New(core.ErrBadConfig, resolveErr)
		}
		if resolved != nil {
			continue
		}
		argList = append(argList, AddSymbolsParams{Exchange: item.Exchange, ExgReal: item.ExgReal,
			Market: item.Market, Symbol: item.Symbol, Combined: item.Combined, ListMs: item.ListMs, DelistMs: item.DelistMs,
			AggRules: item.AggRules})
	}
	_, err_ := spq.Queries.addSymbolsLocked(context.Background(), s, spq.symbols == nil, argList)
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

func newEnsureSymbolQueries(q *Queries, state *SymbolState) *SymbolQueries {
	if state == loadDefaultSymbolState() {
		state = nil
	}
	return NewSymbolQueries(q, state)
}

func reserveStateSymbols(allocator *SIDAllocator, state *SymbolState, exchanges map[string]bool) error {
	if allocator == nil || state == nil {
		return nil
	}
	reservations := make([]sidReservation, 0)
	for _, item := range state.GetExSymbols("", "") {
		if item == nil || item.ID <= 0 || len(exchanges) != 0 && !exchanges[item.Exchange] {
			continue
		}
		reservations = append(reservations, sidReservation{
			key: exSymbolKey(item.Exchange, item.Market, item.Symbol),
			id:  item.ID,
		})
	}
	if err := allocator.reserveSIDBatch(reservations); err != nil {
		return fmt.Errorf("reserve cached exchange symbol SIDs: %w", err)
	}
	return nil
}

func resolveEnsuredSymbol(allocator *SIDAllocator, state *SymbolState, target *ExSymbol) (*ExSymbol, error) {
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
func resolveEnsuredSymbolLocked(allocator *SIDAllocator, state *SymbolState, target *ExSymbol) (*ExSymbol, error) {
	if target == nil {
		return nil, nil
	}
	if state == nil {
		return nil, fmt.Errorf("resolve exchange symbol: symbol state is nil")
	}
	key := exSymbolKey(target.Exchange, target.Market, target.Symbol)
	item := state.GetExSymbol2(target.Exchange, target.Market, target.Symbol)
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
			item = state.GetExSymbol2(target.Exchange, target.Market, target.Symbol)
		}
	}
	if item != nil {
		*target = *cloneExSymbol(item)
	}
	return item, nil
}

func LoadAllExSymbols() *errs.Error {
	ctx := context.Background()
	pq, conn2, err2 := Conn(ctx)
	if err2 != nil {
		return err2
	}
	defer conn2.Release()
	exgList, err_ := pq.ListExchanges(ctx)
	if err_ != nil {
		return NewDbErr(core.ErrDbReadFail, err_)
	}
	for _, exgId := range exgList {
		err := pq.LoadExgSymbols(exgId)
		if err != nil {
			return err
		}
	}
	return nil
}

/*
GetAllExSymbols
Gets all the objects that have been loaded into the cache
获取已加载到缓存的所有标的
*/
func GetAllExSymbols() map[int32]*ExSymbol {
	return loadDefaultSymbolState().GetExSymbolsByID("", "")
}

func (s *ExSymbol) GetValidStart(startMS int64) int64 {
	return max(s.ListMs, startMS)
}

func (s *ExSymbol) ToShort() string {
	slashArr := strings.Split(s.Symbol, "/")
	if len(slashArr) == 1 {
		// 非数字货币，直接返回
		return s.Symbol
	}
	comArr := strings.Split(slashArr[1], ":")
	if len(comArr) == 1 {
		// 现货，直接返回
		return s.Symbol
	}
	base, quote, settle := slashArr[0], comArr[0], comArr[1]
	if !strings.HasPrefix(settle, quote) {
		// 是币本位合约，直接返回
		return s.Symbol
	}
	if quote == settle {
		return fmt.Sprintf("%s/%s.P", base, quote)
	} else {
		suffix := settle[len(quote)+1:]
		return fmt.Sprintf("%s/%s.%s", base, quote, suffix)
	}
}

func (s *ExSymbol) AggRule(col string) string {
	rules := s.AggRuleMap()
	if rule, ok := rules[col]; ok {
		return normalizeAggRule(rule)
	}
	return "last"
}

func (s *ExSymbol) AggRuleMap() map[string]string {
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

func (s *ExSymbol) SetAggRules(rules map[string]string) error {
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

func InitListDates() *errs.Error {
	return InitListDatesWithExchange(nil, exg.Default)
}

// InitListDatesWithState initializes listing metadata in the supplied symbol
// state. A nil state preserves the legacy package-level behavior.
func InitListDatesWithState(state *SymbolState) *errs.Error {
	return InitListDatesWithExchange(state, exg.Default)
}

// InitListDatesWithExchange initializes listing metadata using an explicit
// exchange, avoiding process-global exchange lookup for runtime-owned states.
func InitListDatesWithExchange(state *SymbolState, exchange banexg.BanExchange) *errs.Error {
	if exchange == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	if state == nil {
		state = loadDefaultSymbolState()
	}
	pq, conn2, err2 := state.Conn(nil)
	if err2 != nil {
		return err2
	}
	defer conn2.Release()
	spq := NewSymbolQueries(pq, state)
	exInfo := exchange.Info()
	exsList := state.GetExSymbols(exInfo.ID, exInfo.MarketType)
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

func EnsureListDates(sess *Queries, exchange banexg.BanExchange, exsMap map[int32]*ExSymbol, exsList []*ExSymbol) *errs.Error {
	return EnsureListDatesWithStateAndOptions(sess, nil, exchange, exsMap, exsList, LegacyKlineRuntimeOptions())
}

// EnsureListDatesWithState keeps listing-date discovery on an explicit symbol
// state while retaining the old helper as a legacy facade.
func EnsureListDatesWithState(sess *Queries, state *SymbolState, exchange banexg.BanExchange,
	exsMap map[int32]*ExSymbol, exsList []*ExSymbol) *errs.Error {
	return EnsureListDatesWithStateAndOptions(sess, state, exchange, exsMap, exsList, LegacyKlineRuntimeOptions())
}

// EnsureListDatesWithStateAndOptions performs low-frequency listing-date
// discovery with an explicit download/network policy. The supplied query and
// symbol state remain the only mutable owners touched by this operation.
func EnsureListDatesWithStateAndOptions(sess *Queries, state *SymbolState, exchange banexg.BanExchange,
	exsMap map[int32]*ExSymbol, exsList []*ExSymbol, options KlineRuntimeOptions) *errs.Error {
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
		check := func(exs *ExSymbol) *errs.Error {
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
	candidates := make([]*ExSymbol, 0, (len(exsMap)+len(exsList))/4)
	addCandidate := func(v *ExSymbol) {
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
			if latest := state.GetSymbolByID(exs.ID); latest != nil {
				exs = latest
				candidates[i] = latest
			}
		}
	}
	// Metadata updates use copy-on-write snapshots. Refresh caller-owned
	// containers so filters and setup code observe the new snapshot without
	// mutating an object that may already be read by another goroutine.
	for id := range exsMap {
		if item := state.GetSymbolByID(id); item != nil {
			exsMap[id] = item
		}
	}
	for i, item := range exsList {
		if item != nil {
			if latest := state.GetSymbolByID(item.ID); latest != nil {
				exsList[i] = latest
			}
		}
	}
	return nil
}

func ParseShort(exgName, short string) (*ExSymbol, *errs.Error) {
	return loadDefaultSymbolState().ParseShort(exgName, short)
}

// ParseShort resolves a display symbol using only this symbol catalog.
func (state *SymbolState) ParseShort(exgName, short string) (*ExSymbol, *errs.Error) {
	if state == nil {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "symbol state is required")
	}
	slashArr := strings.Split(short, "/")
	var symbol string
	var market = banexg.MarketSpot
	if len(slashArr) > 1 {
		// 对数字货币 BTC/USDT:USDT BTC/USDT.P BTC/USDT.2309
		dotArr := strings.Split(slashArr[1], ".")
		quote := dotArr[0]
		var suffix = ""
		if len(dotArr) > 1 {
			suffix = quote
			market = banexg.MarketLinear
			if !strings.EqualFold(dotArr[1], "p") {
				suffix += "-" + dotArr[1]
			}
		} else {
			comArr := strings.Split(quote, ":")
			if len(comArr) > 1 {
				quote, suffix = comArr[0], comArr[1]
				if strings.HasPrefix(suffix, quote) {
					market = banexg.MarketLinear
				} else {
					market = banexg.MarketInverse
				}
			}
		}
		if market == banexg.MarketSpot {
			symbol = fmt.Sprintf("%s/%s", slashArr[0], quote)
		} else {
			symbol = fmt.Sprintf("%s/%s:%s", slashArr[0], quote, suffix)
		}
	} else {
		symbol = short
	}
	item := state.GetExSymbol2(exgName, market, symbol)
	if item == nil {
		exgMarket := fmt.Sprintf("%s:%s", exgName, market)
		pairNum := state.MarketCount(exgName, market)
		if pairNum == 0 {
			pq2, conn2, err2 := state.Conn(nil)
			if err2 != nil {
				return nil, err2
			}
			err := pq2.WithSymbolState(state).LoadExgSymbols(exgName)
			conn2.Release()
			if err != nil {
				return nil, err
			}
			item = state.GetExSymbol2(exgName, market, symbol)
			if item != nil {
				return item, nil
			}
			pairNum = state.MarketCount(exgName, market)
		}
		err := errs.NewMsg(core.ErrInvalidSymbol, "%s not exist in %d cache for %s", symbol, pairNum, exgMarket)
		return nil, err
	}
	return item, nil
}

func AddHourSymbol(exs *ExSymbol) {
	loadDefaultSymbolState().AddHourSymbol(exs)
}

func Sub1mSymbol(pair string) {
	loadDefaultSymbolState().Sub1mSymbol(pair)
}

func ResetSubSymbol() {
	loadDefaultSymbolState().ResetSubSymbol()
}

func GetHourOnlySymbols() map[int32]*ExSymbol {
	return loadDefaultSymbolState().GetHourOnlySymbols()
}
