package marketstate

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/core"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// refreshEveryMS is how often RefreshLatestPriceAt asks the venue.
const refreshEveryMS = 3000

// PricePoint is one instrument price of a batch update (SetPricesAt).
type PricePoint struct {
	Ins   *orm.Instrument
	Price float64
}

// PriceState owns bar and order-book prices for one Runtime.
//
// Instrument prices are keyed by sid (orm.Instrument.ID): one symbol listed in two markets is two instruments
// with separate prices. Currency prices (the value of one unit of a currency, e.g. a wallet's base asset) live in
// a separate currency-keyed table. A currency price is filled directly (SetCcyPricesAt) or by aliasing: pricing
// an instrument whose quote is a fiat currency (and settles in it) also prices its base currency. The base and
// quote are the instrument's own fields; no symbol string is parsed.
type PriceState struct {
	barPrices  map[int32]core.Int64Flt
	bidPrices  map[int32]core.Int64Flt
	askPrices  map[int32]core.Int64Flt
	ccyBars    map[string]core.Int64Flt
	ccyBids    map[string]core.Int64Flt
	ccyAsks    map[string]core.Int64Flt
	lockPrices sync.RWMutex
	lockBars   sync.RWMutex
	loadMu     sync.Mutex
	lastLoadMS int64
	parity     atomic.Pointer[map[string]struct{}]
	bound      atomic.Pointer[decisionBound]
	// a venue rate limit on the ticker read: no further request before pausedUntilMS
	pausedUntilMS int64
	limitErr      *errs.Error
}

type decisionBound struct {
	maxAgeMS int64
	now      func() int64
}

// SetDecisionBound makes every read of this table ignore prices older than maxAgeMS by the clock now: a live
// runtime sets it once at construction. A back-test sets none (simulated bars are the only prices).
func (p *PriceState) SetDecisionBound(maxAgeMS int64, now func() int64) {
	if p == nil || maxAgeMS <= 0 || now == nil {
		return
	}
	p.bound.Store(&decisionBound{maxAgeMS: maxAgeMS, now: now})
}

// DecisionBoundMS is the bound set by SetDecisionBound, 0 when there is none.
func (p *PriceState) DecisionBoundMS() int64 {
	if p == nil {
		return 0
	}
	if b := p.bound.Load(); b != nil {
		return b.maxAgeMS
	}
	return 0
}

// capAge is expMS limited by the decision bound.
func (p *PriceState) capAge(expMS int64) int64 {
	if b := p.DecisionBoundMS(); b > 0 {
		return min(expMS, b)
	}
	return expMS
}

// current reports whether a price recorded at atMS may still be used by a reader that names no age.
func (p *PriceState) current(atMS int64) bool {
	b := p.bound.Load()
	return b == nil || b.now()-atMS <= b.maxAgeMS
}

// LastKnownAt is the newest price of an instrument whatever its age, with the time it was recorded: for display
// only. It returns (-1, 0) when there is none.
func (p *PriceState) LastKnownAt(sid int32) (float64, int64) {
	if p == nil {
		return -1, 0
	}
	p.lockPrices.RLock()
	bid, hasBid := p.bidPrices[sid]
	ask, hasAsk := p.askPrices[sid]
	p.lockPrices.RUnlock()
	price, atMS := -1.0, int64(0)
	switch {
	case hasBid && hasAsk:
		price, atMS = (bid.Val+ask.Val)/2, min(bid.Int, ask.Int)
	case hasBid:
		price, atMS = bid.Val, bid.Int
	case hasAsk:
		price, atMS = ask.Val, ask.Int
	}
	p.lockBars.RLock()
	bar, hasBar := p.barPrices[sid]
	p.lockBars.RUnlock()
	if hasBar && bar.Int > atMS {
		price, atMS = bar.Val, bar.Int
	}
	return price, atMS
}

// NewPriceState creates an empty price table.
func NewPriceState() *PriceState {
	return &PriceState{
		barPrices: make(map[int32]core.Int64Flt),
		bidPrices: make(map[int32]core.Int64Flt),
		askPrices: make(map[int32]core.Int64Flt),
		ccyBars:   make(map[string]core.Int64Flt),
		ccyBids:   make(map[string]core.Int64Flt),
		ccyAsks:   make(map[string]core.Int64Flt),
	}
}

// SetParityCurrencies declares the currencies worth exactly one unit of the account base currency: the base
// currency itself and any token configured as pegged to it (a stablecoin is not fiat; it is only par when the
// configuration says so). Nothing else is priced by assumption: another fiat currency needs a quote like any
// other. Pass nothing to clear.
func (p *PriceState) SetParityCurrencies(codes ...string) {
	if p == nil {
		return
	}
	set := make(map[string]struct{}, len(codes))
	for _, code := range codes {
		if code = strings.ToUpper(strings.TrimSpace(code)); code != "" {
			set[code] = struct{}{}
		}
	}
	p.parity.Store(&set)
}

// CopyParityFrom takes the parity currencies and the decision bound of another market state (a copy of a
// runtime's prices keeps the account's base currency and the runtime's freshness policy).
func (p *PriceState) CopyParityFrom(from *MarketState) {
	if p == nil || from == nil || from.Prices == nil {
		return
	}
	if set := from.Prices.parity.Load(); set != nil {
		p.parity.Store(set)
	}
	p.bound.Store(from.Prices.bound.Load())
}

// IsParityCurrency reports whether code is worth exactly one unit of the base currency (SetParityCurrencies).
func (p *PriceState) IsParityCurrency(code string) bool {
	if p == nil || code == "" || strings.Contains(code, "/") {
		return false
	}
	set := p.parity.Load()
	if set == nil {
		return false
	}
	_, ok := (*set)[code]
	return ok
}

// RefreshLatestPriceAt loads the tickers of exchange from the venue (at most every 3 seconds, and not before the
// Retry-After of a rate limit has passed) and checks that ins has a valid
// price. A ticker symbol is mapped to its instrument through the exchange's venue in the catalog.
func (p *PriceState) RefreshLatestPriceAt(nowMS int64, exchange banexg.Venue, symbols *catalog.Catalog, ins *orm.Instrument) *errs.Error {
	if p == nil || exchange == nil {
		return errs.NewMsg(core.ErrExgNotInit, "runtime prices and exchange are required")
	}
	if ins == nil {
		return errs.NewMsg(errs.CodeParamRequired, "instrument is required to refresh the latest price")
	}
	p.loadMu.Lock()
	defer p.loadMu.Unlock()
	paused := nowMS < p.pausedUntilMS
	if !paused && (p.lastLoadMS == 0 || nowMS-p.lastLoadMS >= refreshEveryMS) {
		// the prices are stamped with nowMS below, so a cached answer would pass as fresh
		tickers, err := exgvenue.FetchTickers(exchange, nil, refreshEveryMS*time.Millisecond, map[string]interface{}{banexg.ParamQuoteOnly: true})
		p.lastLoadMS = nowMS
		if err != nil {
			if pause := exgvenue.RateLimitPause(err); pause > 0 {
				p.pausedUntilMS, p.limitErr = nowMS+pause.Milliseconds(), err
			}
			return err
		}
		for _, ticker := range tickers {
			if ticker == nil {
				continue
			}
			item, resolveErr := symbols.ResolveExchange(exchange, ticker.Symbol)
			if resolveErr != nil {
				continue
			}
			p.SetPriceAt(StampMS(nowMS, ticker.TimeStamp), item, ticker.Ask, ticker.Bid)
		}
	}
	if p.GetPriceSafeExpAt(nowMS, ins.ID, "", PriceExpireMS) <= 0 {
		if paused {
			return p.limitErr
		}
		return errs.NewMsg(errs.CodeRunTime, "no valid price for %s", ins.Symbol)
	}
	return nil
}

// quoteIsParity reports whether the instrument is priced and settled in a parity currency (the account base
// currency or a configured peg), so that its price is also the price of its base currency.
func (p *PriceState) quoteIsParity(ins *orm.Instrument) bool {
	return ins != nil && ins.Base != "" && p.IsParityCurrency(ins.Quote) && (ins.Settle == "" || ins.Settle == ins.Quote)
}

func midPrice(nowMS int64, expMS int64, side string, bids, asks func() (core.Int64Flt, bool)) (float64, bool) {
	var sum float64
	var count int
	if side == banexg.OdSideBuy || side == "" {
		if item, ok := bids(); ok && math.Abs(float64(nowMS-item.Int)) <= float64(expMS) {
			sum += item.Val
			count++
		}
	}
	if side == banexg.OdSideSell || side == "" {
		if item, ok := asks(); ok && math.Abs(float64(nowMS-item.Int)) <= float64(expMS) {
			sum += item.Val
			count++
		}
	}
	if count > 0 {
		return sum / float64(count), true
	}
	return 0, false
}

// GetPriceSafeExpAt returns the price of one instrument: the order-book price (bid for buy, ask for sell, their
// mean for any side) when fresh, else the last bar price when fresh, else -1.
func (p *PriceState) GetPriceSafeExpAt(nowMS int64, sid int32, side string, expMS int64) float64 {
	if p == nil {
		return -1
	}
	expMS = p.capAge(expMS)
	p.lockPrices.RLock()
	val, ok := midPrice(nowMS, expMS, side,
		func() (core.Int64Flt, bool) { v, ok := p.bidPrices[sid]; return v, ok },
		func() (core.Int64Flt, bool) { v, ok := p.askPrices[sid]; return v, ok })
	p.lockPrices.RUnlock()
	if ok {
		return val
	}
	p.lockBars.RLock()
	item, ok := p.barPrices[sid]
	p.lockBars.RUnlock()
	if ok && math.Abs(float64(nowMS-item.Int)) <= float64(expMS) {
		return item.Val
	}
	return -1
}

// GetCcyPriceAt is GetPriceSafeExpAt for a currency code. A parity currency (SetParityCurrencies) is worth 1.
func (p *PriceState) GetCcyPriceAt(nowMS int64, code, side string, expMS int64) float64 {
	if p == nil {
		return -1
	}
	if p.IsParityCurrency(code) {
		return 1
	}
	expMS = p.capAge(expMS)
	p.lockPrices.RLock()
	val, ok := midPrice(nowMS, expMS, side,
		func() (core.Int64Flt, bool) { v, ok := p.ccyBids[code]; return v, ok },
		func() (core.Int64Flt, bool) { v, ok := p.ccyAsks[code]; return v, ok })
	p.lockPrices.RUnlock()
	if ok {
		return val
	}
	p.lockBars.RLock()
	item, ok := p.ccyBars[code]
	p.lockBars.RUnlock()
	if ok && math.Abs(float64(nowMS-item.Int)) <= float64(expMS) {
		return item.Val
	}
	return -1
}

// GetLastBarPriceAt returns the last bar price of one instrument, -1 when there is none or it is older than the
// decision bound.
func (p *PriceState) GetLastBarPriceAt(sid int32) float64 {
	if p == nil {
		return -1
	}
	p.lockBars.RLock()
	item, ok := p.barPrices[sid]
	p.lockBars.RUnlock()
	if ok && p.current(item.Int) {
		return item.Val
	}
	return -1
}

// GetCcyLastBarPrice returns the last bar price of a currency code (a parity currency is worth 1), -1 when unknown.
func (p *PriceState) GetCcyLastBarPrice(code string) float64 {
	if p == nil {
		return -1
	}
	if p.IsParityCurrency(code) {
		return 1
	}
	p.lockBars.RLock()
	item, ok := p.ccyBars[code]
	p.lockBars.RUnlock()
	if ok && p.current(item.Int) {
		return item.Val
	}
	return -1
}

// GetLastBarTimeAt is the time (ms) the last bar price of an instrument was registered; 0 when there is none.
func (p *PriceState) GetLastBarTimeAt(sid int32) int64 {
	if p == nil {
		return 0
	}
	p.lockBars.RLock()
	item, ok := p.barPrices[sid]
	p.lockBars.RUnlock()
	if ok {
		return item.Int
	}
	return 0
}

// SetBarPriceAt records the last bar price of an instrument.
func (p *PriceState) SetBarPriceAt(nowMS int64, ins *orm.Instrument, price float64) {
	if p == nil || ins == nil {
		return
	}
	item := core.Int64Flt{Int: nowMS, Val: price}
	p.lockBars.Lock()
	p.barPrices[ins.ID] = item
	if p.quoteIsParity(ins) {
		p.ccyBars[ins.Base] = item
	}
	p.lockBars.Unlock()
}

// SetPriceAt records the order-book prices of an instrument; a non-positive side is left untouched.
func (p *PriceState) SetPriceAt(nowMS int64, ins *orm.Instrument, ask, bid float64) {
	if p == nil || ins == nil {
		return
	}
	p.lockPrices.Lock()
	alias := p.quoteIsParity(ins)
	if ask > 0 {
		item := core.Int64Flt{Int: nowMS, Val: ask}
		p.askPrices[ins.ID] = item
		if alias {
			p.ccyAsks[ins.Base] = item
		}
	}
	if bid > 0 {
		item := core.Int64Flt{Int: nowMS, Val: bid}
		p.bidPrices[ins.ID] = item
		if alias {
			p.ccyBids[ins.Base] = item
		}
	}
	p.lockPrices.Unlock()
}

func sideFlags(side string) (updateAsk, updateBid bool) {
	updateAsk = side == banexg.OdSideSell || side == ""
	updateBid = side == banexg.OdSideBuy || side == ""
	if !updateBid && !updateAsk {
		panic(fmt.Sprintf("invalid side: %v, use `banexg.OdSideBuy/OdSideSell` or ''", side))
	}
	return
}

// SetPricesAt records one price per instrument for the given side ("" = both sides).
func (p *PriceState) SetPricesAt(nowMS int64, data []PricePoint, side string) {
	if p == nil {
		return
	}
	updateAsk, updateBid := sideFlags(side)
	p.lockPrices.Lock()
	for _, point := range data {
		if point.Ins == nil {
			continue
		}
		item := core.Int64Flt{Int: nowMS, Val: point.Price}
		alias := p.quoteIsParity(point.Ins)
		if updateAsk {
			p.askPrices[point.Ins.ID] = item
			if alias {
				p.ccyAsks[point.Ins.Base] = item
			}
		}
		if updateBid {
			p.bidPrices[point.Ins.ID] = item
			if alias {
				p.ccyBids[point.Ins.Base] = item
			}
		}
	}
	p.lockPrices.Unlock()
}

// SetCcyPricesAt records currency prices (code -> value of one unit) for the given side ("" = both sides).
func (p *PriceState) SetCcyPricesAt(nowMS int64, data map[string]float64, side string) {
	if p == nil {
		return
	}
	updateAsk, updateBid := sideFlags(side)
	p.lockPrices.Lock()
	for code, price := range data {
		item := core.Int64Flt{Int: nowMS, Val: price}
		if updateAsk {
			p.ccyAsks[code] = item
		}
		if updateBid {
			p.ccyBids[code] = item
		}
	}
	p.lockPrices.Unlock()
}

func (p *PriceState) IsPriceEmpty() bool {
	if p == nil {
		return true
	}
	p.lockPrices.RLock()
	p.lockBars.RLock()
	empty := len(p.bidPrices) == 0 && len(p.barPrices) == 0
	p.lockBars.RUnlock()
	p.lockPrices.RUnlock()
	return empty
}

func (p *PriceState) Reset() {
	if p == nil {
		return
	}
	p.loadMu.Lock()
	defer p.loadMu.Unlock()
	p.lastLoadMS = 0
	p.lockPrices.Lock()
	p.bidPrices = make(map[int32]core.Int64Flt)
	p.askPrices = make(map[int32]core.Int64Flt)
	p.ccyBids = make(map[string]core.Int64Flt)
	p.ccyAsks = make(map[string]core.Int64Flt)
	p.lockPrices.Unlock()
	p.lockBars.Lock()
	p.barPrices = make(map[int32]core.Int64Flt)
	p.ccyBars = make(map[string]core.Int64Flt)
	p.lockBars.Unlock()
}

// LastKnownCcyAt is the time of the newest price of a currency code, 0 when there is none.
func (p *PriceState) LastKnownCcyAt(code string) int64 {
	if p == nil {
		return 0
	}
	p.lockPrices.RLock()
	atMS := max(p.ccyBids[code].Int, p.ccyAsks[code].Int)
	p.lockPrices.RUnlock()
	p.lockBars.RLock()
	defer p.lockBars.RUnlock()
	return max(atMS, p.ccyBars[code].Int)
}
