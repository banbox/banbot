package trader

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/strat/engine"

	exacct "github.com/banbox/banbot/execution/account"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	orderspkg "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"go.uber.org/zap/zaptest/observer"
)

// fvMode is what the fake venue does with the next CreateOrder.
type fvMode int

const (
	fvFill             fvMode = iota // acknowledge and fill at the venue price
	fvRest                           // acknowledge, leave it open until FillResting
	fvUnknownLanded                  // the order reaches the venue and fills, the answer is lost (CodeExecutionUnknown)
	fvUnknownLost                    // the request is lost before the venue: CodeExecutionUnknown, nothing created
	fvRefuse                         // the venue refuses the order (CodeOrderRejected)
	fvThrottle                       // the venue answers with a rate limit (nothing created)
	fvRefuseReduceOnly               // the venue refuses a reduction that has no position to reduce (CodeReduceOnlyRejected)
)

// fvCreate is one CreateOrder call the venue received.
type fvCreate struct {
	Client string
	Symbol string
	Side   string
	Amount float64
	Offset string
	// PosSide is the position side (banexg.PosSideLong/Short) the order carried, "" when none
	PosSide    string
	ReduceOnly bool
	Mode       fvMode
}

// fvVenue is a broker session. It keeps its own books (cash, net positions, orders) like a real venue does: they
// outlive the bot, so a restarted bot reconciles against them.
type fvVenue struct {
	banexg.Venue
	id       string
	currency string

	mu       sync.Mutex
	cash     float64
	pos      map[string]float64
	prices   map[string]float64
	orders   map[string]*banexg.Order // by exchange id
	byClient map[string]*banexg.Order
	creates  []fvCreate
	cashSet  map[string]bool
	hedged   map[string]bool // two-sided instruments: long and short are kept apart
	// acctMode is the position mode of the margined account (banexg.PosModeHedge / PosModeOneWay, "" = not
	// simulated): see checkAccountModeLocked. In hedge mode the long and short maps hold the two sides.
	acctMode     string
	balanceReads atomic.Int64 // calls of FetchBalance: every reconciliation makes one
	// denyModeSwitch makes SetPositionMode answer as a key without the permission.
	denyModeSwitch bool
	// onCancel runs after the venue answered a cancel, outside the venue lock.
	onCancel func()
	posSides map[string]string  // position side of each order, by exchange id
	long     map[string]float64 // two-sided books
	short    map[string]float64
	// opened today per two-sided symbol and side, rolled to yesterday when the trading day changes
	today    map[string]map[string]float64
	todayDay map[string]int64
	queries  []string // client ids looked up with FetchOrder
	refusals []string // why a two-sided order was refused
	mode     func(c fvCreate) fvMode
	nowMS    func() int64
	offsets  map[string]string // offset of each order, by exchange id
	changed  map[string]int64  // time of the last fill per symbol
	quiet    bool              // no private trade reports
	trades   chan *banexg.MyTrade
	// reportsOwed counts private reports scheduled by fills and not yet handed to an account's report worker;
	// reportsDelivered counts the hints the workers received (fvAdapter.Reports).
	reportsOwed      int
	reportsDelivered atomic.Int64
	seq              int
	ext              map[string]*fvExt // listed options and bonds (live_fake_venue_optbond_harness_test.go)
}

func newFVVenue(id, currency string, cash float64, now func() int64) *fvVenue {
	return &fvVenue{id: id, currency: currency, cash: cash, pos: map[string]float64{}, prices: map[string]float64{},
		orders: map[string]*banexg.Order{}, byClient: map[string]*banexg.Order{}, nowMS: now,
		trades: make(chan *banexg.MyTrade, 256), offsets: map[string]string{}, posSides: map[string]string{}, hedged: map[string]bool{}, long: map[string]float64{}, short: map[string]float64{},
		today: map[string]map[string]float64{}, todayDay: map[string]int64{}}
}

func (v *fvVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: v.id, MarketType: banexg.MarketLinear}
}

func (v *fvVenue) Close() *errs.Error { return nil }

func (v *fvVenue) HasApi(api, _ string) bool {
	switch api {
	case banexg.ApiCreateOrder, banexg.ApiCancelOrder, banexg.ApiFetchOrder, banexg.ApiFetchOpenOrders,
		banexg.ApiFetchBalance, banexg.ApiFetchPositions, banexg.ApiFetchOrderBook, banexg.ApiWatchMyTrades:
		return true
	}
	return false
}

func (v *fvVenue) setPrice(symbol string, price float64) {
	v.mu.Lock()
	v.prices[symbol] = price
	v.mu.Unlock()
}

func (v *fvVenue) price(symbol string) float64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.prices[symbol]
}

// setMode installs the behaviour of the next creates; nil = always fill.
func (v *fvVenue) setMode(f func(c fvCreate) fvMode) {
	v.mu.Lock()
	v.mode = f
	v.mu.Unlock()
}

// onceMode applies mode to the first create and fills the rest.
func (v *fvVenue) onceMode(mode fvMode) {
	var used bool
	v.setMode(func(fvCreate) fvMode {
		if used {
			return fvFill
		}
		used = true
		return mode
	})
}

func (v *fvVenue) CreateOrder(symbol, kind, side string, amount, price float64, params map[string]any) (*banexg.Order, *errs.Error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	client, _ := params[banexg.ParamClientOrderId].(string)
	offset, _ := params[banexg.ParamOffset].(string)
	posSide, _ := params[banexg.ParamPositionSide].(string)
	reduceOnly, _ := params[banexg.ParamReduceOnly].(bool)
	call := fvCreate{Client: client, Symbol: symbol, Side: side, Amount: amount, Offset: offset, PosSide: posSide, ReduceOnly: reduceOnly, Mode: fvFill}
	if v.mode != nil {
		call.Mode = v.mode(call)
	}
	v.creates = append(v.creates, call)
	if v.hedged[symbol] {
		// a two-sided venue names the position of every order and refuses a wrong open/close flag
		if msg := v.checkHedgedLocked(symbol, side, amount, offset, posSide); msg != "" {
			v.refusals = append(v.refusals, fmt.Sprintf("%s [now=%d day=%d todayDay=%d today=%v long=%v]", msg, v.nowMS(), fvTradingDay(v.nowMS()), v.todayDay[symbol], v.today[symbol], v.long[symbol]))
			return nil, errs.NewMsg(errs.CodeOrderRejected, "%s", msg)
		}
	}
	if v.acctMode != "" && !v.hedged[symbol] && !v.cashSet[symbol] {
		if code, msg := v.checkAccountModeLocked(symbol, side, amount, posSide, reduceOnly); msg != "" {
			v.refusals = append(v.refusals, msg)
			return nil, errs.NewMsg(code, "%s", msg)
		}
	}
	switch call.Mode {
	case fvRefuse:
		return nil, errs.NewMsg(errs.CodeOrderRejected, "venue refused the order")
	case fvRefuseReduceOnly:
		return nil, errs.NewMsg(errs.CodeReduceOnlyRejected, "no position to reduce")
	case fvThrottle:
		return nil, errs.NewMsg(errs.CodeRateLimit, "too many requests")
	case fvUnknownLost:
		return nil, errs.NewMsg(errs.CodeExecutionUnknown, "connection reset before the venue answered")
	}
	v.seq++
	od := &banexg.Order{ID: fmt.Sprintf("%s-%d", v.id, v.seq), ClientOrderID: client, Symbol: symbol, Type: kind, Side: side,
		Amount: amount, Status: banexg.OdStatusOpen, Timestamp: v.nowMS(), LastUpdateTimestamp: v.nowMS()}
	v.orders[od.ID], v.byClient[client] = od, od
	v.posSides[od.ID] = posSide
	if call.Mode == fvRest {
		return od, nil
	}
	v.offsets[od.ID] = offset
	v.fillLocked(od)
	if call.Mode == fvUnknownLanded {
		return nil, errs.NewMsg(errs.CodeExecutionUnknown, "timeout after the request was written")
	}
	return od, nil
}

// fillLocked executes an order at the venue price: positions follow, cash of a margined instrument stays (cash
// settlement is only the fee, zero here), the order becomes filled with its cumulative cost.
func (v *fvVenue) fillLocked(od *banexg.Order) {
	price := v.prices[od.Symbol]
	delta := od.Amount
	if od.Side == banexg.OdSideSell {
		delta = -delta
	}
	if v.hedged[od.Symbol] {
		v.rollLocked(od.Symbol)
		sym := od.Symbol
		books, today, reduced, reducedToday := v.long, "long", v.short, "short"
		if delta < 0 {
			books, today, reduced, reducedToday = v.short, "short", v.long, "long"
		}
		if v.today[sym] == nil {
			v.today[sym] = map[string]float64{}
		}
		switch v.offsets[od.ID] {
		case "open":
			books[sym] += od.Amount
			v.today[sym][today] += od.Amount
		case "close_today":
			reduced[sym] -= od.Amount
			v.today[sym][reducedToday] -= od.Amount
		case "close_yesterday":
			reduced[sym] -= od.Amount
		default: // close: yesterday's quantity first
			yesterday := reduced[sym] - v.today[sym][reducedToday]
			if fromToday := od.Amount - min(od.Amount, yesterday); fromToday > 0 {
				v.today[sym][reducedToday] -= fromToday
			}
			reduced[sym] -= od.Amount
		}
	}
	if v.acctMode == banexg.PosModeHedge && !v.hedged[od.Symbol] && !v.cashSet[od.Symbol] {
		sym := od.Symbol
		switch {
		case v.posSides[od.ID] == banexg.PosSideLong && delta > 0:
			v.long[sym] += od.Amount
		case v.posSides[od.ID] == banexg.PosSideLong:
			v.long[sym] -= od.Amount
		case delta > 0:
			v.short[sym] -= od.Amount
		default:
			v.short[sym] += od.Amount
		}
	}
	v.pos[od.Symbol] += delta
	if v.changed == nil {
		v.changed = map[string]int64{}
	}
	v.changed[od.Symbol] = v.nowMS()
	fee := 0.0
	if x := v.ext[od.Symbol]; x != nil {
		fee = v.extFillLocked(x, od, delta, price)
	} else if v.cashSet[od.Symbol] {
		v.cash -= delta * price
	}
	od.Filled, od.Cost, od.Average, od.Status = od.Amount, od.Amount*price, price, banexg.OdStatusFilled
	od.Fee = &banexg.Fee{Currency: v.currency, Cost: fee}
	od.LastUpdateTimestamp = v.nowMS()
	if !v.quiet {
		// a private stream report follows the order's answer, as it does on a real venue
		report := &banexg.MyTrade{Trade: banexg.Trade{Symbol: od.Symbol, Order: od.ID, Side: od.Side, Amount: od.Amount, Price: price, Timestamp: v.nowMS()}, ClientID: od.ClientOrderID, Filled: od.Filled}
		v.reportsOwed++
		// the report follows the order's answer: it is sent once the answering call has left the venue lock
		go func() {
			v.mu.Lock()
			defer v.mu.Unlock()
			select {
			case v.trades <- report:
			default:
				v.reportsOwed--
			}
		}()
	}
}

// reportsSettled reports whether every private report the venue scheduled reached a report worker.
func (v *fvVenue) reportsSettled() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return int64(v.reportsOwed) == v.reportsDelivered.Load()
}

// fvAdapter hands the venue's reports to the worker through an unbuffered channel and counts them, so a test can
// tell when no private hint is left in flight (a hint queued at shutdown is an unsettled recovery by design).
type fvAdapter struct {
	*testkit.BanexgAdapter
	venue *fvVenue
}

func (a *fvAdapter) Reports(ctx context.Context) (<-chan exacct.BanexgStreamReport, error) {
	in, err := a.BanexgAdapter.Reports(ctx)
	if err != nil {
		return nil, err
	}
	out := make(chan exacct.BanexgStreamReport)
	go func() {
		defer close(out)
		for report := range in {
			select {
			case out <- report:
				a.venue.reportsDelivered.Add(1)
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

func (v *fvVenue) WatchMyTrades(map[string]any) (chan *banexg.MyTrade, *errs.Error) {
	return v.trades, nil
}

// rollLocked moves a two-sided symbol's today quantities to yesterday once the trading day has changed.
func (v *fvVenue) rollLocked(symbol string) {
	day := fvTradingDay(v.nowMS())
	if v.todayDay[symbol] != day {
		v.todayDay[symbol] = day
		v.today[symbol] = map[string]float64{}
	}
}

// checkHedgedLocked is the order check of a two-sided venue: the offset is one of open / close / close_today /
// close_yesterday, the position side agrees with it and the side, and a close never exceeds what the flag allows.
func (v *fvVenue) checkHedgedLocked(symbol, side string, amount float64, offset, posSide string) string {
	v.rollLocked(symbol)
	reducedSide, wantSide := "short", "long"
	if side == banexg.OdSideSell {
		reducedSide, wantSide = "long", "short"
	}
	switch offset {
	case "open":
	case "close", "close_today", "close_yesterday":
		reducedSide, wantSide = wantSide, reducedSide
	default:
		return fmt.Sprintf("two-sided position: order needs an offset, got %q", offset)
	}
	if posSide != wantSide {
		return fmt.Sprintf("position side %q does not match %s %s (want %s)", posSide, offset, side, wantSide)
	}
	if offset == "open" {
		return ""
	}
	// wantSide is now the side the order reduces
	total, today := v.long[symbol], v.today[symbol]["long"]
	if wantSide == "short" {
		total, today = v.short[symbol], v.today[symbol]["short"]
	}
	limit := total
	switch offset {
	case "close_today":
		limit = today
	case "close_yesterday":
		limit = total - today
	}
	if amount > limit+1e-9 {
		return fmt.Sprintf("%s %v exceeds the %s position available (%v)", offset, amount, wantSide, limit)
	}
	return ""
}

// setAccountMode puts the margined (non cash-settled, not offset-flagged) instruments of the account into a
// position mode with the rules Binance documents: in one-way mode a position side is refused and reduce-only needs
// a position to reduce; in hedge mode every order names its position side, reduce-only is not accepted and a
// close cannot exceed the side it closes. "" switches the simulation off.
func (v *fvVenue) setAccountMode(mode string) {
	v.mu.Lock()
	v.acctMode = mode
	v.mu.Unlock()
}

// seedSides puts a position on both sides of a margined symbol without an order (an external position), in
// hedge mode; in one-way mode they net.
func (v *fvVenue) seedSides(symbol string, long, short float64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.acctMode == banexg.PosModeHedge {
		v.long[symbol], v.short[symbol] = long, short
	}
	v.pos[symbol] = long - short
}

// FetchPositionMode reports the simulated account mode (banexg.PositionModeFetcher).
func (v *fvVenue) FetchPositionMode(map[string]any) (string, *errs.Error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.acctMode == "" {
		return "", errs.NewMsg(errs.CodeNotSupport, "position mode is not simulated")
	}
	return v.acctMode, nil
}

// SetPositionMode switches the simulated account mode with the venue's rules (banexg.PositionModeSetter): refused
// while a position is open (errs.CodePositionModeConflict) or when the key has no permission (denyModeSwitch).
func (v *fvVenue) SetPositionMode(mode string, _ map[string]any) *errs.Error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.denyModeSwitch {
		return errs.NewMsg(errs.CodeForbidden, "the API key may not change the position mode")
	}
	for _, amount := range v.pos {
		if amount != 0 {
			return errs.NewMsg(errs.CodePositionModeConflict, "position mode cannot change while a position is open")
		}
	}
	for _, od := range v.orders {
		if od.Status == banexg.OdStatusOpen || od.Status == banexg.OdStatusPartFilled {
			return errs.NewMsg(errs.CodePositionModeConflict, "position mode cannot change while an order is open")
		}
	}
	v.acctMode = mode
	return nil
}

func (v *fvVenue) checkAccountModeLocked(symbol, side string, amount float64, posSide string, reduceOnly bool) (int, string) {
	buy := side == banexg.OdSideBuy
	if v.acctMode == banexg.PosModeOneWay {
		if posSide == banexg.PosSideLong || posSide == banexg.PosSideShort {
			return errs.CodePositionModeConflict, "position side " + posSide + " on a one-way account"
		}
		net := v.pos[symbol]
		if reduceOnly && (buy && net >= 0 || !buy && net <= 0 || amount > math.Abs(net)+1e-9) {
			return errs.CodeReduceOnlyRejected, "reduce-only order has nothing to reduce"
		}
		return 0, ""
	}
	if posSide != banexg.PosSideLong && posSide != banexg.PosSideShort {
		return errs.CodePositionModeConflict, "an order on a hedge account needs its position side"
	}
	if reduceOnly {
		return errs.CodeParamInvalid, "reduceOnly is not accepted on a hedge account"
	}
	if closing := posSide == banexg.PosSideLong && !buy || posSide == banexg.PosSideShort && buy; closing {
		held := v.long[symbol]
		if posSide == banexg.PosSideShort {
			held = v.short[symbol]
		}
		if amount > held+1e-9 {
			return errs.CodeReduceOnlyRejected, fmt.Sprintf("close %v exceeds the %s position (%v)", amount, posSide, held)
		}
	}
	return 0, ""
}

// markHedged declares a two-sided instrument (long and short held apart, orders carry an offset).
func (v *fvVenue) markHedged(symbol string) {
	v.mu.Lock()
	v.hedged[symbol] = true
	v.mu.Unlock()
}

// markCashSettled declares a symbol whose fills move cash (a share), as opposed to a margined contract.
func (v *fvVenue) markCashSettled(symbol string) {
	v.mu.Lock()
	if v.cashSet == nil {
		v.cashSet = map[string]bool{}
	}
	v.cashSet[symbol] = true
	v.mu.Unlock()
}

// FillResting fills an order the venue acknowledged and held open.
func (v *fvVenue) FillResting(client string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	od := v.byClient[client]
	if od == nil || od.Status != banexg.OdStatusOpen {
		return false
	}
	v.fillLocked(od)
	return true
}

func (v *fvVenue) FetchOrder(symbol, id string, params map[string]any) (*banexg.Order, *errs.Error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	client, _ := params[banexg.ParamClientOrderId].(string)
	if client != "" {
		v.queries = append(v.queries, client)
	}
	od := v.orders[id]
	if od == nil && client != "" {
		od = v.byClient[client]
	}
	if od == nil {
		return nil, errs.NewMsg(errs.CodeOrderNotFound, "no such order")
	}
	cp := *od
	return &cp, nil
}

func (v *fvVenue) CancelOrder(id, symbol string, _ map[string]any) (*banexg.Order, *errs.Error) {
	v.mu.Lock()
	hook := v.onCancel
	defer func() {
		v.mu.Unlock()
		if hook != nil {
			hook()
		}
	}()
	od := v.orders[id]
	if od == nil {
		return nil, errs.NewMsg(errs.CodeOrderNotFound, "no such order")
	}
	if od.Status == banexg.OdStatusOpen || od.Status == banexg.OdStatusPartFilled {
		od.Status = banexg.OdStatusCanceled
	}
	cp := *od
	return &cp, nil
}

func (v *fvVenue) FetchBalance(map[string]any) (*banexg.Balances, *errs.Error) {
	v.balanceReads.Add(1)
	v.mu.Lock()
	defer v.mu.Unlock()
	bal := &banexg.Balances{Total: map[string]float64{v.currency: v.cash}}
	v.extBalanceLocked(bal)
	return bal, nil
}

func (v *fvVenue) FetchAccountPositions(symbols []string, params map[string]any) ([]*banexg.Position, *errs.Error) {
	return v.FetchPositions(symbols, params)
}

func (v *fvVenue) FetchPositions([]string, map[string]any) ([]*banexg.Position, *errs.Error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var rows []*banexg.Position
	for symbol, amount := range v.long {
		if amount > 0 {
			rows = append(rows, &banexg.Position{Symbol: symbol, Contracts: amount, Today: v.todayOf(symbol, amount), Side: banexg.PosSideLong, Hedged: true})
		}
	}
	for symbol, amount := range v.short {
		if amount > 0 {
			rows = append(rows, &banexg.Position{Symbol: symbol, Contracts: amount, Today: v.todayOf(symbol, amount), Side: banexg.PosSideShort, Hedged: true})
		}
	}
	for symbol, amount := range v.pos {
		if amount == 0 || v.hedged[symbol] || v.acctMode == banexg.PosModeHedge && !v.cashSet[symbol] && v.ext[symbol] == nil {
			continue
		}
		side := banexg.PosSideLong
		if amount < 0 {
			side, amount = banexg.PosSideShort, -amount
		}
		rows = append(rows, &banexg.Position{Symbol: symbol, Contracts: amount, Today: v.todayOf(symbol, amount), Side: side})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Symbol < rows[j].Symbol })
	return rows, nil
}

// FetchOrders completes the OrderFetcher interface; the broker's history is not queried by the bot.
func (v *fvVenue) FetchOrders(symbol string, since int64, _ int, _ map[string]any) ([]*banexg.Order, *errs.Error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var rows []*banexg.Order
	for _, od := range v.orders {
		if od.Symbol == symbol && od.Timestamp >= since {
			cp := *od
			rows = append(rows, &cp)
		}
	}
	return rows, nil
}

func (v *fvVenue) FetchOpenOrders(string, int64, int, map[string]any) ([]*banexg.Order, *errs.Error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var rows []*banexg.Order
	for _, od := range v.orders {
		if od.Status == banexg.OdStatusOpen || od.Status == banexg.OdStatusPartFilled {
			cp := *od
			rows = append(rows, &cp)
		}
	}
	return rows, nil
}

func (v *fvVenue) FetchTickers(_ []string, _ map[string]any) ([]*banexg.Ticker, *errs.Error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var out []*banexg.Ticker
	for sym, p := range v.prices {
		out = append(out, &banexg.Ticker{Symbol: sym, Bid: p, Ask: p, Last: p, TimeStamp: time.Now().UnixMilli()})
	}
	return out, nil
}

func (v *fvVenue) FetchOrderBook(symbol string, _ int, _ map[string]any) (*banexg.OrderBook, *errs.Error) {
	p := v.price(symbol)
	return &banexg.OrderBook{Symbol: symbol, TimeStamp: time.Now().UnixMilli(), Bids: &banexg.OdBookSide{Price: []float64{p}}, Asks: &banexg.OdBookSide{Price: []float64{p}}}, nil
}

// split restates the venue's own position at an ex-date (a real broker does it on its side too).
func (v *fvVenue) split(symbol string, ratio float64) {
	v.mu.Lock()
	v.pos[symbol] *= ratio
	v.prices[symbol] /= ratio
	v.mu.Unlock()
}

func (v *fvVenue) position(symbol string) float64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.pos[symbol]
}

func (v *fvVenue) createLog() []fvCreate {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]fvCreate(nil), v.creates...)
}

func (v *fvVenue) createsOf(symbol string) []fvCreate {
	var out []fvCreate
	for _, c := range v.createLog() {
		if symbol == "" || c.Symbol == symbol {
			out = append(out, c)
		}
	}
	return out
}

func (v *fvVenue) queryLog() []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]string(nil), v.queries...)
}

// fvTransport is the verified SDK binding a real session proves; the fake venue vouches for what it implements.
type fvTransport struct {
	key        ledger.AccountKey
	absentIsAs bool // a missing order is an authoritative absence
	// twoSided is what the venue session proves about its position mode: hedge mode / two-sided positions
	twoSided bool
}

func (p *fvTransport) Verify(context.Context, banexg.Venue, ledger.AccountKey) (testkit.BanexgExecutionProof, error) {
	return testkit.BanexgExecutionProof{Account: p.key, EvidenceID: "fake-venue-verified", ContextBound: true, StableClientID: true,
		QueryClientID: true, AuthoritativeNotFound: p.absentIsAs, CompleteCumulativeReports: true, CompleteAccountSnapshot: true,
		SettledCash: true, NetLinearPositions: true, TwoSidedPositions: p.twoSided}, nil
}

func (*fvTransport) Invoke(ctx context.Context, call func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return call()
}

func fvAbsent(err error) bool {
	var sdk *errs.Error
	return errors.As(err, &sdk) && sdk.Code == errs.CodeOrderNotFound
}

const (
	fvStrat    = "fv:live"
	fvTF       = "1h"
	fvTz       = "Asia/Shanghai"
	fvAccCrypt = "acc-crypto"
	fvAccFut   = "acc-cnfut"
	fvAccStock = "acc-cnstock"
)

// fvAccountSpec describes one execution account of the world.
type fvAccountSpec struct {
	Name     string
	Venue    string // broker venue id
	Currency string
	Cash     float64
	Symbols  []string // instruments the account declares (catalog symbols)
	Absence  bool     // the broker answers authoritatively that an order does not exist
	// PositionMode simulates the margined account's position mode (banexg.PosModeOneWay / PosModeHedge) with the
	// rules of Binance; hedge also builds the crypto perp as a two-sided instrument, as the account's
	// position_mode policy does. "" = the legacy fake (no position-mode rules).
	PositionMode string
}

// fvWorld is what survives a restart: the venues (their books), the store directories and the journals.
type fvWorld struct {
	t      *testing.T
	dir    string
	prices map[string]float64
	clock  func() int64
	last   int64
	// manualRecovery stops the stand-in of the private report worker: the test then drives recovery itself.
	manualRecovery bool
	// frozenStart starts an account whose ledger differs from the venue frozen, as entry's Hub startup does.
	frozenStart bool
	// policy is the robot's execution.order_mode/protection_mode.
	policy ledger.OrderPolicy
	// corp is the corp_action store of the world: what a restarted runtime catches up from.
	corp    []*orm.CorpAction
	clockMu sync.Mutex
	venues  map[string]*fvVenue
	specs   []fvAccountSpec
	funded  map[string]bool
	loc     *time.Location
	// wrapPort, when set, wraps the Hub port each account's robot talks to (fault injection)
	wrapPort func(exacct.HubPort) exacct.HubPort
	// guard is the submit policy of every account (zero = defaults)
	guard exacct.SubmitGuardConfig
	// us switches the world to the US equity profile (underlying, options, bond): see fvUSProfile
	us *fvUSProfile
	// env is the run environment of the world: core.RunEnvProd (default) or core.RunEnvTest, the venue's test
	// environment (the account identity, the runtime state and the Hub account carry it).
	env string
}

// runEnv is the environment name of the world.
func (w *fvWorld) runEnv() string {
	if w.env == "" {
		return core.RunEnvProd
	}
	return w.env
}

// nowMS is the simulated engine clock (the Trader sets it to the end of each bar). The world lives in 2030, ahead
// of the wall clock: the embedded Hub judges the age of a signal against the wall clock (a stale entry is refused),
// and a signal dated in the future is never stale, while a replayed past one is.
func (w *fvWorld) nowMS() int64 {
	w.clockMu.Lock()
	defer w.clockMu.Unlock()
	if w.clock != nil {
		w.last = max(w.last, w.clock())
	}
	return w.last
}

// setPrice sets the price of a symbol at every venue (data and broker).
func (w *fvWorld) setPrice(symbol string, price float64) {
	w.clockMu.Lock()
	w.prices[symbol] = price
	w.clockMu.Unlock()
	for _, v := range w.venues {
		v.setPrice(symbol, price)
	}
}

func (w *fvWorld) tickers(symbols []string) []*banexg.Ticker {
	w.clockMu.Lock()
	defer w.clockMu.Unlock()
	var out []*banexg.Ticker
	for sym, p := range w.prices {
		out = append(out, &banexg.Ticker{Symbol: sym, Bid: p, Ask: p, Last: p, TimeStamp: time.Now().UnixMilli()})
	}
	return out
}

// fvDataVenue is a market-data venue: it names itself, lists the markets and serves tickers.
type fvDataVenue struct {
	banexg.Venue
	w *fvWorld
}

func (d *fvDataVenue) FetchTickers(symbols []string, _ map[string]any) ([]*banexg.Ticker, *errs.Error) {
	return d.w.tickers(symbols), nil
}

func (w *fvWorld) ms(at string) int64 {
	w.t.Helper()
	ts, err := time.ParseInLocation("2006-01-02 15:04", at, w.loc)
	if err != nil {
		w.t.Fatal(err)
	}
	return ts.UnixMilli()
}

func newFVWorld(t *testing.T, specs []fvAccountSpec) *fvWorld {
	t.Helper()
	loc, err := time.LoadLocation(fvTz)
	if err != nil {
		t.Fatal(err)
	}
	w := &fvWorld{t: t, dir: t.TempDir(), venues: map[string]*fvVenue{}, specs: specs, funded: map[string]bool{}, loc: loc, prices: map[string]float64{}}
	for _, s := range specs {
		w.venues[s.Venue] = newFVVenue(s.Venue, s.Currency, s.Cash, w.nowMS)
	}
	return w
}

// fvAccountRT is one account of a started runtime.
type fvAccountRT struct {
	spec     fvAccountSpec
	key      ledger.AccountKey
	registry *exacct.AccountRegistry
	service  *exacct.SharedAccount
	borrow   *exacct.SharedAccountBorrow
	hub      *testkit.EmbeddedHub
	bridge   *biz.HubOrderBridgeConfig
	port     *fvHeldPort // bridge.Client
	mgr      *orderspkg.TSOrderMgr
	units    []testkit.BanexgInstrument
	deps     *biz.RuntimeDeps
	jobs     []*strat.StratJob
}

// fvRuntime is one process lifetime of the world.
type fvRuntime struct {
	w        *fvWorld
	env      *scnEnv
	symbols  *ormCatalog.Catalog
	markets  *exgmarket.Markets
	accounts map[string]*fvAccountRT
	byIns    map[string]*orm.Instrument
	stopped  bool
	logs     *observer.ObservedLogs
}

var (
	fvRegister sync.Once
	fvEnv      *scnEnv
)

func fvRegisterStrategy() {
	fvRegister.Do(func() {
		strat.RegisterStrategy(fvStrat, func(_ *config.RunPolicyConfig) *strat.TradeStrat {
			return &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:    1,
					EachMaxLong:  10,
					EachMaxShort: 10,
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						if cur := fvEnv; cur != nil && cur.script != nil {
							cur.script(s)
						}
					},
					OnEvent: func(_ *strat.StratJob, evt *strat.Event) {
						if cur := fvEnv; cur != nil {
							fvEnvMu.Lock()
							cur.events = append(cur.events, *evt)
							fvEnvMu.Unlock()
						}
					},
					OnOrderChange: func(_ *strat.StratJob, od *ormo.InOutOrder, chgType int) {
						if cur := fvEnv; cur != nil {
							fvEnvMu.Lock()
							cur.changes = append(cur.changes, scnChange{od: od, kind: chgType})
							fvEnvMu.Unlock()
						}
					},
				},
			}
		})
	})
}

// fvEnvMu guards the recorded events/changes: the order callbacks run on the senders' goroutines too.
var fvEnvMu sync.Mutex

// fvMarketsOf builds the world's markets: crypto trades on its own venue (data and broker are one session);
// cnfut and cnstock read their data from fv-cndata and trade on separate brokers.
func fvVenueIDs() (crypto, fut, stock, data string) {
	return "fv-crypto", "fv-cnfut", "fv-cnstock", "fv-cndata"
}

func fvTemplates(t *testing.T) (shfe, xshg *calendar.Calendar) {
	mk := func(sessions ...calendar.Template) *calendar.Calendar {
		cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: fvTz, From: 20300101, To: 20301231, Sessions: sessions}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return cal
	}
	shfe = mk(calendar.Template{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
		calendar.Template{Kind: calendar.KindRegular, Start: 9 * 60, End: 10*60 + 15},
		calendar.Template{Kind: calendar.KindRegular, Start: 10*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60})
	xshg = mk(calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60})
	return
}

// fvInstruments are the catalog instruments of the world, in a fixed order (sids are stable across restarts):
// BTC perp on crypto, the ag continuous series with two real contracts on cnfut, one A-share on cnstock.
func fvInstruments(t *testing.T) []*orm.Instrument {
	crypto, _, _, dataVenue := fvVenueIDs()
	exp := func(day string) int64 {
		loc, _ := time.LoadLocation(fvTz)
		ts, err := time.ParseInLocation("2006-01-02 15:04", day+" 15:00", loc)
		if err != nil {
			t.Fatal(err)
		}
		return ts.UnixMilli()
	}
	ag := func(sym string, combined bool, expiry int64) *orm.Instrument {
		return &orm.Instrument{Symbol: sym, Scope: dataVenue, Asset: banexg.AssetFuture, Kind: orm.KindFuture, Product: "ag", Base: "ag", Quote: "CNY",
			Settle: "CNY", Multiplier: 10, Tick: 1, Lot: 1, MinQty: 1, MarginRate: 0.1, CalendarID: "SHFE", TZ: fvTz,
			Combined: combined, Expiry: expiry, Rules: orm.InsRules{QtyStep: 1, Cover: "close_today"}}
	}
	return []*orm.Instrument{
		{Symbol: "BTC/USDT:USDT", Scope: crypto, Kind: orm.KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT", Multiplier: 1, Tick: 1, Lot: 0.1, MinQty: 0.1, Rules: orm.InsRules{QtyStep: 0.1}},
		ag("ag888", true, 0), ag("ag2404", false, exp("2030-04-15")), ag("ag2405", false, exp("2030-05-15")),
		{Symbol: "600000", Scope: dataVenue, Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "600000", Quote: "CNY", Settle: "CNY",
			Multiplier: 1, Tick: 0.01, Lot: 100, CalendarID: "XSHG", TZ: fvTz, Rules: orm.InsRules{QtyStep: 1}},
	}
}

// fvBTCHedged is the crypto perp of an account in hedge mode: the crypto rule profile with the two-sided position
// patch the account's position_mode layer adds (entry.positionModeLayer).
func fvBTCHedged(t *testing.T, symbol string) ledger.Instrument {
	t.Helper()
	resolver, err := ormCatalog.EmbeddedRuleResolver()
	if err != nil {
		t.Fatal(err)
	}
	patch, err := profile.ParsePatch([]byte("position: {mode: hedge}"))
	if err != nil {
		t.Fatal(err)
	}
	rs, err := resolver.Resolve("crypto", &rule.Spec{Symbol: symbol, Scope: "fv-crypto", Asset: banexg.AssetCrypto, Kind: orm.KindPerp,
		Quote: "USDT", Settle: "USDT", Multiplier: 1, QtyStep: 0.1, Lot: 0.1, Tick: 1, Override: patch})
	if err != nil {
		t.Fatal(err)
	}
	inst, err := ledger.NewInstrument(ledger.InstrumentSpec{ID: symbol, Rules: rs, MoneyScale: 3, Calendar: accountpkg.LedgerFullDayCalendar})
	if err != nil {
		t.Fatal(err)
	}
	return inst
}

func fvBTC() ledger.Instrument {
	return ledger.Instrument{ID: "BTC/USDT:USDT", Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USDT",
		QuantityStep: dnum.RequireFromString("0.1"), ContractSize: dnum.NewFromInt(1), PriceTick: dnum.NewFromInt(1), MoneyScale: 3}
}

// start builds a fresh process over the world: catalog, markets, strategy state, jobs, then per account the
// store, adapter, embedded hub and Hub order manager.
func (w *fvWorld) start(opts ...func(*fvRuntime)) *fvRuntime {
	t := w.t
	t.Helper()
	fvRegisterStrategy()
	crypto, fut, stock, dataVenue := fvVenueIDs()
	if w.us != nil {
		dataVenue = w.us.data
	}
	rt := &fvRuntime{w: w, accounts: map[string]*fvAccountRT{}, byIns: map[string]*orm.Instrument{}}
	shfe, xshg := fvTemplates(t)

	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coreState.Close)
	coreState.SetMode(core.ModeLive)
	coreState.SetMode(core.ModeLive)
	coreState.SetEnv(core.ParseEnv(w.runEnv()))
	obsCore, logs := observer.New(zap.WarnLevel)
	coreState.SetLogger(zap.New(zapcore.NewTee(obsCore, zaptest.NewLogger(t, zaptest.Level(zap.WarnLevel)).Core())))
	rt.logs = logs

	clock := btime.NewClockState(true, nil)
	startAt := "2030-03-06 08:00"
	if w.us != nil {
		startAt = w.us.startAt
	}
	clock.SetTimeMS(max(w.nowMS(), w.ms(startAt)))
	w.clockMu.Lock()
	w.clock = clock.TimeMS
	w.clockMu.Unlock()
	symbols := ormCatalog.NewCatalogWithAllocatorForVenue(ormCatalog.NewSIDAllocator(), dataVenue)
	symbols.Calendars().Set("SHFE", shfe)
	symbols.Calendars().Set("XSHG", xshg)
	inss := fvInstruments(t)
	if w.us != nil {
		inss = w.us.instruments(t)
		symbols.Calendars().Set("XNYS", w.us.calendar(t))
	}
	mkts := map[string]*banexg.Market{}
	for i, ins := range inss {
		ins.ID = int32(i + 1)
		if err := symbols.CacheChecked(ins); err != nil {
			t.Fatal(err)
		}
		symbols.Calendars().Bind(ins)
		rt.byIns[ins.Symbol] = ins
		contract := ins.Kind != orm.KindSpot
		mkts[ins.Symbol] = &banexg.Market{ID: ins.Symbol, Symbol: ins.Symbol, Base: ins.Base, Quote: ins.Quote, Settle: ins.Settle,
			Type: banexg.MarketLinear, Spot: !contract, Contract: contract, Linear: contract, Future: ins.Kind == orm.KindFuture,
			Swap: ins.Kind == orm.KindPerp, Active: true, ContractSize: 1,
			Precision: &banexg.Precision{Amount: 1e-8, Price: 1e-8, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize}}
	}
	if w.us != nil {
		w.us.patchMarkets(mkts, inss)
	}
	dataEx := banexg.Venue(&fvDataVenue{Venue: &banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: dataVenue, MarketType: banexg.MarketLinear}, MarketStore: banexg.MarketStore{Markets: mkts}}, w: w})
	rt.symbols = symbols
	markets := &exgmarket.Markets{}
	if w.us != nil {
		w.us.addMarket(markets, dataEx, w.venues[w.us.broker])
	} else {
		markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Settles: []string{"USDT"}, Accounts: []string{fvAccCrypt}},
			w.venues[crypto], w.venues[crypto])
		markets.AddMarket(&exgmarket.MarketCtx{Label: "cnfut", Profile: "cn_future", Type: banexg.MarketLinear, Assets: []string{banexg.AssetFuture}, Accounts: []string{fvAccFut}},
			dataEx, w.venues[fut])
		markets.AddMarket(&exgmarket.MarketCtx{Label: "cnstock", Profile: "cn_stock", Type: banexg.MarketSpot, Assets: []string{banexg.AssetStock}, Accounts: []string{fvAccStock}},
			dataEx, w.venues[stock])
	}
	rt.markets = markets
	symbols.BindMarkets(markets)

	accounts := map[string]*config.AccountConfig{}
	for _, s := range w.specs {
		accounts[s.Name] = &config.AccountConfig{Venue: s.Venue, MaxOpenOrders: 60}
	}
	pairs := []string{"BTC/USDT:USDT", "ag888", "600000"}
	if w.us != nil {
		pairs = w.us.pairs
	}
	cfgData := &config.Config{
		Name: "fake-venue-live", BaseCurrency: "CNY", FxRates: map[string]float64{"USDT/CNY": 7.2}, StakeAmount: 1000, OpenVolRate: 1,
		MaxOpenOrders: 60, MaxSimulOpen: 60, Accounts: accounts, RunTimeframes: []string{fvTF}, Pairs: pairs,
		Policies: []*config.RunPolicyConfig{{Name: fvStrat}},
	}
	if w.us != nil {
		cfgData.BaseCurrency, cfgData.FxRates = w.us.currency, nil
	}
	cfg := config.NewSpecWithDirs(cfgData, t.TempDir(), "")
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: coreState, Clock: clock, Config: cfg, Symbols: symbols, Markets: markets},

		Market: marketstate.NewMarketState(), Batch: engine.NewBatchState(), Strategies: engine.NewState(),
		Orders: ormo.NewOrderState(), Trading: biz.NewTradingState(), Accounts: rtenv.NewAccountBook(accounts),
		DefaultAccount: fvAccCrypt,
		CorpActions: func(_ context.Context, sid int32, startMS, endMS int64) ([]*orm.CorpAction, error) {
			var out []*orm.CorpAction
			for _, a := range w.corp {
				if a.Sid == sid && a.ExMS >= startMS && a.ExMS < endMS {
					out = append(out, a)
				}
			}
			return out, nil
		},
	}
	if bindErr := BindRuntimeDeps(deps); bindErr != nil {
		t.Fatal(bindErr)
	}
	for i, s := range w.specs {
		deps.Orders.SetTask(s.Name, &ormo.BotTask{ID: int64(i + 1)})
	}
	env := &scnEnv{t: t, deps: deps, loc: w.loc, tfMS: 3600 * 1000, setup: scnSetup{Instruments: inss, TF: fvTF, TZ: fvTz, Base: "CNY"}}
	if w.us != nil {
		env.setup.TZ, env.setup.Base = w.us.tz, w.us.currency
	}
	rt.env = env
	fvEnv = env
	t.Cleanup(func() {
		if fvEnv == env {
			fvEnv = nil
		}
	})
	if w.us != nil {
		var ids []int32
		for _, sym := range pairs {
			ids = append(ids, rt.byIns[sym].ID)
		}
		coreState.SetPairs(ids, nil)
	} else {
		for _, ins := range []*orm.Instrument{rt.byIns["BTC/USDT:USDT"], rt.byIns["ag888"], rt.byIns["600000"]} {
			coreState.SetPairs([]int32{rt.byIns["BTC/USDT:USDT"].ID, rt.byIns["ag888"].ID, rt.byIns["600000"].ID}, nil)
			_ = ins
		}
	}
	tfScores := map[int32]map[string]float64{}
	var traded []*orm.Instrument
	for _, sym := range pairs {
		traded = append(traded, rt.byIns[sym])
		tfScores[rt.byIns[sym].ID] = map[string]float64{fvTF: 1}
	}
	if _, _, loadErr := deps.Strategies.LoadJobs(traded, tfScores, deps.Orders); loadErr != nil {
		t.Fatalf("load strategy jobs: %v", loadErr)
	}
	for _, o := range opts {
		o(rt)
	}
	for _, s := range w.specs {
		rt.accounts[s.Name] = rt.startAccount(s, deps)
	}
	trader, trErr := NewTrader(env.deps)
	if trErr != nil {
		t.Fatal(trErr)
	}
	env.trader = trader
	return rt
}

// fvUnits builds the execution units an account declares from the catalog: rule-bound instruments come from the
// instrument's rule set (calendar, offsets, fees, settlement), the crypto perp is a plain linear unit.
func (rt *fvRuntime) fvUnits(spec fvAccountSpec) []testkit.BanexgInstrument {
	t := rt.w.t
	var units []testkit.BanexgInstrument
	for _, symbol := range spec.Symbols {
		ins := rt.byIns[symbol]
		if ins.Kind == orm.KindPerp {
			unit := fvBTC()
			if spec.PositionMode == banexg.PosModeHedge {
				unit = fvBTCHedged(t, symbol)
			}
			units = append(units, testkit.BanexgInstrument{Symbol: symbol, Instrument: unit})
			continue
		}
		rs, err := rt.symbols.RuleSet(ins.ID)
		if err != nil {
			t.Fatalf("rule set of %s: %v", symbol, err)
		}
		calID := ins.CalendarID
		if cal := rt.symbols.Calendar(ins); cal == nil || cal.Is24x7() {
			calID = accountpkg.LedgerFullDayCalendar
		}
		spec := ledger.InstrumentSpec{ID: symbol, Rules: rs, MoneyScale: accountpkg.MoneyScaleOf(rs), ExpiryMS: ins.Expiry, Calendar: calID}
		if rt.w.us != nil {
			rt.w.us.patchSpec(ins, &spec)
		}
		inst, err := ledger.NewInstrument(spec)
		if err != nil {
			t.Fatalf("execution unit of %s: %v", symbol, err)
		}
		units = append(units, testkit.BanexgInstrument{Symbol: symbol, Instrument: inst})
	}
	return units
}

// twoSided reports whether the account's venue session is two-sided: it holds an offset-flagged (hedged)
// instrument, or a hedged margined instrument of a hedge-mode account.
func (a *fvAccountRT) twoSided() bool {
	for _, u := range a.units {
		if u.Instrument.Hedged() {
			return true
		}
	}
	return false
}

func (rt *fvRuntime) startAccount(spec fvAccountSpec, base *biz.RuntimeDeps) *fvAccountRT {
	w, t := rt.w, rt.w.t
	t.Helper()
	venue := w.venues[spec.Venue]
	venue.mu.Lock()
	venue.quiet = w.manualRecovery
	venue.mu.Unlock()
	a := &fvAccountRT{spec: spec, units: rt.fvUnits(spec)}
	dir := filepath.Join(w.dir, spec.Name)
	for _, d := range []string{dir, filepath.Join(dir, "leases"), filepath.Join(dir, "robot")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	a.key = ledger.AccountKey{VenueSessionIdentity: spec.Venue + "/fake/" + w.runEnv(), Account: spec.Name, SettlementDomain: spec.Currency}
	for _, u := range a.units {
		if u.Instrument.IsCashSettled() {
			venue.markCashSettled(u.Symbol)
		}
		if u.Instrument.Hedged() && spec.PositionMode == "" {
			venue.markHedged(u.Symbol)
		}
	}
	if spec.PositionMode != "" {
		venue.setAccountMode(spec.PositionMode)
	}
	inner, err := testkit.NewBanexgAdapter(context.Background(), venue, testkit.BanexgAdapterConfig{Account: a.key, Instruments: a.units,
		Transport: &fvTransport{key: a.key, absentIsAs: spec.Absence, twoSided: a.twoSided()}, Absence: fvAbsent})
	if err != nil {
		t.Fatalf("%s adapter: %v", spec.Name, err)
	}
	adapter := &fvAdapter{BanexgAdapter: inner, venue: venue}
	var bound []ledger.Instrument
	instruments := map[string]ledger.Instrument{}
	for _, u := range a.units {
		instruments[u.Symbol] = u.Instrument
		if u.Instrument.RuleBound() && u.Instrument.Rules != nil {
			bound = append(bound, u.Instrument)
		}
	}
	opts := exacct.SharedExecutionOptions{StorePath: filepath.Join(dir, "ledger.db"), SenderLeaseDir: filepath.Join(dir, "leases"), Adapter: adapter,
		AuthoritativeSnapshot: true, Instruments: bound, SubmitGuard: w.guard, Calendars: rt.calendarSource()}
	a.registry = &exacct.AccountRegistry{}
	handle, err := a.registry.Acquire(a.key)
	if err != nil {
		t.Fatal(err)
	}
	if a.service, err = exacct.NewSharedAccount(handle, opts); err != nil {
		t.Fatalf("%s account: %v", spec.Name, err)
	}
	a.borrow = a.service.Borrow()
	if a.hub, err = testkit.NewEmbeddedHubEnv(context.Background(), w.runEnv(), a.service, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	a.hub.Port().SetErrorObserver(func(path string, err error) {
		t.Logf("hub %s error on %s: %v", spec.Name, path, err)
	})
	nav := dnum.NewFromFloat(spec.Cash)
	risk := ledger.PortfolioRisk{MarginRate: dnum.RequireFromString("0.1"), MaxAccountMargin: nav, MaxVirtualGross: nav.Mul(dnum.NewFromInt(10)),
		StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"ts": nav.Mul(dnum.NewFromInt(10))}}
	if err := a.borrow.RegisterRiskPolicy("shared-risk-v1", risk); err != nil {
		t.Fatal(err)
	}
	now := w.nowMS()
	if !w.funded[spec.Name] {
		cash := dnum.NewFromFloat(spec.Cash)
		for _, ev := range []ledger.CashEvent{
			{ID: "deposit", Kind: ledger.ExternalCashChange, AccountDelta: cash, Postings: []ledger.CashPosting{{Amount: cash}}, AtMS: now},
			{ID: "allocate", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Amount: cash.Neg()}, {Strategy: "ts", Amount: cash}}, AtMS: now},
		} {
			if err := a.borrow.CashEvent(ev); err != nil {
				t.Fatal(err)
			}
		}
		w.funded[spec.Name] = true
	}
	// startup recovery of the persisted orders (by client id) precedes the first reconciliation
	if err := a.borrow.RecoverPersisted(context.Background()); err != nil {
		t.Fatalf("%s recover: %v", spec.Name, err)
	}
	if err := a.borrow.Reconcile("startup", now); err != nil && w.frozenStart && exacct.LedgerDiffersFromVenue(err) {
		if err := a.borrow.FreezeFailureWithCause("startup-reconcile", err, now); err != nil {
			t.Fatal(err)
		}
	} else if err != nil {
		snap, _ := a.borrow.Snapshot(context.Background())
		var led []string
		for _, p := range snap.ActualPositions {
			led = append(led, fmt.Sprintf("%s=%d sides=%+v", p.Instrument.ID, p.SignedSteps, p.Sides))
		}
		for _, o := range snap.Orders {
			led = append(led, fmt.Sprintf("order %s %s %d/%d", o.Intent.Instrument.ID, o.State, o.FilledSteps, o.Intent.Steps))
		}
		t.Fatalf("%s reconcile: %v ledger=%v venue=%v long=%v short=%v changed=%v now=%d", spec.Name, err, led, venue.pos, venue.long, venue.short, venue.changed, w.nowMS())
	}
	var quoteUnits []ledger.Instrument
	for _, u := range a.units {
		quoteUnits = append(quoteUnits, u.Instrument)
	}
	quote := func(_ context.Context, id string, _ int64) (ledger.VisibleQuote, error) {
		p := venue.price(id)
		if p <= 0 {
			return ledger.VisibleQuote{}, fmt.Errorf("fake venue has no price for %s", id)
		}
		at := w.nowMS()
		d := dnum.NewFromFloat(p)
		return ledger.VisibleQuote{Bid: d, Ask: d, AtMS: at, ReceivedMS: at, ValidUntilMS: at + 3_600_000}, nil
	}
	if err := a.borrow.RegisterAccountQuotes(quoteUnits, quote, w.nowMS); err != nil {
		t.Fatal(err)
	}
	bridge := biz.SharedOrderBridgeConfig{Version: "v1", Instruments: instruments, QuoteContext: quote, IntentTTLMS: 3_600_000,
		Strategies: map[string]biz.SharedStrategyBinding{fvStrat: {ID: "ts", StakeNAVFraction: dnum.NewFromInt(1), MaxNotional: nav}},
		Risk:       risk, OrderPolicy: w.policy}
	a.port = &fvHeldPort{LocalHubPort: a.hub.Port()}
	a.bridge = &biz.HubOrderBridgeConfig{Client: a.port, Account: a.key, Bridge: bridge, WriterID: "fv-" + spec.Name,
		StatePath: filepath.Join(dir, "robot", "hub.json"), LocalAccount: true}
	if w.wrapPort != nil {
		a.bridge.Client = w.wrapPort(a.bridge.Client)
	}
	own := *base
	a.deps = &own
	a.deps.SharedExecution = a.borrow
	a.deps.DefaultAccount = spec.Name
	a.deps.HubOrderBridge = a.bridge
	a.mgr, err = orderspkg.NewTSOrderMgr(a.deps, a.bridge, nil, orderspkg.WithJournalAudit()) // every skipped journal save is checked against the in-memory journal, startup included
	if err != nil {
		t.Fatalf("%s manager: %v", spec.Name, err)
	}
	base.Trading.SetOrderManager(spec.Name, a.mgr)
	base.Strategies.AddAdjEventSub(a.mgr.ObserveAdjEvent)
	for _, job := range base.Strategies.CollectJobs() {
		if job.Account == spec.Name {
			a.jobs = append(a.jobs, job)
		}
	}
	if err := a.mgr.BindJobs(a.jobs); err != nil {
		t.Fatalf("%s bind jobs: %v", spec.Name, err)
	}
	if !w.manualRecovery {
		// the private report worker: a trade report wakes it, it queries the venue and reconciles the account
		if err := a.borrow.StartObservedReports(context.Background(), nil); err != nil {
			t.Fatalf("%s reports: %v", spec.Name, err)
		}
	}
	return a
}

// stop tears the runtime down: managers, hubs, accounts. The venues and the files stay.
func (rt *fvRuntime) Stop() {
	if rt.stopped {
		return
	}
	rt.stopped = true
	t := rt.w.t
	// every private report the venue scheduled reaches its worker before the services stop
	for _, a := range rt.accounts {
		fvEventually(t, "private reports delivered", rt.w.venues[a.spec.Venue].reportsSettled)
	}
	for _, a := range rt.accounts {
		if err := a.mgr.AuditJournal(); err != nil {
			t.Errorf("%s: %v", a.spec.Name, err)
		}
		a.mgr.CleanUp()
		if err := a.hub.Close(); err != nil {
			t.Error(err)
		}
		a.borrow.Release()
		if err := a.service.Close(); err != nil {
			t.Error(err)
		}
		a.registry.Stop()
		a.registry.Join()
	}
}

func (rt *fvRuntime) account(name string) *fvAccountRT {
	a := rt.accounts[name]
	if a == nil {
		rt.w.t.Fatalf("no account %s", name)
	}
	return a
}

// job is the strategy job of an account on an instrument.
func (rt *fvRuntime) job(account, symbol string) *strat.StratJob {
	rt.w.t.Helper()
	for _, job := range rt.account(account).jobs {
		if job.Ins.Symbol == symbol {
			return job
		}
	}
	rt.w.t.Fatalf("account %s has no job on %s (jobs: %d)", account, symbol, len(rt.account(account).jobs))
	return nil
}

func fvNear(got, want float64) bool { return math.Abs(got-want) <= 1e-9*math.Max(1, math.Abs(want)) }

// fvTradingDay numbers the trading day of a time: the day session closes at 15:00 China time and what trades
// afterwards belongs to the next day.
func fvTradingDay(ms int64) int64 {
	const day = 24 * 3600 * 1000
	local := ms + 8*3600*1000
	d := local / day
	if local%day >= 15*3600*1000 {
		d++
	}
	return d
}

// todayOf is the part of a position opened in the current trading day; an older position is all yesterday's.
func (v *fvVenue) todayOf(symbol string, amount float64) float64 {
	if fvTradingDay(v.changed[symbol]) == fvTradingDay(v.nowMS()) {
		return amount
	}
	return 0
}
