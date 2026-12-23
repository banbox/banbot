package venue

import (
	"context"
	"errors"
	"fmt"

	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/market/rule"
)

type paperPosition struct {
	steps      int64
	costBasis  dnum.Dec
	instrument ledger.Instrument
}

type paperTotals struct {
	slippage, turnover dnum.Dec
	fills              int
}

// PaperAdapter is a deterministic local venue simulator. Full market fills
// include directional slippage, tick rounding and fees. It has no network I/O;
// optional indexed history can spill settled receipts through its bound store.
// Ordinary limits rest when the modeled price exceeds their bound. Resting
// limits and post-only orders fill when a later visible bid/ask touches them.
// The model assumes sufficient liquidity for a full fill; maker fees use the configured
// fee rate and no taker slippage is charged. The default is process-local;
// NewDurablePaperAdapter opts into a committed venue operation journal.
type paperOrder struct {
	intent ledger.OrderIntent
	client string
	result ledger.QueryResult
	// filled and feeState carry an order across partial fills (SetLiquidity): per-order fee minimums and
	// caps are charged once over the whole order.
	filled   int64
	feeState rule.FeeState
}

func (o *paperOrder) Open() bool {
	return !o.result.Canceled && !o.result.Receipt.Rejected && o.filled < o.intent.Steps
}

type PaperAdapter struct {
	journal             *paperJournal
	faults              atomic.Pointer[PaperFaults] // test fault injection (InjectFaults)
	mu                  sync.Mutex
	cash, fee, slip     dnum.Dec
	positions           map[string]paperPosition
	fills               int
	lastFill            ledger.FillReport
	lastSourceAt        int64
	totals              map[ledger.StrategyID]paperTotals
	orders              map[string]*paperOrder
	pending             map[string]*paperOrder // quote scans depend on resting orders, not fill history
	quotes              map[string]ledger.VisibleQuote
	deferredQuotes      map[string]paperQuoteOperation // durable only: applied to quotes, not yet journaled
	clients             map[string]string
	history             *store.Store
	optionExpiries      map[string]string
	terminalSettlements map[string]string
	fillModel           PaperFillModel
	market              map[string]ledger.MarketState // per instrument (SetMarketState)
	rebind              func(ledger.Instrument) (ledger.Instrument, error)
	// Rule-bound instruments are held as ledger positions: both directions, today / yesterday buckets,
	// sell locks. positions keeps their net quantity for the paths that only need it.
	detail    map[string]ledger.Position
	days      map[string]int32             // trading day per calendar (RollDay)
	recv      map[string]ledger.Receivable // declared, unpaid dividends
	liquidity map[string]int64             // steps one fill can take per instrument (SetLiquidity); 0 = all
	currency  string                       // the account's settlement domain once bound to a store
	cashFx    map[string]dnum.Dec          // cash in other currencies
	events    map[string]string            // applied ledger events by id (ApplyBookEvent)
	cals      ledger.Calendars             // trading calendars for the settlement date of bond trades (SetCalendars)
}

// Simulated implements SimulatedVenue.
func (a *PaperAdapter) Simulated() account.SimulatedVenue {
	if a == nil {
		return nil
	}
	return a
}

// Bound reports whether the receiver is non-nil.
func (a *PaperAdapter) Bound() bool { return a != nil }

// SetCalendars gives the simulated venue the trading calendars it counts the accrued interest of a bond trade
// to the settlement date by (the account store takes the same source).
func (a *PaperAdapter) SetCalendars(src ledger.CalendarSource) { a.cals.Set(src) }

// SetMarketState tells the simulator the instrument's price band, status and session for the fills that
// follow. It applies to rule-bound instruments only: a suspended instrument (or an opening order on a
// close-only one) is rejected; a fill that is outside the session, in a call auction or blocked by the
// price band does not happen, and a limit order rests until a later quote under a state that allows it.
// A market order that cannot fill now is rejected. Fills pay the rule set's itemised fees.
// A durable paper venue journals the state like every other venue fact, so a replay matches identically. It runs
// under the caller's ctx.
func (a *PaperAdapter) SetMarketState(ctx context.Context, instrument string, state ledger.MarketState) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	previous, had := a.market[instrument]
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "market", Market: &paperMarketOperation{instrument, state}}, func(context.Context) error {
		a.setMarketLocked(instrument, state)
		return nil
	})
	if err != nil {
		if had {
			a.market[instrument] = previous
		} else {
			delete(a.market, instrument)
		}
	}
	return err
}

// MarkToMarket is the simulated venue's daily settlement of an instrument whose rule set settles by daily
// mark: the variation against the position's basis moves to cash and the basis becomes the settlement
// price. It returns the variation. The account ledger books the same event with Store.ApplyBookEvent.
func (a *PaperAdapter) MarkToMarket(ctx context.Context, instrument string, price dnum.Dec) (dnum.Dec, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	p, ok := a.positions[instrument]
	if !ok || p.steps == 0 && !a.detailOpen(instrument) {
		return dnum.Zero, nil
	}
	if p.instrument.Rules == nil || !p.instrument.Settlement().DailyMark || !price.IsPositive() {
		return dnum.Zero, fmt.Errorf("%w: daily mark-to-market of %s", ledger.ErrNotApplicable, instrument)
	}
	var variation dnum.Dec
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "mark", Mark: &paperMarkOperation{instrument, price}}, func(context.Context) error {
		variation = a.markLocked(instrument, price)
		return nil
	})
	return variation, err
}

func (a *PaperAdapter) markLocked(instrument string, price dnum.Dec) dnum.Dec {
	p := a.positions[instrument]
	if _, held := a.detail[instrument]; held {
		// both directions settle against their own basis
		res, err := a.bookEventLocked(ledger.BookEvent{ID: "mark", Kind: ledger.EventMarkToMarket, Instrument: instrument, Price: price})
		if err != nil {
			return dnum.Zero
		}
		return res.Cash[p.instrument.SettlementCurrency]
	}
	lot := ledger.VirtualLot{Instrument: p.instrument, SignedSteps: p.steps, CostBasis: p.costBasis}
	variation := lot.Unrealized(price)
	p.costBasis = p.instrument.Notional(ledger.AbsSteps(p.steps), price)
	a.positions[instrument] = p
	a.cash = a.cash.Add(variation)
	return variation
}

func (a *PaperAdapter) setMarketLocked(instrument string, state ledger.MarketState) {
	if a.market == nil {
		a.market = make(map[string]ledger.MarketState)
	}
	a.market[instrument] = state
}

type (
	PaperFillModel = account.PaperFillModel
	PaperMetrics   = account.PaperMetrics
)

const (
	PaperMidpoint           = account.PaperMidpoint
	PaperBidAsk             = account.PaperBidAsk
	PaperMidEntryMarketExit = account.PaperMidEntryMarketExit
)

// FillModel is immutable after construction.
func (a *PaperAdapter) FillModel() PaperFillModel { return a.fillModel }

func (a *PaperAdapter) Metrics() PaperMetrics {
	a.mu.Lock()
	defer a.mu.Unlock()
	return PaperMetrics{Fills: a.fills, LastFill: a.lastFill, LastSourceAt: a.lastSourceAt}
}

func (a *PaperAdapter) StrategyCosts(id ledger.StrategyID) (float64, float64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	t := a.totals[id]
	return t.slippage.InexactFloat64(), t.turnover.InexactFloat64()
}

// StrategyFillCount counts a venue fill once for each strategy with a nonzero
// frozen allocation, even when that strategy contributes several lots.
func (a *PaperAdapter) StrategyFillCount(id ledger.StrategyID) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.totals[id].fills
}

func NewPaperAdapter(cash, fee, slip dnum.Dec) (*PaperAdapter, error) {
	return NewPaperAdapterWithFillModel(cash, fee, slip, PaperMidpoint)
}

func NewPaperAdapterWithFillModel(cash, fee, slip dnum.Dec, model PaperFillModel) (*PaperAdapter, error) {
	if err := model.Validate(); err != nil {
		return nil, err
	}
	if !cash.IsPositive() || fee.IsNegative() || slip.IsNegative() || slip.GreaterThanOrEqual(dnum.NewFromInt(1)) {
		return nil, errors.New("execution: invalid paper cash/costs")
	}
	return &PaperAdapter{fillModel: model, cash: cash, fee: fee, slip: slip, positions: map[string]paperPosition{}, totals: map[ledger.StrategyID]paperTotals{}, orders: map[string]*paperOrder{}, pending: map[string]*paperOrder{}, quotes: map[string]ledger.VisibleQuote{}, clients: map[string]string{}}, nil
}

func (a *PaperAdapter) Capabilities() ledger.AdapterCapabilities {
	return ledger.AdapterCapabilities{StableTradeID: true, PostOnly: true, QueryClientID: true, AuthoritativeNotFound: true}
}

// submitLocked: validate/bind -> idempotency check -> passive (post-only) or marketable submission.
func (a *PaperAdapter) submitLocked(ctx context.Context, o ledger.OrderIntent, client string) (ledger.SubmitReceipt, error) {
	o, err := a.prepareSubmit(ctx, o, client)
	if err != nil {
		return ledger.SubmitReceipt{}, err
	}
	if receipt, done, err := a.replaySubmit(ctx, o, client); done || err != nil {
		return receipt, err
	}
	if o.PostOnly {
		return a.submitPassive(o, client)
	}
	return a.submitMarketable(o, client)
}

// prepareSubmit clones/rebinds the instrument and validates the order against the paper account.
func (a *PaperAdapter) prepareSubmit(ctx context.Context, o ledger.OrderIntent, client string) (ledger.OrderIntent, error) {
	o.Instrument = o.Instrument.Clone()
	if err := ctx.Err(); err != nil {
		return o, err
	}
	if err := o.Instrument.Validate(); err != nil {
		return o, err
	}
	if o.Instrument.Rules == nil && o.Instrument.RuleBound() {
		// a journaled or stored intent carries no rule set; a rule-derived one is never matched as plain
		if a.rebind == nil {
			return o, fmt.Errorf("%w: %s", ledger.ErrRulesUnbound, o.Instrument.ID)
		}
		bound, err := a.rebind(o.Instrument)
		if err != nil {
			return o, err
		}
		o.Instrument = bound
	}
	if err := o.Instrument.CheckExecutionTime(o.SubmitAtMS); err != nil {
		return o, err
	}
	if err := a.archiveSettled(ctx); err != nil {
		return o, err
	}
	if _, ok := a.terminalSettlements[store.TerminalID(o.Instrument)]; ok {
		return o, errors.New("execution: terminal instrument cannot accept new orders")
	}
	if o.Instrument.IsOption() {
		id, _ := (store.OptionExpiry{Instrument: o.Instrument}).Identity()
		if _, ok := a.optionExpiries[id]; ok {
			return o, errors.New("execution: paper option already settled")
		}
	}
	if !ledger.CanonicalID(client) || !ledger.CanonicalID(o.ID) || o.Steps <= 0 || o.Side != ledger.Buy && o.Side != ledger.Sell || o.Limit.IsNegative() || !o.Observation.Price.IsPositive() {
		return o, errors.New("execution: invalid paper order")
	}
	if !o.Instrument.ShortAllowed() && o.Side == ledger.Sell && o.Steps > a.positions[o.Instrument.ID].steps {
		return o, errors.New("execution: short orders are not allowed on spot instrument")
	}
	if o.SubmitAtMS < o.Observation.AtMS {
		return o, errors.New("execution: paper submission clock precedes observable quote")
	}
	return o, nil
}

// replaySubmit makes submission idempotent: the same client identity with the same payload returns the
// stored receipt (done); a reused client or order identity is an error.
func (a *PaperAdapter) replaySubmit(ctx context.Context, o ledger.OrderIntent, client string) (ledger.SubmitReceipt, bool, error) {
	old := a.orders[a.clients[client]]
	if old == nil {
		var err error
		old, err = a.archivedOrder(ctx, "", client)
		if err != nil {
			return ledger.SubmitReceipt{}, false, err
		}
	}
	if old != nil {
		expected, _ := ledger.Payload(old.intent)
		incoming, _ := ledger.Payload(o)
		if incoming != expected {
			return ledger.SubmitReceipt{}, false, errors.New("execution: paper client identity reused")
		}
		return old.result.Receipt, true, nil
	}
	if _, exists := a.orders[o.ID]; exists {
		return ledger.SubmitReceipt{}, false, errors.New("execution: paper order identity reused")
	}
	if old, err := a.archivedOrder(ctx, o.ID, ""); err != nil {
		return ledger.SubmitReceipt{}, false, err
	} else if old != nil {
		return ledger.SubmitReceipt{}, false, errors.New("execution: paper order identity reused")
	}
	return ledger.SubmitReceipt{}, false, nil
}

// submitPassive accepts or rejects a post-only order against the visible bid/ask.
func (a *PaperAdapter) submitPassive(o ledger.OrderIntent, client string) (ledger.SubmitReceipt, error) {
	q := o.Observation
	if latest, ok := a.quotes[o.Instrument.ID]; ok && latest.AtMS >= q.AtMS && latest.ReceivedMS <= o.SubmitAtMS {
		q.Bid, q.Ask, q.AtMS, q.ValidUntilMS = latest.Bid, latest.Ask, latest.AtMS, latest.ValidUntilMS
	}
	if !o.Limit.IsPositive() || !q.Bid.IsPositive() || q.Ask.LessThan(q.Bid) || q.AtMS > o.SubmitAtMS || q.ValidUntilMS <= o.SubmitAtMS {
		return ledger.SubmitReceipt{}, errors.New("execution: passive paper order requires a visible bid/ask and positive limit")
	}
	_, remainder := o.Limit.QuoRem(o.Instrument.PriceTick, 0)
	if !remainder.IsZero() {
		return ledger.SubmitReceipt{}, errors.New("execution: passive paper limit violates tick")
	}
	rejected := o.Side == ledger.Buy && o.Limit.GreaterThanOrEqual(q.Ask) || o.Side == ledger.Sell && o.Limit.LessThanOrEqual(q.Bid)
	result := ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Receipt: ledger.SubmitReceipt{ExchangeID: "paper:" + o.ID, Rejected: rejected}}
	o.Allocations = append([]ledger.FillAllocation(nil), o.Allocations...)
	a.orders[o.ID] = &paperOrder{intent: o, client: client, result: result}
	if !rejected {
		a.pending[o.ID] = a.orders[o.ID]
	}
	a.clients[client] = o.ID
	return result.Receipt, nil
}

// paperExecutionPrice is the marketable fill price: the observation (or bid/ask) adjusted by slippage and
// rounded against the order's side onto the tick grid.
func paperExecutionPrice(model PaperFillModel, slip dnum.Dec, o ledger.OrderIntent) (dnum.Dec, error) {
	sign := int64(1)
	mult := dnum.NewFromInt(1).Add(slip)
	if o.Side == ledger.Sell {
		sign = -1
		mult = dnum.NewFromInt(1).Sub(slip)
	}
	base := o.Observation.Price
	if model == PaperBidAsk || model == PaperMidEntryMarketExit && o.ReduceOnly {
		if !o.Observation.Bid.IsPositive() || o.Observation.Ask.LessThan(o.Observation.Bid) {
			return dnum.Zero, errors.New("execution: bid/ask paper execution needs explicit valid spread")
		}
		if o.Side == ledger.Buy {
			base = o.Observation.Ask
		} else {
			base = o.Observation.Bid
		}
	} else if model == PaperMidEntryMarketExit {
		mult = dnum.NewFromInt(1)
	}
	price := base.Mul(mult)
	ticks := price.Div(o.Instrument.PriceTick)
	if sign > 0 {
		ticks = ticks.Ceil()
	} else {
		ticks = ticks.Floor()
	}
	price = ticks.Mul(o.Instrument.PriceTick)
	return price, nil
}

// submitMarketable fills (or rejects/defers) a non-post-only order at the paper execution price.
func (a *PaperAdapter) submitMarketable(o ledger.OrderIntent, client string) (ledger.SubmitReceipt, error) {
	price, err := paperExecutionPrice(a.fillModel, a.slip, o)
	if err != nil {
		return ledger.SubmitReceipt{}, err
	}
	sign := int64(1)
	if o.Side == ledger.Sell {
		sign = -1
	}
	verdict, _ := o.Instrument.GuardFill(o.Side, !o.ReduceOnly, price.InexactFloat64(), a.market[o.Instrument.ID])
	if verdict == ledger.FillRefused || verdict == ledger.FillDeferred && !o.Limit.IsPositive() {
		result := ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Receipt: ledger.SubmitReceipt{ExchangeID: "paper:" + o.ID, Rejected: true}}
		o.Allocations = append([]ledger.FillAllocation(nil), o.Allocations...)
		a.orders[o.ID] = &paperOrder{intent: o, client: client, result: result}
		a.clients[client] = o.ID
		return result.Receipt, nil
	}
	if verdict == ledger.FillDeferred || o.Limit.IsPositive() && (sign > 0 && price.GreaterThan(o.Limit) || sign < 0 && price.LessThan(o.Limit)) {
		result := ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Receipt: ledger.SubmitReceipt{ExchangeID: "paper:" + o.ID}}
		o.Allocations = append([]ledger.FillAllocation(nil), o.Allocations...)
		a.orders[o.ID] = &paperOrder{intent: o, client: client, result: result}
		a.pending[o.ID] = a.orders[o.ID]
		a.clients[client] = o.ID
		return result.Receipt, nil
	}
	order := &paperOrder{intent: o, client: client, result: ledger.QueryResult{Found: true, Authoritative: true, Complete: true}}
	receipt, err := a.fillLocked(order, price, o.SubmitAtMS, o.Observation.AtMS, false)
	if err != nil {
		return receipt, err
	}
	order.result.Receipt = receipt
	a.orders[o.ID] = order
	if order.Open() {
		a.pending[o.ID] = order // the rest fills at later quotes
	}
	a.clients[client] = o.ID
	return receipt, nil
}

// fillLocked fills what the instrument's liquidity allows of the order's remaining quantity and returns the
// order's receipt with the new fill appended.
func (a *PaperAdapter) fillLocked(order *paperOrder, price dnum.Dec, nowMS, sourceMS int64, maker bool) (ledger.SubmitReceipt, error) {
	o := order.intent
	receipt := order.result.Receipt
	receipt.ExchangeID = "paper:" + o.ID
	if err := o.Instrument.CheckExecutionTime(nowMS); err != nil {
		return ledger.SubmitReceipt{}, err
	}
	sign := int64(1)
	if o.Side == ledger.Sell {
		sign = -1
	}
	p := a.positions[o.Instrument.ID]
	if p.steps != 0 || a.detailOpen(o.Instrument.ID) {
		previous, _ := ledger.Payload(p.instrument)
		incoming, _ := ledger.Payload(o.Instrument)
		if previous != incoming {
			return ledger.SubmitReceipt{}, errors.New("execution: paper instrument descriptor changed with open exposure")
		}
	}
	steps := o.Steps - order.filled
	if limit := a.liquidity[o.Instrument.ID]; limit > 0 {
		steps = min(steps, limit)
	}
	bucketed := o.Instrument.Hedged() || o.Instrument.UsesOffsets()
	if !bucketed && o.ReduceOnly && (p.steps == 0 || (p.steps > 0) == (sign > 0) || steps > ledger.AbsSteps(p.steps)) {
		return ledger.SubmitReceipt{ExchangeID: receipt.ExchangeID, Rejected: true}, nil
	}
	event := "paper-fill:" + o.ID
	if n := len(receipt.Fills); n > 0 {
		event = fmt.Sprintf("%s#%d", event, n)
	}
	cost := o.Instrument.Notional(steps, price)
	fee := cost.Mul(a.fee).Round(o.Instrument.MoneyScale)
	var fees *ledger.FeeBreakdown
	if o.Instrument.Rules != nil {
		// Rule-bound instruments are booked by the ledger: their rule set's itemised fees (the adapter's
		// flat rate is the plain model), and for a market with open/close flags or two-sided positions the
		// bucket the flag names. A fill the position cannot give is rejected like a venue would.
		res, err := a.bookFillLocked(order, event, steps, price, nowMS, maker, !bucketed)
		var rejection *ledger.OrderRejection
		if errors.Is(err, ledger.ErrExceedsPosition) || errors.Is(err, ledger.ErrNotSellable) || errors.Is(err, ledger.ErrBucketShort) || errors.As(err, &rejection) {
			if len(receipt.Fills) > 0 {
				return ledger.SubmitReceipt{}, err // a partly filled order cannot turn into a rejection
			}
			return ledger.SubmitReceipt{ExchangeID: receipt.ExchangeID, Rejected: true}, nil
		}
		if err != nil {
			return ledger.SubmitReceipt{}, err
		}
		itemised := res.Fee
		fee, fees = itemised.Total, &itemised
	} else {
		p.instrument = o.Instrument
		realized, err := p.applyTrade(o.Side, ledger.EntryIntent, steps, cost, fee)
		if err != nil {
			return ledger.SubmitReceipt{}, err
		}
		a.positions[o.Instrument.ID] = p
		a.addCashLocked(o.Instrument.SettlementCurrency, ledger.TradeCash(o.Instrument, o.Side, cost, realized, fee))
	}
	order.filled += steps
	allocated := make(map[ledger.StrategyID]bool)
	left := steps
	for _, allocation := range o.Allocations {
		t := a.totals[allocation.Strategy]
		part := allocation.Steps
		if steps != o.Steps {
			part = min(part, left) // a partial fill: in allocation order
			left -= part
		}
		if !maker {
			t.slippage = t.slippage.Add(o.Instrument.Notional(part, price.Sub(o.Observation.Price).Abs()))
		}
		t.turnover = t.turnover.Add(o.Instrument.Notional(part, o.Observation.Price))
		a.totals[allocation.Strategy] = t
		if part > 0 {
			allocated[allocation.Strategy] = true
		}
	}
	for strategy := range allocated {
		t := a.totals[strategy]
		t.fills++
		a.totals[strategy] = t
	}
	a.fills++
	a.lastSourceAt = sourceMS
	a.lastFill = ledger.FillReport{EventID: event, OrderID: o.ID, Steps: steps, Fee: fee, Price: price, Cost: cost, AtMS: nowMS, Fees: fees}
	receipt.Fills = append(append([]ledger.FillReport(nil), receipt.Fills...), a.lastFill)
	return receipt, nil
}

// applyTrade shares the ledger's exact basis and partial-close rounding rules.
// The position remains unchanged if quantity validation fails.
func (p *paperPosition) applyTrade(side ledger.OrderSide, kind ledger.IntentKind, steps int64, cost, fee dnum.Dec) (dnum.Dec, error) {
	lot := ledger.VirtualLot{Instrument: p.instrument, SignedSteps: p.steps, CostBasis: p.costBasis}
	realized, err := ledger.UpdateLot(&lot, side, kind, steps, cost, fee)
	if err != nil {
		return dnum.Zero, err
	}
	p.steps, p.costBasis = lot.SignedSteps, lot.CostBasis
	return realized, nil
}

// AdvanceQuote consumes only a subsequent visible top-of-book observation.
// Returned order IDs must be recovered by their account owner to persist fills.
func (a *PaperAdapter) advanceQuoteLocked(ctx context.Context, instrument string, q ledger.VisibleQuote, nowMS int64) ([]string, error) {
	stale, err := a.checkQuoteLocked(ctx, instrument, q, nowMS)
	if err != nil || stale {
		return nil, err
	}
	a.quotes[instrument] = q
	ids, prices := a.quoteFillsLocked(instrument, q)
	if err := a.fillQuoteOrdersLocked(ids, prices, nowMS, q.AtMS); err != nil {
		return nil, err
	}
	return ids, nil
}

// checkQuoteLocked validates a quote and reports whether it is older than the
// stored one (a no-op). It mutates nothing.
func (a *PaperAdapter) checkQuoteLocked(ctx context.Context, instrument string, q ledger.VisibleQuote, nowMS int64) (stale bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !q.Bid.IsPositive() || q.Ask.LessThan(q.Bid) || q.AtMS < 0 || q.AtMS > q.ReceivedMS || q.ReceivedMS > nowMS || q.ValidUntilMS <= nowMS {
		return false, errors.New("execution: passive paper quote is not visible/valid")
	}
	if previous, ok := a.quotes[instrument]; ok && (previous.AtMS > q.AtMS || previous.ReceivedMS > q.ReceivedMS) {
		return true, nil
	}
	return false, nil
}

// quoteFillsLocked returns the sorted resting orders the quote would fill and
// their bound prices, without mutating anything.
func (a *PaperAdapter) quoteFillsLocked(instrument string, q ledger.VisibleQuote) ([]string, map[string]dnum.Dec) {
	var ids []string
	prices := make(map[string]dnum.Dec)
	for id, order := range a.pending {
		o := order.intent
		if o.Instrument.ID != instrument || !order.Open() || !o.Limit.IsPositive() && order.filled == 0 {
			continue
		}
		if q.AtMS <= o.Observation.AtMS || q.ReceivedMS <= o.SubmitAtMS {
			continue
		}
		// Round toward the permitted side of the bound without changing the
		// original intent used for idempotent submission identity.
		ticks, remainder := o.Limit.QuoRem(o.Instrument.PriceTick, 0)
		if o.Side == ledger.Sell && remainder.IsPositive() {
			ticks = ticks.Add(dnum.NewFromInt(1))
		}
		price := ticks.Mul(o.Instrument.PriceTick)
		if !o.Limit.IsPositive() {
			// the rest of a partly filled market order takes the touch
			if price = q.Ask; o.Side == ledger.Sell {
				price = q.Bid
			}
		}
		if price.IsPositive() && (o.Side == ledger.Buy && q.Ask.LessThanOrEqual(price) || o.Side == ledger.Sell && q.Bid.GreaterThanOrEqual(price)) {
			if verdict, _ := o.Instrument.GuardFill(o.Side, !o.ReduceOnly, price.InexactFloat64(), a.market[instrument]); verdict != ledger.FillAllowed {
				continue
			}
			ids = append(ids, id)
			prices[id] = price
		}
	}
	sort.Strings(ids)
	return ids, prices
}

func (a *PaperAdapter) fillQuoteOrdersLocked(ids []string, prices map[string]dnum.Dec, nowMS, atMS int64) error {
	for _, id := range ids {
		order := a.orders[id]
		receipt, err := a.fillLocked(order, prices[id], nowMS, atMS, order.intent.Limit.IsPositive())
		if err != nil {
			return err
		}
		order.result.Receipt = receipt
		if !order.Open() {
			delete(a.pending, id)
		}
	}
	return nil
}

func (a *PaperAdapter) cancelLocked(ctx context.Context, exchangeID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	order, ok := a.orders[strings.TrimPrefix(exchangeID, "paper:")]
	if !ok {
		var err error
		order, err = a.archivedOrder(ctx, strings.TrimPrefix(exchangeID, "paper:"), "")
		if err != nil {
			return false, err
		}
		if order != nil {
			return order.result.Receipt.ExchangeID == exchangeID, nil
		}
	}
	if !ok {
		return false, errors.New("execution: paper cancel order absent")
	}
	if order.Open() {
		order.result.Canceled = true
		delete(a.pending, order.intent.ID)
	}
	return true, nil
}

func (a *PaperAdapter) Query(ctx context.Context, client, exchangeID string) (ledger.QueryResult, error) {
	if err := ctx.Err(); err != nil {
		return ledger.QueryResult{}, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.durableReadyLocked(); err != nil {
		return ledger.QueryResult{}, err
	}
	id := a.clients[client]
	if id == "" {
		id = strings.TrimPrefix(exchangeID, "paper:")
	}
	order, ok := a.orders[id]
	if !ok {
		var err error
		order, err = a.archivedOrder(ctx, id, client)
		if err != nil {
			return ledger.QueryResult{}, err
		}
		ok = order != nil
	}
	if !ok {
		return ledger.QueryResult{Authoritative: true, Complete: true}, nil
	}
	if client != "" && order.client != client || exchangeID != "" && order.result.Receipt.ExchangeID != exchangeID {
		return ledger.QueryResult{}, errors.New("execution: paper query identity mismatch")
	}
	result := order.result
	result.Receipt.Fills = append([]ledger.FillReport(nil), result.Receipt.Fills...)
	return result, nil
}

func (a *PaperAdapter) Snapshot(ctx context.Context) (ledger.VenueSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return ledger.VenueSnapshot{}, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.durableReadyLocked(); err != nil {
		return ledger.VenueSnapshot{}, err
	}
	positions := map[string]int64{}
	for id, p := range a.positions {
		positions[id] = p.steps
	}
	var open []ledger.QueryResult
	for _, order := range a.pending {
		if order.Open() {
			open = append(open, order.result)
		}
	}
	sort.Slice(open, func(i, j int) bool { return open[i].Receipt.ExchangeID < open[j].Receipt.ExchangeID })
	return ledger.VenueSnapshot{Cash: a.cash.String(), Positions: positions, Buckets: a.bucketsLocked(), OpenOrders: open}, nil
}

// ApplyCash is an explicit simulated venue adjustment. Account funding uses
// the same operation under its shared ledger/journal transaction.
func (a *PaperAdapter) ApplyCash(ctx context.Context, amount dnum.Dec) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.mutatePaperLocked(ctx, paperOperation{Kind: "cash", Cash: &amount}, func(context.Context) error { a.cash = a.cash.Add(amount); return nil })
}

func (a *PaperAdapter) Submit(ctx context.Context, order ledger.OrderIntent, client string) (ledger.SubmitReceipt, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if order.ReduceOnly && a.injected().RefuseExits {
		return ledger.SubmitReceipt{ExchangeID: "paper:" + order.ID, Rejected: true}, nil
	}
	var receipt ledger.SubmitReceipt
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "submit", Submit: &paperSubmitOperation{order, client, order.SubmitAtMS}}, func(ctx context.Context) error {
		var err error
		receipt, err = a.submitLocked(ctx, order, client)
		return err
	})
	return receipt, err
}

func (a *PaperAdapter) AdvanceQuote(ctx context.Context, instrument string, quote ledger.VisibleQuote, nowMS int64) ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.journal != nil {
		// A quote that fills nothing only updates a.quotes; keep it in memory and
		// journal the latest one per instrument lazily (see flushDeferredQuotesLocked).
		if err := a.durableReadyLocked(); err != nil {
			return nil, err
		}
		if _, nested := ctx.Value(store.StoreTxContextKey{}).(store.ScopedStoreTx); nested {
			return nil, errors.New("execution: durable paper mutation must own its commit boundary")
		}
		stale, err := a.checkQuoteLocked(ctx, instrument, quote, nowMS)
		if err != nil || stale {
			return nil, err
		}
		if ids, _ := a.quoteFillsLocked(instrument, quote); len(ids) == 0 {
			a.quotes[instrument] = quote
			if a.deferredQuotes == nil {
				a.deferredQuotes = map[string]paperQuoteOperation{}
			}
			a.deferredQuotes[instrument] = paperQuoteOperation{instrument, quote, nowMS}
			return nil, nil
		}
	}
	var ids []string
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "quote", Quote: &paperQuoteOperation{instrument, quote, nowMS}}, func(ctx context.Context) error {
		var err error
		ids, err = a.advanceQuoteLocked(ctx, instrument, quote, nowMS)
		return err
	})
	return ids, err
}

func (a *PaperAdapter) Cancel(ctx context.Context, exchangeID string) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var canceled bool
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "cancel", Cancel: exchangeID}, func(ctx context.Context) error {
		var err error
		canceled, err = a.cancelLocked(ctx, exchangeID)
		return err
	})
	return canceled && err == nil, err
}

// Reports is the private account stream of the simulated venue. Paper fills are
// produced by Submit and AdvancePaperQuote and settled through the owner's
// recovery in the same serialized section, so nothing needs a wake-up: the
// stream never emits and stays open until ctx ends, then closes, which is the
// contract the account's private report worker joins on.
func (a *PaperAdapter) Reports(ctx context.Context) (<-chan account.BanexgStreamReport, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stream := make(chan account.BanexgStreamReport)
	goroutine.Go(ctx, "venue.PaperAdapter.Reports", func() {
		<-ctx.Done()
		close(stream)
	})
	return stream, nil
}

// AmendWith is the simulated venue's side of a registration amendment (account.SimulatedVenue). The cash and cost
// changes are journaled as one operation; commit posts the ledger side in the same transaction.
func (a *PaperAdapter) AmendWith(ctx context.Context, change account.PaperAmendment, commit func(ctx context.Context, venueCash dnum.Dec) error) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if change.Fee != nil && change.Fee.IsNegative() || change.Slippage != nil && (change.Slippage.IsNegative() || change.Slippage.GreaterThanOrEqual(dnum.NewFromInt(1))) || !a.cash.Add(change.CashDelta).IsPositive() {
		return errors.New("execution: invalid paper cash/costs")
	}
	if change.Fee != nil || change.Slippage != nil {
		for _, p := range a.positions {
			if p.steps != 0 {
				return account.ErrPaperNotFlat
			}
		}
		for _, order := range a.pending {
			if order.Open() {
				return account.ErrPaperNotFlat
			}
		}
	}
	return a.mutatePaperLocked(ctx, paperOperation{Kind: "amend", Amend: &change}, func(ctx context.Context) error {
		a.applyAmendLocked(change)
		return commit(ctx, a.cash)
	})
}

func (a *PaperAdapter) applyAmendLocked(change account.PaperAmendment) {
	a.cash = a.cash.Add(change.CashDelta)
	if change.Fee != nil {
		a.fee = *change.Fee
	}
	if change.Slippage != nil {
		a.slip = *change.Slippage
	}
}

// Costs are the fee and slippage rates the venue currently charges (they change by an amendment).
func (a *PaperAdapter) Costs() (fee, slippage dnum.Dec) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.fee, a.slip
}
