package execution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/rule"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// BanexgExecutionTransport binds the entire synchronous SDK invocation to the
// owner context, including SDK semaphore/retry waits before HTTP dispatch.
// An HTTP client timeout alone is insufficient (established against banexg
// v0.2.64; the gate stays version-independent). Plain SDK
// sessions fail startup until the composition supplies this verified binding.
type BanexgExecutionTransport interface {
	Verify(context.Context, banexg.BanExchange, AccountKey) (BanexgExecutionProof, error)
	Invoke(context.Context, func() error) error // joins the real call before returning, including cancellation
}

type BanexgExecutionProof struct {
	Account                   AccountKey
	EvidenceID                string
	ContextBound              bool
	StableClientID            bool
	QueryClientID             bool
	AuthoritativeNotFound     bool
	CompleteCumulativeReports bool
	CompleteAccountSnapshot   bool
	SettledCash               bool // normalized Asset.Total is settled cash, excluding unrealized PnL
	NetLinearPositions        bool
	// TwoSidedPositions proves the session reports long and short positions of one instrument separately
	// (with today's quantity where the exchange distinguishes it) and accepts banexg.ParamOffset.
	TwoSidedPositions bool
	PostOnly          bool // verified unified limit_maker rejection of marketable orders
}

type BanexgInstrument struct {
	Symbol     string
	Instrument Instrument
	// Leverage is the venue leverage declared for this instrument at account
	// registration. Zero leaves the venue setting untouched. A declared value
	// is applied once by ApplyLeverage before the account may send orders.
	Leverage int `json:",omitempty"`
	// MarginMode is the venue margin mode declared for this contract at account registration ("cross" or
	// "isolated", config margin_mode). Empty leaves the venue setting untouched. The adapter needs the venue's
	// banexg.MarginModeSetter capability for it and applies it with the leverage (ApplyLeverage), before the account
	// may send orders.
	MarginMode string `json:",omitempty"`
}

type BanexgAdapterConfig struct {
	Account     AccountKey
	Store       *Store
	Instruments []BanexgInstrument
	Transport   BanexgExecutionTransport
	// Absence must distinguish authoritative nonexistence from history-window,
	// pagination, backend and replication failures. Generic error codes do not.
	Absence  func(error) bool
	QuoteTTL time.Duration
}

type BanexgAdapter struct {
	exchange banexg.BanExchange
	config   BanexgAdapterConfig
	proof    BanexgExecutionProof
	byID     map[string]BanexgInstrument
	bySymbol map[string]Instrument
	store    atomic.Pointer[Store]
	// leveraged is true once every declared venue leverage has been applied,
	// or when no instrument declares one.
	leveraged atomic.Bool
}

func missingBanexgBinding(value any) bool {
	return value == nil || reflect.ValueOf(value).Kind() == reflect.Pointer && reflect.ValueOf(value).IsNil()
}

// NewBanexgAdapter performs read-only capability verification. It never creates
// or cancels an order and never derives safety guarantees from venue names or
// HasApi alone. All actual calls remain synchronous inside the owner gate.
func NewBanexgAdapter(ctx context.Context, exchange banexg.BanExchange, config BanexgAdapterConfig) (*BanexgAdapter, error) {
	for _, entry := range config.Instruments {
		if entry.Instrument.IsOption() {
			return nil, unsupported("live option execution (research/paper only: single-leg options are simulated by the account ledger in back-tests and dry runs; the shared account store has no lot attribution for option expiry, exercise or short margin, and multi-leg orders and portfolio margin are not modelled)", entry.Instrument.ID)
		}
		if entry.Instrument.RuleBound() && entry.Instrument.Rules == nil {
			return nil, fmt.Errorf("%w: %s", ErrRulesUnbound, entry.Instrument.ID)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if missingBanexgBinding(exchange) || missingBanexgBinding(config.Transport) || config.Store != nil && config.Store.Account() != config.Account || len(config.Instruments) == 0 {
		return nil, errors.New("execution: banexg requires an account store, units and verified context-bound transport")
	}
	if err := config.Account.Validate(); err != nil {
		return nil, err
	}
	if config.Store != nil && config.Store.Durability() != Durable {
		return nil, errors.New("execution: real venue adapter requires durable storage")
	}
	proof, err := config.Transport.Verify(ctx, exchange, config.Account)
	if err != nil || ctx.Err() != nil {
		return nil, errors.Join(err, ctx.Err())
	}
	if proof.Account != config.Account || !canonicalID(proof.EvidenceID) || !proof.ContextBound || !proof.StableClientID || !proof.QueryClientID || !proof.CompleteCumulativeReports || !proof.CompleteAccountSnapshot || !proof.SettledCash || !proof.NetLinearPositions {
		return nil, errors.New("execution: banexg execution/query/snapshot/transport capability is unproven")
	}
	if proof.AuthoritativeNotFound && config.Absence == nil {
		return nil, errors.New("execution: authoritative absence requires a proven classifier")
	}
	for _, api := range []string{banexg.ApiCreateOrder, banexg.ApiCancelOrder, banexg.ApiFetchOrder, banexg.ApiFetchOpenOrders, banexg.ApiFetchBalance, banexg.ApiFetchPositions, banexg.ApiFetchOrderBook} {
		if !exchange.HasApi(api, "") {
			return nil, fmt.Errorf("execution: banexg required API unavailable: %s", api)
		}
	}
	a := &BanexgAdapter{exchange: exchange, config: config, proof: proof, byID: make(map[string]BanexgInstrument), bySymbol: make(map[string]Instrument)}
	if config.Store != nil {
		a.store.Store(config.Store)
	}
	for _, entry := range config.Instruments {
		if err := entry.Instrument.Validate(); err != nil {
			return nil, err
		}
		if !canonicalID(entry.Symbol) {
			return nil, errors.New("execution: invalid banexg symbol mapping")
		}
		if entry.Instrument.SettlementCurrency != config.Account.SettlementDomain {
			// The account's strategy attribution, risk budget and venue cash reconciliation run in one
			// currency; the multi-currency cash book alone is not enough to trade it live.
			return nil, unsupported("live instrument settled in "+entry.Instrument.SettlementCurrency+" on an account whose settlement domain is "+config.Account.SettlementDomain, entry.Instrument.ID)
		}
		if entry.Instrument.Hedged() && !proof.TwoSidedPositions {
			return nil, unsupported("two-sided positions on a venue session without the TwoSidedPositions proof", entry.Instrument.ID)
		}
		if _, ok := a.byID[entry.Instrument.ID]; ok {
			return nil, errors.New("execution: duplicate banexg instrument")
		}
		if _, ok := a.bySymbol[entry.Symbol]; ok {
			return nil, errors.New("execution: duplicate banexg symbol")
		}
		a.byID[entry.Instrument.ID], a.bySymbol[entry.Symbol] = entry, entry.Instrument
	}
	declared, leverageDeclared := false, false
	for _, entry := range config.Instruments {
		if entry.Leverage < 0 || entry.Leverage > 125 {
			return nil, errors.New("execution: declared venue leverage must be between 1 and 125")
		}
		leverageDeclared = leverageDeclared || entry.Leverage > 0
		declared = declared || entry.Leverage > 0
		if entry.MarginMode != "" {
			if entry.MarginMode != banexg.MarginCross && entry.MarginMode != banexg.MarginIsolated {
				return nil, fmt.Errorf("execution: declared margin mode %q of %s must be %s or %s", entry.MarginMode, entry.Instrument.ID, banexg.MarginCross, banexg.MarginIsolated)
			}
			if entry.Instrument.IsSpot() {
				return nil, fmt.Errorf("execution: margin mode is declared only for margined instruments, not %s", entry.Instrument.ID)
			}
			if _, ok := exg.Capability[banexg.MarginModeSetter](exchange); !ok {
				if entry.MarginMode == banexg.MarginCross {
					// nothing to switch: a venue that cannot change the margin mode trades cross
					item := a.byID[entry.Instrument.ID]
					item.MarginMode = ""
					a.byID[entry.Instrument.ID] = item
					continue
				}
				return nil, fmt.Errorf("execution: margin_mode %s of %s is not supported: venue %s cannot switch the margin mode", entry.MarginMode, entry.Symbol, exg.VenueID(exchange))
			}
			declared = true
		}
	}
	if leverageDeclared && !exchange.HasApi(banexg.ApiSetLeverage, "") {
		return nil, errors.New("execution: declared venue leverage requires the SetLeverage API")
	}
	a.leveraged.Store(!declared)
	if a.config.QuoteTTL <= 0 {
		a.config.QuoteTTL = 2 * time.Second
	}
	return a, nil
}

// ApplyLeverage sets every declared instrument leverage at the venue, in
// instrument order. It must succeed once after the adapter is bound and before
// the account sends orders: Submit refuses orders until then, so a venue that
// kept a different leverage never receives an order sized for the declared one.
// Setting the same value again is harmless, so a restart simply reapplies it.
func (a *BanexgAdapter) ApplyLeverage(ctx context.Context) error {
	if a.leveraged.Load() {
		return nil
	}
	ids := make([]string, 0, len(a.byID))
	for id, entry := range a.byID {
		if entry.Leverage > 0 || entry.MarginMode != "" {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		entry := a.byID[id]
		if entry.MarginMode != "" {
			// the margin mode before the leverage: venues keep the leverage per margin mode
			setter, _ := exg.Capability[banexg.MarginModeSetter](a.exchange)
			err := a.invoke(ctx, func() error {
				if _, e := setter.SetMarginMode(entry.Symbol, entry.MarginMode, a.params(ctx)); e != nil {
					return e
				}
				return nil
			})
			if err != nil {
				return fmt.Errorf("execution: set venue margin mode %s for %s: %w", entry.MarginMode, id, err)
			}
		}
		if entry.Leverage == 0 {
			continue
		}
		err := a.invoke(ctx, func() error {
			if _, e := a.exchange.SetLeverage(float64(entry.Leverage), entry.Symbol, a.params(ctx)); e != nil {
				return e
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("execution: set venue leverage %d for %s: %w", entry.Leverage, id, err)
		}
	}
	a.leveraged.Store(true)
	return nil
}

// BindStore breaks the shared-service bootstrap cycle without opening a second
// database view. A published adapter cannot be rebound to another store/account.
func (a *BanexgAdapter) BindStore(store *Store) error {
	if store == nil || store.Account() != a.config.Account || store.Durability() != Durable {
		return errors.New("execution: adapter store/account mismatch")
	}
	if a.store.CompareAndSwap(nil, store) || a.store.Load() == store {
		return nil
	}
	return errors.New("execution: banexg adapter already bound to a different store")
}

// The pinned SDK does not prove complete native conditional recovery or the
// midpoint trigger reference. Creation support alone cannot enable delegation.
func (a *BanexgAdapter) NativeConditionalCapabilities() ConditionalCapabilities {
	return ConditionalCapabilities{}
}

func (a *BanexgAdapter) Capabilities() AdapterCapabilities {
	return AdapterCapabilities{PostOnly: a.proof.PostOnly, QueryClientID: a.proof.QueryClientID, AuthoritativeNotFound: a.proof.AuthoritativeNotFound, CumulativeReports: true}
}

func (a *BanexgAdapter) invoke(ctx context.Context, call func() error) error {
	if a.store.Load() == nil {
		return errors.New("execution: banexg adapter is not bound to its owner store")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := a.config.Transport.Invoke(ctx, call)
	if ctx.Err() != nil {
		return errors.Join(err, ctx.Err())
	}
	return err
}

func (a *BanexgAdapter) params(ctx context.Context) map[string]any {
	return map[string]any{banexg.ParamAccount: a.config.Account.Account, banexg.ParamRetry: 0, banexg.ParamContext: ctx}
}

// hedgedPositionSide names the position an order of a two-sided instrument opens or reduces (banexg.PosSideLong /
// banexg.PosSideShort); "" for any other instrument. An opening order buys long and sells short, a reducing one
// (an offset other than open, or a reduce-only order) sells long and buys short.
func hedgedPositionSide(intent OrderIntent) string {
	if !intent.Instrument.Hedged() {
		return ""
	}
	reducing := intent.ReduceOnly
	if intent.Offset != rule.OffsetNone {
		reducing = intent.Offset != rule.OffsetOpen
	}
	if (intent.Side == Buy) != reducing {
		return banexg.PosSideLong
	}
	return banexg.PosSideShort
}

func floatBoundary(value dnum.Dec) (float64, error) {
	n := value.InexactFloat64()
	if math.IsNaN(n) || math.IsInf(n, 0) || !dnum.NewFromFloat(n).Equal(value) {
		return 0, errors.New("execution: exact decimal cannot cross banexg float boundary")
	}
	return n, nil
}

func decimalBoundary(value float64) (dnum.Dec, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return dnum.Zero, errors.New("execution: nonfinite banexg numeric value")
	}
	return dnum.NewFromFloat(value), nil
}

// venueNotional turns banexg's Order.Cost (Filled x Average, no contract multiplier) into the settlement notional
// the ledger books: Notional(filled, average). Without it a lot-quoted contract (ContractSize 10) is booked at a
// tenth of its value and at a tenth of its price. An inverse contract's Cost is a face value, not price based, and
// is kept as reported.
func venueNotional(cost dnum.Dec, instrument Instrument) dnum.Dec {
	if instrument.IsInverse() || !instrument.ContractSize.IsPositive() {
		return cost
	}
	return cost.Mul(instrument.ContractSize)
}

func quantitySteps(value float64, instrument Instrument) (int64, error) {
	quantity, err := decimalBoundary(value)
	if err != nil {
		return 0, err
	}
	steps, remainder := quantity.QuoRem(instrument.QuantityStep, 0)
	if !remainder.IsZero() || steps.IsNegative() || steps.GreaterThan(dnum.NewFromInt(1<<63-1)) {
		return 0, errors.New("execution: banexg quantity is outside exact step lattice")
	}
	return steps.IntPart(), nil
}

func (a *BanexgAdapter) Submit(ctx context.Context, intent OrderIntent, clientID string) (SubmitReceipt, error) {
	if intent.Conditional != nil {
		return SubmitReceipt{}, errors.New("execution: banexg native conditional lifecycle is unproven")
	}
	if intent.Instrument.IsOption() {
		return SubmitReceipt{}, unsupported("live option execution (see ledgerSupports: back-test and dry-run only)", intent.Instrument.ID)
	}
	if !a.leveraged.Load() {
		// The host must apply declared leverage before publishing the account.
		return SubmitReceipt{}, errors.New("execution: declared venue leverage has not been applied")
	}
	entry, ok := a.byID[intent.Instrument.ID]
	if !ok {
		return SubmitReceipt{}, errors.New("execution: unmapped banexg instrument")
	}
	expected, _ := payload(entry.Instrument)
	actual, _ := payload(intent.Instrument)
	if expected != actual || intent.Steps <= 0 || intent.Side != Buy && intent.Side != Sell || intent.Limit.IsNegative() || !canonicalID(clientID) {
		return SubmitReceipt{}, errors.New("execution: invalid banexg frozen order/units/client ID")
	}
	if intent.PostOnly && (!intent.Limit.IsPositive() || !a.proof.PostOnly) {
		return SubmitReceipt{}, errors.New("execution: post-only venue support or limit is unproven")
	}
	amount, err := floatBoundary(dnum.NewFromInt(intent.Steps).Mul(intent.Instrument.QuantityStep))
	if err != nil {
		return SubmitReceipt{}, err
	}
	price, err := floatBoundary(intent.Limit)
	if err != nil {
		return SubmitReceipt{}, err
	}
	typeName := banexg.OdTypeMarket
	if intent.Limit.IsPositive() {
		typeName = banexg.OdTypeLimit
	}
	params := a.params(ctx)
	if intent.PostOnly {
		params[banexg.ParamPostOnly] = true
	}
	params[banexg.ParamClientOrderId] = clientID
	if intent.Offset != rule.OffsetNone {
		// open / close / close_today / close_yesterday from the ledger's split of the reduction
		params[banexg.ParamOffset] = intent.Offset.String()
	} else if !intent.Instrument.Hedged() {
		params[banexg.ParamReduceOnly] = intent.ReduceOnly
	}
	if side := hedgedPositionSide(intent); side != "" {
		// A two-sided position is addressed by its direction: banexg keeps the flag (offset or position side)
		// the venue has a field for
		params[banexg.ParamPositionSide] = side
	}
	var raw *banexg.Order
	err = a.invoke(ctx, func() error {
		var sdkErr error
		order, e := a.exchange.CreateOrder(entry.Symbol, typeName, string(intent.Side), amount, price, params)
		raw = order
		if e != nil {
			sdkErr = e
		}
		return sdkErr
	})
	if err != nil {
		if reason, refused := venueSubmitRefusal(ctx, err); refused {
			// The venue answered about this request and created nothing: a
			// zero-fill rejection without venue identity, not an unknown outcome.
			return SubmitReceipt{Rejected: true, Reason: reason}, nil
		}
		if throttled := venueSubmitThrottle(ctx, err); throttled != nil {
			return SubmitReceipt{}, throttled
		}
		return SubmitReceipt{}, err
	}
	if raw == nil || !canonicalID(raw.ID) || raw.ClientOrderID != clientID {
		return SubmitReceipt{}, errors.New("execution: banexg acknowledgement does not prove stable client identity")
	}
	// Creation acknowledgements often omit authoritative cumulative fees. They
	// establish only identity; all fills come from a subsequent complete query.
	return SubmitReceipt{ExchangeID: raw.ID, Rejected: raw.Status == banexg.OdStatusRejected}, nil
}

// venueSubmitRefusal reports whether a CreateOrder error proves the venue explicitly refused the request and
// created no order, and the refusal code (submit_policy.go). Only unified codes that banexg derives exclusively
// from a venue error response about the request itself qualify. Timeouts, network, cancellation, server errors,
// CodeExecutionUnknown, CodeDuplicateRequest (the order may exist), CodeParamInvalid (also raised locally) and
// unclassified CodeExchangeError stay uncertain. A cancelled/expired caller context never qualifies, as the
// response may have been lost.
func venueSubmitRefusal(ctx context.Context, err error) (string, bool) {
	if err == nil || ctx.Err() != nil {
		return "", false
	}
	var sdk *errs.Error
	if !errors.As(err, &sdk) {
		return "", false
	}
	switch sdk.Code {
	case errs.CodeInsufficientFunds:
		return RejectVenueInsufficient, true
	case errs.CodeInsufficientMargin:
		return RejectVenueMargin, true
	case errs.CodeRiskLimit:
		return RejectVenueRiskLimit, true
	case errs.CodePrecisionViolation:
		return RejectVenuePrecision, true
	case errs.CodeReduceOnlyRejected:
		return RejectVenueReduceOnly, true
	case errs.CodeOrderWouldTrigger:
		return RejectVenueWouldTrigger, true
	case errs.CodeSymbolInvalid, errs.CodeMarketUnavailable:
		return RejectVenueNotTradable, true
	case errs.CodeAccountRestricted:
		return RejectVenueAccount, true
	case errs.CodePositionModeConflict:
		return RejectVenuePositionMode, true
	case errs.CodeOrderRejected:
		return RejectVenueRefused, true
	}
	return "", false
}

// venueSubmitThrottle wraps a rate-limit / temporary-ban answer as *SubmitThrottled: banexg maps HTTP 429/418
// (and the venues' own quota codes) to these codes only when the venue answered that it did not process the
// request, so the same request can be sent again after a back-off.
func venueSubmitThrottle(ctx context.Context, err error) error {
	if err == nil || ctx.Err() != nil {
		return nil
	}
	var sdk *errs.Error
	if !errors.As(err, &sdk) {
		return nil
	}
	if sdk.Code == errs.CodeRateLimit || sdk.Code == errs.CodeTemporarilyBanned {
		throttled := &SubmitThrottled{Cause: err}
		if seconds, ok := sdk.Data.(int64); ok && seconds > 0 {
			throttled.RetryAfter = time.Duration(seconds) * time.Second
		}
		return throttled
	}
	return nil
}

func (a *BanexgAdapter) storedIdentity(ctx context.Context, clientID, exchangeID string) (StoredOrder, error) {
	var order StoredOrder
	store := a.store.Load()
	if store == nil {
		return order, errors.New("execution: banexg adapter store unbound")
	}
	err := store.commit(ctx, func(tx *storeTxn) error {
		var id string
		if err := tx.QueryRow(opFindVenueOrder, store.accountID, clientID, clientID, exchangeID, exchangeID).Scan(&id); err != nil {
			return err
		}
		var err error
		order, err = store.readOrder(ctx, tx, id)
		return err
	})
	if err != nil {
		return order, err
	}
	// A private stream report can outrun the submit receipt: an instantly filled
	// order is reported with its exchange ID before the receipt records it. A
	// matching client ID with no recorded exchange ID is then the same order;
	// the report is only a wake-up and recovery queries the venue for the
	// authoritative state. Two different recorded exchange IDs still conflict.
	if clientID != "" && clientID != order.ClientID || exchangeID != "" && order.ExchangeID != "" && exchangeID != order.ExchangeID {
		return order, errors.New("execution: conflicting banexg order identity")
	}
	if exchangeID != "" && order.ExchangeID == "" && (clientID == "" || clientID != order.ClientID) {
		return order, errors.New("execution: conflicting banexg order identity")
	}
	return order, nil
}

func (a *BanexgAdapter) Cancel(ctx context.Context, exchangeID string) (bool, error) {
	order, err := a.storedIdentity(ctx, "", exchangeID)
	if err != nil {
		return false, err
	}
	entry, ok := a.byID[order.Intent.Instrument.ID]
	if !ok {
		return false, errors.New("execution: unmapped banexg cancel instrument")
	}
	var raw *banexg.Order
	err = a.invoke(ctx, func() error {
		result, e := a.exchange.CancelOrder(exchangeID, entry.Symbol, a.params(ctx))
		raw = result
		if e != nil {
			return e
		}
		return nil
	})
	if err != nil {
		// The venue reports the order unknown or final (filled, cancelled,
		// expired): its state is settled by the caller's authoritative query.
		var sdk *errs.Error
		if ctx.Err() == nil && errors.As(err, &sdk) && (sdk.Code == errs.CodeOrderNotFound || sdk.Code == errs.CodeOrderNotCancelable) {
			return true, nil
		}
		return false, err
	}
	if raw == nil || raw.ID != exchangeID {
		return false, errors.New("execution: banexg cancel identity is incomplete")
	}
	return raw.Status == banexg.OdStatusCanceled || raw.Status == banexg.OdStatusExpired, nil
}

func (a *BanexgAdapter) Query(ctx context.Context, clientID, exchangeID string) (QueryResult, error) {
	order, err := a.storedIdentity(ctx, clientID, exchangeID)
	if err != nil {
		return QueryResult{}, err
	}
	entry, ok := a.byID[order.Intent.Instrument.ID]
	if !ok {
		return QueryResult{}, errors.New("execution: unmapped banexg query instrument")
	}
	params := a.params(ctx)
	params[banexg.ParamCompleteOrder] = true
	params[banexg.ParamClientOrderId] = clientID
	var raw *banexg.Order
	err = a.invoke(ctx, func() error {
		result, e := a.exchange.FetchOrder(entry.Symbol, exchangeID, params)
		raw = result
		if e != nil {
			return e
		}
		return nil
	})
	if err != nil {
		if a.proof.AuthoritativeNotFound && ctx.Err() == nil && a.config.Absence(err) {
			return QueryResult{Authoritative: true, Complete: true}, nil
		}
		return QueryResult{}, err
	}
	if raw == nil {
		return QueryResult{}, errors.New("execution: nil banexg query is inconclusive")
	}
	return a.orderSnapshot(raw, order)
}

func (a *BanexgAdapter) orderSnapshot(raw *banexg.Order, order StoredOrder) (QueryResult, error) {
	instrument := order.Intent.Instrument
	if raw.ID == "" || raw.ClientOrderID != order.ClientID || raw.Symbol != a.byID[instrument.ID].Symbol || raw.Side != string(order.Intent.Side) || order.ExchangeID != "" && raw.ID != order.ExchangeID {
		return QueryResult{}, errors.New("execution: banexg order snapshot identity mismatch")
	}
	amount, err := quantitySteps(raw.Amount, instrument)
	if err != nil || amount != order.Intent.Steps {
		return QueryResult{}, errors.New("execution: banexg order quantity mismatch")
	}
	filled, err := quantitySteps(raw.Filled, instrument)
	if err != nil || filled > amount {
		return QueryResult{}, errors.New("execution: banexg order fill quantity invalid")
	}
	cost, err := decimalBoundary(raw.Cost)
	if err != nil || cost.IsNegative() || filled > 0 && !cost.IsPositive() {
		return QueryResult{}, errors.New("execution: banexg cumulative cost incomplete")
	}
	cost = venueNotional(cost, instrument)
	fee := dnum.Zero
	if raw.Fee != nil {
		if raw.Fee.Currency != instrument.SettlementCurrency {
			return QueryResult{}, errors.New("execution: banexg fee lacks settlement currency normalization")
		}
		fee, err = decimalBoundary(raw.Fee.Cost)
		if err != nil {
			return QueryResult{}, err
		}
	} else if filled > 0 {
		return QueryResult{}, errors.New("execution: banexg cumulative fee incomplete")
	}
	switch raw.Status {
	case banexg.OdStatusOpen, banexg.OdStatusPartFilled, banexg.OdStatusFilled, banexg.OdStatusCanceled, banexg.OdStatusExpired, banexg.OdStatusRejected:
	default:
		return QueryResult{}, errors.New("execution: banexg order status incomplete")
	}
	if raw.Status == banexg.OdStatusFilled && filled != amount {
		return QueryResult{}, errors.New("execution: banexg terminal filled highwater incomplete")
	}
	price := order.Intent.Observation.Price
	if filled > 0 {
		price = cost.Div(instrument.Notional(filled, dnum.NewFromInt(1)))
	}
	if !price.IsPositive() {
		price = dnum.NewFromInt(1)
	} // zero-fill snapshot has no execution price
	atMS := raw.LastUpdateTimestamp
	if atMS == 0 {
		atMS = raw.Timestamp
	}
	if atMS < 0 {
		return QueryResult{}, errors.New("execution: invalid banexg update time")
	}
	// This external cumulative report identity predates framed internal IDs.
	// Preserve its dedup key across upgrades; its numeric tail has no '/' parts.
	eventID := "snapshot-" + legacyRebalanceID(raw.ID, "/", filled, "/", cost, "/", fee, "/", atMS)
	fill := FillReport{EventID: eventID, OrderID: order.Intent.ID, Steps: filled, Price: price, Cost: cost, Fee: fee, Cumulative: true, AuthoritativeSnapshot: true, AtMS: atMS}
	// The venue's own open/close flag is kept when it differs from the order's (a close the exchange booked
	// against today's or yesterday's quantity). banexg reports one fee amount per order, so the fee reaches the
	// ledger as a total: a rule-bound instrument's breakdown is the ledger's own computation, not the venue's.
	if reported, known := rule.ParseOffset(raw.Offset); known && reported != rule.OffsetNone && reported != order.Intent.Offset {
		fill.Offset = reported
	}
	receipt := SubmitReceipt{ExchangeID: raw.ID, Rejected: raw.Status == banexg.OdStatusRejected}
	if filled > 0 {
		receipt.Fills = []FillReport{fill}
	} else if !fee.IsZero() || !cost.IsZero() {
		return QueryResult{}, errors.New("execution: banexg fee/cost without fills requires external reconciliation")
	}
	return QueryResult{Found: true, Authoritative: true, Complete: true, Canceled: raw.Status == banexg.OdStatusCanceled || raw.Status == banexg.OdStatusExpired, Receipt: receipt}, nil
}

type BanexgStreamReport struct {
	OrderID              string // recovery wake-up only; streamed partial fee reports never mutate books
	UnassignedExchangeID string
	ExternalOrder        *ExternalOrderHint
	AccountChanged       bool // wake-up only; balances/positions require an authoritative snapshot
	Err                  error
}

// Reports translates private trade/status, balance and position updates into recovery hints.
// The account owner queries authoritative cumulative snapshots before accounting.
// Unknown/manual identities are explicit unassigned events requiring a freeze.
func (a *BanexgAdapter) Reports(ctx context.Context) (<-chan BanexgStreamReport, error) {
	if !a.exchange.HasApi(banexg.ApiWatchMyTrades, "") {
		return nil, errors.New("execution: banexg private reports unsupported")
	}
	streamCtx, cancel := context.WithCancel(ctx)
	var input chan *banexg.MyTrade
	var balances chan *banexg.Balances
	var positions chan []*banexg.Position
	err := a.invoke(streamCtx, func() error {
		stream, e := a.exchange.WatchMyTrades(a.params(streamCtx))
		input = stream
		if e != nil {
			return e
		}
		if input == nil {
			return errors.New("execution: nil banexg private report stream")
		}
		if a.exchange.HasApi(banexg.ApiWatchBalance, "") {
			balances, e = a.exchange.WatchBalance(a.params(streamCtx))
			if e != nil {
				return e
			}
			if balances == nil {
				return errors.New("execution: nil banexg private balance stream")
			}
		}
		if a.exchange.HasApi(banexg.ApiWatchPositions, "") {
			positions, e = a.exchange.WatchPositions(a.params(streamCtx))
			if e != nil {
				return e
			}
			if positions == nil {
				return errors.New("execution: nil banexg private position stream")
			}
		}
		return nil
	})
	if err != nil {
		cancel()
		return nil, err
	}
	output := make(chan BanexgStreamReport, 64)
	go func() {
		defer close(output)
		defer cancel()
		emit := func(report BanexgStreamReport) bool {
			select {
			case output <- report:
				return true
			case <-streamCtx.Done():
				return false
			}
		}
		for {
			select {
			case <-streamCtx.Done():
				return
			case position, ok := <-positions:
				if !ok {
					emit(BanexgStreamReport{Err: errors.New("execution: banexg private position stream closed; reconcile before admission")})
					return
				}
				// Position pushes can be partial, mutable or out of order. Do not
				// inspect their fields or overwrite the ledger with pushed quantities.
				if position == nil {
					if !emit(BanexgStreamReport{Err: errors.New("execution: nil banexg private position report")}) {
						return
					}
				} else if !emit(BanexgStreamReport{AccountChanged: true}) {
					return
				}
			case balance, ok := <-balances:
				if !ok {
					emit(BanexgStreamReport{Err: errors.New("execution: banexg private balance stream closed; reconcile before admission")})
					return
				}
				if balance == nil {
					if !emit(BanexgStreamReport{Err: errors.New("execution: nil banexg private balance report")}) {
						return
					}
				} else if !emit(BanexgStreamReport{AccountChanged: true}) {
					return
				}
			case trade, ok := <-input:
				if !ok {
					emit(BanexgStreamReport{Err: errors.New("execution: banexg private stream closed; reconcile before admission")})
					return
				}
				report := BanexgStreamReport{}
				if trade == nil {
					report.Err = errors.New("execution: nil banexg private report")
				} else {
					stored, err := a.storedIdentity(streamCtx, trade.ClientID, trade.Order)
					if err != nil {
						report.UnassignedExchangeID = trade.Order
						report.Err = err
						if errors.Is(err, sql.ErrNoRows) && canonicalID(trade.Order) && canonicalID(trade.Symbol) {
							report.ExternalOrder = &ExternalOrderHint{Symbol: trade.Symbol, ExchangeID: trade.Order, ClientID: trade.ClientID}
						}
					} else {
						report.OrderID = stored.Intent.ID
					}
				}
				if !emit(report) {
					return
				}
			}
		}
	}()
	return output, nil
}

func (a *BanexgAdapter) fetchAccount(ctx context.Context) (*banexg.Balances, []*banexg.Position, []*banexg.Order, error) {
	var balances *banexg.Balances
	var positions []*banexg.Position
	var orders []*banexg.Order
	err := a.invoke(ctx, func() error {
		var e error
		balanceParams := a.params(ctx)
		balanceParams[banexg.ParamSettledCash] = true
		b, be := a.exchange.FetchBalance(balanceParams)
		balances = b
		if be != nil {
			return be
		}
		p, pe := a.exchange.FetchPositions(nil, a.params(ctx))
		positions = p
		if pe != nil {
			return pe
		}
		params := a.params(ctx)
		params[banexg.ParamFullSnapshot] = true
		o, oe := a.exchange.FetchOpenOrders("", 0, 0, params)
		orders = o
		if oe != nil {
			e = oe
		}
		return e
	})
	return balances, positions, orders, err
}

func (a *BanexgAdapter) Snapshot(ctx context.Context) (VenueSnapshot, error) {
	balances, positions, orders, err := a.fetchAccount(ctx)
	if err != nil {
		return VenueSnapshot{}, err
	}
	if balances == nil {
		return VenueSnapshot{}, errors.New("execution: banexg balance snapshot absent")
	}
	cashValue, ok := balances.Total[a.config.Account.SettlementDomain]
	if !ok {
		return VenueSnapshot{}, errors.New("execution: banexg settled cash absent")
	}
	cash, err := decimalBoundary(cashValue)
	if err != nil {
		return VenueSnapshot{}, err
	}
	result := VenueSnapshot{Cash: cash.String(), Positions: make(map[string]int64)}
	for _, position := range positions {
		if position == nil {
			return VenueSnapshot{}, errors.New("execution: nil banexg position")
		}
		if position.Contracts <= 0 {
			continue
		}
		instrument, ok := a.bySymbol[position.Symbol]
		if !ok {
			return VenueSnapshot{}, errors.New("execution: unexplained banexg position instrument")
		}
		if position.Hedged && !instrument.Hedged() {
			return VenueSnapshot{}, errors.New("execution: two-sided venue position on a one-way instrument")
		}
		steps, err := quantitySteps(position.Contracts, instrument)
		if err != nil {
			return VenueSnapshot{}, err
		}
		today, err := quantitySteps(position.Today, instrument)
		if err != nil || today > steps {
			return VenueSnapshot{}, errors.Join(err, errors.New("execution: invalid banexg today quantity"))
		}
		short := position.Side == banexg.PosSideShort
		if !short && position.Side != banexg.PosSideLong && steps != 0 {
			return VenueSnapshot{}, errors.New("execution: unknown banexg position direction")
		}
		// The today/yesterday split is authoritative only where the instrument's rules distinguish it.
		side := &VenueSide{Total: steps, Today: today, TodayKnown: instrument.UsesOffsets()}
		buckets := result.Buckets[instrument.ID]
		if short && buckets.Short != nil || !short && buckets.Long != nil || !instrument.Hedged() && (buckets.Long != nil || buckets.Short != nil) {
			return VenueSnapshot{}, errors.New("execution: duplicate banexg position")
		}
		if short {
			buckets.Short, steps = side, -steps
		} else {
			buckets.Long = side
		}
		if result.Buckets == nil {
			result.Buckets = make(map[string]VenuePosition)
		}
		result.Buckets[instrument.ID] = buckets
		result.Positions[instrument.ID] += steps
	}
	for _, raw := range orders {
		if raw == nil || !canonicalID(raw.ID) {
			return VenueSnapshot{}, errors.New("execution: incomplete banexg open inventory")
		}
		stored, err := a.storedIdentity(ctx, raw.ClientOrderID, raw.ID)
		if errors.Is(err, sql.ErrNoRows) {
			result.OpenOrders = append(result.OpenOrders, QueryResult{Found: true, Authoritative: true, Complete: true, Receipt: SubmitReceipt{ExchangeID: raw.ID}})
			continue
		}
		if err != nil {
			return VenueSnapshot{}, err
		}
		// Open-order inventory may omit cumulative fee/cost fields. Re-query
		// known orders with the complete-order contract before reconciliation.
		query, err := a.Query(ctx, stored.ClientID, raw.ID)
		if err != nil {
			return VenueSnapshot{}, err
		}
		result.OpenOrders = append(result.OpenOrders, query)
	}
	return result, nil
}

// MigrationSnapshot exposes exact normalized actual basis and cumulative
// highwaters for the transactional importer. Unknown symbols and hedge modes
// fail closed; no legacy order is claimed by inspecting its symbol alone.
func (a *BanexgAdapter) MigrationSnapshot(ctx context.Context) (LegacyVenueSnapshot, error) {
	balances, positions, orders, err := a.fetchAccount(ctx)
	if err != nil {
		return LegacyVenueSnapshot{}, err
	}
	if balances == nil {
		return LegacyVenueSnapshot{}, errors.New("execution: migration balance absent")
	}
	value, ok := balances.Total[a.config.Account.SettlementDomain]
	if !ok {
		return LegacyVenueSnapshot{}, errors.New("execution: migration settled cash absent")
	}
	cash, err := decimalBoundary(value)
	if err != nil {
		return LegacyVenueSnapshot{}, err
	}
	result := LegacyVenueSnapshot{Complete: true, AccountCash: cash, AtMS: time.Now().UnixMilli()}
	seen := make(map[string]bool)
	for _, raw := range positions {
		if raw == nil {
			return LegacyVenueSnapshot{}, errors.New("execution: migration position absent")
		}
		instrument, ok := a.bySymbol[raw.Symbol]
		if !ok || raw.Hedged || seen[instrument.ID] {
			return LegacyVenueSnapshot{}, errors.New("execution: migration position identity/mode incomplete")
		}
		seen[instrument.ID] = true
		steps, err := quantitySteps(raw.Contracts, instrument)
		if err != nil {
			return LegacyVenueSnapshot{}, err
		}
		if steps == 0 {
			continue
		}
		contractSize, err := decimalBoundary(raw.ContractSize)
		if err != nil || !contractSize.Equal(instrument.ContractSize) {
			return LegacyVenueSnapshot{}, errors.New("execution: migration position contract units incomplete")
		}
		price, err := decimalBoundary(raw.EntryPrice)
		if err != nil || !price.IsPositive() {
			return LegacyVenueSnapshot{}, errors.New("execution: migration actual cost basis incomplete")
		}
		basis := instrument.Notional(steps, price)
		if raw.Side == banexg.PosSideShort {
			steps = -steps
		} else if raw.Side != banexg.PosSideLong {
			return LegacyVenueSnapshot{}, errors.New("execution: migration position direction incomplete")
		}
		result.Positions = append(result.Positions, VirtualLot{Instrument: instrument, SignedSteps: steps, CostBasis: basis})
	}
	for _, raw := range orders {
		if raw == nil || !canonicalID(raw.ID) || !canonicalID(raw.ClientOrderID) {
			return LegacyVenueSnapshot{}, errors.New("execution: migration open order identity incomplete")
		}
		instrument, ok := a.bySymbol[raw.Symbol]
		if !ok {
			return LegacyVenueSnapshot{}, errors.New("execution: migration unexplained order instrument")
		}
		steps, err := quantitySteps(raw.Amount, instrument)
		if err != nil {
			return LegacyVenueSnapshot{}, err
		}
		filled, err := quantitySteps(raw.Filled, instrument)
		if err != nil || filled >= steps {
			return LegacyVenueSnapshot{}, errors.New("execution: migration active order highwater invalid")
		}
		cost, err := decimalBoundary(raw.Cost)
		if err != nil || cost.IsNegative() || filled > 0 && !cost.IsPositive() {
			return LegacyVenueSnapshot{}, errors.New("execution: migration order cost incomplete")
		}
		cost = venueNotional(cost, instrument)
		fee := dnum.Zero
		if raw.Fee != nil {
			if raw.Fee.Currency != instrument.SettlementCurrency {
				return LegacyVenueSnapshot{}, errors.New("execution: migration fee currency incomplete")
			}
			fee, err = decimalBoundary(raw.Fee.Cost)
			if err != nil {
				return LegacyVenueSnapshot{}, err
			}
		} else if filled > 0 {
			return LegacyVenueSnapshot{}, errors.New("execution: migration cumulative fee absent")
		}
		if raw.Side != banexg.OdSideBuy && raw.Side != banexg.OdSideSell {
			return LegacyVenueSnapshot{}, errors.New("execution: migration order side incomplete")
		}
		if raw.Status != banexg.OdStatusOpen && raw.Status != banexg.OdStatusPartFilled {
			return LegacyVenueSnapshot{}, errors.New("execution: migration snapshot contains nonactive order")
		}
		result.OpenOrders = append(result.OpenOrders, LegacyVenueOrder{ExchangeID: raw.ID, ClientID: raw.ClientOrderID, Instrument: instrument.ID, Side: OrderSide(raw.Side), Steps: steps, FilledSteps: filled, Cost: cost, Fee: fee})
	}
	return result, nil
}

// Observe fetches a real bid/ask book. It never substitutes mark/last price or
// an archive/paper price. Callers serialize this read-only operation with the
// same owner network gate and stamp the decision after receipt.
func (a *BanexgAdapter) Observe(ctx context.Context, instrumentID string) (VisibleQuote, error) {
	entry, ok := a.byID[instrumentID]
	if !ok {
		return VisibleQuote{}, errors.New("execution: unmapped banexg quote instrument")
	}
	var book *banexg.OrderBook
	err := a.invoke(ctx, func() error {
		result, e := a.exchange.FetchOrderBook(entry.Symbol, 1, a.params(ctx))
		book = result
		if e != nil {
			return e
		}
		return nil
	})
	if err != nil {
		return VisibleQuote{}, err
	}
	received := time.Now().UnixMilli()
	var observed int64
	fresh := false
	if book != nil {
		observed, fresh = observedBookMS(book.TimeStamp, received, a.config.QuoteTTL)
	}
	if book == nil || book.Symbol != entry.Symbol || book.Bids == nil || book.Asks == nil || len(book.Bids.Price) == 0 || len(book.Asks.Price) == 0 || !fresh {
		return VisibleQuote{}, errors.New("execution: incomplete banexg bid/ask quote")
	}
	bid, err := decimalBoundary(book.Bids.Price[0])
	if err != nil {
		return VisibleQuote{}, err
	}
	ask, err := decimalBoundary(book.Asks.Price[0])
	if err != nil {
		return VisibleQuote{}, err
	}
	if !bid.IsPositive() || ask.LessThan(bid) {
		return VisibleQuote{}, errors.New("execution: invalid banexg bid/ask spread")
	}
	return VisibleQuote{Bid: bid, Ask: ask, AtMS: observed, ReceivedMS: received, ValidUntilMS: observed + a.config.QuoteTTL.Milliseconds()}, nil
}
