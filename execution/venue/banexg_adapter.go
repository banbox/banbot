package venue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"

	"math"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/internal/startfail"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// BanexgExecutionTransport binds the entire synchronous SDK invocation to the
// owner context, including SDK semaphore/retry waits before HTTP dispatch.
// An HTTP client timeout alone is insufficient (established against banexg
// v0.2.64; the gate stays version-independent). Plain SDK
// sessions fail startup until the composition supplies this verified binding.
type BanexgExecutionTransport interface {
	Verify(context.Context, banexg.Venue, ledger.AccountKey) (BanexgExecutionProof, error)
	Invoke(context.Context, func() error) error // joins the real call before returning, including cancellation
}

type BanexgExecutionProof struct {
	Account                   ledger.AccountKey
	EvidenceID                string
	ContextBound              bool
	StableClientID            bool
	QueryClientID             bool
	AuthoritativeNotFound     bool
	CompleteCumulativeReports bool
	CompleteAccountSnapshot   bool
	SettledCash               bool // normalized Asset.Total is settled cash, excluding unrealized PnL
	NetLinearPositions        bool
	// TwoSidedPositions proves the session reports long and short positions of one instrument separately (with
	// today's quantity where the exchange distinguishes it) and takes the position side or banexg.ParamOffset of
	// every order: the venue account is in hedge mode. Every margined instrument of such a session must be
	// two-sided (Instrument.Hedged), as the venue refuses an order of a net instrument.
	TwoSidedPositions bool
	PostOnly          bool // verified unified limit_maker rejection of marketable orders
}

type BanexgInstrument struct {
	Symbol     string
	Instrument ledger.Instrument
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
	Account     ledger.AccountKey
	Store       *storepkg.Store
	Instruments []BanexgInstrument
	Transport   BanexgExecutionTransport
	// Absence must distinguish authoritative nonexistence from history-window,
	// pagination, backend and replication failures. Generic error codes do not.
	Absence  func(error) bool
	QuoteTTL time.Duration
	// NowMS is the receipt clock for venue quotes, funding windows and migration snapshots (Unix ms). Nil
	// reads the system clock: the adapter talks to a live venue, whose timestamps are wall time.
	NowMS func() int64
}

// wallNow is the venue package's only wall-clock read. Live venue I/O (quote freshness against venue stamps,
// websocket refresh pacing, funding windows) is wall time by nature and never runs on the simulated clock.
func wallNow() time.Time { return time.Now() }

func (a *BanexgAdapter) nowMS() int64 {
	if a.config.NowMS != nil {
		return a.config.NowMS()
	}
	return wallNow().UnixMilli()
}

type BanexgAdapter struct {
	clock    venueClock // the venue clock offset of the adapter's exchange (clock.go)
	exchange banexg.Venue
	config   BanexgAdapterConfig
	proof    BanexgExecutionProof
	byID     map[string]BanexgInstrument
	bySymbol map[string]ledger.Instrument
	store    atomic.Pointer[storepkg.Store]
	// leveraged is true once every declared venue leverage has been applied,
	// or when no instrument declares one.
	leveraged atomic.Bool
	// feeMu guards the list of orders awaiting a fee (banexg_fees.go) and its retry times.
	feeMu      sync.Mutex
	feeRetries map[string]feeRetry
	// rates caches the minute prices that value fees charged in another asset (banexg_fee.go).
	rates sync.Map
}

func missingBanexgBinding(value any) bool {
	return value == nil || reflect.ValueOf(value).Kind() == reflect.Pointer && reflect.ValueOf(value).IsNil()
}

// NewBanexgAdapter performs read-only capability verification. It never creates
// or cancels an order and never derives safety guarantees from venue names or
// HasApi alone. All actual calls remain synchronous inside the owner gate.
func NewBanexgAdapter(ctx context.Context, exchange banexg.Venue, config BanexgAdapterConfig) (*BanexgAdapter, error) {
	proof, err := verifyBanexgSession(ctx, exchange, config)
	if err != nil {
		return nil, err
	}
	a := &BanexgAdapter{exchange: exchange, config: config, proof: proof, byID: make(map[string]BanexgInstrument), bySymbol: make(map[string]ledger.Instrument)}
	if config.Store != nil {
		a.store.Store(config.Store)
	}
	if err := a.indexInstruments(); err != nil {
		return nil, err
	}
	declared, leverageDeclared, err := a.resolveLeverageDeclarations()
	if err != nil {
		return nil, err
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

// verifyBanexgSession checks the configuration, runs the transport proof and requires every API and
// capability a real venue adapter depends on.
func verifyBanexgSession(ctx context.Context, exchange banexg.Venue, config BanexgAdapterConfig) (BanexgExecutionProof, error) {
	for _, entry := range config.Instruments {
		if entry.Instrument.RuleBound() && entry.Instrument.Rules == nil {
			return BanexgExecutionProof{}, fmt.Errorf("%w: %s", ledger.ErrRulesUnbound, entry.Instrument.ID)
		}
	}
	if err := ctx.Err(); err != nil {
		return BanexgExecutionProof{}, err
	}
	if missingBanexgBinding(exchange) || missingBanexgBinding(config.Transport) || config.Store != nil && config.Store.Account() != config.Account || len(config.Instruments) == 0 {
		return BanexgExecutionProof{}, errors.New("execution: banexg requires an account store, units and verified context-bound transport")
	}
	if err := config.Account.Validate(); err != nil {
		return BanexgExecutionProof{}, err
	}
	if config.Store != nil && config.Store.Durability() != storepkg.Durable {
		return BanexgExecutionProof{}, errors.New("execution: real venue adapter requires durable storage")
	}
	proof, err := config.Transport.Verify(ctx, exchange, config.Account)
	if err != nil || ctx.Err() != nil {
		return BanexgExecutionProof{}, errors.Join(err, ctx.Err())
	}
	if proof.Account != config.Account || !ledger.CanonicalID(proof.EvidenceID) || !proof.ContextBound || !proof.StableClientID || !proof.QueryClientID || !proof.CompleteCumulativeReports || !proof.CompleteAccountSnapshot || !proof.SettledCash || !proof.NetLinearPositions {
		return BanexgExecutionProof{}, errors.New("execution: banexg execution/query/snapshot/transport capability is unproven")
	}
	if proof.AuthoritativeNotFound && config.Absence == nil {
		return BanexgExecutionProof{}, errors.New("execution: authoritative absence requires a proven classifier")
	}
	for _, api := range []string{banexg.ApiCreateOrder, banexg.ApiCancelOrder, banexg.ApiFetchOrder, banexg.ApiFetchOpenOrders, banexg.ApiFetchBalance, banexg.ApiFetchPositions, banexg.ApiFetchOrderBook} {
		if !exchange.HasApi(api, "") {
			return BanexgExecutionProof{}, fmt.Errorf("execution: banexg required API unavailable: %s", api)
		}
	}
	return proof, nil
}

// indexInstruments validates the configured instruments and indexes them by ID and symbol.
func (a *BanexgAdapter) indexInstruments() error {
	for _, entry := range a.config.Instruments {
		if err := entry.Instrument.Validate(); err != nil {
			return err
		}
		if !ledger.CanonicalID(entry.Symbol) {
			return errors.New("execution: invalid banexg symbol mapping")
		}
		if entry.Instrument.SettlementCurrency != a.config.Account.SettlementDomain {
			// The account's strategy attribution, risk budget and venue cash reconciliation run in one
			// currency; the multi-currency cash book alone is not enough to trade it live.
			return ledger.Unsupported("live instrument settled in "+entry.Instrument.SettlementCurrency+" on an account whose settlement domain is "+a.config.Account.SettlementDomain, entry.Instrument.ID)
		}
		if entry.Instrument.IsInverse() {
			// dry_run sizes, prices and values inverse contracts; no venue's real order, fill and fee reports of one
			// have been verified against the ledger
			return startfail.Refuse(ledger.Unsupported("real trading of an inverse (coin-margined) contract is not verified; run it in dry_run", entry.Instrument.ID),
				"inverse_real_trading", map[string]any{"instrument": entry.Instrument.ID})
		}
		if entry.Instrument.Hedged() && !a.proof.TwoSidedPositions {
			return ledger.Unsupported("two-sided positions on a venue session without the TwoSidedPositions proof", entry.Instrument.ID)
		}
		if a.proof.TwoSidedPositions && !entry.Instrument.Hedged() && perpetualValuation(entry.Instrument.Valuation) {
			// the venue account is in hedge mode and refuses an order without its position side: a net
			// instrument would be refused on every order (and its venue positions rejected as two-sided)
			return ledger.Unsupported("a net (one-way) instrument on a venue account in hedge mode: set accounts.<name>.position_mode to hedge or auto, or switch the account to one-way mode", entry.Instrument.ID)
		}
		if _, ok := a.byID[entry.Instrument.ID]; ok {
			return errors.New("execution: duplicate banexg instrument")
		}
		if _, ok := a.bySymbol[entry.Symbol]; ok {
			return errors.New("execution: duplicate banexg symbol")
		}
		a.byID[entry.Instrument.ID], a.bySymbol[entry.Symbol] = entry, entry.Instrument
	}
	return nil
}

// resolveLeverageDeclarations checks the declared leverage/margin mode of every instrument. declared
// reports whether the venue must be configured before orders are sent.
func (a *BanexgAdapter) resolveLeverageDeclarations() (declared, leverageDeclared bool, err error) {
	for _, entry := range a.config.Instruments {
		if entry.Leverage < 0 || entry.Leverage > 125 {
			return false, false, errors.New("execution: declared venue leverage must be between 1 and 125")
		}
		leverageDeclared = leverageDeclared || entry.Leverage > 0
		declared = declared || entry.Leverage > 0
		if entry.MarginMode != "" {
			if entry.MarginMode != banexg.MarginCross && entry.MarginMode != banexg.MarginIsolated {
				return false, false, fmt.Errorf("execution: declared margin mode %q of %s must be %s or %s", entry.MarginMode, entry.Instrument.ID, banexg.MarginCross, banexg.MarginIsolated)
			}
			if entry.Instrument.IsSpot() {
				return false, false, fmt.Errorf("execution: margin mode is declared only for margined instruments, not %s", entry.Instrument.ID)
			}
			if _, ok := exgvenue.Capability[banexg.MarginModeSetter](a.exchange); !ok {
				if entry.MarginMode == banexg.MarginCross {
					// nothing to switch: a venue that cannot change the margin mode trades cross
					item := a.byID[entry.Instrument.ID]
					item.MarginMode = ""
					a.byID[entry.Instrument.ID] = item
					continue
				}
				return false, false, fmt.Errorf("execution: margin_mode %s of %s is not supported: venue %s cannot switch the margin mode", entry.MarginMode, entry.Symbol, exgvenue.VenueID(a.exchange))
			}
			declared = true
		}
	}
	return declared, leverageDeclared, nil
}

// ApplyLeverage sets every declared instrument leverage at the venue, in
// instrument order. It must succeed once after the adapter is bound and before
// the account sends orders: Submit refuses orders until then, so a venue that
// kept a different leverage never receives an order sized for the declared one.
// Setting the same value again is harmless, so a restart simply reapplies it.
// Bound reports whether the receiver is non-nil.
func (a *BanexgAdapter) Bound() bool { return a != nil }

func (a *BanexgAdapter) ApplyLeverage(ctx context.Context) error {
	if botlease.Process().Superseded() {
		return botlease.ErrSuperseded
	}
	if a.leveraged.Load() {
		return nil
	}
	ids := make([]string, 0, len(a.byID))
	for id, entry := range a.byID {
		// options have no venue leverage or margin mode to set (banexg refuses them)
		if (entry.Leverage > 0 || entry.MarginMode != "") && !entry.Instrument.IsOption() {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		entry := a.byID[id]
		if entry.MarginMode != "" {
			// the margin mode before the leverage: venues keep the leverage per margin mode
			setter, _ := exgvenue.Capability[banexg.MarginModeSetter](a.exchange)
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
			setter, e := exgvenue.Require[banexg.LeverageSetter](a.exchange)
			if e != nil {
				return e
			}
			if _, e = setter.SetLeverage(float64(entry.Leverage), entry.Symbol, a.params(ctx)); e != nil {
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
func (a *BanexgAdapter) BindStore(store *storepkg.Store) error {
	if store == nil || store.Account() != a.config.Account || store.Durability() != storepkg.Durable {
		return errors.New("execution: adapter store/account mismatch")
	}
	if a.store.CompareAndSwap(nil, store) || a.store.Load() == store {
		return nil
	}
	return errors.New("execution: banexg adapter already bound to a different store")
}

// The pinned SDK does not prove complete native conditional recovery or the
// midpoint trigger reference. Creation support alone cannot enable delegation.
func (a *BanexgAdapter) NativeConditionalCapabilities() ledger.ConditionalCapabilities {
	return ledger.ConditionalCapabilities{}
}

func (a *BanexgAdapter) Capabilities() ledger.AdapterCapabilities {
	return ledger.AdapterCapabilities{PostOnly: a.proof.PostOnly, QueryClientID: a.proof.QueryClientID, AuthoritativeNotFound: a.proof.AuthoritativeNotFound, CumulativeReports: true}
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
func hedgedPositionSide(intent ledger.OrderIntent) string {
	if !intent.Instrument.Hedged() {
		return ""
	}
	reducing := intent.ReduceOnly
	if intent.Offset != rule.OffsetNone {
		reducing = intent.Offset != rule.OffsetOpen
	}
	if (intent.Side == ledger.Buy) != reducing {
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

// venueNotional turns banexg's Order.Cost into the settlement notional the ledger books: Notional(filled,
// average). A linear Cost is Filled x Average without the contract multiplier (a lot-quoted contract, ContractSize
// 10, would be booked at a tenth of its value and price); an inverse Cost is the quote face value of the fills,
// not an amount in the settlement currency, so the notional is computed from the average fill price.
func venueNotional(cost, average dnum.Dec, filled int64, instrument ledger.Instrument) dnum.Dec {
	if instrument.IsInverse() {
		return instrument.Notional(filled, average)
	}
	if !instrument.ContractSize.IsPositive() {
		return cost
	}
	return cost.Mul(instrument.ContractSize)
}

func quantitySteps(value float64, instrument ledger.Instrument) (int64, error) {
	// banexg states contract quantities as contracts x contract size, and that float product can miss the decimal
	// it stands for in the last bit (300 x 0.0001 = 0.030000000000000002): 15 significant digits are exact
	if rounded, err := strconv.ParseFloat(strconv.FormatFloat(value, 'g', 15, 64), 64); err == nil {
		value = rounded
	}
	quantity, err := ledger.DecimalBoundary(value)
	if err != nil {
		return 0, err
	}
	steps, remainder := quantity.QuoRem(instrument.QuantityStep, 0)
	if !remainder.IsZero() || steps.IsNegative() || steps.GreaterThan(dnum.NewFromInt(1<<63-1)) {
		return 0, errors.New("execution: banexg quantity is outside exact step lattice")
	}
	return steps.IntPart(), nil
}

func (a *BanexgAdapter) Submit(ctx context.Context, intent ledger.OrderIntent, clientID string) (ledger.SubmitReceipt, error) {
	if intent.Conditional != nil {
		return ledger.SubmitReceipt{}, errors.New("execution: banexg native conditional lifecycle is unproven")
	}
	if !a.leveraged.Load() {
		// The host must apply declared leverage before publishing the account.
		return ledger.SubmitReceipt{}, errors.New("execution: declared venue leverage has not been applied")
	}
	entry, ok := a.byID[intent.Instrument.ID]
	if !ok {
		return ledger.SubmitReceipt{}, errors.New("execution: unmapped banexg instrument")
	}
	expected, _ := ledger.Payload(entry.Instrument)
	actual, _ := ledger.Payload(intent.Instrument)
	if expected != actual || intent.Steps <= 0 || intent.Side != ledger.Buy && intent.Side != ledger.Sell || intent.Limit.IsNegative() || !ledger.CanonicalID(clientID) {
		return ledger.SubmitReceipt{}, errors.New("execution: invalid banexg frozen order/units/client ID")
	}
	if intent.PostOnly && (!intent.Limit.IsPositive() || !a.proof.PostOnly) {
		return ledger.SubmitReceipt{}, errors.New("execution: post-only venue support or limit is unproven")
	}
	amount, err := floatBoundary(dnum.NewFromInt(intent.Steps).Mul(intent.Instrument.QuantityStep))
	if err != nil {
		return ledger.SubmitReceipt{}, err
	}
	price, err := floatBoundary(intent.Limit)
	if err != nil {
		return ledger.SubmitReceipt{}, err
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
		trader, e := exgvenue.Require[banexg.OrderTrader](a.exchange)
		if e != nil {
			return e
		}
		order, e := trader.CreateOrder(entry.Symbol, typeName, string(intent.Side), amount, price, params)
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
			return ledger.SubmitReceipt{Rejected: true, Reason: reason}, nil
		}
		if throttled := venueSubmitThrottle(ctx, err); throttled != nil {
			return ledger.SubmitReceipt{}, throttled
		}
		return ledger.SubmitReceipt{}, err
	}
	if raw == nil || !ledger.CanonicalID(raw.ID) || raw.ClientOrderID != clientID {
		return ledger.SubmitReceipt{}, errors.New("execution: banexg acknowledgement does not prove stable client identity")
	}
	// Creation acknowledgements often omit authoritative cumulative fees. They
	// establish only identity; all fills come from a subsequent complete query.
	return ledger.SubmitReceipt{ExchangeID: raw.ID, Rejected: raw.Status == banexg.OdStatusRejected}, nil
}

// venueSubmitRefusal reports whether a CreateOrder error proves the venue explicitly refused the request and
// created no order, and the refusal code (submit_policy.go). Only unified codes that banexg derives exclusively
// from a venue error response about the request itself qualify. Timeouts, network, cancellation, server errors,
// CodeExecutionUnknown, CodeDuplicateRequest (the order may exist), CodeParamInvalid (also raised locally) and
// unclassified CodeExchangeError stay uncertain. CodeClockSkew
// qualifies: the venue refused the request timestamp without executing the request. A cancelled/expired caller context never qualifies, as the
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
		return account.RejectVenueInsufficient, true
	case errs.CodeInsufficientMargin:
		return account.RejectVenueMargin, true
	case errs.CodeRiskLimit:
		return account.RejectVenueRiskLimit, true
	case errs.CodePrecisionViolation:
		return account.RejectVenuePrecision, true
	case errs.CodeReduceOnlyRejected:
		return account.RejectVenueReduceOnly, true
	case errs.CodeOrderWouldTrigger:
		return account.RejectVenueWouldTrigger, true
	case errs.CodeSymbolInvalid, errs.CodeMarketUnavailable:
		return account.RejectVenueNotTradable, true
	case errs.CodeAccountRestricted:
		return account.RejectVenueAccount, true
	case errs.CodePositionModeConflict:
		return account.RejectVenuePositionMode, true
	case errs.CodeOrderRejected, core.ExgCodeClockSkew:
		// A refused request timestamp: every adapter that reports it (banexg ClockRejects) does so from the venue's
		// authentication check, before the order exists, and never resends a trading request itself.
		return storepkg.RejectVenueRefused, true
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
		throttled := &account.SubmitThrottled{Cause: err}
		if seconds, ok := sdk.Data.(int64); ok && seconds > 0 {
			throttled.RetryAfter = time.Duration(seconds) * time.Second
		}
		return throttled
	}
	return nil
}

func (a *BanexgAdapter) storedIdentity(ctx context.Context, clientID, exchangeID string) (ledger.StoredOrder, error) {
	var order ledger.StoredOrder
	store := a.store.Load()
	if store == nil {
		return order, errors.New("execution: banexg adapter store unbound")
	}
	err := store.Commit(ctx, func(tx *storepkg.StoreTxn) error {
		id, err := tx.Repo.FindVenueOrder(clientID, exchangeID)
		if err != nil {
			return err
		}
		order, err = store.ReadOrder(ctx, tx, id)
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
		trader, e := exgvenue.Require[banexg.OrderTrader](a.exchange)
		if e != nil {
			return e
		}
		result, e := trader.CancelOrder(exchangeID, entry.Symbol, a.params(ctx))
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

func (a *BanexgAdapter) Query(ctx context.Context, clientID, exchangeID string) (ledger.QueryResult, error) {
	order, err := a.storedIdentity(ctx, clientID, exchangeID)
	if err != nil {
		return ledger.QueryResult{}, err
	}
	entry, ok := a.byID[order.Intent.Instrument.ID]
	if !ok {
		return ledger.QueryResult{}, errors.New("execution: unmapped banexg query instrument")
	}
	var raw *banexg.Order
	fetch := func(complete bool) error {
		params := a.params(ctx)
		params[banexg.ParamClientOrderId] = clientID
		if complete {
			params[banexg.ParamCompleteOrder] = true
		}
		return a.invoke(ctx, func() error {
			fetcher, e := exgvenue.Require[banexg.OrderFetcher](a.exchange)
			if e != nil {
				return e
			}
			result, e := fetcher.FetchOrder(entry.Symbol, exchangeID, params)
			raw = result
			if e != nil {
				return e
			}
			return nil
		})
	}
	err = fetch(true)
	if err != nil && ctx.Err() == nil && (a.config.Absence == nil || !a.config.Absence(err)) && exgvenue.Supports[banexg.MyTradesFetcher](a.exchange) {
		// Completing the fee reads the fills. Where a venue states fees late that read may fail while the order
		// itself is readable: take the order without its fee and complete it later (banexg_fees.go).
		if _, late := lateFeeRates[a.exchange.Info().ID]; late {
			err = fetch(false)
		}
	}
	if err != nil {
		if a.proof.AuthoritativeNotFound && ctx.Err() == nil && a.config.Absence(err) {
			return ledger.QueryResult{Authoritative: true, Complete: true}, nil
		}
		return ledger.QueryResult{}, err
	}
	if raw == nil {
		return ledger.QueryResult{}, errors.New("execution: nil banexg query is inconclusive")
	}
	result, err := a.orderSnapshot(ctx, raw, order)
	if err == nil && raw.Fee == nil && len(result.Receipt.Fills) > 0 {
		// listed before the fill is booked, so that a crash cannot lose the obligation
		err = a.deferFee(ctx, raw, order)
	}
	return result, err
}

func (a *BanexgAdapter) orderSnapshot(ctx context.Context, raw *banexg.Order, order ledger.StoredOrder) (ledger.QueryResult, error) {
	instrument := order.Intent.Instrument
	if raw.ID == "" || raw.ClientOrderID != order.ClientID || raw.Symbol != a.byID[instrument.ID].Symbol || raw.Side != string(order.Intent.Side) || order.ExchangeID != "" && raw.ID != order.ExchangeID {
		return ledger.QueryResult{}, errors.New("execution: banexg order snapshot identity mismatch")
	}
	amount, err := quantitySteps(raw.Amount, instrument)
	if err != nil || amount != order.Intent.Steps {
		return ledger.QueryResult{}, errors.New("execution: banexg order quantity mismatch")
	}
	filled, err := quantitySteps(raw.Filled, instrument)
	if err != nil || filled > amount {
		return ledger.QueryResult{}, errors.New("execution: banexg order fill quantity invalid")
	}
	cost, err := ledger.DecimalBoundary(raw.Cost)
	if err != nil || cost.IsNegative() || filled > 0 && !cost.IsPositive() {
		return ledger.QueryResult{}, errors.New("execution: banexg cumulative cost incomplete")
	}
	average := dnum.Zero
	if instrument.IsInverse() && filled > 0 {
		if average, err = ledger.DecimalBoundary(raw.Average); err != nil || !average.IsPositive() {
			return ledger.QueryResult{}, errors.New("execution: banexg inverse fill lacks its average price")
		}
	}
	cost = venueNotional(cost, average, filled, instrument)
	var charged settledFee
	if raw.Fee != nil {
		charged, err = a.orderFee(ctx, raw, instrument)
		if err != nil {
			return ledger.QueryResult{}, err
		}
	} else if filled > 0 {
		// the fee is stated on the fills only: keep what is booked and complete it later (banexg_fees.go). An adapter
		// whose fills cannot be read can never complete it, so the answer stays incomplete.
		if a.exchange == nil || !exgvenue.Supports[banexg.MyTradesFetcher](a.exchange) {
			return ledger.QueryResult{}, errors.New("execution: banexg cumulative fee incomplete")
		}
		charged.total = order.ReportedFee
	}
	switch raw.Status {
	case banexg.OdStatusOpen, banexg.OdStatusPartFilled, banexg.OdStatusFilled, banexg.OdStatusCanceled, banexg.OdStatusExpired, banexg.OdStatusRejected:
	default:
		return ledger.QueryResult{}, errors.New("execution: banexg order status incomplete")
	}
	if raw.Status == banexg.OdStatusFilled && filled != amount {
		return ledger.QueryResult{}, errors.New("execution: banexg terminal filled highwater incomplete")
	}
	price := order.Intent.Observation.Price
	if filled > 0 {
		price = instrument.AveragePrice(filled, cost)
	}
	if !price.IsPositive() {
		price = dnum.NewFromInt(1)
	} // zero-fill snapshot has no execution price
	atMS := raw.LastUpdateTimestamp
	if atMS == 0 {
		atMS = raw.Timestamp
	}
	if atMS < 0 {
		return ledger.QueryResult{}, errors.New("execution: invalid banexg update time")
	}
	// The dedup key of an SDK cumulative report is an unframed hash of its numeric tail (no '/' parts).
	fee := charged.total
	tail := []any{raw.ID, "/", filled, "/", cost, "/", fee, "/", atMS}
	if !charged.offCash.IsZero() {
		tail = append(tail, "/", charged.offCash)
	}
	eventID := "snapshot-" + storepkg.SnapshotHashID(tail...)
	fill := ledger.FillReport{EventID: eventID, OrderID: order.Intent.ID, Steps: filled, Price: price, Cost: cost, Fee: fee, FeeOffCash: ledger.OffCashFee(charged.offCash), Cumulative: true, AuthoritativeSnapshot: true, AtMS: atMS}
	// The venue's own open/close flag is kept when it differs from the order's (a close the exchange booked
	// against today's or yesterday's quantity). banexg reports one fee amount per order, so the fee reaches the
	// ledger as a total: a rule-bound instrument's breakdown is the ledger's own computation, not the venue's.
	if reported, known := rule.ParseOffset(raw.Offset); known && reported != rule.OffsetNone && reported != order.Intent.Offset {
		fill.Offset = reported
	}
	receipt := ledger.SubmitReceipt{ExchangeID: raw.ID, Rejected: raw.Status == banexg.OdStatusRejected}
	if filled > 0 {
		receipt.Fills = []ledger.FillReport{fill}
	} else if !fee.IsZero() || !cost.IsZero() {
		return ledger.QueryResult{}, errors.New("execution: banexg fee/cost without fills requires external reconciliation")
	}
	return ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Canceled: raw.Status == banexg.OdStatusCanceled || raw.Status == banexg.OdStatusExpired, Receipt: receipt}, nil
}

// Reports translates private trade/status, balance and position updates into recovery hints.
// The account owner queries authoritative cumulative snapshots before accounting.
// Unknown/manual identities are explicit unassigned events requiring a freeze.
func (a *BanexgAdapter) Reports(ctx context.Context) (<-chan account.BanexgStreamReport, error) {
	tradeWatcher, hasTrades := exgvenue.Capability[banexg.MyTradeWatcher](a.exchange)
	if !hasTrades || !a.exchange.HasApi(banexg.ApiWatchMyTrades, "") {
		return nil, errors.New("execution: banexg private reports unsupported")
	}
	streamCtx, cancel := context.WithCancel(ctx)
	var input chan *banexg.MyTrade
	var balances chan *banexg.Balances
	var positions chan []*banexg.Position
	err := a.invoke(streamCtx, func() error {
		stream, e := tradeWatcher.WatchMyTrades(a.params(streamCtx))
		input = stream
		if e != nil {
			return e
		}
		if input == nil {
			return errors.New("execution: nil banexg private report stream")
		}
		if watcher, ok := exgvenue.Capability[banexg.BalanceWatcher](a.exchange); ok && a.exchange.HasApi(banexg.ApiWatchBalance, "") {
			balances, e = watcher.WatchBalance(a.params(streamCtx))
			if e != nil {
				return e
			}
			if balances == nil {
				return errors.New("execution: nil banexg private balance stream")
			}
		}
		if watcher, ok := exgvenue.Capability[banexg.PositionWatcher](a.exchange); ok && a.exchange.HasApi(banexg.ApiWatchPositions, "") {
			positions, e = watcher.WatchPositions(a.params(streamCtx))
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
	output := make(chan account.BanexgStreamReport, 64)
	goroutine.Go(streamCtx, "venue.BanexgAdapter.Reports", func() {
		defer close(output)
		defer cancel()
		emit := func(report account.BanexgStreamReport) bool {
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
					emit(account.BanexgStreamReport{Err: errors.New("execution: banexg private position stream closed; reconcile before admission")})
					return
				}
				// Position pushes can be partial, mutable or out of order. Do not
				// inspect their fields or overwrite the ledger with pushed quantities.
				if position == nil {
					if !emit(account.BanexgStreamReport{Err: errors.New("execution: nil banexg private position report")}) {
						return
					}
				} else if !emit(account.BanexgStreamReport{AccountChanged: true}) {
					return
				}
			case balance, ok := <-balances:
				if !ok {
					emit(account.BanexgStreamReport{Err: errors.New("execution: banexg private balance stream closed; reconcile before admission")})
					return
				}
				if balance == nil {
					if !emit(account.BanexgStreamReport{Err: errors.New("execution: nil banexg private balance report")}) {
						return
					}
				} else if !emit(account.BanexgStreamReport{AccountChanged: true}) {
					return
				}
			case trade, ok := <-input:
				if !ok {
					emit(account.BanexgStreamReport{Err: errors.New("execution: banexg private stream closed; reconcile before admission")})
					return
				}
				report := account.BanexgStreamReport{}
				if trade == nil {
					report.Err = errors.New("execution: nil banexg private report")
				} else {
					stored, err := a.storedIdentity(streamCtx, trade.ClientID, trade.Order)
					if err != nil {
						report.UnassignedExchangeID = trade.Order
						report.Err = err
						if errors.Is(err, sql.ErrNoRows) && ledger.CanonicalID(trade.Order) && ledger.CanonicalID(trade.Symbol) {
							report.ExternalOrder = &account.ExternalOrderHint{Symbol: trade.Symbol, ExchangeID: trade.Order, ClientID: trade.ClientID}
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
	})
	return output, nil
}

func (a *BanexgAdapter) fetchAccount(ctx context.Context) (*banexg.Balances, []*banexg.Position, []*banexg.Order, error) {
	var balances *banexg.Balances
	var positions []*banexg.Position
	var orders []*banexg.Order
	err := a.invoke(ctx, func() error {
		var e error
		balanceFetcher, be := exgvenue.Require[banexg.BalanceFetcher](a.exchange)
		if be != nil {
			return be
		}
		positionFetcher, pe := exgvenue.Require[banexg.PositionFetcher](a.exchange)
		if pe != nil {
			return pe
		}
		orderFetcher, oe := exgvenue.Require[banexg.OrderFetcher](a.exchange)
		if oe != nil {
			return oe
		}
		balanceParams := a.params(ctx)
		balanceParams[banexg.ParamSettledCash] = true
		b, be := balanceFetcher.FetchBalance(balanceParams)
		balances = b
		if be != nil {
			return be
		}
		p, pe := positionFetcher.FetchPositions(nil, a.params(ctx))
		positions = p
		if pe != nil {
			return pe
		}
		params := a.params(ctx)
		params[banexg.ParamFullSnapshot] = true
		o, oe := orderFetcher.FetchOpenOrders("", 0, 0, params)
		orders = o
		if oe != nil {
			e = oe
		}
		return e
	})
	return balances, positions, orders, err
}

func (a *BanexgAdapter) Snapshot(ctx context.Context) (ledger.VenueSnapshot, error) {
	balances, positions, orders, err := a.fetchAccount(ctx)
	if err != nil {
		return ledger.VenueSnapshot{}, err
	}
	if balances == nil {
		return ledger.VenueSnapshot{}, errors.New("execution: banexg balance snapshot absent")
	}
	cashValue, ok := balances.Total[a.config.Account.SettlementDomain]
	if !ok {
		return ledger.VenueSnapshot{}, errors.New("execution: banexg settled cash absent")
	}
	cash, err := ledger.DecimalBoundary(cashValue)
	if err != nil {
		return ledger.VenueSnapshot{}, err
	}
	result := ledger.VenueSnapshot{Cash: cash.String(), Positions: make(map[string]int64)}
	for _, position := range positions {
		if position == nil {
			return ledger.VenueSnapshot{}, errors.New("execution: nil banexg position")
		}
		if position.Contracts <= 0 {
			continue
		}
		instrument, ok := a.bySymbol[position.Symbol]
		if !ok {
			return ledger.VenueSnapshot{}, errors.New("execution: unexplained banexg position instrument")
		}
		if position.Hedged && !instrument.Hedged() {
			return ledger.VenueSnapshot{}, errors.New("execution: two-sided venue position on a one-way instrument")
		}
		steps, err := quantitySteps(position.Contracts, instrument)
		if err != nil {
			return ledger.VenueSnapshot{}, err
		}
		today, err := quantitySteps(position.Today, instrument)
		if err != nil || today > steps {
			return ledger.VenueSnapshot{}, errors.Join(err, errors.New("execution: invalid banexg today quantity"))
		}
		short := position.Side == banexg.PosSideShort
		if !short && position.Side != banexg.PosSideLong && steps != 0 {
			return ledger.VenueSnapshot{}, errors.New("execution: unknown banexg position direction")
		}
		// The today/yesterday split is authoritative only where the instrument's rules distinguish it.
		side := &ledger.VenueSide{Total: steps, Today: today, TodayKnown: instrument.UsesOffsets()}
		buckets := result.Buckets[instrument.ID]
		if short && buckets.Short != nil || !short && buckets.Long != nil || !instrument.Hedged() && (buckets.Long != nil || buckets.Short != nil) {
			return ledger.VenueSnapshot{}, errors.New("execution: duplicate banexg position")
		}
		if short {
			buckets.Short, steps = side, -steps
		} else {
			buckets.Long = side
		}
		if result.Buckets == nil {
			result.Buckets = make(map[string]ledger.VenuePosition)
		}
		result.Buckets[instrument.ID] = buckets
		result.Positions[instrument.ID] += steps
	}
	for _, raw := range orders {
		if raw == nil || !ledger.CanonicalID(raw.ID) {
			return ledger.VenueSnapshot{}, errors.New("execution: incomplete banexg open inventory")
		}
		stored, err := a.storedIdentity(ctx, raw.ClientOrderID, raw.ID)
		if errors.Is(err, sql.ErrNoRows) {
			result.OpenOrders = append(result.OpenOrders, ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Receipt: ledger.SubmitReceipt{ExchangeID: raw.ID}})
			continue
		}
		if err != nil {
			return ledger.VenueSnapshot{}, err
		}
		// Open-order inventory may omit cumulative fee/cost fields. Re-query
		// known orders with the complete-order contract before reconciliation.
		query, err := a.Query(ctx, stored.ClientID, raw.ID)
		if err != nil {
			return ledger.VenueSnapshot{}, err
		}
		// Cancelled or expired since the listing: it is no open order, and reconciliation reads it as absent,
		// which makes the account refresh its working orders and look again instead of freezing.
		if query.Canceled {
			continue
		}
		result.OpenOrders = append(result.OpenOrders, query)
	}
	return result, nil
}

// Observe fetches a real bid/ask book. It never substitutes mark/last price or
// an archive/paper price. Callers serialize this read-only operation with the
// same owner network gate and stamp the decision after receipt.
func (a *BanexgAdapter) Observe(ctx context.Context, instrumentID string) (ledger.VisibleQuote, error) {
	entry, ok := a.byID[instrumentID]
	if !ok {
		return ledger.VisibleQuote{}, errors.New("execution: unmapped banexg quote instrument")
	}
	var book *banexg.OrderBook
	err := a.invoke(ctx, func() error {
		fetcher, e := exgvenue.Require[banexg.OrderBookFetcher](a.exchange)
		if e != nil {
			return e
		}
		result, e := fetcher.FetchOrderBook(entry.Symbol, 1, a.params(ctx))
		book = result
		if e != nil {
			return e
		}
		return nil
	})
	if err != nil {
		return ledger.VisibleQuote{}, err
	}
	received := a.nowMS()
	var observed, offset int64
	fresh, measured := false, false
	if book != nil {
		book, offset, measured = bookOnHostClock(ctx, a.exchange, &a.clock, book)
		observed, fresh = observedBookMS(book.TimeStamp, received, a.config.QuoteTTL)
	}
	if book == nil || book.Symbol != entry.Symbol || book.Bids == nil || book.Asks == nil || len(book.Bids.Price) == 0 || len(book.Asks.Price) == 0 || !fresh {
		return ledger.VisibleQuote{}, staleBookError(book, received, offset, measured, "execution: incomplete banexg bid/ask quote")
	}
	bid, err := ledger.DecimalBoundary(book.Bids.Price[0])
	if err != nil {
		return ledger.VisibleQuote{}, err
	}
	ask, err := ledger.DecimalBoundary(book.Asks.Price[0])
	if err != nil {
		return ledger.VisibleQuote{}, err
	}
	if !bid.IsPositive() || ask.LessThan(bid) {
		return ledger.VisibleQuote{}, errors.New("execution: invalid banexg bid/ask spread")
	}
	return ledger.VisibleQuote{Bid: bid, Ask: ask, AtMS: observed, ReceivedMS: received, ValidUntilMS: observed + a.config.QuoteTTL.Milliseconds()}, nil
}

// PositionMode reads the position mode of the venue account (banexg.PosModeHedge / PosModeOneWay) through the
// adapter's transport; errs.CodeNotSupport when the venue cannot report it.
func (a *BanexgAdapter) PositionMode(ctx context.Context) (string, error) {
	fetcher, err := exgvenue.Require[banexg.PositionModeFetcher](a.exchange)
	if err != nil {
		return "", err
	}
	var mode string
	invokeErr := a.invoke(ctx, func() error {
		var sdkErr *errs.Error
		if mode, sdkErr = fetcher.FetchPositionMode(a.params(ctx)); sdkErr != nil {
			return sdkErr
		}
		return nil
	})
	return mode, invokeErr
}

// SetPositionMode switches the position mode of the venue account. The venue refuses it while the account has
// positions or open orders (errs.CodePositionModeConflict); the account owner checks its own ledger first
// (SharedAccountBorrow.SwitchPositionMode).
func (a *BanexgAdapter) SetPositionMode(ctx context.Context, mode string) error {
	setter, err := exgvenue.Require[banexg.PositionModeSetter](a.exchange)
	if err != nil {
		return err
	}
	return a.invoke(ctx, func() error {
		if sdkErr := setter.SetPositionMode(mode, a.params(ctx)); sdkErr != nil {
			return sdkErr
		}
		return nil
	})
}

// perpetualValuation reports a perpetual swap, the contract whose venue position mode (one-way or hedge) is an
// account setting: its orders and positions must match the mode the session proved.
func perpetualValuation(valuation string) bool {
	return valuation == ledger.ValuationLinearPerpetual || valuation == ledger.ValuationInversePerpetual
}
