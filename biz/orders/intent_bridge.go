package orders

import (
	"errors"
	"math"
	"reflect"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/strat"
)

// IntentBridgeContext is supplied by the owning strategy/account. Quantities
// are contracts/base units, QuantityStep has those same units, and notional is
// ledger.Instrument.Notional of the steps at ReferencePrice (quantity*ContractSize*ReferencePrice, or
// quantity*ContractSize/ReferencePrice for an inverse Valuation) in the strategy NAV currency. Leverage
// is retained for later risk validation; it does not multiply LegalCost.
type IntentBridgeContext struct {
	Account          ledger.AccountKey
	Strategy         ledger.StrategyID
	StrategyName     string
	Lot              ledger.VirtualLotID
	Intent           ledger.VirtualIntentID
	Instrument       string
	Valuation        string // ledger valuation kind; "" = linear
	QuantityStep     dnum.Dec
	ContractSize     dnum.Dec
	ReferencePrice   dnum.Dec
	StrategyNAV      dnum.Dec
	StakeNAVFraction dnum.Dec
	MaxNotional      dnum.Dec // explicit account risk allowance, strictly positive
	NowMS            int64
	Bar              int64
}

// terms are the valuation units of the instrument.
func (c IntentBridgeContext) terms() ledger.Instrument {
	return ledger.Instrument{Valuation: c.Valuation, QuantityStep: c.QuantityStep, ContractSize: c.ContractSize}
}

type EntryIntentBridge struct {
	Intent              ledger.EligibleIntent
	Original            strat.EnterReq
	DeferredProtections []string // retained, not yet executable or venue-native
}

func (c IntentBridgeContext) validate() error {
	if err := c.Account.Validate(); err != nil {
		return err
	}
	if c.StrategyName == "" || !c.QuantityStep.IsPositive() || !c.ContractSize.IsPositive() || !c.ReferencePrice.IsPositive() || !c.MaxNotional.IsPositive() || c.StrategyNAV.IsNegative() || c.StakeNAVFraction.IsNegative() || c.StakeNAVFraction.GreaterThan(dnum.NewFromInt(1)) || c.NowMS < 0 || c.Bar < 0 {
		return errors.New("biz: invalid intent bridge identity, precision or budget")
	}
	return nil
}

// validateRequestNumbers rejects non-finite or negative numeric fields before
// dnum.NewFromFloat, whose input must be finite. Original requests remain
// untouched; conversion is an adapter boundary, not a strategy callback.
func validateRequestNumbers(req any) error {
	v := reflect.ValueOf(req).Elem()
	for n := 0; n < v.NumField(); n++ {
		if v.Field(n).Kind() == reflect.Float64 {
			x := v.Field(n).Float()
			if math.IsNaN(x) || math.IsInf(x, 0) || x < 0 {
				return errors.New("biz: invalid numeric field")
			}
		}
	}
	return nil
}

func (c IntentBridgeContext) intent(kind ledger.IntentKind, side ledger.OrderSide, steps int64, conditions ledger.IntentConditions) ledger.EligibleIntent {
	return ledger.EligibleIntent{ID: c.Intent, Account: c.Account, Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Instrument, Kind: kind, Side: side, QuantitySteps: steps, Conditions: conditions}
}

// BridgeEntryReq accepts market/limit semantics. Unsupported order styles are
// errors, not silently downgraded. StopLoss/TakeProfit/Trailing on EnterReq are
// post-entry protections, preserved explicitly for the later owner adapter.
// errEntrySizeRejected marks a request whose size cannot be traded: it rounds
// to no quantity step or exceeds the strategy's notional allowance. It says
// nothing about the account, so a manager may drop the request and continue.
var errEntrySizeRejected = errors.New("biz: entry quantity below step or above risk allowance")

func BridgeEntryReq(c IntentBridgeContext, req *strat.EnterReq) (*EntryIntentBridge, error) {
	if err := validateEntryReq(c, req); err != nil {
		return nil, err
	}
	steps, err := entrySteps(c, req)
	if err != nil {
		return nil, err
	}
	if steps <= 0 || c.terms().NotionalExceeds(steps, c.sizingPrice(req), c.MaxNotional) {
		return nil, errEntrySizeRejected
	}
	side := ledger.Buy
	if req.Short {
		side = ledger.Sell
	}
	conditions := ledger.IntentConditions{Limit: dnum.NewFromFloat(req.Limit), PostOnly: req.OrderType == core.OrderTypeLimitMaker, Stop: dnum.NewFromFloat(req.Stop), CreatedBar: c.Bar, StopBars: int64(req.StopBars)}
	result := &EntryIntentBridge{Intent: c.intent(ledger.EntryIntent, side, steps, conditions), Original: *req.Clone()}
	result.DeferredProtections = deferredEntryProtections(req)
	if _, err := result.Intent.Evaluate(c.ReferencePrice, c.NowMS, c.Bar); err != nil {
		return nil, err
	}
	return result, nil
}

func validateEntryReq(c IntentBridgeContext, req *strat.EnterReq) error {
	if req == nil {
		return errors.New("biz: nil entry request")
	}
	if err := c.validate(); err != nil {
		return err
	}
	if err := validateRequestNumbers(req); err != nil {
		return err
	}
	if req.StratName != "" && req.StratName != c.StrategyName {
		return errors.New("biz: entry strategy identity mismatch")
	}
	if req.OrderType != core.OrderTypeEmpty && req.OrderType != core.OrderTypeMarket && req.OrderType != core.OrderTypeLimit && req.OrderType != core.OrderTypeLimitMaker {
		return errors.New("biz: unsupported entry order style")
	}
	if core.IsLimitOrder(req.OrderType) && req.Limit <= 0 || req.StopBars < 0 || req.StopLossRate > 1 || req.TakeProfitRate > 1 ||
		req.CallbackPct > 0 && (req.CallbackPct < 0.05 || req.CallbackPct > 50) {
		return errors.New("biz: invalid entry condition")
	}
	return validateTakeProfitLadder(req)
}

func validateTakeProfitLadder(req *strat.EnterReq) error {
	if len(req.TakeProfits) == 0 {
		return nil
	}
	if req.TakeProfit != 0 || req.TakeProfitVal != 0 || req.TakeProfitLimit != 0 {
		return errors.New("biz: TakeProfit and TakeProfits cannot be combined")
	}
	var sumRate float64
	for i := range req.TakeProfits {
		tp := &req.TakeProfits[i]
		if err := validateRequestNumbers(tp); err != nil {
			return err
		}
		if tp.Price <= 0 && tp.Val <= 0 && tp.Rate <= 0 {
			return errors.New("biz: TakeProfitTarget requires Price, Val, or Rate > 0")
		}
		exitRate := tp.ExitRate
		if exitRate == 0 && len(req.TakeProfits) == 1 {
			exitRate = 1
		}
		if exitRate <= 0 || exitRate > 1 {
			return errors.New("biz: invalid TakeProfitTarget.ExitRate")
		}
		sumRate += exitRate
	}
	if sumRate > 1+1e-6 {
		return errors.New("biz: TakeProfits total ExitRate exceeds 1")
	}
	return nil
}

// entrySteps sizes the entry in quantity steps from its amount, or from its cost (LegalCost, else the strategy
// NAV share scaled by CostRate).
func entrySteps(c IntentBridgeContext, req *strat.EnterReq) (int64, error) {
	amount := dnum.NewFromFloat(req.Amount)
	if amount.IsPositive() {
		return ledger.QuantitySteps(amount, c.QuantityStep)
	}
	cost := dnum.NewFromFloat(req.LegalCost)
	if cost.IsZero() {
		rate := dnum.NewFromFloat(req.CostRate)
		if rate.IsZero() {
			rate = dnum.NewFromInt(1)
		}
		cost = c.StrategyNAV.Mul(c.StakeNAVFraction).Mul(rate)
	}
	return c.terms().StepsForValue(cost, c.sizingPrice(req))
}

// sizingPrice is the price an entry's cost and notional are counted at: the limit or trigger price it waits for,
// else (market, or a limit that already crosses) the reference price; the same rule SimBroker fills at.
func (c IntentBridgeContext) sizingPrice(req *strat.EnterReq) dnum.Dec {
	limit := req.Limit
	if req.OrderType == core.OrderTypeMarket {
		limit = 0
	}
	ref := c.ReferencePrice.InexactFloat64()
	if price := EntryInitPriceWith(req.Short, req.Stop, limit, ref, false); price != ref {
		return dnum.NewFromFloat(price)
	}
	return c.ReferencePrice
}

// deferredEntryProtections names the protections of the request that the entry intent does not carry.
func deferredEntryProtections(req *strat.EnterReq) []string {
	var out []string
	if req.StopLoss != 0 || req.StopLossVal != 0 || req.StopLossLimit != 0 || req.StopLossRate != 0 || req.StopLossTag != "" {
		out = append(out, "stop_loss")
	}
	if req.TakeProfit != 0 || req.TakeProfitVal != 0 || req.TakeProfitLimit != 0 || req.TakeProfitRate != 0 || req.TakeProfitTag != "" || len(req.TakeProfits) > 0 {
		out = append(out, "take_profit")
	}
	if req.CallbackPct != 0 || req.ActivationPrice != 0 {
		out = append(out, "trailing")
	}
	return out
}

type IntentLot struct {
	Selection ledger.LotSelection
	OrderID   int64
	EnterTag  string
	Short     bool
}

type ExitIntentBridge struct {
	Original         strat.ExitReq
	Reduction        *ledger.EligibleIntent
	CancelEntrySteps int64
	Matched          bool
}

// BridgeExitReq converts one explicitly mapped lot. OrderID/EnterTag/Dirt
// filter that lot; it never guesses a strategy from symbol. Amount overrides
// ExitRate per ExitReq's documented contract. Absolute amount reduces filled
// quantity first and then cancels pending entry; rates shrink each separately.
func BridgeExitReq(c IntentBridgeContext, req *strat.ExitReq, lot IntentLot) (*ExitIntentBridge, error) {
	if req == nil {
		return nil, errors.New("biz: nil exit request")
	}
	if err := c.validate(); err != nil {
		return nil, err
	}
	if err := validateRequestNumbers(req); err != nil {
		return nil, err
	}
	if req.StratName != "" && req.StratName != c.StrategyName {
		return nil, errors.New("biz: exit strategy identity mismatch")
	}
	if req.OrderType != core.OrderTypeEmpty && req.OrderType != core.OrderTypeMarket && req.OrderType != core.OrderTypeLimit && req.OrderType != core.OrderTypeLimitMaker {
		return nil, errors.New("biz: unsupported order style exit")
	}
	if req.ExitRate > 1 || req.OrderID < 0 || (core.IsLimitOrder(req.OrderType) && req.Limit <= 0) || (req.Dirt != core.OdDirtBoth && req.Dirt != core.OdDirtLong && req.Dirt != core.OdDirtShort) {
		return nil, errors.New("biz: invalid exit request")
	}
	selection := ledger.ExitSelection{Account: c.Account, Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Instrument, FilledOnly: req.FilledOnly, UnFillOnly: req.UnFillOnly}
	reduce, cancel, err := selection.Select(lot.Selection)
	if err != nil {
		return nil, err
	}
	result := &ExitIntentBridge{Original: *req}
	if (req.OrderID != 0 && req.OrderID != lot.OrderID) || (req.EnterTag != "" && req.EnterTag != lot.EnterTag) || (req.Dirt == core.OdDirtLong && lot.Short) || (req.Dirt == core.OdDirtShort && !lot.Short) {
		return result, nil
	}
	result.Matched = true
	if req.Amount > 0 {
		units, err := ledger.QuantitySteps(dnum.NewFromFloat(req.Amount), c.QuantityStep)
		if err != nil {
			return nil, err
		}
		reduce = min(reduce, units)
		units -= reduce
		cancel = min(cancel, units)
	} else {
		rate := dnum.NewFromFloat(req.ExitRate)
		if rate.IsZero() {
			rate = dnum.NewFromInt(1)
		}
		reduce, _ = ledger.QuantitySteps(dnum.NewFromInt(reduce).Mul(rate), dnum.NewFromInt(1))
		cancel, _ = ledger.QuantitySteps(dnum.NewFromInt(cancel).Mul(rate), dnum.NewFromInt(1))
	}
	result.CancelEntrySteps = cancel
	if reduce > 0 {
		side := ledger.Sell
		if lot.Short {
			side = ledger.Buy
		}
		intent := c.intent(ledger.ExitIntent, side, reduce, ledger.IntentConditions{Limit: dnum.NewFromFloat(req.Limit), PostOnly: req.OrderType == core.OrderTypeLimitMaker, CreatedBar: c.Bar})
		if _, err := intent.Evaluate(c.ReferencePrice, c.NowMS, c.Bar); err != nil {
			return nil, err
		}
		result.Reduction = &intent
	}
	return result, nil
}
