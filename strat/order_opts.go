package strat

import (
	"fmt"
	"math"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// Side is the direction of an order request.
type Side int8

const (
	// Short sells short.
	Short Side = core.OdDirtShort
	// Both matches both directions (exit requests only).
	Both Side = core.OdDirtBoth
	// Long buys.
	Long Side = core.OdDirtLong
)

type optKind uint8

const (
	optTag optKind = iota + 1
	optAmount
	optCost
	optNotional
	optRisk
	optLeverage
	optLimit
	optStop
	optOCO
	optStopLoss
	optStopLossDist
	optStopLossLimit
	optStopLossRate
	optStopLossTag
	optTakeProfit
	optTakeProfitDist
	optTakeProfitLimit
	optTakeProfitRate
	optTakeProfitTag
	optTakeProfitLadder
	optTrail
	optStopBars
	optClientID
	optInfo
	optOrderType
	optCommandID
	optQuiet
	optEnterTag
	optSide
	optRate
	optOrderID
	optUnfilledOnly
	optFilledOnly
	optForce
)

const (
	scopeEnter uint8 = 1 << iota
	scopeExit
	scopeBoth = scopeEnter | scopeExit
)

// optInfoTable gives the scope and the exclusion group of every option kind. Options of one group (position
// size: Amount, Cost, Notional, Risk; stop loss: StopLoss, StopLossDist; take profit: TakeProfit, TakeProfitDist)
// are mutually exclusive: giving two of them is an error, never a silent precedence.
var optInfoTable = [...]struct {
	name  string
	scope uint8
	group uint8
}{
	optTag: {"Tag", scopeBoth, 0}, optAmount: {"Amount", scopeBoth, 1}, optCost: {"Cost", scopeEnter, 1},
	optNotional: {"Notional", scopeEnter, 1}, optRisk: {"Risk", scopeEnter, 1}, optLeverage: {"Leverage", scopeEnter, 0},
	optLimit: {"Limit", scopeBoth, 0}, optStop: {"Stop", scopeEnter, 0}, optOCO: {"OCO", scopeEnter, 0},
	optStopLoss: {"StopLoss", scopeEnter, 2}, optStopLossDist: {"StopLossDist", scopeEnter, 2},
	optStopLossLimit: {"StopLossLimit", scopeEnter, 0}, optStopLossRate: {"StopLossRate", scopeEnter, 0},
	optStopLossTag: {"StopLossTag", scopeEnter, 0}, optTakeProfit: {"TakeProfit", scopeEnter, 3},
	optTakeProfitDist: {"TakeProfitDist", scopeEnter, 3}, optTakeProfitLimit: {"TakeProfitLimit", scopeEnter, 0},
	optTakeProfitRate: {"TakeProfitRate", scopeEnter, 0}, optTakeProfitTag: {"TakeProfitTag", scopeEnter, 0},
	optTakeProfitLadder: {"TakeProfitLadder", scopeEnter, 0}, optTrail: {"Trail", scopeEnter, 0},
	optStopBars: {"StopBars", scopeEnter, 0}, optClientID: {"ClientID", scopeEnter, 0}, optInfo: {"Info", scopeEnter, 0},
	optOrderType: {"OrderType", scopeBoth, 0}, optCommandID: {"CommandID", scopeBoth, 0}, optQuiet: {"Quiet", scopeBoth, 0},
	optEnterTag: {"EnterTag", scopeExit, 0}, optSide: {"OnSide", scopeExit, 0}, optRate: {"Rate", scopeExit, 0},
	optOrderID: {"OrderID", scopeExit, 0}, optUnfilledOnly: {"UnfilledOnly", scopeExit, 0},
	optFilledOnly: {"FilledOnly", scopeExit, 0}, optForce: {"Force", scopeExit, 0},
}

// Opt is one option of StratJob.Enter or StratJob.Exit. It is a small value type: building the option list of a
// call allocates nothing (the variadic slice stays on the stack), only the request itself is allocated.
type Opt struct {
	kind optKind
	num  float64
	num2 float64
	str  string
	str2 string
	tps  []TakeProfitTarget
}

// Tag labels the entry or exit signal. Entries require it.
func Tag(tag string) Opt { return Opt{kind: optTag, str: tag} }

// Amount sizes the order by the number of target units.
func Amount(n float64) Opt { return Opt{kind: optAmount, num: n} }

// Cost sizes the entry as a multiple of the configured base stake (1 is the default stake).
func Cost(rate float64) Opt { return Opt{kind: optCost, num: rate} }

// Notional sizes the entry by an amount in the quote (legal) currency.
func Notional(quote float64) Opt { return Opt{kind: optNotional, num: quote} }

// Risk sizes the entry so a stop out loses this fraction of the account equity (needs a stop loss).
func Risk(rate float64) Opt { return Opt{kind: optRisk, num: rate} }

// Leverage sets the leverage multiple.
func Leverage(x float64) Opt { return Opt{kind: optLeverage, num: x} }

// Limit makes the order a limit order at the price (with Stop: a stop-limit entry).
func Limit(price float64) Opt { return Opt{kind: optLimit, num: price} }

// Stop sets the trigger price of a stop entry.
func Stop(price float64) Opt { return Opt{kind: optStop, num: price} }

// OCO puts the pending entry in a one-cancels-the-other group.
func OCO(group string) Opt { return Opt{kind: optOCO, str: group} }

// StopLoss sets the stop-loss trigger price.
func StopLoss(price float64) Opt { return Opt{kind: optStopLoss, num: price} }

// StopLossDist sets the stop loss as a distance from the entry price.
func StopLossDist(dist float64) Opt { return Opt{kind: optStopLossDist, num: dist} }

// StopLossLimit sets the limit price of the stop-loss order.
func StopLossLimit(price float64) Opt { return Opt{kind: optStopLossLimit, num: price} }

// StopLossRate sets the fraction of the position the stop loss exits, in (0, 1].
func StopLossRate(rate float64) Opt { return Opt{kind: optStopLossRate, num: rate} }

// StopLossTag labels the stop-loss exit.
func StopLossTag(tag string) Opt { return Opt{kind: optStopLossTag, str: tag} }

// TakeProfit sets the take-profit trigger price.
func TakeProfit(price float64) Opt { return Opt{kind: optTakeProfit, num: price} }

// TakeProfitDist sets the take profit as a distance from the entry price.
func TakeProfitDist(dist float64) Opt { return Opt{kind: optTakeProfitDist, num: dist} }

// TakeProfitLimit sets the limit price of the take-profit order.
func TakeProfitLimit(price float64) Opt { return Opt{kind: optTakeProfitLimit, num: price} }

// TakeProfitRate sets the fraction of the position the take profit exits, in (0, 1].
func TakeProfitRate(rate float64) Opt { return Opt{kind: optTakeProfitRate, num: rate} }

// TakeProfitTag labels the take-profit exit.
func TakeProfitTag(tag string) Opt { return Opt{kind: optTakeProfitTag, str: tag} }

// TakeProfitLadder sets a multi-stage take-profit ladder.
func TakeProfitLadder(rungs ...TakeProfitTarget) Opt {
	return Opt{kind: optTakeProfitLadder, tps: rungs}
}

// Trail sets a trailing stop: it activates at activation price and follows with callbackPct in [0.05, 50].
func Trail(activation, callbackPct float64) Opt {
	return Opt{kind: optTrail, num: activation, num2: callbackPct}
}

// StopBars cancels an unfilled limit entry after this many bars.
func StopBars(n int) Opt { return Opt{kind: optStopBars, num: float64(n)} }

// ClientID is the suffix of the exchange client order id.
func ClientID(id string) Opt { return Opt{kind: optClientID, str: id} }

// Info attaches a free-form key/value to the entry (for example max_delay_secs of pushed signals).
func Info(key, value string) Opt { return Opt{kind: optInfo, str: key, str2: value} }

// OrderType sets the core.OrderType* of the order.
func OrderType(t int) Opt { return Opt{kind: optOrderType, num: float64(t)} }

// CommandID sets the stable identity of the request: the same id and payload replay without a second order.
func CommandID(id string) Opt { return Opt{kind: optCommandID, str: id} }

// Quiet turns off the automatic warning log of a failed request.
func Quiet() Opt { return Opt{kind: optQuiet} }

// EnterTag restricts an exit to orders entered with this tag.
func EnterTag(tag string) Opt { return Opt{kind: optEnterTag, str: tag} }

// OnSide restricts an exit to long or short orders (default Both).
func OnSide(side Side) Opt { return Opt{kind: optSide, num: float64(side)} }

// Rate sets the fraction of the matched orders to exit, in (0, 1] (default all).
func Rate(rate float64) Opt { return Opt{kind: optRate, num: rate} }

// OrderID restricts an exit to one order.
func OrderID(id int64) Opt { return Opt{kind: optOrderID, num: float64(id)} }

// UnfilledOnly exits only the part of orders that has not been filled.
func UnfilledOnly() Opt { return Opt{kind: optUnfilledOnly} }

// FilledOnly exits only orders that have entered.
func FilledOnly() Opt { return Opt{kind: optFilledOnly} }

// Force exits regardless of the usual order state checks.
func Force() Opt { return Opt{kind: optForce} }

type optErr struct{ msg string }

func (e *optErr) Error() string { return e.msg }

// checkOpts validates scope, finiteness and exclusion groups of an option list.
func checkOpts(opts []Opt, scope uint8, call string) error {
	var seen [8]optKind
	for _, o := range opts {
		if o.kind == 0 || int(o.kind) >= len(optInfoTable) {
			return &optErr{call + ": empty option"}
		}
		info := optInfoTable[o.kind]
		if info.scope&scope == 0 {
			return &optErr{fmt.Sprintf("%s: option %s does not apply", call, info.name)}
		}
		if math.IsNaN(o.num) || math.IsNaN(o.num2) {
			return &optErr{fmt.Sprintf("%s: option %s is NaN", call, info.name)}
		}
		if g := info.group; g > 0 {
			if prev := seen[g]; prev != 0 && prev != o.kind || prev == o.kind {
				return &optErr{fmt.Sprintf("%s: options %s and %s are mutually exclusive", call, optInfoTable[prev].name, info.name)}
			}
			seen[g] = o.kind
		}
	}
	return nil
}

// buildEnter converts an option list to the stable request type consumed by OpenOrder and the order managers.
func buildEnter(side Side, opts []Opt) (*EnterReq, error) {
	if side != Long && side != Short {
		return nil, &optErr{"Enter: side must be strat.Long or strat.Short"}
	}
	if err := checkOpts(opts, scopeEnter, "Enter"); err != nil {
		return nil, err
	}
	req := &EnterReq{Short: side == Short, Log: true}
	for i := range opts {
		o := &opts[i]
		switch o.kind {
		case optTag:
			req.Tag = o.str
		case optAmount:
			req.Amount = o.num
		case optCost:
			req.CostRate = o.num
		case optNotional:
			req.LegalCost = o.num
		case optRisk:
			req.RiskRate = o.num
		case optLeverage:
			req.Leverage = o.num
		case optLimit:
			req.Limit = o.num
		case optStop:
			req.Stop = o.num
		case optOCO:
			req.OCOGroup = o.str
		case optStopLoss:
			req.StopLoss = o.num
		case optStopLossDist:
			req.StopLossVal = o.num
		case optStopLossLimit:
			req.StopLossLimit = o.num
		case optStopLossRate:
			req.StopLossRate = o.num
		case optStopLossTag:
			req.StopLossTag = o.str
		case optTakeProfit:
			req.TakeProfit = o.num
		case optTakeProfitDist:
			req.TakeProfitVal = o.num
		case optTakeProfitLimit:
			req.TakeProfitLimit = o.num
		case optTakeProfitRate:
			req.TakeProfitRate = o.num
		case optTakeProfitTag:
			req.TakeProfitTag = o.str
		case optTakeProfitLadder:
			req.TakeProfits = append([]TakeProfitTarget(nil), o.tps...)
		case optTrail:
			req.ActivationPrice, req.CallbackPct = o.num, o.num2
		case optStopBars:
			req.StopBars = int(o.num)
		case optClientID:
			req.ClientID = o.str
		case optInfo:
			if req.Infos == nil {
				req.Infos = make(map[string]string, 1)
			}
			req.Infos[o.str] = o.str2
		case optOrderType:
			req.OrderType = int(o.num)
		case optCommandID:
			req.CommandID = o.str
		case optQuiet:
			req.Log = false
		}
	}
	return req, nil
}

// buildExit converts an option list to an ExitReq.
func buildExit(opts []Opt) (*ExitReq, error) {
	if err := checkOpts(opts, scopeExit, "Exit"); err != nil {
		return nil, err
	}
	req := &ExitReq{Log: true}
	for i := range opts {
		o := &opts[i]
		switch o.kind {
		case optTag:
			req.Tag = o.str
		case optAmount:
			req.Amount = o.num
		case optLimit:
			req.Limit = o.num
		case optOrderType:
			req.OrderType = int(o.num)
		case optCommandID:
			req.CommandID = o.str
		case optQuiet:
			req.Log = false
		case optEnterTag:
			req.EnterTag = o.str
		case optSide:
			req.Dirt = int(o.num)
		case optRate:
			req.ExitRate = o.num
		case optOrderID:
			req.OrderID = int64(o.num)
		case optUnfilledOnly:
			req.UnFillOnly = true
		case optFilledOnly:
			req.FilledOnly = true
		case optForce:
			req.Force = true
		}
	}
	return req, nil
}

// Enter opens an order in a direction. Options give the signal tag, the size (at most one of Amount, Cost,
// Notional, Risk), protection (StopLoss, TakeProfit, Trail, ...) and routing (Limit, Stop, OCO, ...):
//
//	job.Enter(strat.Long, strat.Tag("ma_up"), strat.Cost(1.5), strat.StopLoss(price))
//
// The options become one EnterReq (the request value the engine queues, validates and journals), so Enter is
// the only way a strategy submits an entry. Conflicting or misplaced options are returned as a parameter error before anything is queued.
func (s *StratJob) Enter(side Side, opts ...Opt) *errs.Error {
	req, err := buildEnter(side, opts)
	if err != nil {
		// a refused option list is still a request for an entry: the funnel must not read it as "never asked"
		s.countEnterCall()
		s.countFunnel(FunnelEnterErr)
		s.countFunnel(FunnelEnterBadOpts)
		return errs.NewMsgNoStack(errs.CodeParamInvalid, "%s", err.Error())
	}
	return s.submitEnter(req)
}

// ResolveEnter builds the entry request that Enter would queue, without queuing it (for tests and tooling).
func ResolveEnter(side Side, opts ...Opt) (*EnterReq, error) { return buildEnter(side, opts) }

// ResolveExit builds the exit request that Exit would queue, without queuing it (for tests and tooling).
func ResolveExit(opts ...Opt) (*ExitReq, error) { return buildExit(opts) }

// buildExitReq is buildExit with the parameter error typed for the callers that return *errs.Error.
func buildExitReq(opts []Opt) (*ExitReq, *errs.Error) {
	req, err := buildExit(opts)
	if err != nil {
		return nil, errs.NewMsgNoStack(errs.CodeParamInvalid, "%s", err.Error())
	}
	return req, nil
}

// Exit closes orders of the job. Without options it exits every order of both directions; options narrow it:
//
//	job.Exit(strat.OnSide(strat.Long), strat.Tag("ma_dn"))
//	job.Exit(strat.EnterTag("breakout"), strat.Rate(0.5))
func (s *StratJob) Exit(opts ...Opt) *errs.Error {
	req, err := buildExitReq(opts)
	if err != nil {
		return err
	}
	return s.submitExit(req)
}
