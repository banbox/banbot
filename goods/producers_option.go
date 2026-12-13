package goods

import (
	"math"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// OptionChainName is the producer name of a universe `producer: option_chain`.
const OptionChainName = "option_chain"

func init() {
	RegisterProducer(OptionChainName, func(args map[string]any) (Producer, *errs.Error) { return newOptionChainProducer(args) })
}

// optionChainProducer produces the listed options of one underlying, point-in-time: only contracts listed and
// not yet expired at the refresh time, filtered by expiry range and strike or moneyness window. The underlying's
// price is the close of its last bar that ended at or before the refresh time (bar-end aligned: a bar still
// forming is never used), read from the bar timeframe `tf` (default 1d).
//
//	universe:
//	  producer: option_chain
//	  args:
//	    underlying: AAPL
//	    min_days: 7          # expiry from 7 days after the refresh ...
//	    max_days: 45         # ... to 45 days after it
//	    moneyness_low: 0.9   # strike / underlying price window
//	    moneyness_high: 1.1
//	    right: call          # optional: call or put
type optionChainProducer struct {
	underlying                  string
	tf                          string
	minDays, maxDays            float64
	moneynessLow, moneynessHigh float64
	strikeLow, strikeHigh       float64
	right                       string
}

func optNumber(args map[string]any, key string) (float64, *errs.Error) {
	v, ok := args[key]
	if !ok || v == nil {
		return 0, nil
	}
	var f float64
	switch x := v.(type) {
	case int:
		f = float64(x)
	case int64:
		f = float64(x)
	case float64:
		f = x
	default:
		return 0, errs.NewMsg(core.ErrBadConfig, "option_chain: %s must be a number, got %v", key, v)
	}
	if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return 0, errs.NewMsg(core.ErrBadConfig, "option_chain: %s must be a non-negative number, got %v", key, v)
	}
	return f, nil
}

func newOptionChainProducer(args map[string]any) (*optionChainProducer, *errs.Error) {
	p := &optionChainProducer{tf: "1d"}
	p.underlying, _ = args["underlying"].(string)
	if p.underlying == "" {
		return nil, errs.NewMsg(core.ErrBadConfig, "option_chain: underlying is required")
	}
	if tf, ok := args["tf"].(string); ok && tf != "" {
		p.tf = tf
	}
	p.right, _ = args["right"].(string)
	if p.right != "" && p.right != banexg.OptionCall && p.right != banexg.OptionPut {
		return nil, errs.NewMsg(core.ErrBadConfig, "option_chain: right must be call or put, got %q", p.right)
	}
	for key, dst := range map[string]*float64{"min_days": &p.minDays, "max_days": &p.maxDays, "moneyness_low": &p.moneynessLow,
		"moneyness_high": &p.moneynessHigh, "strike_low": &p.strikeLow, "strike_high": &p.strikeHigh} {
		v, err := optNumber(args, key)
		if err != nil {
			return nil, err
		}
		*dst = v
	}
	if p.maxDays > 0 && p.maxDays < p.minDays || p.moneynessHigh > 0 && p.moneynessHigh < p.moneynessLow || p.strikeHigh > 0 && p.strikeHigh < p.strikeLow {
		return nil, errs.NewMsg(core.ErrBadConfig, "option_chain: an upper bound is below its lower bound")
	}
	return p, nil
}

func (p *optionChainProducer) GetName() string { return OptionChainName + ":" + p.underlying }

func (p *optionChainProducer) Produce(deps *FilterContext, timeMS int64) (*Production, *errs.Error) {
	if deps == nil || deps.Symbols == nil || deps.Market == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "an option chain needs the runtime catalog and a market")
	}
	tMS, err := deps.evalTime(p.GetName(), timeMS)
	if err != nil {
		return nil, err
	}
	symbol, err := deps.resolveName(p.underlying)
	if err != nil {
		return nil, err
	}
	under, err := deps.Symbols.ResolveExchange(deps.Exchange, symbol)
	if err != nil {
		return nil, err
	}
	q := catalog.OptionChainQuery{UnderlyingSid: under.ID, AtMS: tMS, StrikeLow: p.strikeLow, StrikeHigh: p.strikeHigh,
		MoneynessLow: p.moneynessLow, MoneynessHigh: p.moneynessHigh, Right: p.right}
	if p.minDays > 0 {
		q.ExpiryFromMS = tMS + int64(p.minDays*float64(dayMS))
	}
	if p.maxDays > 0 {
		q.ExpiryToMS = tMS + int64(p.maxDays*float64(dayMS))
	}
	if p.moneynessLow > 0 || p.moneynessHigh > 0 {
		price, perr := p.underlyingPrice(deps, symbol, tMS)
		if perr != nil {
			return nil, perr
		}
		q.UnderlyingPrice = price
	}
	chain, cerr := deps.Symbols.OptionChain(q)
	if cerr != nil {
		return nil, errs.New(core.ErrRunTime, cerr)
	}
	res := &Production{Symbols: make([]string, 0, len(chain))}
	for _, c := range chain {
		if deps.Symbols.InMarket(c.Instrument, deps.Market) {
			res.Symbols = append(res.Symbols, c.Instrument.Symbol)
		}
	}
	return res, nil
}

// underlyingPrice is the close of the underlying's last bar that ended at or before tMS.
func (p *optionChainProducer) underlyingPrice(deps *FilterContext, symbol string, tMS int64) (float64, *errs.Error) {
	var price float64
	err := deps.loadBars([]string{symbol}, p.tf, 1, tMS, func(_ string, bars []*banexg.Kline) {
		if n := len(bars); n > 0 {
			price = bars[n-1].Close
		}
	})
	if err != nil {
		return 0, err
	}
	if !(price > 0) {
		return 0, errs.NewMsg(core.ErrRunTime, "option_chain: no %s bar of %s before %d to place the moneyness window", p.tf, symbol, tMS)
	}
	return price, nil
}
