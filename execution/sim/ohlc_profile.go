package sim

import (
	"strings"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/utils"
)

// OHLCProfile preserves the TS historical venue assumptions. It consumes the
// existing OHLC compatibility view only inside matching; DataSeries.Values
// remains the input and output model. Observable-quote execution has a separate
// profile and must not infer visible prices from this future bar range.
type OHLCProfile struct {
	LegacyIntrabar bool
	// SlippageBps (053) is the one-sided adverse slippage in basis points applied to market-type fills (market
	// orders, market stop entries, market stop-loss/take-profit exits). 0 = off (historical behaviour). Stops also
	// never fill better than the bar's opening gap.
	SlippageBps float64
}

// Slip moves price against the trader: buys pay more, sells receive less.
func (p OHLCProfile) Slip(price float64, isBuy bool) float64 {
	if p.SlippageBps <= 0 || price <= 0 {
		return price
	}
	if isBuy {
		return price * (1 + p.SlippageBps/10000)
	}
	return price * (1 - p.SlippageBps/10000)
}

func (p OHLCProfile) MarketPrice(bar *orm.SeriesOHLCV, rate float64) float64 {
	price, _, _ := p.PriceRange(bar, rate)
	return price
}

func (p OHLCProfile) StopEntryTriggered(isBuy bool, trigger, low, high float64) bool {
	if p.LegacyIntrabar {
		if isBuy {
			return trigger <= high
		}
		return trigger >= low
	}
	return trigger >= low && trigger <= high
}

// ohlcClock maps progress inside a matching bar (rate 0..1 of its trading) to time and back.
//
// Around the clock, and for a bar whose instrument has no session calendar or no EndMS, the bar trades from
// bar.Time for one fixed timeframe: the historical arithmetic, unchanged. On a session grid the bar trades from
// its real open (the first session of a daily bar, which is not its midnight label) to its own EndMS, and only
// inside sessions: breaks, nights and weekends inside the bar take no progress, so a fill never lands in them
// and a bar cut short by a close is as long as it really is.
type ohlcClock struct {
	session    bool
	start, end int64      // first and last instant of the bar's trading
	spanMS     int64      // trading time between them
	secs       int        // spanMS in whole seconds, the resolution of fill times
	gaps       [][2]int64 // closed stretches inside (start, end), in order
}

func newOHLCClock(bar *orm.SeriesOHLCV, tfSecs int) ohlcClock {
	tfMS := int64(tfSecs) * 1000
	c := ohlcClock{start: bar.Time, end: bar.Time + tfMS, spanMS: tfMS, secs: tfSecs}
	if bar.Ins == nil || bar.EndMS <= 0 || tfSecs <= 0 {
		return c
	}
	cal := bar.Ins.Calendar()
	if cal.Full() {
		return c
	}
	// Located by its end, so a remainder cut from the bar (CutBar keeps EndMS) resolves to the same bar.
	label := cal.Bind(tfMS).Align(bar.EndMS - 1)
	if cal.Bind(tfMS).BarEnd(label) != bar.EndMS {
		return c // not a bar of this calendar: fixed length
	}
	// BarOpen is the midnight label of a daily bar without a night session: trading begins after the
	// closed stretch that follows it.
	open := cal.Bind(tfMS).Open(label)
	gaps := cal.ClosedRanges(open, bar.EndMS)
	if len(gaps) > 0 && gaps[0][0] <= open {
		open, gaps = gaps[0][1], gaps[1:]
	}
	span := bar.EndMS - open
	for _, g := range gaps {
		span -= g[1] - g[0]
	}
	if span < 1000 {
		return c
	}
	return ohlcClock{session: true, start: open, end: bar.EndMS, spanMS: span, secs: int(span / 1000), gaps: gaps}
}

// OHLCBarOpenMS returns the time bar begins to trade: bar.Time, or the real open of a session-grid bar (the
// first session of a daily bar, which is not its midnight label).
func OHLCBarOpenMS(bar *orm.SeriesOHLCV) int64 {
	if bar.TimeFrame != "" {
		if clock := newOHLCClock(bar, utils.TFToSecs(bar.TimeFrame)); clock.session {
			return clock.start
		}
	}
	return bar.Time
}

// wall returns the instant at which off milliseconds of the bar's trading have passed.
func (c ohlcClock) wall(off int64) int64 {
	t := c.start + off
	for _, g := range c.gaps {
		if t <= g[0] {
			break
		}
		t += g[1] - g[0]
	}
	return t
}

// elapsed returns the trading time of the bar that has passed at ts.
func (c ohlcClock) elapsed(ts int64) int64 {
	d := ts - c.start
	for _, g := range c.gaps {
		if ts <= g[0] {
			break
		}
		d -= min(ts, g[1]) - g[0]
	}
	return d
}

// at returns the fill time for rate, in whole seconds of trading from the bar's open.
func (c ohlcClock) at(rate float64) int64 {
	return c.wall(int64(float64(c.secs)*rate) * 1000)
}

// rate returns the progress of the bar at ts.
func (c ohlcClock) rate(ts int64) float64 {
	return float64(c.elapsed(ts)) / float64(c.spanMS)
}

// secRate is rate in whole seconds. Around the clock it is measured from originMS, the start of the
// fixed-length period the caller aligned to.
func (c ohlcClock) secRate(ts, originMS int64) float64 {
	if c.session {
		return float64(c.elapsed(ts)/1000) / float64(c.secs)
	}
	return float64((ts-originMS)/1000) / float64(c.secs)
}

// before returns the instant d milliseconds of trading before now.
func (c ohlcClock) before(now, d int64) int64 {
	t := now - d
	for i := len(c.gaps) - 1; i >= 0; i-- {
		g := c.gaps[i]
		if g[0] >= now {
			continue
		}
		if stop := min(g[1], now); t < stop {
			t -= stop - g[0]
		}
	}
	return t
}

// OHLCOrder is an order projection, not a second time-series transport.
type OHLCOrder struct {
	OrderType           string
	IsBuy, Enter, Short bool
	Price, Stop         float64
	CreateAt            int64
}

type OHLCFill struct {
	Price, Rate   float64
	TimeMS        int64
	StopTriggered bool
}

// MatchPending retains historical second-resolution delay and alignment,
// price improvement, and stop-limit ordering, including clearing a stop whose
// subsequent limit remains unfilled. The caller supplies an existing bar view.
func (p OHLCProfile) MatchPending(bar *orm.SeriesOHLCV, order OHLCOrder, tfSecs int, netCost float64) (fill OHLCFill, matched bool) {
	fill.Price = order.Price
	fill.TimeMS = order.CreateAt + int64(netCost*1000)
	if bar == nil {
		return fill, false
	}
	clock := newOHLCClock(bar, tfSecs)
	if bar.Time > 0 && tfSecs > 0 {
		if order.CreateAt >= clock.end {
			return fill, false
		}
		if order.CreateAt-clock.start >= 1000 {
			return p.matchMidBarPending(bar, order, clock, netCost)
		}
	}
	// originMS is where the fill delay is measured from: the bar itself on a session grid, the fixed-length
	// period holding the fill time around the clock.
	originMS := clock.start
	if !clock.session {
		originMS = utils.AlignTfMSecs(fill.TimeMS, int64(tfSecs*1000))
	}
	if bar.Time > 0 && fill.TimeMS <= clock.start {
		// An order carried across a data gap first becomes fillable on the available bar.
		originMS = clock.start
		fill.TimeMS = clock.start
	}
	orderRate := max(0, clock.secRate(order.CreateAt, originMS))
	var minRate float64
	if order.Enter && order.Stop > 0 {
		if !p.StopEntryTriggered(order.IsBuy, order.Stop, bar.Low, bar.High) {
			return fill, false
		}
		fill.Price = order.Stop
		fill.StopTriggered = true
		if strings.Contains(order.OrderType, "limit") && order.Price > 0 && (order.Price > order.Stop) == order.Short {
			fill.Price = order.Price
		}
		minRate = p.MarketRate(bar, order.Stop, order.IsBuy, true, orderRate)
		fill.Rate = minRate
		fill.TimeMS = clock.at(minRate)
	}
	if strings.Contains(order.OrderType, "limit") && order.Price > 0 {
		if fill.StopTriggered {
			if p.LegacyIntrabar {
				trigOpen := order.Stop
				if order.IsBuy && bar.Open > trigOpen || !order.IsBuy && bar.Open < trigOpen {
					trigOpen = bar.Open
				}
				if order.IsBuy {
					if order.Price < bar.Low {
						return fill, false
					}
					if trigOpen <= order.Price {
						fill.Price = trigOpen
						return fill, true
					}
					fill.Price = order.Price
				} else {
					if order.Price > bar.High {
						return fill, false
					}
					if trigOpen >= order.Price {
						fill.Price = trigOpen
						return fill, true
					}
					fill.Price = order.Price
				}
				fill.Rate = p.MarketRate(bar, order.Price, order.IsBuy, false, minRate)
				fill.TimeMS = clock.at(fill.Rate)
				return fill, true
			}
			remOpen, remHigh, remLow := p.PriceRange(bar, minRate)
			price, reachable, gapFill := limitCrossPrice(order, remOpen, remHigh, remLow)
			if !reachable {
				return fill, false
			}
			fill.Price = price
			if gapFill {
				return fill, true
			}
			fill.Rate = p.MarketRate(bar, order.Price, order.IsBuy, false, minRate)
			fill.TimeMS = clock.at(fill.Rate)
			return fill, true
		}
		if order.IsBuy {
			if fill.Price < bar.Low {
				return fill, false
			}
			if fill.Price > bar.Open {
				fill.Price = bar.Open
			}
		} else {
			if fill.Price > bar.High {
				return fill, false
			}
			if fill.Price < bar.Open {
				fill.Price = bar.Open
			}
		}
		if minRate == 0 {
			minRate = orderRate
		}
		fill.Rate = p.MarketRate(bar, order.Price, order.IsBuy, false, minRate)
		fill.TimeMS = clock.at(fill.Rate)
	} else if !fill.StopTriggered {
		fill.Rate = clock.secRate(fill.TimeMS, originMS)
		fill.Price = p.MarketPrice(bar, fill.Rate)
	}
	if p.SlippageBps > 0 && !(strings.Contains(order.OrderType, "limit") && order.Price > 0) {
		ref := fill.Price
		if fill.StopTriggered {
			// a stop never fills better than the opening gap beyond its trigger
			if order.IsBuy && bar.Open > ref || !order.IsBuy && bar.Open < ref {
				ref = bar.Open
			}
		}
		fill.Price = p.Slip(ref, order.IsBuy)
	}
	return fill, true
}

// matchMidBarPending evaluates an order created strictly inside [open+1s, end) of the bar's
// trading window (such as a counter-order submitted from OnOrderChange on a sub-bar fill) against
// ONLY the causal post-activation remainder of bar, never matching pre-creation price extremes.
func (p OHLCProfile) matchMidBarPending(bar *orm.SeriesOHLCV, order OHLCOrder, clock ohlcClock, netCost float64) (fill OHLCFill, matched bool) {
	activeMS := order.CreateAt + int64(netCost*1000)
	fill.Price = order.Price
	fill.TimeMS = activeMS
	if activeMS >= clock.end {
		return fill, false
	}
	activeRate := clock.rate(activeMS)
	remOpen, remHigh, remLow := p.PriceRange(bar, activeRate)
	isLimit := strings.Contains(order.OrderType, "limit") && order.Price > 0

	if order.Enter && order.Stop > 0 {
		if !p.StopEntryTriggered(order.IsBuy, order.Stop, remLow, remHigh) {
			return fill, false
		}
		fill.Price = order.Stop
		fill.StopTriggered = true
		stopRate := max(activeRate, p.MarketRate(bar, order.Stop, order.IsBuy, true, activeRate))
		fill.Rate = stopRate
		fill.TimeMS = max(activeMS, clock.at(stopRate))
		if isLimit {
			postOpen, postHigh, postLow := p.PriceRange(bar, stopRate)
			price, reachable, gapFill := limitCrossPrice(order, postOpen, postHigh, postLow)
			if !reachable {
				return fill, false
			}
			fill.Price = price
			if gapFill {
				return fill, true
			}
			limRate := max(stopRate, p.MarketRate(bar, order.Price, order.IsBuy, false, stopRate))
			fill.Rate = limRate
			fill.TimeMS = max(activeMS, clock.at(limRate))
			return fill, true
		}
		if p.SlippageBps > 0 {
			ref := fill.Price
			if order.IsBuy && remOpen > ref || !order.IsBuy && remOpen < ref {
				ref = remOpen
			}
			fill.Price = p.Slip(ref, order.IsBuy)
		}
		return fill, true
	}

	if isLimit {
		if order.IsBuy {
			if order.Price < remLow-1e-12 {
				return fill, false
			}
			if remOpen <= order.Price+1e-12 {
				fill.Price = remOpen
				fill.Rate = activeRate
				fill.TimeMS = activeMS
				return fill, true
			}
			fill.Price = order.Price
		} else {
			if order.Price > remHigh+1e-12 {
				return fill, false
			}
			if remOpen >= order.Price-1e-12 {
				fill.Price = remOpen
				fill.Rate = activeRate
				fill.TimeMS = activeMS
				return fill, true
			}
			fill.Price = order.Price
		}
		limRate := max(activeRate, p.MarketRate(bar, order.Price, order.IsBuy, false, activeRate))
		fill.Rate = limRate
		fill.TimeMS = max(activeMS, clock.at(limRate))
		return fill, true
	}

	fill.Rate = activeRate
	fill.Price = p.Slip(remOpen, order.IsBuy)
	fill.TimeMS = activeMS
	return fill, true
}

type OHLCProtection struct {
	Price, Limit float64
	Hit          bool
	// Crossed: the market was already beyond Price when the protection was set, so it fills at once.
	Crossed bool
}

type OHLCProtectionFill struct {
	HitSL, HitTP, Ready                       bool
	TriggerPrice, CandidatePrice, Price, Rate float64
	TimeMS                                    int64
	OrderType                                 string
}

// ProtectionLimitPrice returns -1 for an unfillable limit, zero for market,
// or the historical limit price. Timing does not change maker classification.
func ProtectionLimitPrice(bar *orm.SeriesOHLCV, short bool, trigger, limit float64) float64 {
	if bar == nil {
		return -1
	}
	if limit > 0 {
		if short && limit < bar.Low || !short && limit > bar.High {
			return -1
		}
		if short && limit <= trigger || !short && limit >= trigger {
			return limit
		}
	}
	return 0
}

// ProtectionTime is the time of a protection fill at rate of the matching bar, counted back from nowMS (the
// bar's close on the matching clock): the part of the bar that is still ahead lies between the fill and nowMS.
// bar is the matching bar or a remainder cut from it, tfSecs its timeframe. On a session grid the part ahead
// is trading time, so breaks inside the bar are skipped.
func (p OHLCProfile) ProtectionTime(bar *orm.SeriesOHLCV, tfSecs float64, nowMS int64, rate float64) int64 {
	if clock := newOHLCClock(bar, int(tfSecs)); clock.session {
		return clock.before(nowMS, int64(float64(clock.spanMS)*(1-rate)))
	}
	return nowMS - int64(tfSecs*(1-rate)*1000)
}

// RateAt is the progress (0..1) of the matching bar at ts: the inverse of ProtectionTime on a bar that closes at
// its own end. bar is the complete matching bar, tfSecs its timeframe.
func (p OHLCProfile) RateAt(bar *orm.SeriesOHLCV, tfSecs float64, ts int64) float64 {
	if bar == nil {
		return 0
	}
	return min(max(newOHLCClock(bar, int(tfSecs)).rate(ts), 0), 1)
}

// TimeAt is the instant the matching bar reaches rate (whole seconds of trading from its open): the inverse of RateAt.
func (p OHLCProfile) TimeAt(bar *orm.SeriesOHLCV, tfSecs, rate float64) int64 {
	if bar == nil {
		return 0
	}
	return newOHLCClock(bar, int(tfSecs)).at(rate)
}

// MatchProtection preserves sticky hits, SL precedence on a dual hit, the
// take-profit limit override, and the distinct millisecond exit clock.
func (p OHLCProfile) MatchProtection(bar *orm.SeriesOHLCV, short bool, sl, tp *OHLCProtection, afterRate, tfSecs float64, nowMS int64) (fill OHLCProtectionFill) {
	if bar == nil {
		return fill
	}
	if sl != nil && sl.Crossed || tp != nil && tp.Crossed {
		if crossed, ok := p.matchCrossed(bar, short, sl, tp, afterRate, tfSecs, nowMS); ok {
			return crossed
		}
	}
	fill.HitSL = sl != nil && (sl.Hit || short && bar.High >= sl.Price || !short && bar.Low <= sl.Price)
	fill.HitTP = tp != nil && (tp.Hit || short && bar.Low <= tp.Price || !short && bar.High >= tp.Price)
	if fill.HitSL {
		fill.TriggerPrice = sl.Price
		fill.CandidatePrice = ProtectionLimitPrice(bar, short, sl.Price, sl.Limit)
	} else if fill.HitTP {
		fill.TriggerPrice = tp.Price
		fill.CandidatePrice = ProtectionLimitPrice(bar, short, tp.Price, tp.Limit)
		if fill.CandidatePrice == 0 && tp.Limit > 0 {
			fill.CandidatePrice = tp.Limit
		}
	} else {
		return fill
	}
	if fill.CandidatePrice < 0 {
		return fill
	}
	fill.Price = fill.CandidatePrice
	fill.OrderType = banexg.OdTypeMarket
	if fill.Price > 0 {
		fill.OrderType = banexg.OdTypeLimit
		fill.Rate = p.MarketRate(bar, fill.Price, short, true, afterRate)
	} else {
		fill.Rate = p.MarketRate(bar, fill.TriggerPrice, short, true, afterRate)
		fill.Price = p.MarketPrice(bar, fill.Rate)
		if p.SlippageBps > 0 {
			ref := fill.TriggerPrice
			if fill.HitSL && (!short && bar.Open < ref || short && bar.Open > ref) {
				ref = bar.Open // gap through the stop: filled at the open, not at the trigger
			}
			fill.Price = p.Slip(ref, short) // exit of a long sells, exit of a short buys
		}
	}
	fill.TimeMS = p.ProtectionTime(bar, tfSecs, nowMS, fill.Rate)
	fill.Ready = true
	return fill
}

// matchCrossed fills an already reached protection at the first price of the bar (stop-loss first). ok is false
// when its limit price keeps it from filling there; the regular match then handles it.
func (p OHLCProfile) matchCrossed(bar *orm.SeriesOHLCV, short bool, sl, tp *OHLCProtection, afterRate, tfSecs float64, nowMS int64) (fill OHLCProtectionFill, ok bool) {
	target, isStop := sl, true
	if sl == nil || !sl.Crossed {
		target, isStop = tp, false
	}
	price := p.MarketPrice(bar, afterRate)
	if target.Limit > 0 && (short && price > target.Limit || !short && price < target.Limit) {
		return fill, false
	}
	return OHLCProtectionFill{
		HitSL: isStop, HitTP: !isStop, Ready: true,
		TriggerPrice: target.Price, Price: p.Slip(price, short), Rate: afterRate,
		TimeMS: p.ProtectionTime(bar, tfSecs, nowMS, afterRate), OrderType: banexg.OdTypeMarket,
	}, true
}

// Entry helpers preserve SDK precision for spot/inverse/significant-digit
// markets without imposing the quote profile's linear-perpetual lattice.
func OHLCEntryPrice(exchange banexg.Venue, symbol string, price float64) (*banexg.Market, float64, *errs.Error) {
	market, err := exchange.GetMarket(symbol)
	if err != nil {
		return nil, 0, err
	}
	price, err = exchange.PrecPrice(market, price)
	return market, price, err
}

func OHLCEntryAmount(exchange banexg.Venue, market *banexg.Market, quoteCost, price float64) (raw, rounded float64, err *errs.Error) {
	raw = quoteCost / price
	rounded, err = exchange.PrecAmount(market, raw)
	return
}
func (p OHLCProfile) PriceRange(bar *orm.SeriesOHLCV, rate float64) (float64, float64, float64) {
	var (
		a, b, c, pa, totalLen float64
		aEndRate, bEndRate    float64
		start, end, posRate   float64
	)

	openP := bar.Open
	highP := bar.High
	lowP := bar.Low
	closeP := bar.Close
	preMoveFactor, closeLegFactor := 0.3, 1.3
	if p.LegacyIntrabar {
		preMoveFactor, closeLegFactor = 0, 1
	}

	if rate == 0 {
		return openP, highP, lowP
	}
	if rate >= 0.999 {
		return closeP, highP, lowP
	}
	newHigh, newLow := highP, lowP

	if openP <= closeP {
		// close > open, generally first moves down to the lower shadow line, then rises to the highest point, and finally retreats slightly to form the upper shadow line.
		// 阳线  一般是先下调走出下影线，然后上升到最高点，最后略微回撤，出现上影线
		pa = min((openP-lowP)*preMoveFactor, highP-openP) // a向下前的小幅向上回调，模拟震荡
		a = openP + pa - lowP
		b = highP - lowP
		c = (highP - closeP) * closeLegFactor // 多加些，模拟震荡
		totalLen = a + b + c + pa
		if totalLen == 0 {
			return closeP, highP, lowP
		}
		paEndRate := pa / totalLen
		aEndRate = (pa + a) / totalLen
		bEndRate = (pa + a + b) / totalLen
		if rate <= paEndRate {
			start, end, posRate = openP, openP+pa, rate/paEndRate
		} else if rate <= aEndRate {
			start, end, posRate = openP+pa, lowP, (rate-paEndRate)/(aEndRate-paEndRate)
		} else if rate <= bEndRate {
			start, end, posRate = lowP, highP, (rate-aEndRate)/(bEndRate-aEndRate)
			newLow = closeP
		} else {
			start, end, posRate = highP, closeP, (rate-bEndRate)/(1-bEndRate)
			newHigh, newLow = closeP, closeP
		}
	} else {
		// close < open. generally rises first and goes out of the upper shadow line, then drops to the lowest point, and finally pulls back slightly to form a lower shadow line.
		// 阴线  一般是先上升走出上影线，然后下降到最低点，最后略微回调，出现下影线
		pa = min((highP-openP)*preMoveFactor, openP-lowP) // a向上前的小幅向下回调，模拟震荡
		a = highP - (openP - pa)
		b = highP - lowP
		c = (closeP - lowP) * closeLegFactor // 模拟震荡
		totalLen = a + b + c + pa
		if totalLen == 0 {
			return closeP, highP, lowP
		}
		paEndRate := pa / totalLen
		aEndRate = (pa + a) / totalLen
		bEndRate = (pa + a + b) / totalLen
		if rate <= paEndRate {
			start, end, posRate = openP, openP-pa, rate/paEndRate
		} else if rate <= aEndRate {
			start, end, posRate = openP-pa, highP, (rate-paEndRate)/(aEndRate-paEndRate)
		} else if rate <= bEndRate {
			start, end, posRate = highP, lowP, (rate-aEndRate)/(bEndRate-aEndRate)
			newHigh = closeP
		} else {
			start, end, posRate = lowP, closeP, (rate-bEndRate)/(1-bEndRate)
			newHigh, newLow = closeP, closeP
		}
	}

	newOpen := start*(1-posRate) + end*posRate
	newHigh = max(newOpen, newHigh)
	newLow = min(newOpen, newLow)
	return newOpen, newHigh, newLow
}

// CutBar returns the part of bar after rate of its trading has passed. bar is a complete matching bar and
// tfMSecs its timeframe; the remainder keeps EndMS and starts at the instant rate is reached.
func (p OHLCProfile) CutBar(bar *orm.SeriesOHLCV, tfMSecs int64, rate float64) *orm.SeriesOHLCV {
	start, high, low := p.PriceRange(bar, rate)
	cutMS := bar.Time + int64(float64(tfMSecs)*rate)
	if clock := newOHLCClock(bar, int(tfMSecs/1000)); clock.session {
		cutMS = clock.wall(int64(float64(clock.spanMS) * rate))
	}
	return &orm.SeriesOHLCV{
		Sid:       bar.Sid,
		Ins:       bar.Ins,
		Source:    bar.Source,
		Time:      cutMS,
		EndMS:     bar.EndMS,
		TimeFrame: bar.TimeFrame,
		Open:      start,
		High:      high,
		Low:       low,
		Close:     bar.Close,
		Volume:    bar.Volume * (1 - rate),
		Quote:     bar.Quote,
		BuyVolume: bar.BuyVolume,
		TradeNum:  bar.TradeNum,
		Adj:       bar.Adj,
		IsWarmUp:  bar.IsWarmUp,
		Closed:    bar.Closed,
	}
}
func (p OHLCProfile) MarketRate(bar *orm.SeriesOHLCV, price float64, isBuy, isTrigger bool, minRate float64) float64 {
	if bar == nil {
		return minRate
	}
	if isTrigger {
		// For the order that triggers the price, it is not a pending order. If it is judged that it is not within the bar range, it is considered to be completed immediately.
		// 对于触发价格的订单，不是挂单，判断如果未在bar范围内，则认为立刻成交
		if price < bar.Low || price > bar.High {
			return minRate
		}
	} else {
		// Non-trigger mode, directly compare with the opening price
		// 非触发模式，直接和开盘价对比
		if isBuy && price >= bar.Open || !isBuy && price <= bar.Open {
			// 开盘立刻成交。
			return minRate
		}
	}

	var (
		a, b, c, pa, totalLen float64
	)

	openP := bar.Open
	highP := bar.High
	lowP := bar.Low
	closeP := bar.Close
	preMoveFactor, closeLegFactor := 0.3, 1.3
	if p.LegacyIntrabar {
		preMoveFactor, closeLegFactor = 0, 1
	}

	if openP <= closeP {
		// close > open. generally first moves down to the lower shadow line, then rises to the highest point, and finally retreats slightly to form the upper shadow line.
		// 阳线  一般是先下调走出下影线，然后上升到最高点，最后略微回撤，出现上影线
		pa = min((openP-lowP)*preMoveFactor, highP-openP) // a向下前的小幅向上回调，模拟震荡
		a = openP + pa - lowP                             // open~low. 开盘~最低
		b = highP - lowP                                  // low~high. 最低~最高
		c = (highP - closeP) * closeLegFactor             // high~close. 最高~收盘，模拟震荡
		totalLen = a + b + c + pa
		if totalLen == 0 {
			return 0.5
		}
		if isTrigger {
			// Trigger price, no need to consider buying and selling direction, direct comparison
			// 触发价格，无需考虑买卖方向，直接比较
			if !p.LegacyIntrabar && price >= openP && price <= openP+pa {
				// a向下前小幅向上回调时触发
				rate := (price - openP) / totalLen
				if rate >= minRate {
					return rate
				}
			} else if price < openP {
				// The trigger bid price is lower than the opening price, and it is triggered when the opening price is the lowest
				// 触发买价低于开盘，在开盘~最低时触发
				rate := (pa + openP + pa - price) / totalLen
				if rate >= minRate {
					return rate
				}
			}
			// Otherwise, it will be triggered from the lowest to the highest
			// 否则在最低~最高中触发
			rate := (pa + a + price - lowP) / totalLen
			if rate >= minRate {
				return rate
			} else {
				// Triggered during the highest to closing time
				// 在最高~收盘中触发
				return (pa + a + b + highP - price) / totalLen
			}
		} else {
			if isBuy {
				// Buy order, triggered at opening ~ lowest price
				// 买单，在开盘~最低时触发
				rate := (pa + openP + pa - price) / totalLen
				if rate >= minRate {
					return rate
				} else {
					// Trigger at minimum to maximum
					// 在最低~最高时触发
					return (pa + a + price - lowP) / totalLen
				}
			} else {
				// Sell order, triggered between the lowest and highest levels
				// 卖单，在最低~最高中触发
				rate := (pa + a + price - lowP) / totalLen
				if rate >= minRate {
					return rate
				} else {
					// Triggered during the highest to closing time
					// 在最高~收盘中触发
					return (pa + a + b + highP - price) / totalLen
				}
			}
		}
	} else {
		// close < open. generally rises first and goes out of the upper shadow line, then drops to the lowest point, and finally pulls back slightly to form a lower shadow line.
		// 阴线  一般是先上升走出上影线，然后下降到最低点，最后略微回调，出现下影线
		pa = min((highP-openP)*preMoveFactor, openP-lowP) // a向上前的小幅回调向下，模拟震荡
		a = highP - (openP - pa)                          // 开盘~最高
		b = highP - lowP                                  // 最高~最低
		c = (closeP - lowP) * closeLegFactor              // 最低~收盘，模拟震荡
		totalLen = a + b + c + pa
		if totalLen == 0 {
			return 0.5
		}
		if isTrigger {
			// Trigger price, no need to consider buying and selling direction, direct comparison
			// 触发价格，无需考虑买卖方向，直接比较
			if price < openP {
				if price >= openP-pa {
					// pa: 先小幅下降回调
					rate := (openP - price) / totalLen
					if rate >= minRate {
						return rate
					}
				}
				// If the trigger price is lower than the opening price, it must be triggered between the highest and lowest prices.
				// 触发价低于开盘，必然在最高~最低中触发
				rate := (pa + a + highP - price) / totalLen
				if rate >= minRate {
					return rate
				} else {
					// Triggered at the lowest price ~ closing price
					// 在最低~收盘中触发
					return (pa + a + b + price - lowP) / totalLen
				}
			} else {
				// The trigger price is higher than the opening price, and is triggered between the opening price and the highest price.
				// 触发价高于开盘，在开盘~最高中触发
				rate := (pa + price - openP + pa) / totalLen
				if rate >= minRate {
					return rate
				} else {
					// Trigger between highest and lowest
					// 在最高~最低中触发
					return (pa + a + highP - price) / totalLen
				}
			}
		} else {
			if isBuy {
				if price >= openP-pa {
					// 在向上前的小幅回调中触发
					rate := (openP - price) / totalLen
					if rate >= minRate {
						return rate
					}
				}
				// Buy orders must be triggered between the highest and lowest prices.
				// 买单，必然在最高~最低中触发
				rate := (pa + a + highP - price) / totalLen
				if rate >= minRate {
					return rate
				} else {
					// Triggered at the lowest price ~ closing price
					// 在最低~收盘中触发
					return (pa + a + b + price - lowP) / totalLen
				}
			} else {
				// Sell order, triggered from the opening to the highest price
				// 卖单，在开盘~最高中触发
				rate := (pa + price - openP + pa) / totalLen
				if rate >= minRate {
					return rate
				} else {
					// Trigger between highest and lowest
					// 在最高~最低中触发
					return (pa + a + highP - price) / totalLen
				}
			}
		}
	}
}

// limitCrossPrice prices a limit order against a (possibly partial) bar range. reachable is false when the range
// never crosses the limit. gapFill reports that the range opens through the limit, so the order fills at the open
// (bounded by the stop of a stop-limit) instead of at its own limit price.
func limitCrossPrice(order OHLCOrder, open, high, low float64) (price float64, reachable, gapFill bool) {
	if order.IsBuy {
		if order.Price < low-1e-12 {
			return order.Price, false, false
		}
		if open <= order.Price+1e-12 {
			return min(order.Price, max(open, order.Stop)), true, true
		}
		return order.Price, true, false
	}
	if order.Price > high+1e-12 {
		return order.Price, false, false
	}
	if open >= order.Price-1e-12 {
		return max(order.Price, min(open, order.Stop)), true, true
	}
	return order.Price, true, false
}
