package orders

import (
	"fmt"
	"math"
	"sort"

	"github.com/banbox/banbot/execution/sim"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg/utils"
)

// The adverse ruling of bt_intrabar_policy works at the resolution of bt_intrabar_adverse_tf (period A) for a
// matching bar of period T:
//
//	T > A  the pessimistic window is the first bar of period A inside the bar whose range really contains the entry
//	       price (the synthetic entry time is not used to find it: the real stop-loss may lie before it): its whole
//	       range counts as after the entry; the bars of period A after it follow their real order (stored bars of
//	       period A decide which of a stop-loss and a take-profit comes first). Without usable stored bars, or when
//	       none contains the entry price, the whole bar of T is the window. Missing bars of period A are rebuilt
//	       from complete runs of 1m bars.
//	T == A the whole bar (A = bar / 0: always the whole bar)
//	T < A  no ruling: the ambiguity inside the bar is finer than the resolution (legacy order)

type adverseMode int

const (
	adverseOff adverseMode = iota
	adverseWhole
	adverseSub
)

// SubBarSource reads the stored bars of period tf of ins whose open time lies in [startMS, endMS).
type SubBarSource func(ins *orm.Instrument, tf string, startMS, endMS int64) ([]*orm.SeriesOHLCV, error)

type advKey struct {
	sid    int32
	timeMS int64
	tfSecs int
}

// adverseSubBarTolerance is the relative tolerance of the check that the bars of period A rebuild the extremes of
// the bar of T (adjusted prices, a partial read or a different data source fail it and the whole bar is used).
const adverseSubBarTolerance = 1e-5

func (o *SimBroker) adverseModeOf(tfSecs float64) adverseMode {
	if !o.RuntimeCfg.IntrabarAdverse || o.LegacyIntrabarEnabled() {
		return adverseOff
	}
	a := o.RuntimeCfg.adverseSecs
	switch {
	case a <= 0 || tfSecs == a:
		return adverseWhole
	case tfSecs < a:
		return adverseOff
	}
	return adverseSub
}

// barTFSecs is the period of a matching bar in seconds, 0 when unknown.
func barTFSecs(bar *orm.SeriesOHLCV) float64 {
	if bar == nil {
		return 0
	}
	if bar.TimeFrame != "" {
		return float64(utils.TFToSecs(bar.TimeFrame))
	}
	if bar.EndMS > bar.Time {
		return float64(bar.EndMS-bar.Time) / 1000
	}
	return 0
}

// AdverseWindowStats are the entry bars whose adverse window came from stored sub-bars and those that fell back to
// the whole bar (no stored bars of the window period, or bars that do not rebuild the matching bar).
func (o *SimBroker) AdverseWindowStats() (windows, fallbacks int) {
	if o == nil {
		return 0, 0
	}
	return int(o.advWindow.Load()), int(o.advFall.Load())
}

// adverseSubBars returns the bars of period A inside the matching bar, nil when the window falls back to the whole
// bar. The result is cached per bar: every entry of the bar shares one read, and bars without an entry never read.
func (o *SimBroker) adverseSubBars(bar *orm.SeriesOHLCV, tfSecs float64) []*orm.SeriesOHLCV {
	key := advKey{bar.Sid, bar.Time, int(tfSecs)}
	o.advMu.Lock()
	defer o.advMu.Unlock()
	if subs, ok := o.advWins[key]; ok {
		return subs
	}
	if o.advWins == nil || len(o.advWins) > 1024 {
		o.advWins = make(map[advKey][]*orm.SeriesOHLCV)
	}
	subs := o.readAdverseSubBars(bar, tfSecs)
	o.advWins[key] = subs
	if subs == nil {
		o.advFall.Add(1)
	} else {
		o.advWindow.Add(1)
	}
	return subs
}

// noteNoEntryBar counts once per order that no stored sub-bar contains its entry price.
func (o *SimBroker) noteNoEntryBar(od *ormo.InOutOrder) {
	o.advMu.Lock()
	defer o.advMu.Unlock()
	if o.advMiss == nil || len(o.advMiss) > 1024 {
		o.advMiss = make(map[*ormo.InOutOrder]struct{})
	}
	if _, ok := o.advMiss[od]; !ok {
		o.advMiss[od] = struct{}{}
		o.advFall.Add(1)
	}
}

func (o *SimBroker) readAdverseSubBars(bar *orm.SeriesOHLCV, tfSecs float64) []*orm.SeriesOHLCV {
	aSecs := o.RuntimeCfg.adverseSecs
	if aSecs <= 0 || tfSecs <= aSecs || math.Mod(tfSecs, aSecs) != 0 {
		return nil
	}
	start, end := sim.OHLCBarOpenMS(bar), bar.EndMS
	if end <= start {
		end = bar.Time + int64(tfSecs*1000)
	}
	aTF, aMS := o.RuntimeCfg.adverseTF, int64(aSecs*1000)
	var subs []*orm.SeriesOHLCV
	if rows, err := o.fetchSubBars(bar, aTF, start, end); err == nil {
		subs = normalizeSubBars(rows, start, end, aTF, aMS)
	}
	// on a fixed-length grid every bar of period A must be there: a hole could hide the real stop-loss
	want := 0
	if sim.OHLCBarOpenMS(bar) == bar.Time && bar.EndMS-bar.Time == int64(tfSecs*1000) {
		want = int((end - start) / aMS)
	}
	if len(subs) >= want && subsRebuildBar(subs, bar) {
		return subs
	}
	// bars of period A are missing or incomplete: rebuild the missing ones from complete runs of 1m bars
	const fineMS = int64(60 * 1000)
	if aMS <= fineMS || aMS%fineMS != 0 {
		return nil
	}
	fine, err := o.fetchSubBars(bar, "1m", start, end)
	if err != nil || len(fine) == 0 {
		return nil
	}
	merged := mergeAggregatedSubBars(subs, fine, start, end, aTF, aMS, fineMS)
	if len(merged) >= want && subsRebuildBar(merged, bar) {
		return merged
	}
	return nil
}

// normalizeSubBars keeps the bars inside [start, end), completes EndMS/TimeFrame and sorts them by time.
func normalizeSubBars(rows []*orm.SeriesOHLCV, start, end int64, tf string, aMS int64) []*orm.SeriesOHLCV {
	subs := make([]*orm.SeriesOHLCV, 0, len(rows))
	for _, r := range rows {
		if r == nil || r.Time < start || r.Time >= end {
			continue
		}
		if r.EndMS <= r.Time || r.TimeFrame == "" {
			cp := *r
			if cp.EndMS <= cp.Time {
				cp.EndMS = cp.Time + aMS
			}
			cp.TimeFrame = tf
			r = &cp
		}
		subs = append(subs, r)
	}
	sort.Slice(subs, func(i, j int) bool { return subs[i].Time < subs[j].Time })
	return subs
}

// mergeAggregatedSubBars adds to subs (bars of period A) the bars of period A built from fine bars (1m) for the
// buckets subs lacks. A bucket aligned to A is built only from a complete run of fine bars; an incomplete one is
// left out.
func mergeAggregatedSubBars(subs, fine []*orm.SeriesOHLCV, start, end int64, tf string, aMS, fineMS int64) []*orm.SeriesOHLCV {
	have := make(map[int64]bool, len(subs))
	for _, s := range subs {
		have[s.Time] = true
	}
	need := int(aMS / fineMS)
	buckets := make(map[int64][]*orm.SeriesOHLCV)
	for _, f := range normalizeSubBars(fine, start, end, "1m", fineMS) {
		k := f.Time - f.Time%aMS
		if !have[k] {
			buckets[k] = append(buckets[k], f)
		}
	}
	out := append([]*orm.SeriesOHLCV(nil), subs...)
	for k, fs := range buckets {
		if len(fs) != need {
			continue
		}
		complete := true
		for i, f := range fs {
			if f.Time != k+int64(i)*fineMS {
				complete = false
				break
			}
		}
		if !complete {
			continue
		}
		agg := *fs[0]
		agg.Time, agg.EndMS, agg.TimeFrame = k, k+aMS, tf
		agg.Close = fs[len(fs)-1].Close
		agg.Volume, agg.Quote, agg.BuyVolume, agg.TradeNum = 0, 0, 0, 0
		for _, f := range fs {
			agg.High, agg.Low = max(agg.High, f.High), min(agg.Low, f.Low)
			agg.Volume += f.Volume
			agg.Quote += f.Quote
			agg.BuyVolume += f.BuyVolume
			agg.TradeNum += f.TradeNum
		}
		out = append(out, &agg)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time < out[j].Time })
	return out
}

// subsRebuildBar reports whether the sub-bars reproduce the extremes of the matching bar (within a tolerance for
// rounding): adjusted prices, a partial read or another data source fail it.
func subsRebuildBar(subs []*orm.SeriesOHLCV, bar *orm.SeriesOHLCV) bool {
	if len(subs) == 0 {
		return false
	}
	hi, lo := subs[0].High, subs[0].Low
	for _, s := range subs[1:] {
		hi, lo = max(hi, s.High), min(lo, s.Low)
	}
	tol := adverseSubBarTolerance * math.Max(math.Abs(bar.High), math.Abs(bar.Low))
	return math.Abs(hi-bar.High) <= tol && math.Abs(lo-bar.Low) <= tol
}

func (o *SimBroker) fetchSubBars(bar *orm.SeriesOHLCV, tf string, startMS, endMS int64) ([]*orm.SeriesOHLCV, error) {
	ins := bar.Ins
	if ins == nil && o.Symbols != nil {
		ins = o.Symbols.BySID(bar.Sid)
	}
	if ins == nil {
		return nil, fmt.Errorf("adverse window: instrument %d unknown", bar.Sid)
	}
	if o.SubBars != nil {
		return o.SubBars(ins, tf, startMS, endMS)
	}
	deps := o.WalletDeps.DataDeps()
	if deps == nil || deps.Storage == nil {
		return nil, fmt.Errorf("adverse window: no storage")
	}
	sess, conn, err := deps.ConnFor(ins)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	_, rows, err := series.On(sess).GetSeries(deps.Context(), ins, tf, startMS, endMS, 0, false)
	if err != nil {
		return nil, err
	}
	out := make([]*orm.SeriesOHLCV, 0, len(rows))
	for _, row := range rows {
		if row == nil || row.TimeMS < startMS || row.TimeMS >= endMS {
			continue
		}
		view, vErr := row.OHLCV(ins)
		if vErr != nil {
			return nil, vErr
		}
		out = append(out, view)
	}
	return out, nil
}

// entryPrice is the fill price of the entry of od.
func entryPrice(od *ormo.InOutOrder) float64 {
	if od.Enter != nil && od.Enter.Average > 0 {
		return od.Enter.Average
	}
	return od.InitPrice
}

// adverseEntryIndex is the index of the first sub-bar whose range contains the entry price (widened by the
// slippage of the fill), at or after fromMS when that is set; -1 when none does. It reads only the stored bars: the
// time the synthetic path gives the entry does not decide the window.
func (o *SimBroker) adverseEntryIndex(subs []*orm.SeriesOHLCV, od *ormo.InOutOrder, fromMS int64) int {
	px := entryPrice(od)
	if px <= 0 {
		return -1
	}
	slip := o.RuntimeCfg.SlippageBps / 1e4
	for i, s := range subs {
		if s.EndMS <= fromMS {
			continue
		}
		if px >= s.Low*(1-slip) && px <= s.High*(1+slip) {
			return i
		}
	}
	return -1
}

// adverseEntryWindow is the bar whose whole range counts as after the entry of od: the first sub-bar that contains
// the entry price (T > A with stored bars), else bar itself.
func (o *SimBroker) adverseEntryWindow(od *ormo.InOutOrder, bar *orm.SeriesOHLCV, tfSecs float64) *orm.SeriesOHLCV {
	if o.adverseModeOf(tfSecs) != adverseSub {
		return bar
	}
	subs := o.adverseSubBars(bar, tfSecs)
	if subs == nil {
		return bar
	}
	if i := o.adverseEntryIndex(subs, od, 0); i >= 0 {
		return subs[i]
	}
	return bar
}

// adverseStopFill is the bt_intrabar_policy: adverse rule for an order that entered in this bar: the entry's own
// time inside the bar comes from the synthetic path, whose direction is the candle colour (the close), so the order
// of the entry and the lows and highs of the bar is not known when the order was placed. The stop-loss is therefore
// matched on the pessimistic window, as if the price went against the position right after the entry; a stop-loss
// that the window reaches wins over a take-profit of the same window.
//
// The window is the whole bar when the matching period equals bt_intrabar_adverse_tf (or that is bar / 0, or no
// stored bars of that period exist): ok is then true only when the whole bar reaches the stop-loss and the regular
// match did not (base is that match), and fill is the stop-loss fill. For a coarser bar with stored bars of the
// window period the result is the whole ruling and replaces base: the stop-loss over the whole sub-bar of the entry
// (a take-profit only on what follows the entry inside it), then the later sub-bars in their real order. fill may
// then have neither HitSL nor HitTP (nothing is reached after the entry). rate is the path position of the entry.
func (o *SimBroker) adverseStopFill(od *ormo.InOutOrder, sl *ormo.TriggerState, tp *sim.OHLCProtection, bar *orm.SeriesOHLCV, tfSecs, rate float64, fromMS int64, base sim.OHLCProtectionFill) (sim.OHLCProtectionFill, bool) {
	var none sim.OHLCProtectionFill
	if !o.fullBarAfterEntry || bar == nil {
		return none, false
	}
	mode := o.adverseModeOf(tfSecs)
	if mode == adverseOff {
		return none, false
	}
	slv := ohlcProtectionView(sl)
	if mode == adverseSub {
		if !protectionReachable(od.Short, bar, slv, tp) {
			return none, false // the protections lie outside the bar: nothing to rule, nothing to read
		}
		if subs := o.adverseSubBars(bar, tfSecs); subs != nil {
			if first := o.adverseEntryIndex(subs, od, fromMS); first >= 0 {
				return o.adverseSubFill(od, slv, tp, bar, tfSecs, rate, first, subs), true
			}
			o.noteNoEntryBar(od) // no stored bar contains the entry price: the whole bar
		}
	}
	if sl == nil || base.HitSL {
		return none, false
	}
	profile := o.ohlcProfile()
	fill := profile.MatchProtection(bar, od.Short, slv, nil, 0, tfSecs, o.priceNow())
	if !fill.HitSL || !fill.Ready {
		return none, false
	}
	fill.Rate = max(rate, fill.Rate)
	fill.TimeMS = profile.ProtectionTime(bar, tfSecs, o.priceNow(), fill.Rate)
	return fill, true
}

// protectionReachable reports whether the range of bar reaches the stop-loss or the take-profit (or one of them
// already hit).
func protectionReachable(short bool, bar *orm.SeriesOHLCV, sl, tp *sim.OHLCProtection) bool {
	reach := func(p *sim.OHLCProtection) bool {
		return p != nil && (p.Hit || p.Crossed || short && bar.High >= p.Price || !short && bar.Low <= p.Price)
	}
	reachTP := func(p *sim.OHLCProtection) bool {
		return p != nil && (p.Hit || p.Crossed || short && bar.Low <= p.Price || !short && bar.High >= p.Price)
	}
	return reach(sl) || reachTP(tp)
}

// adverseSubFill matches the protections of an order that entered at rate of bar against the sub-bars of the
// window period: the sub-bar that holds the entry first (pessimistic for the stop-loss), then the following
// sub-bars as they are.
func (o *SimBroker) adverseSubFill(od *ormo.InOutOrder, sl, tp *sim.OHLCProtection, bar *orm.SeriesOHLCV, tfSecs, rate float64, first int, subs []*orm.SeriesOHLCV) sim.OHLCProtectionFill {
	profile := o.ohlcProfile()
	aSecs := o.RuntimeCfg.adverseSecs
	entryMS := profile.TimeAt(bar, tfSecs, rate)
	for i := first; i < len(subs); i++ {
		sub := subs[i]
		var fill sim.OHLCProtectionFill
		if i == first {
			rs := 0.0
			if entryMS > sub.Time && entryMS < sub.EndMS {
				rs = profile.RateAt(sub, aSecs, entryMS)
			}
			cur := sub
			if rs > 0 {
				cur = o.CutSeriesFromRate(sub, sub.EndMS-sub.Time, rs)
			}
			fill = profile.MatchProtection(cur, od.Short, sl, tp, 0, aSecs, sub.EndMS)
			if fill.Ready && rs > 0 {
				fill.Rate = rs + (1-rs)*fill.Rate
			}
			if !fill.HitSL && sl != nil {
				if adv := profile.MatchProtection(sub, od.Short, sl, nil, 0, aSecs, sub.EndMS); adv.HitSL && adv.Ready {
					adv.Rate = max(rs, adv.Rate)
					fill = adv
				}
			}
		} else {
			fill = profile.MatchProtection(sub, od.Short, sl, tp, 0, aSecs, sub.EndMS)
		}
		if !fill.HitSL && !fill.HitTP {
			continue
		}
		if fill.Ready {
			at := profile.ProtectionTime(sub, aSecs, sub.EndMS, fill.Rate)
			fill.Rate = max(rate, profile.RateAt(bar, tfSecs, at))
			fill.TimeMS = profile.ProtectionTime(bar, tfSecs, o.priceNow(), fill.Rate)
		}
		return fill
	}
	return sim.OHLCProtectionFill{}
}
