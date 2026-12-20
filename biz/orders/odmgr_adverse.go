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
//	T > A  the bar of period A that holds the entry is the pessimistic window: its whole range counts as after the
//	       entry; the bars of period A after it follow their real order (stored bars of period A decide which of a
//	       stop-loss and a take-profit comes first). Without stored bars the whole bar of T is the window.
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

func (o *SimBroker) readAdverseSubBars(bar *orm.SeriesOHLCV, tfSecs float64) []*orm.SeriesOHLCV {
	aSecs := o.RuntimeCfg.adverseSecs
	if aSecs <= 0 || tfSecs <= aSecs || math.Mod(tfSecs, aSecs) != 0 {
		return nil
	}
	start, end := sim.OHLCBarOpenMS(bar), bar.EndMS
	if end <= start {
		end = bar.Time + int64(tfSecs*1000)
	}
	rows, err := o.fetchSubBars(bar, o.RuntimeCfg.adverseTF, start, end)
	if err != nil || len(rows) == 0 {
		return nil
	}
	aMS := int64(aSecs * 1000)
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
			cp.TimeFrame = o.RuntimeCfg.adverseTF
			r = &cp
		}
		subs = append(subs, r)
	}
	if len(subs) == 0 {
		return nil
	}
	sort.Slice(subs, func(i, j int) bool { return subs[i].Time < subs[j].Time })
	hi, lo := subs[0].High, subs[0].Low
	for _, s := range subs[1:] {
		hi, lo = max(hi, s.High), min(lo, s.Low)
	}
	tol := adverseSubBarTolerance * math.Max(math.Abs(bar.High), math.Abs(bar.Low))
	if math.Abs(hi-bar.High) > tol || math.Abs(lo-bar.Low) > tol {
		return nil
	}
	return subs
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

// adverseEntryIndex is the index of the sub-bar that holds the entry at rate of the matching bar; len(subs) when
// the entry is after the last sub-bar.
func (o *SimBroker) adverseEntryIndex(subs []*orm.SeriesOHLCV, bar *orm.SeriesOHLCV, tfSecs, rate float64) (int, int64) {
	entryMS := o.ohlcProfile().TimeAt(bar, tfSecs, rate)
	for i, s := range subs {
		if entryMS < s.EndMS {
			return i, entryMS
		}
	}
	return len(subs), entryMS
}

// adverseEntryWindow is the bar whose whole range counts as after the entry at rate of the matching bar: the
// sub-bar of the entry (T > A with stored bars), else bar itself.
func (o *SimBroker) adverseEntryWindow(bar *orm.SeriesOHLCV, tfSecs, rate float64) *orm.SeriesOHLCV {
	if o.adverseModeOf(tfSecs) != adverseSub {
		return bar
	}
	subs := o.adverseSubBars(bar, tfSecs)
	if subs == nil {
		return bar
	}
	if i, _ := o.adverseEntryIndex(subs, bar, tfSecs, rate); i < len(subs) {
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
func (o *SimBroker) adverseStopFill(od *ormo.InOutOrder, sl *ormo.TriggerState, tp *sim.OHLCProtection, bar *orm.SeriesOHLCV, tfSecs, rate float64, base sim.OHLCProtectionFill) (sim.OHLCProtectionFill, bool) {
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
			return o.adverseSubFill(od, slv, tp, bar, tfSecs, rate, subs), true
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
		return p != nil && (p.Hit || short && bar.High >= p.Price || !short && bar.Low <= p.Price)
	}
	reachTP := func(p *sim.OHLCProtection) bool {
		return p != nil && (p.Hit || short && bar.Low <= p.Price || !short && bar.High >= p.Price)
	}
	return reach(sl) || reachTP(tp)
}

// adverseSubFill matches the protections of an order that entered at rate of bar against the sub-bars of the
// window period: the sub-bar that holds the entry first (pessimistic for the stop-loss), then the following
// sub-bars as they are.
func (o *SimBroker) adverseSubFill(od *ormo.InOutOrder, sl, tp *sim.OHLCProtection, bar *orm.SeriesOHLCV, tfSecs, rate float64, subs []*orm.SeriesOHLCV) sim.OHLCProtectionFill {
	profile := o.ohlcProfile()
	aSecs := o.RuntimeCfg.adverseSecs
	first, entryMS := o.adverseEntryIndex(subs, bar, tfSecs, rate)
	for i := first; i < len(subs); i++ {
		sub := subs[i]
		var fill sim.OHLCProtectionFill
		if i == first {
			rs := 0.0
			if entryMS > sub.Time {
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
