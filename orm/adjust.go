package orm

import (
	"fmt"
	"sort"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/utils"
)

// Price adjustment at read time. Bars are stored raw; an instrument with corporate actions or contract rolls has a
// FactorLine of cumulative backward factors, and a read applies one of three modes:
//
//	none: raw prices
//	pre:  price(t) = raw(t) * F(t) / F(anchor)   forward adjustment anchored at "now": the newest bar is raw
//	post: price(t) = raw(t) * F(t)               backward adjustment: the oldest bar is raw
//
// Fields scale by their class (ScaleOfField): prices by the price ratio, volumes by the inverse share ratio
// (splits and bonus issues only), everything else is unchanged. Adjusted rows carry Values["factor"], the applied
// price ratio (adjusted = raw * factor); a row without it is raw.

// Names of the adjustment modes in configuration and APIs.
const (
	AdjModeNone = "none"
	AdjModePre  = "pre"
	AdjModePost = "post"
)

// Kinds of AdjEvent.
const (
	AdjEventCorpAction = "corp_action"
	AdjEventRoll       = "roll"
)

// ParseAdjMode maps a mode name to core.AdjNone / AdjFront / AdjBehind. The empty name is the default, pre.
func ParseAdjMode(name string) (int, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", AdjModePre:
		return core.AdjFront, nil
	case AdjModePost:
		return core.AdjBehind, nil
	case AdjModeNone:
		return core.AdjNone, nil
	}
	return 0, fmt.Errorf("invalid adjust mode %q, use %q, %q or %q", name, AdjModeNone, AdjModePre, AdjModePost)
}

// AdjModeName is the inverse of ParseAdjMode (0 is the default mode, pre).
func AdjModeName(mode int) string {
	switch mode {
	case core.AdjNone:
		return AdjModeNone
	case core.AdjBehind:
		return AdjModePost
	}
	return AdjModePre
}

// AdjPoint is the state of an instrument's adjustment from StartMS (inclusive) until the next point.
type AdjPoint struct {
	StartMS int64
	// Factor is the cumulative backward price factor: post-adjusted price = raw price * Factor. It grows by
	// (price before / theoretical price after) at every ex-date or roll.
	Factor float64
	// Share is the cumulative share factor: shares held now per share held at the start of the line. It changes
	// at splits, bonus issues and rights issues only; 0 means 1.
	Share float64
	// SubID is the sid of the contract a continuous series trades from StartMS, 0 for ordinary instruments.
	SubID int32
	// Ins is the instrument of SubID when the loader resolved it.
	Ins *Instrument
}

func (p AdjPoint) share() float64 {
	if p.Share <= 0 {
		return 1
	}
	return p.Share
}

func (p AdjPoint) factor() float64 {
	if p.Factor <= 0 {
		return 1
	}
	return p.Factor
}

// FactorLine is the adjustment history of one instrument: points ascending by StartMS. Before the first point
// the factors are 1. A published line is immutable; a nil line means "no adjustment".
type FactorLine struct {
	Sid    int32
	Points []AdjPoint
	// roll is set when a point names a contract: the line is the roll table of a continuous series.
	roll bool
}

// NewFactorLine sorts points by StartMS (the last of equal times wins) and returns the line.
func NewFactorLine(sid int32, points []AdjPoint) *FactorLine {
	pts := append([]AdjPoint(nil), points...)
	sort.SliceStable(pts, func(i, j int) bool { return pts[i].StartMS < pts[j].StartMS })
	out := pts[:0]
	for _, p := range pts {
		if n := len(out); n > 0 && out[n-1].StartMS == p.StartMS {
			out[n-1] = p
			continue
		}
		out = append(out, p)
	}
	line := &FactorLine{Sid: sid, Points: out}
	for i := range out {
		if out[i].SubID != 0 {
			line.roll = true
			break
		}
	}
	return line
}

// Empty reports whether the line never changes prices or contracts.
func (l *FactorLine) Empty() bool {
	return l == nil || len(l.Points) == 0
}

// index returns the position of the point in effect at ms, -1 before the first point.
func (l *FactorLine) index(ms int64) int {
	if l == nil {
		return -1
	}
	pts := l.Points
	// Reads are overwhelmingly at the newest point.
	if n := len(pts); n > 0 && pts[n-1].StartMS <= ms {
		return n - 1
	}
	return sort.Search(len(pts), func(i int) bool { return pts[i].StartMS > ms }) - 1
}

// At returns the point in effect at ms: Factor and Share 1 before the first point.
func (l *FactorLine) At(ms int64) AdjPoint {
	if i := l.index(ms); i >= 0 {
		return l.Points[i]
	}
	return AdjPoint{Factor: 1, Share: 1}
}

// NextChange returns the first point that takes effect after afterMS.
func (l *FactorLine) NextChange(afterMS int64) (AdjPoint, bool) {
	if l == nil {
		return AdjPoint{}, false
	}
	i := l.index(afterMS) + 1
	if i >= len(l.Points) {
		return AdjPoint{}, false
	}
	return l.Points[i], true
}

// Ratios returns what a bar at barMS is multiplied by under mode with the anchor anchorMS: prices by price,
// volumes by volume. Both are 1 for core.AdjNone and for an empty line.
func (l *FactorLine) Ratios(mode int, barMS, anchorMS int64) (price, volume float64) {
	if l.Empty() || mode == core.AdjNone {
		return 1, 1
	}
	at := l.At(barMS)
	if mode == core.AdjBehind {
		return at.factor(), 1 / at.share()
	}
	anchor := l.At(anchorMS)
	return at.factor() / anchor.factor(), anchor.share() / at.share()
}

// Segments returns the line as consecutive AdjInfo segments ending at endMS, with the ratios of mode and anchor
// applied. An empty line has no segments.
func (l *FactorLine) Segments(mode int, anchorMS, endMS int64) []*AdjInfo {
	if l.Empty() {
		return nil
	}
	out := make([]*AdjInfo, 0, len(l.Points))
	for i, p := range l.Points {
		stop := endMS
		if i+1 < len(l.Points) {
			stop = l.Points[i+1].StartMS
		}
		price, volume := l.Ratios(mode, p.StartMS, anchorMS)
		out = append(out, &AdjInfo{Instrument: p.Ins, Factor: p.factor(), Share: p.share(), CumFactor: price,
			VolFactor: volume, StartMS: p.StartMS, StopMS: stop})
	}
	return out
}

// AdjEvent tells that the adjustment of an instrument changed at TimeMS: an ex-date (corporate action) or a
// contract roll of a continuous series. It carries what the consumers need: the data layer re-adjusts history
// with the new anchor, strategies rescale their price levels by PriceRatio, and the execution ledger restates
// positions (ShareRatio, Actions) and cash (dividends in Actions).
type AdjEvent struct {
	Sid    int32
	Ins    *Instrument
	TimeMS int64  // when the new factor takes effect (ex time, or the first bar of the new contract)
	Kind   string // AdjEventCorpAction or AdjEventRoll
	// PrevFactor and Factor are the cumulative backward factors before and from TimeMS.
	PrevFactor float64
	Factor     float64
	// PriceRatio = PrevFactor / Factor: what a price of before TimeMS is multiplied by to be comparable with
	// prices from TimeMS on (0.5 for a 2-for-1 split, (close - cash) / close for a cash dividend).
	PriceRatio float64
	// ShareRatio is the number of shares held from TimeMS per share held before (2 for a 2-for-1 split, 1 for
	// cash dividends and rolls).
	ShareRatio float64
	// Actions are the corporate actions with ex time TimeMS, empty when only a vendor factor is known.
	Actions []*CorpAction
	// PrevSubID and SubID are the contracts of a continuous series before and from TimeMS (AdjEventRoll).
	PrevSubID int32
	SubID     int32
	// PrevSubIns and SubIns are the instruments of PrevSubID and SubID when the line's loader resolved them.
	PrevSubIns *Instrument
	SubIns     *Instrument
	// Mode is the adjustment mode of the feed that emitted the event (AdjMode*), "" outside a feed.
	Mode string
	// LevelRatio is what price levels expressed in the feed's price space before TimeMS (stop-loss, take-profit,
	// pending trigger and limit prices) are multiplied by to stay comparable with the bars fed from TimeMS on:
	// PriceRatio under pre and none (the price space moves with the newest raw price), 1 under post (the
	// backward-adjusted space never moves). Quantities are not part of it: see ShareRatio.
	LevelRatio float64
	// Replayed tells that the feed re-read the instrument's warm-up window with the new anchor and replayed it
	// as warm-up bars after this event (pre mode).
	Replayed bool
	// Warmup tells that the event was absorbed by a warm-up read of the feeder (history before the run): it
	// restates the price space only and is not delivered to strategies (Event).
	Warmup bool
}

// EventAt builds the event of the point that takes effect exactly at ms, nil when no point starts there or the
// point changes nothing.
func (l *FactorLine) EventAt(ins *Instrument, ms int64) *AdjEvent {
	i := l.index(ms)
	if i < 0 || l.Points[i].StartMS != ms {
		return nil
	}
	return l.eventOf(ins, i)
}

func (l *FactorLine) eventOf(ins *Instrument, i int) *AdjEvent {
	cur := l.Points[i]
	prev := AdjPoint{Factor: 1, Share: 1}
	if i > 0 {
		prev = l.Points[i-1]
	}
	if cur.factor() == prev.factor() && cur.share() == prev.share() && cur.SubID == prev.SubID {
		return nil
	}
	kind := AdjEventCorpAction
	if cur.SubID != 0 || prev.SubID != 0 {
		kind = AdjEventRoll
	}
	return &AdjEvent{Sid: l.Sid, Ins: ins, TimeMS: cur.StartMS, Kind: kind, PrevFactor: prev.factor(),
		Factor: cur.factor(), PriceRatio: prev.factor() / cur.factor(), ShareRatio: cur.share() / prev.share(),
		PrevSubID: prev.SubID, SubID: cur.SubID, PrevSubIns: prev.Ins, SubIns: cur.Ins}
}

// Events returns the events of the points taking effect inside (afterMS, untilMS], ascending.
func (l *FactorLine) Events(ins *Instrument, afterMS, untilMS int64) []*AdjEvent {
	if l.Empty() {
		return nil
	}
	var out []*AdjEvent
	for i := l.index(afterMS) + 1; i < len(l.Points) && l.Points[i].StartMS <= untilMS; i++ {
		if evt := l.eventOf(ins, i); evt != nil {
			out = append(out, evt)
		}
	}
	return out
}

// Adjust returns rows adjusted under mode with the anchor anchorMS. Rows are never modified: a row whose ratios
// are both 1 is returned as is (same pointer, no "factor" key), every other row is a copy with scaled Values,
// Values["factor"] = applied price ratio and Adj describing its segment. With an empty line or core.AdjNone the
// input slice itself is returned, so the non-adjusted path allocates nothing.
func (l *FactorLine) Adjust(rows []*DataSeries, mode int, anchorMS int64) []*DataSeries {
	if l.Empty() || mode == core.AdjNone || len(rows) == 0 {
		return rows
	}
	var out []*DataSeries
	var scales map[string]int
	segIdx := -2
	var info *AdjInfo
	var price, volume float64
	for i, row := range rows {
		if row == nil {
			continue
		}
		if idx := l.index(row.TimeMS); idx != segIdx {
			segIdx = idx
			price, volume = l.Ratios(mode, row.TimeMS, anchorMS)
			info = nil
		}
		if price == 1 && volume == 1 {
			if l.roll && (row.Adj == nil || row.Adj.Instrument == nil) && segIdx >= 0 && l.Points[segIdx].Ins != nil {
				// a row of a continuous series always says which contract it comes from
				if out == nil {
					out = make([]*DataSeries, 0, len(rows))
					out = append(out, rows[:i]...)
				}
				if info == nil {
					info = l.segmentInfo(segIdx, price, volume)
				}
				cp := *row
				cp.Adj = info
				out = append(out, &cp)
				continue
			}
			if out != nil {
				out = append(out, row)
			}
			continue
		}
		if out == nil {
			out = make([]*DataSeries, 0, len(rows))
			out = append(out, rows[:i]...)
		}
		if info == nil {
			info = l.segmentInfo(segIdx, price, volume)
		}
		if scales == nil {
			scales = make(map[string]int, len(row.Values)+1)
		}
		out = append(out, adjustRow(row, price, volume, info, scales))
	}
	if out == nil {
		return rows
	}
	return out
}

func (l *FactorLine) segmentInfo(idx int, price, volume float64) *AdjInfo {
	info := &AdjInfo{Factor: 1, Share: 1, CumFactor: price, VolFactor: volume}
	if idx >= 0 {
		p := l.Points[idx]
		info.Instrument, info.Factor, info.Share, info.StartMS = p.Ins, p.factor(), p.share(), p.StartMS
	}
	if idx+1 < len(l.Points) {
		info.StopMS = l.Points[idx+1].StartMS
	}
	return info
}

func adjustRow(row *DataSeries, price, volume float64, info *AdjInfo, scales map[string]int) *DataSeries {
	cp := *row
	cp.Values = make(map[string]any, len(row.Values)+1)
	for key, val := range row.Values {
		scale, ok := scales[key]
		if !ok {
			scale = ScaleOfField(key)
			scales[key] = scale
		}
		ratio := 1.0
		switch scale {
		case AdjScalePrice:
			ratio = price
		case AdjScaleVolume:
			ratio = volume
		}
		if ratio != 1 && val != nil {
			if num, isFloat := val.(float64); isFloat {
				val = num * ratio
			} else if num, err := utils.ToFloat64(val); err == nil {
				val = num * ratio
			}
		}
		cp.Values[key] = val
	}
	cp.Values[FieldFactor] = price
	cp.Adj = info
	return &cp
}

// AdjFactor returns the price ratio applied to the row (adjusted = raw * factor): 1 for a raw row.
func (evt *DataSeries) AdjFactor() float64 {
	if evt == nil {
		return 1
	}
	if val, ok := evt.Values[FieldFactor].(float64); ok && val > 0 {
		return val
	}
	return 1
}

// RescaleSeries returns a copy of row with its price fields multiplied by price and its volume fields by volume
// (field classes as in Adjust), and Values["factor"] updated accordingly. It moves an already adjusted row to a
// new anchor. The row itself is returned when both ratios are 1.
func RescaleSeries(row *DataSeries, price, volume float64) *DataSeries {
	if row == nil || (price == 1 && volume == 1) {
		return row
	}
	prev := row.AdjFactor()
	info := row.Adj
	if info != nil {
		cp := *info
		cp.CumFactor, cp.VolFactor = prev*price, volume
		if info.VolFactor > 0 {
			cp.VolFactor = info.VolFactor * volume
		}
		info = &cp
	}
	out := adjustRow(row, price, volume, info, make(map[string]int, len(row.Values)+1))
	out.Values[FieldFactor] = prev * price
	return out
}

// RawFloat returns the raw (unadjusted) value of a price or volume field of a possibly adjusted row: the stored
// value divided by the ratio that was applied to its class. Orders, matching and positions use raw prices.
func (evt *DataSeries) RawFloat(key string) (float64, error) {
	val, err := evt.FloatValue(key)
	if err != nil {
		return 0, err
	}
	switch ScaleOfField(key) {
	case AdjScalePrice:
		return val / evt.AdjFactor(), nil
	case AdjScaleVolume:
		if evt.Adj != nil && evt.Adj.VolFactor > 0 {
			return val / evt.Adj.VolFactor, nil
		}
	}
	return val, nil
}

// ScaleValue moves a raw value of field into the price space of the adjusted bar a describes (price fields by
// CumFactor, volume fields by VolFactor, see ScaleOfField). nil a, NULL and non-numeric values are returned as
// they are. It is for fields joined to a bar after the bar was adjusted.
func (a *AdjInfo) ScaleValue(field string, val any) any {
	if a == nil || val == nil {
		return val
	}
	ratio := 1.0
	switch ScaleOfField(field) {
	case AdjScalePrice:
		ratio = a.CumFactor
	case AdjScaleVolume:
		ratio = a.VolFactor
	}
	if ratio == 1 || ratio <= 0 {
		return val
	}
	if num, err := utils.ToFloat64(val); err == nil {
		return num * ratio
	}
	return val
}
