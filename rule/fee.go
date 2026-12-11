package rule

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
)

// MaxFeeItems is the largest number of fee components a rule set may have.
const MaxFeeItems = 8

const (
	basisNotional = iota
	basisUnit
	basisContract
	basisFlat
)

const (
	roundNearest = iota
	roundUp
	roundDown
)

// Fill is one execution to charge fees on.
type Fill struct {
	Side   Side
	Offset Offset // OffsetNone on one-way markets
	Maker  bool
	Price  float64
	Qty    float64
	TimeMS int64 // fill time (unix ms) for dated rates; 0 = the latest rates
}

// FeeState carries an order's running totals between its partial fills so that per-order
// minimums and caps are charged once. Keep one per order, zero value to start, and pass it
// to every Fee call of that order.
type FeeState struct {
	notional float64
	raw      [MaxFeeItems]float64 // accumulated uncapped amount per component
	charged  [MaxFeeItems]float64 // accumulated charged amount per component
}

// feeStateJSON is the stored form of FeeState.
type feeStateJSON struct {
	Notional float64   `json:"n,omitempty"`
	Raw      []float64 `json:"r,omitempty"`
	Charged  []float64 `json:"c,omitempty"`
}

// MarshalJSON stores the running totals so that a ledger can persist the state of a working order.
func (s FeeState) MarshalJSON() ([]byte, error) {
	last := 0
	for i := range s.raw {
		if s.raw[i] != 0 || s.charged[i] != 0 {
			last = i + 1
		}
	}
	return json.Marshal(feeStateJSON{s.notional, s.raw[:last], s.charged[:last]})
}

// UnmarshalJSON restores a state written by MarshalJSON.
func (s *FeeState) UnmarshalJSON(data []byte) error {
	var v feeStateJSON
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	if len(v.Raw) > MaxFeeItems || len(v.Charged) > MaxFeeItems {
		return fmt.Errorf("rule: fee state has more than %d components", MaxFeeItems)
	}
	*s = FeeState{notional: v.Notional}
	copy(s.raw[:], v.Raw)
	copy(s.charged[:], v.Charged)
	return nil
}

// FeeItem is the charge of one fee component for a fill. A negative Amount is a rebate.
type FeeItem struct {
	Name   string
	Type   string
	Amount float64
}

// FeeResult is the itemised fee of one fill, all in Currency.
type FeeResult struct {
	Total    float64
	Currency string
	N        int
	Items    [MaxFeeItems]FeeItem // Items[:N] are the components that apply to the fill
}

// List returns the components that apply to the fill.
func (f *FeeResult) List() []FeeItem { return f.Items[:f.N] }

// ByType sums the items of one component type (FeeCommission, FeeTax, ...).
func (f *FeeResult) ByType(typ string) float64 {
	sum := 0.0
	for i := 0; i < f.N; i++ {
		if f.Items[i].Type == typ {
			sum += f.Items[i].Amount
		}
	}
	return sum
}

// feeRate is the pricing of a component from a date on.
type feeRate struct {
	fromMS                int64
	taker, maker          float64
	closing, closeToday   float64
	hasClose              bool
	hasCloseToday         bool
	min, max, maxNotional float64
}

type feeComp struct {
	name, typ  string
	basis      int
	sides      [2]bool // by sideIdx
	inBase     [2]bool // amount is in base currency: notional basis charges on quantity
	offsets    uint8   // bit per Offset, 0 = every fill
	roundScale float64 // 10^decimals, 0 = no rounding
	roundMode  int
	rates      []feeRate // ascending by fromMS, the first is open-ended
}

func (c *feeComp) at(ms int64) *feeRate {
	i := len(c.rates) - 1
	if ms != 0 {
		for i > 0 && c.rates[i].fromMS > ms {
			i--
		}
	}
	return &c.rates[i]
}

func (c *feeComp) round(v float64) float64 {
	if c.roundScale == 0 {
		return v
	}
	x := v * c.roundScale
	switch c.roundMode {
	case roundUp:
		x = ceilSteps(x)
	case roundDown:
		x = floorSteps(x)
	default:
		x = nearSteps(x)
	}
	return x / c.roundScale
}

// Fee is the fee of one fill, itemised per component.
//
// Each component that matches the fill's side and offset charges rate × basis. The rate is the close-today
// rate for a fill flagged close_today, else the closing rate for any closing fill, when the component
// declares them; otherwise the maker or taker rate. With st, the
// order's running state, the per-order minimum and caps apply to the order as a whole: each
// fill is charged the difference between the order's bounded total so far and what earlier
// fills were charged, so a minimum is paid by the first fill and absorbed by later ones.
// With a nil st the fill is treated as a whole order.
func (r *RuleSet) Fee(f Fill, st *FeeState) FeeResult {
	side := sideIdx(f.Side)
	res := FeeResult{Currency: r.feeCur[side]}
	notional := r.Notional(f.Price, f.Qty)
	if st != nil {
		st.notional += notional
		notional = st.notional
	}
	for i := range r.fees {
		c := &r.fees[i]
		if !c.sides[side] || (c.offsets != 0 && c.offsets&(1<<f.Offset) == 0) {
			continue
		}
		rt := c.at(f.TimeMS)
		rate := rt.taker
		closing := f.Offset >= OffsetClose
		switch {
		case f.Offset == OffsetCloseToday && rt.hasCloseToday:
			rate = rt.closeToday
		case closing && rt.hasClose:
			rate = rt.closing
		case f.Maker:
			rate = rt.maker
		}
		raw := 0.0
		switch c.basis {
		case basisNotional:
			if c.inBase[side] {
				raw = rate * f.Qty * r.mult
			} else {
				raw = rate * r.Notional(f.Price, f.Qty)
			}
		case basisUnit:
			raw = rate * f.Qty * r.mult
		case basisContract:
			raw = rate * f.Qty
		}
		total := raw
		if st != nil {
			st.raw[i] += raw
			total = st.raw[i]
		}
		if c.basis == basisFlat {
			total = rate
		}
		if total > 0 {
			if total < rt.min {
				total = rt.min
			}
			if rt.max > 0 && total > rt.max {
				total = rt.max
			}
			if limit := rt.maxNotional * notional; limit > 0 && total > limit {
				total = limit
			}
		}
		total = c.round(total)
		amount := total
		if st != nil {
			amount = total - st.charged[i]
			st.charged[i] = total
			if c.roundScale != 0 {
				amount = math.Round(amount*c.roundScale) / c.roundScale
			}
		}
		res.Items[res.N] = FeeItem{c.name, c.typ, amount}
		res.N++
		res.Total += amount
	}
	return res
}

var feeTypes = []string{FeeOther, FeeCommission, FeeTax, FeeTransfer, FeeExchange, FeeRegulatory, FeeClearing}

// feeTypeOf is the type of a declared component: a component without a type that is named after a type is of
// that type, any other is FeeOther.
func feeTypeOf(d *FeeDef) string {
	switch {
	case d.Type != "":
		return d.Type
	case strList(feeTypes).has(d.Name):
		return d.Name
	}
	return FeeOther
}

func (r *RuleSet) compileFees(p *profile, defs []FeeDef) error {
	seen := map[string]bool{}
	for i := range defs {
		d := &defs[i]
		if d.Name == "" {
			return fmt.Errorf("fees: component %d has no name", i+1)
		}
		if seen[d.Name] {
			return fmt.Errorf("fees: duplicate component %q", d.Name)
		}
		if seen[d.Name] = true; d.Disabled {
			continue
		}
		c, cur, err := r.compileFee(p, d)
		if err != nil {
			return fmt.Errorf("fees.%s: %w", d.Name, err)
		}
		for s := 0; s < 2; s++ {
			if !c.sides[s] {
				continue
			}
			if r.feeCur[s] != "" && r.feeCur[s] != cur[s] {
				return fmt.Errorf("fees.%s: currency %q differs from %q of the other components", d.Name, cur[s], r.feeCur[s])
			}
			r.feeCur[s] = cur[s]
		}
		r.fees = append(r.fees, c)
	}
	if len(r.fees) > MaxFeeItems {
		return fmt.Errorf("fees: %d components, at most %d", len(r.fees), MaxFeeItems)
	}
	for s := 0; s < 2; s++ { // a side without components still reports the settlement currency
		if r.feeCur[s] == "" {
			r.feeCur[s] = r.currency("settle", s)
		}
	}
	return nil
}

// currency resolves a fee currency selector for a side.
func (r *RuleSet) currency(sel string, side int) string {
	s := &r.spec
	switch sel {
	case "", "settle":
		if s.Settle != "" {
			return s.Settle
		}
		return s.Quote
	case "quote":
		return s.Quote
	case "base":
		return s.Base
	case "received":
		if side == 0 {
			return s.Base
		}
		return s.Quote
	}
	return sel
}

func (r *RuleSet) compileFee(p *profile, d *FeeDef) (c feeComp, cur [2]string, err error) {
	c.name, c.typ = d.Name, feeTypeOf(d)
	if _, err = enum("type", c.typ, feeTypes...); err != nil {
		return
	}
	if c.basis, err = enum("basis", d.Basis, "notional", "unit", "contract", "flat"); err != nil {
		return
	}
	side, err := enum("side", d.Side, "", "buy", "sell")
	if err != nil {
		return
	}
	c.sides = [2]bool{side != 2, side != 1}
	for _, o := range d.Offsets {
		off, ok := ParseOffset(o)
		if !ok || off == OffsetNone {
			return c, cur, fmt.Errorf("offsets: unknown value %q", o)
		}
		c.offsets |= 1 << off
	}
	if c.roundMode, err = enum("round_mode", d.RoundMode, "nearest", "up", "down"); err != nil {
		return
	}
	if d.Round != nil {
		if *d.Round < 0 || *d.Round > 12 {
			return c, cur, fmt.Errorf("round: invalid decimals %d", *d.Round)
		}
		c.roundScale = math.Pow10(*d.Round)
	}
	for s := 0; s < 2; s++ {
		cur[s] = r.currency(d.Currency, s)
		c.inBase[s] = !r.inverse && (d.Currency == "base" || (d.Currency == "received" && s == 0))
	}

	base := feeRate{fromMS: math.MinInt64, taker: d.Rate, maker: d.Rate, min: d.Min, max: d.Max, maxNotional: d.MaxRate}
	if d.Maker != nil {
		base.maker = *d.Maker
	}
	if d.Close != nil {
		base.closing, base.hasClose = *d.Close, true
	}
	if d.CloseToday != nil {
		base.closeToday, base.hasCloseToday = *d.CloseToday, true
	}
	if _, err = enum("rate_from", d.RateFrom, "", "spec"); err != nil {
		return
	}
	// A zero rate from the venue is used only when it vouches for it; otherwise zero means unknown.
	fromSpec := d.RateFrom == "spec" && (r.spec.RatesKnown || r.spec.Taker != 0 || r.spec.Maker != 0)
	c.rates = []feeRate{base}
	if fromSpec {
		// The venue's maker/taker schedule is the whole pricing of the component: fractions of the traded
		// value, without the minimum, caps, closing rates and dated steps of the profile's default pricing.
		c.basis = basisNotional
		c.rates[0] = feeRate{fromMS: math.MinInt64, taker: r.spec.Taker, maker: r.spec.Maker}
		return c, cur, nil
	}
	for i, st := range d.Schedule {
		t, perr := time.ParseInLocation(time.DateOnly, strings.TrimSpace(st.From), p.loc)
		if perr != nil {
			return c, cur, fmt.Errorf("schedule %d: %w", i+1, perr)
		}
		rt := c.rates[len(c.rates)-1]
		if rt.fromMS = t.UnixMilli(); rt.fromMS <= c.rates[len(c.rates)-1].fromMS {
			return c, cur, fmt.Errorf("schedule %d: from %s is not after the previous step", i+1, st.From)
		}
		if st.Rate != nil {
			rt.taker = *st.Rate
			if st.Maker == nil && d.Maker == nil {
				rt.maker = *st.Rate
			}
		}
		if st.Maker != nil {
			rt.maker = *st.Maker
		}
		if st.Close != nil {
			rt.closing, rt.hasClose = *st.Close, true
		}
		if st.CloseToday != nil {
			rt.closeToday, rt.hasCloseToday = *st.CloseToday, true
		}
		for _, pair := range [3]struct {
			src *float64
			dst *float64
		}{{st.Min, &rt.min}, {st.Max, &rt.max}, {st.MaxRate, &rt.maxNotional}} {
			if pair.src != nil {
				*pair.dst = *pair.src
			}
		}
		c.rates = append(c.rates, rt)
	}
	for _, rt := range c.rates {
		if err = nonNeg("min", rt.min, "max", rt.max, "max_rate", rt.maxNotional); err != nil {
			return
		}
	}
	return c, cur, nil
}
