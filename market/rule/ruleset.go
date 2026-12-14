package rule

import (
	"fmt"
	"math"
)

// eps is the relative tolerance of comparisons between quantities, and the share of one
// step by which a value may miss a grid point and still count as being on it.
const eps = 1e-9

// ulpTol is the relative float64 noise absorbed when a value is snapped to a grid: about 18
// ulps, enough for a value that went through a few arithmetic operations
// (0.1+0.2 = 0.30000000000000004, 1.2345/1e-9 = 1234499999.9999998).
const ulpTol = 4e-15

// maxSteps is where float64 stops resolving half a step: a value this many steps from zero
// is its own grid point.
const maxSteps = 1 << 51

// maxExact is the limit below which every integer is a float64.
const maxExact = 1 << 53

// snapTol is the distance from an integer, in steps, within which q steps is that integer:
// eps of a step, or the float noise of q once that is larger (fine steps, large values).
func snapTol(q float64) float64 {
	if t := math.Abs(q) * ulpTol; t > eps {
		return t
	}
	return eps
}

// floorSteps / ceilSteps / nearSteps round q, a value measured in steps, to a whole number
// of steps. A q within snapTol of an integer is that integer whatever the direction;
// nearSteps rounds a q within snapTol of a half step away from zero.
func floorSteps(q float64) float64 {
	if n := math.Round(q); math.Abs(q-n) <= snapTol(q) {
		return n
	}
	return math.Floor(q)
}

func ceilSteps(q float64) float64 {
	if n := math.Round(q); math.Abs(q-n) <= snapTol(q) {
		return n
	}
	return math.Ceil(q)
}

func nearSteps(q float64) float64 {
	n := math.Round(q)
	// math.Round already takes an exact half away from zero; a q a hair under the half was
	// rounded toward zero and moves one step out.
	if t := snapTol(q); math.Abs(q-n) >= 0.5-t && t < 0.25 && math.Abs(n) < math.Abs(q) {
		n += math.Copysign(1, q)
	}
	return n
}

const (
	oddNone = iota
	oddCloseAll
	oddSell
	oddAny
)

const (
	modeCash = iota
	modeRate
	modeLeverage
)

const (
	coverNone = iota
	coverCloseToday
	coverYesterdayFirst
	coverTodayFirst
	coverFlag // one close flag, consumption order unknown
)

// grid is a step written as the exact decimal units / scale, so that its multiples can be
// computed without the representation error of the float step.
type grid struct {
	step  float64
	scale float64 // 10^d with step×10^d integral, 0 when there is no such d ≤ 12
	units float64 // step × scale as an integer
}

func newGrid(step float64) grid {
	g := grid{step: step}
	for d, s := 0, 1.0; d <= 12 && step > 0; d, s = d+1, s*10 {
		v := step * s
		if u := math.Round(v); u >= 1 && u < maxExact && math.Abs(v-u) <= 1e-13*u {
			g.scale, g.units = s, u
			break
		}
	}
	return g
}

// at returns n steps as the float nearest to the exact decimal grid point: the integer
// n × units is exact and the single division rounds correctly. Beyond the exact integers,
// and for a step that is no short decimal, it is the float product.
func (g grid) at(n float64) float64 {
	if k := n * g.units; g.scale > 0 && math.Abs(k) < maxExact {
		return k / g.scale
	}
	return n * g.step
}

// floor / ceil / near snap v to the grid; a zero step leaves v unchanged. The tolerance is
// relative to the step and to the float precision of v / step (see snapTol), so a value on
// a grid point stays there for any step. A value too large for float64 to resolve half a
// step is returned as it is.
func (g grid) floor(v float64) float64 {
	q := v / g.step
	if g.step <= 0 || !(math.Abs(q) < maxSteps) {
		return v
	}
	return g.at(floorSteps(q))
}

func (g grid) ceil(v float64) float64 {
	q := v / g.step
	if g.step <= 0 || !(math.Abs(q) < maxSteps) {
		return v
	}
	return g.at(ceilSteps(q))
}

func (g grid) near(v float64) float64 {
	q := v / g.step
	if g.step <= 0 || !(math.Abs(q) < maxSteps) {
		return v
	}
	return g.at(nearSteps(q))
}

type tickBand struct {
	upto float64
	grid
}

type sessionRule struct {
	kind string
	mode SessionMode
}

type marginTier struct{ upto, maxLev, rate, maint float64 }

// RuleSet is the compiled, immutable rule set of one instrument. All methods are safe for
// concurrent use and none of them allocates.
type RuleSet struct {
	profile string
	spec    Spec
	def     *ruleDef

	mult      float64
	inverse   bool
	suspended bool
	closeOnly bool

	// tradability
	lockDays    int
	shortOK     bool
	limitLock   bool
	sessions    []sessionRule
	sessionElse SessionMode

	// sizing
	openGrid, stepGrid          grid    // grid of orders on the lot grid / of odd-lot orders
	openBase                    float64 // lot-grid quantities are openBase + k steps (0 unless the minimum is off the grid)
	openMin                     float64 // minimum of orders on the lot grid
	oddLot                      int
	minQty, maxQty, minNotional float64
	ticks                       []tickBand

	// fees
	fees   []feeComp
	feeCur [2]string // by sideIdx

	// margin
	marginMode    int
	lev, maxLever float64
	// by sideIdx (the side that opened the position): rates of the notional and amounts per quantity unit
	marginRate, maint   [2]float64
	maintIsInit         bool
	marginAmt, maintAmt [2]float64
	tiers               []marginTier

	hedge bool
	cover int
}

func sideIdx(s Side) int {
	if s == Sell {
		return 1
	}
	return 0
}

func enum(field, val string, names ...string) (int, error) {
	for i, n := range names {
		if val == n || (val == "" && i == 0) {
			return i, nil
		}
	}
	return 0, fmt.Errorf("%s: unknown value %q, want one of %q", field, val, names)
}

func nonNeg(pairs ...any) error {
	for i := 0; i+1 < len(pairs); i += 2 {
		if v := pairs[i+1].(float64); v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("%s: invalid value %v", pairs[i], v)
		}
	}
	return nil
}

// compile resolves the layers of p for spec into a RuleSet.
func compile(p *profile, spec *Spec) (*RuleSet, error) {
	rs, err := build(p, spec)
	if err != nil {
		return nil, fmt.Errorf("rule: profile %q, instrument %q: %w", p.name, spec.Symbol, err)
	}
	return rs, nil
}

// build is the pipeline from layered declarations to an immutable RuleSet, four pure steps: parse merges the
// layers that apply to spec and decodes the result, validate checks it and resolves its enumerations, expand
// derives the grids, ladders and rates the per-fill path reads, and freeze compiles the fee components, the
// last part that can fail.
func build(p *profile, spec *Spec) (*RuleSet, error) {
	def, err := p.resolveDef(spec) // parse
	if err != nil {
		return nil, err
	}
	chk, err := validate(def)
	if err != nil {
		return nil, err
	}
	r := expand(p.name, spec, def, chk)
	if err = freeze(r, p, def); err != nil {
		return nil, err
	}
	return r, nil
}

// checked holds what validate resolved from the declaration: the enumeration values as indexes.
type checked struct {
	limitLock   bool
	sessions    []sessionRule
	sessionElse SessionMode
	oddLot      int
	marginMode  int
	hedge       bool
	cover       int
}

// orLong is the pair of figures by sideIdx; an unset short figure is the long one.
func orLong(long, short float64) [2]float64 {
	if short == 0 {
		short = long
	}
	return [2]float64{long, short}
}

// validate checks a decoded declaration and resolves its enumerations.
func validate(def *ruleDef) (*checked, error) {
	c := &checked{}
	mult := def.Multiplier
	if mult == 0 {
		mult = 1
	}
	sz, mg := &def.Sizing, &def.Margin
	if err := nonNeg("multiplier", mult, "sizing.lot", sz.Lot, "sizing.qty_step", sz.QtyStep, "sizing.min_qty", sz.MinQty,
		"sizing.max_qty", sz.MaxQty, "sizing.min_notional", sz.MinNotional, "sizing.tick", sz.Tick, "margin.rate", mg.Rate,
		"margin.maint", mg.Maint, "margin.leverage", mg.Leverage, "margin.max_leverage", mg.MaxLeverage,
		"sizing.min_buy_qty", sz.MinBuyQty, "sizing.buy_qty_step", sz.BuyQtyStep, "margin.rate_short", mg.RateShort,
		"margin.maint_short", mg.MaintShort, "margin.amount", mg.Amount, "margin.amount_short", mg.AmountShort,
		"margin.maint_amount", mg.MaintAmount, "margin.maint_amount_short", mg.MaintAmountShort,
		"tradability.limit_up_pct", def.Tradability.LimitUpPct, "tradability.limit_down_pct", def.Tradability.LimitDownPct); err != nil {
		return nil, err
	}
	if err := validateTradability(&def.Tradability, c); err != nil {
		return nil, err
	}
	if err := validateSizing(sz, c); err != nil {
		return nil, err
	}
	if err := validateMargin(mg, c); err != nil {
		return nil, err
	}
	if err := validatePositionSettlement(def, c); err != nil {
		return nil, err
	}
	return c, nil
}

// validateTradability resolves the price-limit and session enumerations.
func validateTradability(tr *Tradability, c *checked) error {
	if tr.SellLockDays < 0 {
		return fmt.Errorf("tradability.sell_lock_days: invalid value %d", tr.SellLockDays)
	}
	lim, err := enum("tradability.price_limit", tr.PriceLimit, "none", "lock")
	if err != nil {
		return err
	}
	c.limitLock = lim == 1
	for kind, mode := range tr.Sessions {
		m, err := enum("tradability.sessions."+kind, mode, "continuous", "auction", "closed")
		if err != nil {
			return err
		}
		if kind == "default" {
			c.sessionElse = SessionMode(m)
		} else {
			c.sessions = append(c.sessions, sessionRule{kind, SessionMode(m)})
		}
	}
	return nil
}

// validateSizing checks the odd-lot policy, the lot grid and the tick ladder.
func validateSizing(sz *Sizing, c *checked) error {
	var err error
	if c.oddLot, err = enum("sizing.odd_lot", sz.OddLot, "none", "close_all", "sell", "any"); err != nil {
		return err
	}
	if lotName, lot := lotGrid(sz, c.oddLot); !sz.Fractional && lot > 0 {
		if n := lot / sz.QtyStep; sz.QtyStep > 0 && math.Abs(n-math.Round(n)) > snapTol(n) {
			return fmt.Errorf("%s %v is not a multiple of qty_step %v", lotName, lot, sz.QtyStep)
		}
	}
	ladder := tickLadder(sz)
	for i, b := range ladder {
		last := i == len(ladder)-1
		if b.Tick <= 0 || (last && b.Upto != 0) || (!last && b.Upto <= 0) || (i > 0 && !last && b.Upto <= ladder[i-1].Upto) {
			return fmt.Errorf("sizing.ticks: band %d invalid (ascending upto, last upto 0, tick > 0)", i+1)
		}
	}
	return nil
}

// validateMargin checks the margin mode, its rates and the tier ladder.
func validateMargin(mg *Margin, c *checked) error {
	var err error
	if c.marginMode, err = enum("margin.mode", mg.Mode, "cash", "rate", "leverage"); err != nil {
		return err
	}
	for _, rate := range orLong(mg.Rate, mg.RateShort) {
		if c.marginMode == modeRate && (rate <= 0 || rate > 1) {
			return fmt.Errorf("margin.rate: must be in (0, 1] in rate mode, got %v", rate)
		}
	}
	for i, t := range mg.Tiers {
		last := i == len(mg.Tiers)-1
		if err = nonNeg("margin.tiers.max_leverage", t.MaxLeverage, "margin.tiers.rate", t.Rate, "margin.tiers.maint", t.Maint); err != nil {
			return err
		}
		if (last && t.Upto != 0) || (!last && t.Upto <= 0) || (i > 0 && !last && t.Upto <= mg.Tiers[i-1].Upto) {
			return fmt.Errorf("margin.tiers: tier %d invalid (ascending upto, last upto 0)", i+1)
		}
	}
	return nil
}

// validatePositionSettlement resolves the position/settlement enumerations and the option margin bounds.
func validatePositionSettlement(def *ruleDef, c *checked) error {
	mode, err := enum("position.mode", def.Position.Mode, "net", "hedge")
	if err != nil {
		return err
	}
	c.hedge = mode == 1
	if c.cover, err = enum("position.cover", def.Position.Cover, "none", "close_today", "yesterday_first", "today_first", "close"); err != nil {
		return err
	}
	if _, err = enum("settlement.delivery", def.Settlement.Delivery, "", "cash", "physical"); err != nil {
		return err
	}
	if _, err = enum("settlement.exercise_policy", def.Settlement.ExercisePolicy, "", "auto_close", "exercise"); err != nil {
		return err
	}
	if o := def.Margin.Option; o.Rate < 0 || o.Rate > 1 || o.Floor < 0 || o.Floor > 1 {
		return fmt.Errorf("margin.option: rate and floor must be in [0, 1], got %v and %v", o.Rate, o.Floor)
	}
	if def.Settlement.CouponRecordDays < 0 {
		return fmt.Errorf("settlement.coupon_record_days: invalid value %d", def.Settlement.CouponRecordDays)
	}
	if def.Settlement.CashDays < 0 {
		return fmt.Errorf("settlement.cash_days: invalid value %d", def.Settlement.CashDays)
	}
	return nil
}

// lotGrid is the lot grid of opening orders: the quantity step for fractional instruments, else the buy
// increment when the board has one, else the quantity step when odd lots may be opened, else the board lot.
func lotGrid(sz *Sizing, oddLot int) (name string, lot float64) {
	name, lot = "sizing.buy_qty_step", sz.BuyQtyStep
	if lot == 0 && oddLot != oddAny {
		name, lot = "sizing.lot", sz.Lot
	}
	return name, lot
}

// tickLadder is the tick bands of sizing: the ladder, else the single tick as one open band.
func tickLadder(sz *Sizing) []TickBand {
	if len(sz.Ticks) == 0 && sz.Tick > 0 {
		return []TickBand{{Tick: sz.Tick}}
	}
	return sz.Ticks
}

// expand derives the values the per-fill path reads from a validated declaration. It cannot fail.
func expand(name string, spec *Spec, def *ruleDef, c *checked) *RuleSet {
	r := &RuleSet{profile: name, spec: *spec, def: def, inverse: spec.Inverse}
	r.spec.Ticks = append([]TickBand(nil), spec.Ticks...)
	r.spec.Fees = append([]SpecFee(nil), spec.Fees...)
	r.suspended, r.closeOnly = spec.Status == StatusSuspended, spec.Status == StatusCloseOnly

	if r.mult = def.Multiplier; r.mult == 0 {
		r.mult = 1
	}
	sz, mg := &def.Sizing, &def.Margin

	// tradability
	tr := &def.Tradability
	r.lockDays, r.shortOK = tr.SellLockDays, tr.ShortAllowed
	r.limitLock, r.sessions, r.sessionElse = c.limitLock, c.sessions, c.sessionElse

	// sizing
	r.oddLot = c.oddLot
	r.stepGrid = newGrid(sz.QtyStep)
	r.openGrid = r.stepGrid
	if _, lot := lotGrid(sz, c.oddLot); !sz.Fractional && lot > 0 {
		r.openGrid = newGrid(lot)
	}
	r.minQty, r.maxQty, r.minNotional = sz.MinQty, sz.MaxQty, sz.MinNotional
	if r.openMin = math.Max(sz.MinQty, sz.MinBuyQty); r.openGrid.step > 0 && sz.MinBuyQty > 0 {
		// A minimum that is not itself on the grid anchors it: minimum, then steps.
		if n := sz.MinBuyQty / r.openGrid.step; math.Abs(n-math.Round(n)) > snapTol(n) {
			r.openBase = sz.MinBuyQty
		}
	}
	for _, b := range tickLadder(sz) {
		r.ticks = append(r.ticks, tickBand{b.Upto, newGrid(b.Tick)})
	}

	// margin
	r.marginMode = c.marginMode
	r.lev, r.maxLever = mg.Leverage, mg.MaxLeverage
	r.marginRate, r.maint = orLong(mg.Rate, mg.RateShort), orLong(mg.Maint, mg.MaintShort)
	r.maintIsInit = mg.MaintIsInit
	if r.marginMode != modeCash { // a cash position is paid in full whatever margin the venue quotes
		r.marginAmt, r.maintAmt = orLong(mg.Amount, mg.AmountShort), orLong(mg.MaintAmount, mg.MaintAmountShort)
	}
	if r.marginMode == modeLeverage {
		if r.lev == 0 {
			r.lev = 1
		}
		if rate := math.Max(r.marginRate[0], r.marginRate[1]); r.maxLever == 0 && rate > 0 {
			r.maxLever = 1 / rate
		}
	}
	for _, t := range mg.Tiers {
		r.tiers = append(r.tiers, marginTier{t.Upto, t.MaxLeverage, t.Rate, t.Maint})
	}

	// position
	r.hedge, r.cover = c.hedge, c.cover
	return r
}

// freeze compiles the fee components, after which the RuleSet is never written again.
func freeze(r *RuleSet, p *profile, def *ruleDef) error {
	return r.compileFees(p, def.Fees)
}

// Profile is the name of the profile the rule set was resolved from.
func (r *RuleSet) Profile() string { return r.profile }

// Spec returns the instrument facts the rule set was compiled for.
func (r *RuleSet) Spec() Spec {
	s := r.spec
	s.Ticks = append([]TickBand(nil), s.Ticks...)
	s.Fees = append([]SpecFee(nil), s.Fees...)
	return s
}

// Multiplier is the value of one quantity unit per unit of price (1 when unknown).
func (r *RuleSet) Multiplier() float64 { return r.mult }

// Inverse reports whether the instrument settles in its base currency.
func (r *RuleSet) Inverse() bool { return r.inverse }

// Tradability returns the resolved tradability rules.
func (r *RuleSet) Tradability() Tradability {
	t := r.def.Tradability
	t.Sessions = make(map[string]string, len(r.def.Tradability.Sessions))
	for k, v := range r.def.Tradability.Sessions {
		t.Sessions[k] = v
	}
	return t
}

// Sizing returns the resolved quantity and price grid.
func (r *RuleSet) Sizing() Sizing {
	s := r.def.Sizing
	s.Ticks = append([]TickBand(nil), s.Ticks...)
	return s
}

// Margin returns the resolved collateral model.
func (r *RuleSet) Margin() Margin {
	m := r.def.Margin
	m.Tiers = append([]MarginTier(nil), m.Tiers...)
	return m
}

// Settlement returns the resolved settlement flags.
func (r *RuleSet) Settlement() Settlement { return r.def.Settlement }

// Position returns the resolved position mode.
func (r *RuleSet) Position() PositionMode { return r.def.Position }

// Fees returns the resolved fee components as declared (disabled ones are omitted).
func (r *RuleSet) Fees() []FeeDef {
	var res []FeeDef
	for _, f := range r.def.Fees {
		if !f.Disabled {
			f.Offsets = append([]string(nil), f.Offsets...)
			f.Schedule = append([]FeeStep(nil), f.Schedule...)
			res = append(res, f)
		}
	}
	return res
}

func valid(vs ...float64) bool {
	for _, v := range vs {
		if !(v > 0) || math.IsInf(v, 0) {
			return false
		}
	}
	return true
}

// ---- sizing ----

// RoundQty rounds an order quantity down to what the venue accepts.
//
// An opening order follows the lot grid and its minimum. The lot grid is the board lot, or the buy increment
// counted from the minimum buy quantity where the board has one (minimum 200, then steps of 1), or the
// quantity step for fractional instruments and where odd lots may be opened (odd_lot any).
//
// A reduction is capped at sellable, the quantity that may be closed now (the T+N unlocked position; the
// caller's ledger knows it), and follows the odd-lot rule: on the lot grid with its minimum, except that
// closing the whole sellable quantity may include its odd part and ignores the minimum (close_all), or on the
// quantity step with the venue's minimum quantity (sell, any). A quantity above the maximum is cut to the
// maximum; the caller sends the rest as another order.
//
// The result is 0 with a reason when nothing can be sent.
func (r *RuleSet) RoundQty(isOpen bool, qty, sellable float64) (float64, Reason) {
	if !valid(qty) {
		return 0, BadInput
	}
	odd, all := false, false
	if !isOpen {
		if !(sellable > 0) {
			return 0, NotSellable
		}
		if all = qty >= sellable-eps*math.Max(1, sellable); all {
			qty = sellable
		}
		odd = r.oddLot >= oddSell || (r.oddLot == oddCloseAll && all)
	}
	if r.maxQty > 0 && qty > r.maxQty {
		qty = r.maxQty
	}
	if odd {
		q := r.stepGrid.floor(qty)
		if !(q > 0) {
			return 0, BelowLot
		}
		if r.oddLot != oddCloseAll && q < r.minQty*(1-eps) {
			return 0, BelowMinQty
		}
		return q, OK
	}
	q := r.openGrid.floor(qty)
	if r.openBase > 0 {
		if qty < r.openBase*(1-eps) {
			return 0, BelowMinQty
		}
		q = r.openBase + r.openGrid.floor(math.Max(qty-r.openBase, 0))
	}
	if !(q > 0) {
		return 0, BelowLot
	}
	if q < r.openMin*(1-eps) {
		return 0, BelowMinQty
	}
	return q, OK
}

// TickAt is the price step at price, 0 when the instrument has no price grid.
func (r *RuleSet) TickAt(price float64) float64 { return r.band(price).step }

func (r *RuleSet) band(price float64) grid {
	for i := range r.ticks {
		if b := &r.ticks[i]; b.upto == 0 || price < b.upto {
			return b.grid
		}
	}
	return grid{}
}

// RoundPrice snaps a limit price to the tick of its band without making it more aggressive
// than asked: down for Buy, up for Sell, to the nearest tick for any other side value.
func (r *RuleSet) RoundPrice(price float64, side Side) (float64, Reason) {
	if !valid(price) {
		return 0, BadInput
	}
	g, p := r.band(price), 0.0
	switch side {
	case Buy:
		p = g.floor(price)
	case Sell:
		p = g.ceil(price)
	default:
		p = g.near(price)
	}
	if !(p > 0) {
		return 0, BadInput
	}
	return p, OK
}

// PriceBand derives the regular daily band from a reference price (previous settlement for futures, previous
// close for stocks) and the declared percentages (Tradability.LimitUpPct/LimitDownPct), each side rounded to the
// nearest tick of its band (the exchanges round the limit price to the nearest price step). A side without a
// declared percentage, or a non-positive reference, is 0 = unknown: the band is never invented. It does not allocate.
func (r *RuleSet) PriceBand(ref float64) (up, down float64) {
	if !(ref > 0) || !valid(ref) {
		return 0, 0
	}
	t := &r.def.Tradability
	if t.LimitUpPct > 0 {
		if p, why := r.RoundPrice(ref*(1+t.LimitUpPct), 0); why == OK {
			up = p
		}
	}
	if t.LimitDownPct > 0 && t.LimitDownPct < 1 {
		if p, why := r.RoundPrice(ref*(1-t.LimitDownPct), 0); why == OK {
			down = p
		}
	}
	return up, down
}

// Notional is the value of qty at price in the settlement currency:
// price × qty × multiplier, or qty × multiplier / price for an inverse contract.
func (r *RuleSet) Notional(price, qty float64) float64 {
	if r.inverse {
		if price <= 0 {
			return 0
		}
		return qty * r.mult / price
	}
	return price * qty * r.mult
}

// QuoteValue is the value of qty at price in the quote currency, the unit of the minimum
// notional: the face value qty × multiplier for an inverse contract.
func (r *RuleSet) QuoteValue(price, qty float64) float64 {
	if r.inverse {
		return qty * r.mult
	}
	return price * qty * r.mult
}

// CheckNotional reports BelowMinNotional when an opening order of qty at price is worth
// less than the minimum order value. Reductions are not subject to it.
func (r *RuleSet) CheckNotional(price, qty float64) Reason {
	if r.minNotional > 0 && r.QuoteValue(price, qty) < r.minNotional*(1-eps) {
		return BelowMinNotional
	}
	return OK
}

// QtyFromCost converts cost, the collateral to commit in the settlement currency, into the quantity of an
// order on side that opens a position at price (Buy = long, Sell = short): cost buys cost / margin-rate of
// notional, and notional = price × qty × multiplier (qty × multiplier / price for inverse contracts); with a
// margin amount per quantity unit it is cost / amount. leverage is the caller's choice in leverage mode, 0
// for the rule's default. Fees are not reserved. The result is rounded by RoundQty and is 0 with a reason
// when it is below one lot, the minimum quantity or the minimum notional.
func (r *RuleSet) QtyFromCost(side Side, cost, price, leverage float64) (float64, Reason) {
	if !valid(cost, price) {
		return 0, BadInput
	}
	si := sideIdx(side)
	var qty float64
	if amt := r.marginAmt[si]; amt > 0 {
		qty = cost / amt
	} else {
		rate := r.rateAt(si, 0, leverage)
		if tiered := r.rateAt(si, cost/rate, leverage); tiered > rate { // the size reaches a stricter tier
			rate = tiered
		}
		qty = cost / rate / (price * r.mult)
		if r.inverse {
			qty = cost / rate * price / r.mult
		}
	}
	q, why := r.RoundQty(true, qty, 0)
	if why != OK {
		return 0, why
	}
	if why = r.CheckNotional(price, q); why != OK {
		return 0, why
	}
	return q, OK
}

// ---- margin and valuation ----

func (r *RuleSet) tier(notional float64) *marginTier {
	for i := range r.tiers {
		if t := &r.tiers[i]; t.upto == 0 || notional < t.upto {
			return t
		}
	}
	return nil
}

// rateAt is the initial margin rate of a position of the given notional opened on side si.
func (r *RuleSet) rateAt(si int, notional, leverage float64) float64 {
	t := r.tier(notional)
	switch r.marginMode {
	case modeRate:
		if t != nil && t.rate > 0 {
			return t.rate
		}
		return r.marginRate[si]
	case modeLeverage:
		lev, limit := leverage, r.maxLever
		if !(lev > 0) {
			lev = r.lev
		}
		if t != nil && t.maxLev > 0 {
			limit = t.maxLev
		}
		if limit > 0 && lev > limit {
			lev = limit
		}
		return 1 / lev
	}
	return 1
}

// InitMargin is the collateral a position of qty opened on side (Buy = long, Sell = short) needs at price,
// in the settlement currency: the full notional in cash mode; otherwise qty × the margin amount per quantity
// unit when the rules carry one for that side, else notional × rate in rate mode and notional / leverage in
// leverage mode (leverage 0 = the rule's default, capped by the maximum leverage of the notional's tier).
func (r *RuleSet) InitMargin(side Side, price, qty, leverage float64) float64 {
	si := sideIdx(side)
	if amt := r.marginAmt[si]; amt > 0 {
		return qty * amt
	}
	n := r.Notional(price, qty)
	return n * r.rateAt(si, n, leverage)
}

// MaintMargin is the maintenance margin of a position of qty opened on side, at price: qty × the
// maintenance amount per quantity unit when the rules carry one, else notional × the maintenance rate of the
// notional's tier or of the side. It is 0 in cash mode and when the rules declare none.
func (r *RuleSet) MaintMargin(side Side, price, qty float64) float64 {
	si := sideIdx(side)
	if r.marginMode == modeCash {
		return 0
	}
	if amt := r.maintAmt[si]; amt > 0 {
		return qty * amt
	}
	n := r.Notional(price, qty)
	if t := r.tier(n); t != nil && t.maint > 0 {
		return n * t.maint
	}
	if r.maint[si] == 0 && r.maintIsInit {
		return r.InitMargin(side, price, qty, 0)
	}
	return n * r.maint[si]
}

// PnL is the profit in the settlement currency of a position opened on side (Buy = long)
// at entry and valued at exit: side × (exit − entry) × qty × multiplier, or
// side × qty × multiplier × (1/entry − 1/exit) for an inverse contract.
func (r *RuleSet) PnL(side Side, entry, exit, qty float64) float64 {
	if r.inverse {
		if entry <= 0 || exit <= 0 {
			return 0
		}
		return float64(side) * qty * r.mult * (1/entry - 1/exit)
	}
	return float64(side) * (exit - entry) * qty * r.mult
}

// ---- tradability ----

// StatusReason maps an instrument status to the reason it blocks an order, OK when it does
// not. Use it for a status that changes over time (a day's suspension from the data feed);
// CanOpen and CanClose apply the status the rule set was compiled with.
func StatusReason(status string, isOpen bool) Reason {
	switch {
	case status == StatusSuspended:
		return Suspended
	case status == StatusCloseOnly && isOpen:
		return CloseOnly
	}
	return OK
}

// CanOpen reports whether a position may be opened by an order on side: not while
// suspended or close-only, and by selling only where short selling is allowed.
func (r *RuleSet) CanOpen(side Side) Reason {
	switch {
	case r.suspended:
		return Suspended
	case r.closeOnly:
		return CloseOnly
	case side == Sell && !r.shortOK:
		return NoShort
	}
	return OK
}

// CanClose reports whether qty may be closed given sellable, the position quantity that is
// not locked by T+N (and not frozen by working orders).
func (r *RuleSet) CanClose(qty, sellable float64) Reason {
	switch {
	case r.suspended:
		return Suspended
	case !valid(qty):
		return BadInput
	case !(sellable > 0):
		return NotSellable
	case qty > sellable+eps*math.Max(1, sellable):
		return ExceedsSellable
	}
	return OK
}

// FillBlocked reports whether a fill on side at price is impossible because of the day's
// price band. A zero limit means that side of the band is unknown. Prices outside the band
// never fill; with the lock rule a buy does not fill at the upper limit and a sell does not
// fill at the lower limit. tick is the comparison tolerance, 0 to use the instrument's own.
func (r *RuleSet) FillBlocked(side Side, price, limitUp, limitDown, tick float64) Reason {
	if !(tick > 0) {
		tick = r.TickAt(price)
	}
	half := tick / 2
	if half == 0 {
		half = price * eps
	}
	if limitUp > 0 && (price > limitUp+half || (r.limitLock && side == Buy && price > limitUp-half)) {
		return LimitUp
	}
	if limitDown > 0 && (price < limitDown-half || (r.limitLock && side == Sell && price < limitDown+half)) {
		return LimitDown
	}
	return OK
}

// SessionMode says how orders are handled in a session of the given kind (regular, pre,
// post, open_auc, close_auc, night).
func (r *RuleSet) SessionMode(kind string) SessionMode {
	for i := range r.sessions {
		if r.sessions[i].kind == kind {
			return r.sessions[i].mode
		}
	}
	return r.sessionElse
}

// ShortAllowed reports whether a plain sell order may open a short position, whatever the instrument's
// current status is.
func (r *RuleSet) ShortAllowed() bool { return r.shortOK }

// SellLockDays is N of the T+N rule: 0 when a purchase can be sold the same day.
func (r *RuleSet) SellLockDays() int { return r.lockDays }

// ---- position mode ----

// CloseLeg is one part of a reduction. Offset is the position bucket it consumes (for fees
// and bookkeeping; OffsetClose when there are no buckets or the bucket is not known); Send is the flag the
// order carries. Legs with the same Send may be sent as one order.
type CloseLeg struct {
	Offset Offset
	Send   Offset
	Qty    float64
}

// Hedged reports whether long and short positions are kept separately.
func (r *RuleSet) Hedged() bool { return r.hedge }

// CoverKnown reports whether the rules say which position bucket (today's or yesterday's) a reduction
// consumes. It is false only for the cover rule "close": the order carries one close flag and the exchange and
// the broker decide the bucket, so the ledger learns the split from the venue's position report.
func (r *RuleSet) CoverKnown() bool { return r.cover != coverFlag }

// CloseTodayBounds is the least and the most of today's position a reduction of qty can consume given
// todayQty and ydQty: the range a ledger has to assume under the cover rule "close", e.g. to bound the fee
// by charging hi at the close-today rate (Fill.Offset = OffsetCloseToday) and the rest at the close rate.
func (r *RuleSet) CloseTodayBounds(qty, todayQty, ydQty float64) (lo, hi float64) {
	return math.Max(0, math.Min(qty-ydQty, todayQty)), math.Max(0, math.Min(qty, todayQty))
}

// SplitClose splits a reduction of qty over today's and yesterday's position per the cover
// rule and returns the legs in legs[:n]:
//
//   - none: one leg (close); Send is empty in net mode.
//   - close_today: yesterday's quantity first as close_yesterday, the rest as close_today,
//     each sent with its own flag.
//   - yesterday_first / today_first: the same buckets in that order, both sent as close.
//   - close: one leg sent as close whose Offset is OffsetClose, i.e. no bucket: the rules do not know which
//     one is consumed (CoverKnown is false). Fee charges such a fill at the closing rate, which understates
//     the fee by up to the close-today surcharge on CloseTodayBounds' hi.
//
// It reports ExceedsSellable when qty is more than todayQty + ydQty.
func (r *RuleSet) SplitClose(qty, todayQty, ydQty float64) (legs [2]CloseLeg, n int, why Reason) {
	if !valid(qty) || todayQty < 0 || ydQty < 0 {
		return legs, 0, BadInput
	}
	total := todayQty + ydQty
	if !(total > 0) {
		return legs, 0, NotSellable
	}
	if qty > total+eps*math.Max(1, total) {
		return legs, 0, ExceedsSellable
	}
	if qty > total {
		qty = total
	}
	send := OffsetClose
	if r.cover == coverNone || r.cover == coverFlag {
		if r.cover == coverNone && !r.hedge {
			send = OffsetNone
		}
		legs[0] = CloseLeg{OffsetClose, send, qty}
		return legs, 1, OK
	}
	first := CloseLeg{Offset: OffsetCloseYesterday, Qty: math.Min(qty, ydQty)}
	second := CloseLeg{Offset: OffsetCloseToday}
	if r.cover == coverTodayFirst {
		first, second = CloseLeg{Offset: OffsetCloseToday, Qty: math.Min(qty, todayQty)}, CloseLeg{Offset: OffsetCloseYesterday}
	}
	second.Qty = r.stepGrid.near(qty - first.Qty)
	for _, leg := range [2]CloseLeg{first, second} {
		if leg.Qty > 0 {
			if leg.Send = send; r.cover == coverCloseToday {
				leg.Send = leg.Offset
			}
			legs[n] = leg
			n++
		}
	}
	return legs, n, OK
}
