package readmodel

import (
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/banbox/banbot/market/rule"
)

// Reasons of a suggestion without a number. A suggestion that cannot be derived carries exactly one reason and a
// null value; a reason never changes meaning.
const (
	// SuggestNoPrice: no closed bar is stored for the instrument at or before the as-of time.
	SuggestNoPrice = "no_price"
	// SuggestMissingMultiplier: a future or option row stores no contract multiplier, so a notional is unknowable.
	SuggestMissingMultiplier = "missing_multiplier"
	// SuggestMissingLot: neither the profile nor the instrument names a lot, quantity step or minimum quantity.
	SuggestMissingLot = "missing_lot"
	// SuggestMissingMargin: the rules carry no margin model that prices the collateral of one lot.
	SuggestMissingMargin = "missing_margin"
	// SuggestMissingInput: the suggestion is derived from another suggestion that has no number.
	SuggestMissingInput = "missing_input"
)

// Names of the suggestions, in output order.
const (
	SuggestLotNotional    = "lot_notional"
	SuggestMinOrder       = "min_order_notional"
	SuggestStake          = "stake_amount"
	SuggestLotMargin      = "lot_margin"
	SuggestWalletRequired = "wallet"
)

// DefaultSuggestLots is the number of lots the suggested wallet covers.
const DefaultSuggestLots = 10

// SuggestQuery selects the inputs of the suggested values of one instrument.
type SuggestQuery struct {
	Sid int32
	// Profile is the rule profile of the market the instrument trades in.
	Profile string
	// Timeframe is the stored timeframe whose latest closed bar prices the instrument (default 1d).
	Timeframe string
	// AsOfMs reads the newest bar that ended at or before it; 0 = the newest stored bar.
	AsOfMs int64
	// Lots is the number of lots the wallet suggestion covers (default DefaultSuggestLots).
	Lots int
}

// SuggestInputs are the stored facts a suggestion is computed from, reported next to it.
type SuggestInputs struct {
	Multiplier  float64 `json:"multiplier"` // contract multiplier as stored (0 = not stored)
	Inverse     bool    `json:"inverse"`
	LotQty      float64 `json:"lot_qty"`      // quantity of one lot: the smallest opening order on the lot grid
	MinQty      float64 `json:"min_qty"`      // resolved minimum quantity
	MinNotional float64 `json:"min_notional"` // resolved minimum order value in the quote currency (0 = none)
	MarginRate  float64 `json:"margin_rate"`  // as stored
	// Price is the close of the bar PriceBarMs priced the instrument with; 0 and PriceBarMs 0 when none is stored.
	Price          float64 `json:"price"`
	PriceBarMs     int64   `json:"price_bar_ms"`
	PriceTimeframe string  `json:"price_timeframe"`
	// AsOfMs is the as-of time of the price: the end of the priced bar.
	AsOfMs int64 `json:"as_of_ms"`
	// FactsPending: the instrument row was carried over without market facts, so lot, multiplier and minimums are unknown.
	FactsPending bool `json:"facts_pending"`
}

// Suggestion is one suggested value. Value is null (with Reason) when the inputs do not allow it. Formula names
// how it is derived from the inputs, Currency the unit of the value.
type Suggestion struct {
	Name     string   `json:"name"`
	Value    *float64 `json:"value"`
	Currency string   `json:"currency"`
	Formula  string   `json:"formula"`
	Reason   string   `json:"reason"`
}

// Suggestions are the suggested values of one instrument under a rule profile. They are suggestions derived from
// stored facts, not limits the venue enforces, and not advice.
type Suggestions struct {
	Sid     int32         `json:"sid"`
	Symbol  string        `json:"symbol"`
	Profile string        `json:"profile"`
	Kind    string        `json:"kind"`
	Quote   string        `json:"quote"`
	Settle  string        `json:"settle"`
	Lots    int           `json:"lots"`
	Inputs  SuggestInputs `json:"inputs"`
	Items   []Suggestion  `json:"items"`
}

// SuggestValues derives the suggested one-lot notional, minimum order value, stake amount, one-lot margin and
// wallet of an instrument from its stored metadata, the rules of its profile and its latest stored closed bar.
// The arithmetic is the rule set's own (Notional, QuoteValue, InitMargin), so a suggestion agrees with what an
// order check of the engine computes. An unknown instrument is (nil, nil), an unknown profile an ErrArgument error; missing inputs are typed
// reasons on the items, never a guessed number.
func (r *Reader) SuggestValues(ctx context.Context, q SuggestQuery) (*Suggestions, error) {
	if q.Lots < 0 || q.Lots > 100000 {
		return nil, argError("lots must be from 1 to 100000")
	}
	if q.Lots == 0 {
		q.Lots = DefaultSuggestLots
	}
	if q.Timeframe == "" {
		q.Timeframe = "1d"
	}
	resolver, err := embeddedProfiles()
	if err != nil {
		return nil, fmt.Errorf("readmodel: load rule profiles: %w", err)
	}
	if !slices.Contains(resolver.Profiles(), q.Profile) {
		return nil, argError("unknown rule profile %q, embedded profiles: %v", q.Profile, resolver.Profiles())
	}
	ins, err := r.instrument(ctx, q.Sid)
	if err != nil {
		return nil, err
	}
	if ins == nil {
		return nil, nil
	}
	spec, err := ins.Spec()
	if err != nil {
		return nil, err
	}
	rs, err := resolver.Resolve(q.Profile, &spec)
	if err != nil {
		return nil, err
	}
	sz := rs.Sizing()
	in := SuggestInputs{Multiplier: ins.Multiplier, Inverse: ins.Inverse, MinQty: math.Max(sz.MinQty, sz.MinBuyQty),
		MinNotional: sz.MinNotional, MarginRate: ins.MarginRate, PriceTimeframe: q.Timeframe, FactsPending: ins.Factless()}
	in.LotQty = lotQty(&sz)

	page, err := r.ReadBars(ctx, BarQuery{Sid: q.Sid, Timeframe: q.Timeframe, EndMs: q.AsOfMs, Fields: []string{"close"},
		Limit: 1, Order: OrderDesc, Adjust: AdjustNone})
	if err != nil {
		return nil, err
	}
	if len(page.Items) > 0 {
		if v, ok := page.Items[0].Values["close"].(float64); ok && v > 0 && !math.IsNaN(v) && !math.IsInf(v, 0) {
			in.Price, in.PriceBarMs, in.AsOfMs = v, page.Items[0].TimeMS, page.Items[0].EndMS
		}
	}

	out := &Suggestions{Sid: ins.ID, Symbol: ins.Symbol, Profile: q.Profile, Kind: ins.Kind, Quote: ins.Quote, Settle: ins.Settle, Lots: q.Lots, Inputs: in}
	unit := ins.Quote
	if ins.Inverse && ins.Settle != "" {
		unit = ins.Settle
	}
	valueFail := func() string {
		switch {
		case in.LotQty <= 0:
			return SuggestMissingLot
		case (ins.Kind == rule.KindFuture || ins.Kind == rule.KindOption) && ins.Multiplier <= 0:
			return SuggestMissingMultiplier
		case in.Price <= 0:
			return SuggestNoPrice
		}
		return ""
	}()
	item := func(name, currency, formula string, value float64, reason string) Suggestion {
		s := Suggestion{Name: name, Currency: currency, Formula: formula, Reason: reason}
		if reason == "" {
			s.Value = &value
		}
		return s
	}
	// one lot, valued in the settlement currency
	lotNotional := item(SuggestLotNotional, unit, "lot_qty x multiplier x price (inverse: lot_qty x multiplier / price)", 0, valueFail)
	if valueFail == "" {
		lotNotional.Value = ptr(rs.Notional(in.Price, in.LotQty))
	}
	// the smallest value an opening order can have: the minimum order value, or one lot when that is more
	minOrder := item(SuggestMinOrder, ins.Quote, "max(min_notional, lot_qty x multiplier x price)", 0, valueFail)
	if valueFail == "" {
		minOrder.Value = ptr(math.Max(sz.MinNotional, rs.QuoteValue(in.Price, in.LotQty)))
	}
	stake := item(SuggestStake, ins.Quote, "min_order_notional (the smallest order that is one lot and above the minimum value)", 0, valueFail)
	if minOrder.Value != nil {
		stake.Value = ptr(*minOrder.Value)
	}
	margin := item(SuggestLotMargin, unit, "InitMargin of one lot at the price: the rule profile's margin model (cash: the full notional)", 0, valueFail)
	if valueFail == "" {
		m := rs.InitMargin(rule.Buy, in.Price, in.LotQty, 0)
		if m > 0 {
			margin.Value = ptr(m)
		} else {
			margin.Reason = SuggestMissingMargin
		}
	}
	wallet := Suggestion{Name: SuggestWalletRequired, Currency: unit, Reason: SuggestMissingInput,
		Formula: fmt.Sprintf("lots (%d) x lot_margin; the lots flag sets the count", q.Lots)}
	if margin.Value != nil {
		wallet.Value, wallet.Reason = ptr(float64(q.Lots)**margin.Value), ""
	} else if margin.Reason != "" && margin.Reason != SuggestMissingMargin {
		wallet.Reason = margin.Reason
	}
	out.Items = []Suggestion{lotNotional, minOrder, stake, margin, wallet}
	return out, nil
}

func ptr(v float64) *float64 { return &v }

// lotQty is the quantity of one lot: the smallest opening order on the instrument's lot grid, as the rule set's
// opening grid and minimums define it. 0 = the rules and the instrument state none.
func lotQty(sz *rule.Sizing) float64 {
	minimum := math.Max(sz.MinQty, sz.MinBuyQty)
	step := sz.BuyQtyStep
	if step == 0 {
		step = sz.Lot
	}
	if step == 0 {
		step = sz.QtyStep
	}
	if step == 0 && minimum == 0 {
		return 0
	}
	if step == 0 {
		return minimum
	}
	if minimum <= step {
		return step
	}
	return math.Ceil(minimum/step-1e-9) * step
}
