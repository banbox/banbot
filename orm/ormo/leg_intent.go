package ormo

// Position side values of LegIntent.PositionSide: the side of the position an order leg belongs to, which is
// the venue position side in hedge mode.
const (
	PositionSideLong  = "long"
	PositionSideShort = "short"
)

// LegIntent is the engine's own statement of what one leg of an InOutOrder does to the position the order
// represents. An InOutOrder is one position: its Enter leg opens it, its Exit legs (the final one and every
// partial one split off by CutPart) reduce it, and no leg ever flips it. The role is the persisted ExOrder.Enter
// flag set when the leg was created, so it is correct for every market (a spot sell that sells the holdings the
// order bought, a one-way contract leg, a hedge-mode leg of either position side) and for orders stored earlier,
// without re-inferring positions.
type LegIntent struct {
	// IsExit is true for an exit leg (it closes or reduces the position), false for the entry leg.
	IsExit bool `json:"is_exit"`
	// ReduceOnly is true when the leg can only reduce the position's size and never opens or increases exposure.
	// Every exit leg is reduce-only by construction, so it equals IsExit; it is reported separately for venue
	// semantics (the reduceOnly / close-position flag of a derivatives venue).
	ReduceOnly bool `json:"reduce_only"`
	// PositionSide is "long" or "short": the side of the position the leg belongs to (hedge-mode position side;
	// in one-way and spot markets it is the direction of the order).
	PositionSide string `json:"position_side"`
}

// LegIntentOf is the intent of a leg: enter says whether it is the entry leg of an order that is short or not.
func LegIntentOf(enter, short bool) LegIntent {
	side := PositionSideLong
	if short {
		side = PositionSideShort
	}
	return LegIntent{IsExit: !enter, ReduceOnly: !enter, PositionSide: side}
}

// EnterIntentOf is the intent of the entry leg of od.
func EnterIntentOf(od *InOutOrder) LegIntent {
	return LegIntentOf(true, od != nil && od.IOrder != nil && od.Short)
}

// ExitIntentOf is the intent of the exit legs of od.
func ExitIntentOf(od *InOutOrder) LegIntent {
	return LegIntentOf(false, od != nil && od.IOrder != nil && od.Short)
}
