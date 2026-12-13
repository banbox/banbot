package ledger

import (
	"errors"
	"math"

	"github.com/banbox/banbot/execution/dnum"
)

func CheckedSteps(a, b int64) (int64, error) {
	if b > 0 && a > math.MaxInt64-b || b < 0 && a < math.MinInt64-b || a+b == math.MinInt64 {
		return 0, errors.New("execution: signed step overflow")
	}
	return a + b, nil
}

// updateLot accounts contract PnL: entry notional changes cost basis, never
// cash. An inverse contract's notional falls as its price rises, so its PnL has
// the opposite sign of the notional difference. Partial closure truncates the basis at declared MoneyScale; the
// exact nonnegative residual stays in the lot until its final closure.
func UpdateLot(lot *VirtualLot, side OrderSide, kind IntentKind, steps int64, notional, fee dnum.Dec) (dnum.Dec, error) {
	delta := steps
	if side == Sell {
		delta = -steps
	}
	old := lot.SignedSteps
	if kind == ExitIntent && (old == 0 || old > 0 && delta > 0 || old < 0 && delta < 0 || steps > AbsSteps(old)) {
		return dnum.Zero, errors.New("execution: exit exceeds own filled lot")
	}
	next, err := CheckedSteps(old, delta)
	if err != nil {
		return dnum.Zero, err
	}
	if !lot.Instrument.ShortAllowed() && next < 0 {
		return dnum.Zero, errors.New("execution: spot position cannot be short")
	}
	realized := dnum.Zero
	if old == 0 || old > 0 && delta > 0 || old < 0 && delta < 0 {
		lot.CostBasis = lot.CostBasis.Add(notional)
	} else {
		closed := min(AbsSteps(old), steps)
		basis := lot.CostBasis
		if closed != AbsSteps(old) {
			basis, _ = lot.CostBasis.Mul(dnum.NewFromInt(closed)).QuoRem(dnum.NewFromInt(AbsSteps(old)), lot.Instrument.MoneyScale)
		}
		proceeds := notional
		if closed != steps {
			proceeds, _ = notional.Mul(dnum.NewFromInt(closed)).QuoRem(dnum.NewFromInt(steps), lot.Instrument.MoneyScale)
		}
		realized = proceeds.Sub(basis)
		if (old < 0) != lot.Instrument.IsInverse() {
			realized = basis.Sub(proceeds)
		}
		lot.CostBasis = lot.CostBasis.Sub(basis)
		if steps > closed {
			lot.CostBasis = notional.Sub(proceeds)
		}
	}
	lot.SignedSteps = next
	lot.RealizedPnL = lot.RealizedPnL.Add(realized)
	lot.Fees = lot.Fees.Add(fee)
	return realized, nil
}
