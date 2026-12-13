package ledger

import (
	"github.com/banbox/banbot/execution/dnum"
)

// peekPosition reads a holding without preparing it for a change (zero value when there is none).
func (b *Book) PeekPosition(id string) (Position, error) {
	p, ok := b.Pos[id]
	if !ok && b.Backend != nil {
		var err error
		if p, err = b.Backend.LoadPosition(id); err != nil {
			return Position{}, err
		}
		if p != nil {
			b.Pos[id] = p
		}
	}
	if p == nil {
		return Position{Instrument: id}, nil
	}
	return p.Clone(), nil
}

// syncNet restates the net quantity without a cash effect: additions open into today's bucket, reductions
// consume the oldest quantity. With a single open side its basis follows the store's actual position.
func (b *Book) SyncNet(bi *BookInst, net int64, basis dnum.Dec) error {
	p, err := b.PositionPtr(bi)
	if err != nil {
		return err
	}
	delta := net - p.Net()
	if delta == 0 {
		return nil
	}
	grow, shrink := Long, Short
	if delta < 0 {
		grow, shrink, delta = Short, Long, -delta
	}
	if sp := p.Side(shrink); sp.Total() > 0 {
		cut := min(delta, sp.Total())
		fromYd := min(cut, sp.Yesterday)
		sp.Cost = sp.Cost.Sub(PartOf(sp.Cost, cut, sp.Total(), bi.MoneyScale))
		sp.Yesterday -= fromYd
		sp.Today -= cut - fromYd
		if locked := sp.Locked(); locked > sp.Total() {
			trimLocks(sp, locked-sp.Total())
		}
		sp.Frozen = min(sp.Frozen, sp.Total())
		if sp.Total() == 0 {
			*sp = SidePosition{}
		}
		delta -= cut
		b.Emit(BookEntry{Instrument: bi.ID, Side: shrink, Steps: -cut, Today: -(cut - fromYd), Yesterday: -fromYd, Note: "ledger sync"})
	}
	if delta > 0 {
		sp := p.Side(grow)
		sp.Today += delta
		b.Emit(BookEntry{Instrument: bi.ID, Side: grow, Steps: delta, Today: delta, Note: "ledger sync"})
	}
	if long, short := p.Long.Total(), p.Short.Total(); long > 0 && short == 0 {
		p.Long.Cost = basis
	} else if short > 0 && long == 0 {
		p.Short.Cost = basis
	}
	return nil
}
