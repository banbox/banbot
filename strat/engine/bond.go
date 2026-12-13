package engine

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

// SetBondLoader replaces how jobs read the stored terms of a bond instrument. The default reads the bond_info
// series of the default series store.
func (s *State) SetBondLoader(load func(ins *orm.Instrument) (strat.BondFacts, bool, error)) {
	if s != nil {
		s.bondLoad.Store(&load)
	}
}
