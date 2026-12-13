package engine

import (
	"github.com/banbox/banbot/orm"
)

// mappedContract is the contract a continuous series trades from atMS.
type mappedContract struct {
	ins  *orm.Instrument
	atMS int64
}

// NoteMapped records that the continuous instrument sid trades from contract ins since atMS. A note older than
// the recorded one is ignored: the replay of a warm-up window after a roll reads bars of earlier contracts.
func (s *State) NoteMapped(sid int32, ins *orm.Instrument, atMS int64) {
	if s == nil || sid <= 0 || ins == nil {
		return
	}
	s.mappedMu.Lock()
	if s.mapped == nil {
		s.mapped = make(map[int32]mappedContract)
	}
	if cur, ok := s.mapped[sid]; !ok || atMS >= cur.atMS {
		s.mapped[sid] = mappedContract{ins: ins, atMS: atMS}
	}
	s.mappedMu.Unlock()
}

// NoteBar records the contract a bar of a continuous series was read from (the segment of the roll table in
// DataSeries.Adj). Bars of other instruments and bars without a segment change nothing.
func (s *State) NoteBar(bar *orm.DataSeries) {
	if s == nil || bar == nil || bar.Ins == nil || !bar.Ins.Combined || bar.Adj == nil || bar.Adj.Instrument == nil {
		return
	}
	s.NoteMapped(bar.Ins.ID, bar.Adj.Instrument, bar.TimeMS)
}

// MappedOf returns the contract a continuous instrument trades from now, nil when it is not known.
func (s *State) MappedOf(sid int32) *orm.Instrument {
	if s == nil {
		return nil
	}
	s.mappedMu.RLock()
	defer s.mappedMu.RUnlock()
	return s.mapped[sid].ins
}
