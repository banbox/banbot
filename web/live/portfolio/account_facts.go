package portfolio

import (
	"github.com/banbox/banbot/web/base"
)

// instrumentFacts resolves the catalog facts (asset class, kind, runtime market label, data venue) of the symbols
// the positions of an account snapshot hold, keyed by the position's instrument id. A symbol the catalog does not
// know is left out: the position is still shown, without facts.
func (h *Portfolio) InstrumentFacts(payload *AccountSnapshotPayload) map[string]*base.SymbolView {
	if h.Deps == nil || h.Deps.Symbols == nil {
		return nil
	}
	facts := map[string]*base.SymbolView{}
	for _, pos := range payload.Positions {
		if pos.Symbol == "" {
			continue
		}
		ins, err := h.Deps.Symbols.Lookup(pos.Symbol) // splits a `label@symbol` pair name itself
		if err != nil || ins == nil {
			continue
		}
		facts[pos.Instrument] = base.NewSymbolView(h.Deps.Symbols, ins)
	}
	if len(facts) == 0 {
		return nil
	}
	return facts
}
