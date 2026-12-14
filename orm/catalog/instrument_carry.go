package catalog

import (
	"context"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// CompleteCarriedCurrencies gives the instruments carried over from the former exsymbol catalog (factless rows
// without currencies) the base, quote and settle currencies their symbol names, as a new version each. It is the
// currency half of what the first market sync does (completeVenueMaster); rule facts (tick, lot, margin, fees,
// calendar) need the venue's market table and stay empty until that sync, which is why such rows report
// facts_pending in the read model. A row whose symbol names no currency pair, or that already has a quote, is
// left alone, so the call is idempotent. scopes narrows the rows (default: every scope). It returns the number of versions written.
//
// QuestDB: the versions are written by SaveInstruments, which returns only after each one is visible; a
// visibility timeout is an error and nothing is undone, the next call finds the rows it still lacks.
func CompleteCarriedCurrencies(ctx context.Context, st *storage.Storage, dataDir string, scopes ...string) (int, *errs.Error) {
	if len(scopes) == 0 {
		scopes = []string{""} // every scope
	}
	state := NewCatalogWithStorage(st, NewSIDAllocatorForStorage(st.Identity(), dataDir), "")
	if err := state.loadScopes(ctx, scopes...); err != nil {
		return 0, err
	}
	q, conn, err := state.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release()
	var stored []*orm.Instrument
	for _, scope := range scopes {
		list, readErr := On(q).ListInstruments(ctx, scope)
		if readErr != nil {
			return 0, storage.NewDbErr(core.ErrDbReadFail, readErr)
		}
		stored = append(stored, list...)
	}
	var fills []*orm.Instrument
	for _, cur := range stored {
		if cur.Quote != "" || !cur.Factless() {
			continue
		}
		if next := symbolCurrencies(nil, cur); next != nil {
			fills = append(fills, next)
		}
	}
	if len(fills) == 0 {
		return 0, nil
	}
	written, saveErr := NewCatalogQueries(On(q).WithSeriesCatalog(state), state).SaveInstruments(ctx, fills)
	if saveErr != nil {
		return written, storage.NewDbErr(core.ErrDbExecFail, saveErr)
	}
	return written, nil
}
