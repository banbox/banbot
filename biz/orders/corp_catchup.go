package orders

import (
	"context"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
)

// corpCatchupSource is the ledger.CorpEventSource over the runtime's corp_action store: a restarted embedded
// account (SettleHost.SetCorpSource) asks it for the corporate actions whose ex time passed while the process was
// stopped. ledgerSymbols maps the ledger instrument id to the venue symbol the catalog resolves. nil when the
// runtime has no corp_action store.
func corpCatchupSourceOf(d *biz.RuntimeDeps, ctx context.Context, ledgerSymbols map[string]string) ledger.CorpEventSource {
	if d.CorpActions == nil && d.Storage == nil {
		return nil
	}
	return corpCatchup{deps: d, ctx: ctx, symbols: ledgerSymbols}
}

type corpCatchup struct {
	deps    *biz.RuntimeDeps
	ctx     context.Context
	symbols map[string]string
}

// CorpActions returns the corporate actions of a ledger instrument with ex time in (afterMS, untilMS], in the
// ledger's terms (the same translation as the live ex-date events, CorpActionsOf).
func (c corpCatchup) CorpActions(instrument string, afterMS, untilMS int64) ([]ledger.CorpAction, error) {
	sid := c.deps.SymbolSid(c.symbols[instrument])
	if sid == 0 {
		return nil, nil
	}
	var rows []*orm.CorpAction
	if c.deps.CorpActions != nil {
		var err error
		if rows, err = c.deps.CorpActions(c.ctx, sid, afterMS+1, untilMS+1); err != nil {
			return nil, err
		}
	} else {
		sess, conn, err := c.deps.Storage.Conn(c.ctx)
		if err != nil {
			return nil, err
		}
		defer conn.Release()
		if rows, err = adjust.On(sess).ListCorpActions(c.ctx, sid, afterMS+1, untilMS+1); err != nil {
			return nil, err
		}
	}
	return account.CorpActionsOf(instrument, &orm.AdjEvent{Kind: orm.AdjEventCorpAction, Actions: rows}, 0), nil
}
