package portfolio

import (
	"context"

	"github.com/banbox/banbot/biz/trader"
	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// StrategyEquityArgs bounds the day grid of the per-strategy / per-market daily equity (ms, 0 = unbounded).
type StrategyEquityArgs struct {
	Start int64 `query:"start"`
	Stop  int64 `query:"stop"`
}

// ReadStrategyEquity returns the daily contribution of every strategy and market of the account to its bot equity
// curve (metrics.StrategyEquity, schema_version 1), the live end point of today included. The series of each
// dimension plus its unattributed remainder sum to the account equity exactly. A task without stored history
// yields an empty block, never an error.
func (h *Portfolio) ReadStrategyEquity(ctx context.Context, account string, args StrategyEquityArgs) (*metrics.StrategyEquity, error) {
	taskID := h.TaskID(account)
	if taskID <= 0 {
		return metrics.NewStrategyEquityBuilder("", 0).Build(), nil
	}
	targs := trader.StrategyEquityArgs{
		StartMS: args.Start, StopMS: args.Stop, Account: h.HistoryAccount(account), BaseSince: h.sharedSince(account),
		MarketOf: func(symbol string) string {
			if m := h.Deps.MarketForSymbol(symbol); m != nil { // the recorder's own lookup
				return m.Label
			}
			return ""
		},
	}
	// the live end of the curve, when the range reaches now
	if now := h.NowMS(); now >= args.Start && (args.Stop <= 0 || now <= args.Stop) {
		in, err := trader.CollectEquityInputs(ctx, h.Deps, account, true)
		if err != nil {
			// The stored history is still readable without a live reading.
			log.Warn("strategy equity: live reading fail", zap.String("account", account), zap.Error(err))
		} else {
			targs.NowMS, targs.NowBotPnL, targs.NowOpen = now, in.BotPnL, in.OpenAttr
		}
	}
	_, conn, cerr := h.OrderReadConn(ctx)
	if cerr != nil {
		return nil, cerr
	}
	defer conn.Close()
	out, cerr := trader.ReadStrategyEquity(ctx, conn, taskID, targs)
	if cerr != nil {
		return nil, cerr
	}
	// snapshots are stored per task: those of a task that several accounts shared are not split by account
	out.HistoryShared = h.TaskShared(account)
	return out, nil
}
