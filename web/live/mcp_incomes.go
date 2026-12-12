package live

import (
	"context"

	"github.com/banbox/banbot/web/mcp"
)

type liveMCPIncomeArgs struct {
	Type    string `json:"type" jsonschema:"Income type such as REALIZED_PNL, COMMISSION, FUNDING_FEE or a rebate type; names come from the exchange"`
	Symbol  string `json:"symbol,omitempty"`
	StartMS int64  `json:"start_ms,omitempty"`
	Limit   int    `json:"limit,omitempty" jsonschema:"1 to 200, default 30"`
}

func (h *apiHandlers) registerMCPIncomes(r *mcp.Registry) {
	registerLiveRead(r, "get_incomes", "Read the exchange income history (realized profit, fees, funding and rebates) of the account, newest window first. Use it to reconcile profit or review commission rebates; it asks the exchange, so keep the limit small",
		func(ctx context.Context, account string, args liveMCPIncomeArgs, _ *mcp.Source) (any, error) {
			if !liveIncomeTyp.MatchString(args.Type) {
				return nil, liveToolError("validation", "type", "expected an income type such as REALIZED_PNL")
			}
			if err := liveSymbolArg("symbol", args.Symbol, false); err != nil {
				return nil, err
			}
			if args.StartMS < 0 || args.Limit < 0 || args.Limit > 200 {
				return nil, liveToolError("validation", "limit", "expected a nonnegative start and a limit of 1 to 200")
			}
			limit := args.Limit
			if limit == 0 {
				limit = 30
			}
			return liveCore(h.incomesCore(ctx, account, incomesArgs{InType: args.Type, Symbol: args.Symbol, StartTime: args.StartMS, Limit: limit}))
		})
}
