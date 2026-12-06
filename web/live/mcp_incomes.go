package live

import (
	"net/url"
	"strconv"

	"github.com/banbox/banbot/web/mcp"
)

type liveMCPIncomeArgs struct {
	Type    string `json:"type" jsonschema:"Income type such as REALIZED_PNL, COMMISSION, FUNDING_FEE or a rebate type; names come from the exchange"`
	Symbol  string `json:"symbol,omitempty"`
	StartMS int64  `json:"start_ms,omitempty"`
	Limit   int    `json:"limit,omitempty" jsonschema:"1 to 200, default 30"`
}

func (h *apiHandlers) registerMCPIncomes(r *mcp.Registry) {
	registerLiveREST(h, r, "get_incomes", "Read the exchange income history (realized profit, fees, funding and rebates) of the account, newest window first. Use it to reconcile profit or review commission rebates; it asks the exchange, so keep the limit small", h.getIncomes,
		func(args liveMCPIncomeArgs) (url.Values, error) {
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
			query := url.Values{"intype": {args.Type}, "limit": {strconv.Itoa(limit)}}
			liveSetQuery(query, "symbol", args.Symbol)
			if args.StartMS > 0 {
				query.Set("startTime", itoa64(args.StartMS))
			}
			return query, nil
		})
}
