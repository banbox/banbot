package live

import (
	"context"

	"github.com/banbox/banbot/web/mcp"
)

type liveMCPDownloadStart struct {
	Source    string `json:"source" jsonschema:"Statement source offered by the exchange adapter, for example trade or income"`
	StartTime string `json:"start_time" jsonschema:"Date or time such as 20240131 in the display timezone"`
	EndTime   string `json:"end_time"`
	Timezone  string `json:"timezone,omitempty"`
	Key       string `json:"idempotency_key"`
}

type liveMCPDownloadRead struct {
	ID     string `json:"id" jsonschema:"Download ID returned by start_trade_download"`
	Source string `json:"source"`
}

func (h *apiHandlers) registerMCPPositions(r *mcp.Registry) {
	mcp.Register(r, "refresh_wallet", "Re-read the account wallet balances from the exchange and return them. Use it when get_balance looks stale; it does not trade", mcp.Operate,
		func(ctx context.Context, _ liveMCPEmpty, _ *mcp.Source) (any, error) {
			identity, err := mcpIdentity(ctx)
			if err != nil {
				return nil, err
			}
			return liveCore(h.refreshWalletCore(ctx, identity.Account))
		})
	mcp.Register(r, "start_trade_download", "Ask the exchange to prepare a trade or income statement for a date range and return its download ID; poll get_trade_download. Use it for accounting exports; the same key never starts a second export", mcp.Operate,
		func(ctx context.Context, args liveMCPDownloadStart, _ *mcp.Source) (any, error) {
			identity, err := mcpIdentity(ctx)
			if err != nil {
				return nil, err
			}
			if !liveSymbolTxt.MatchString(args.Source) || !trimmedLen(args.StartTime, 40) || !trimmedLen(args.EndTime, 40) ||
				args.StartTime == "" || args.EndTime == "" || !trimmedLen(args.Timezone, 64) {
				return nil, liveToolError("validation", "source", "provide a source, start_time and end_time")
			}
			return h.writeJournal().Do("start_trade_download:"+identity.Account, args.Key, args, func() (any, error) {
				return liveCore(h.startDownTradeCore(ctx, identity.Account, downloadStartArgs{
					Source: args.Source, StartTime: args.StartTime, EndTime: args.EndTime, Timezone: args.Timezone}))
			})
		})
	registerLiveRead(r, "get_trade_download", "Read the state of a statement requested with start_trade_download, including its download link when ready",
		func(ctx context.Context, account string, args liveMCPDownloadRead, _ *mcp.Source) (any, error) {
			if !liveSymbolTxt.MatchString(args.ID) || !liveSymbolTxt.MatchString(args.Source) {
				return nil, liveToolError("validation", "id", "expected the ID and source of a started download")
			}
			return liveCore(h.downTradeCore(ctx, account, downloadReadArgs{ID: args.ID, Source: args.Source}))
		})
}
