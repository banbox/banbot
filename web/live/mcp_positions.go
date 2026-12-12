package live

import (
	"context"
	"strconv"
	"strings"

	"github.com/banbox/banbot/web/mcp"
)

type liveMCPPositionArgs struct {
	Symbols string `json:"symbols,omitempty" jsonschema:"Comma separated symbols; empty reads all positions"`
}

type liveMCPClosePreviewArgs struct {
	Source  string  `json:"source" jsonschema:"bot (bot orders) or position (exchange positions)"`
	OrderID string  `json:"order_id,omitempty" jsonschema:"For bot: an order ID or all"`
	Symbol  string  `json:"symbol,omitempty" jsonschema:"For position: the symbol to close"`
	Side    string  `json:"side,omitempty" jsonschema:"For position: long or short"`
	Amount  float64 `json:"amount,omitempty" jsonschema:"For position: contracts to close"`
}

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
	registerLiveRead(r, "get_exchange_positions", "Read the open positions held on the exchange account itself, which can differ from bot orders. Use it to reconcile exposure or find positions the bot did not open",
		func(ctx context.Context, account string, args liveMCPPositionArgs, _ *mcp.Source) (any, error) {
			if len(args.Symbols) > 1000 {
				return nil, liveToolError("validation", "symbols", "too many symbols")
			}
			for _, symbol := range strings.Split(args.Symbols, ",") {
				if err := liveSymbolArg("symbols", strings.TrimSpace(symbol), args.Symbols != ""); err != nil {
					return nil, err
				}
			}
			return liveCore(h.ordersCore(ctx, account, botOrderArgs{Source: "position", Symbols: args.Symbols}))
		})
	registerLiveRead(r, "get_close_preview", "Preview what closing bot orders or an exchange position would do (symbol, side, quantity, estimated profit) without closing anything. Use it before asking the user to approve a close",
		func(ctx context.Context, account string, args liveMCPClosePreviewArgs, _ *mcp.Source) (any, error) {
			in := closePreviewArgs{Source: args.Source}
			switch args.Source {
			case "bot":
				if args.OrderID != "all" {
					if id, err := strconv.ParseInt(args.OrderID, 10, 64); err != nil || id <= 0 {
						return nil, liveToolError("validation", "order_id", "expected a positive order ID or all")
					}
				}
				in.OrderID = args.OrderID
			case "position":
				if err := liveSymbolArg("symbol", args.Symbol, true); err != nil {
					return nil, err
				}
				if args.Side != "long" && args.Side != "short" || args.Amount <= 0 {
					return nil, liveToolError("validation", "side", "expected side long or short and a positive amount")
				}
				in.Symbol, in.Side, in.Amount = args.Symbol, args.Side, args.Amount
			default:
				return nil, liveToolError("validation", "source", "expected bot or position")
			}
			return liveCore(h.closePreviewCore(ctx, account, in))
		})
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
