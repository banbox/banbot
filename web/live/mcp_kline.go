package live

import (
	"context"
	"net/url"
	"strconv"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	utils2 "github.com/banbox/banexg/utils"
)

const liveKlineMaxBars = 1500

type liveMCPKlineArgs struct {
	Symbol    string `json:"symbol" jsonschema:"Symbol such as BTC/USDT:USDT"`
	Timeframe string `json:"timeframe" jsonschema:"Timeframe such as 1m, 1h, 1d"`
	FromMS    int64  `json:"from_ms"`
	ToMS      int64  `json:"to_ms"`
}

func (h *apiHandlers) registerMCPKline(r *mcp.Registry) {
	registerLiveRead(r, "get_kline", "Read adjusted K-line candles of one symbol on this robot's exchange. Use it to see price context around an order or signal; keep the range within 1500 bars",
		func(ctx context.Context, account string, args liveMCPKlineArgs, _ *mcp.Source) (any, error) {
			if err := liveSymbolArg("symbol", args.Symbol, true); err != nil {
				return nil, err
			}
			if !liveTimeframe.MatchString(args.Timeframe) {
				return nil, liveToolError("validation", "timeframe", "expected a timeframe such as 1m, 1h or 1d")
			}
			if args.FromMS <= 0 || args.ToMS <= args.FromMS {
				return nil, liveToolError("validation", "from_ms", "expected a positive from_ms before to_ms")
			}
			secs, err := utils2.TFToSecSafe(args.Timeframe)
			if err != nil || secs <= 0 {
				return nil, liveToolError("validation", "timeframe", "unsupported timeframe")
			}
			if (args.ToMS-args.FromMS)/(int64(secs)*1000) > liveKlineMaxBars {
				return nil, liveToolError("validation", "to_ms", "range covers more than 1500 bars; split it into pages")
			}
			exchange := h.exchangeName()
			if exchange == "" {
				return nil, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "lookup", Reason: "the robot exchange is unknown"}
			}
			var deps *data.RuntimeDeps
			if h.runtime() {
				deps = h.deps.DataDeps()
			}
			return h.callREST(ctx, account, base.HistHandler(deps), mcp.FiberCall{Query: url.Values{
				"exchange": {exchange}, "symbol": {args.Symbol}, "timeframe": {args.Timeframe},
				"from": {strconv.FormatInt(args.FromMS, 10)}, "to": {strconv.FormatInt(args.ToMS, 10)}}})
		})
}
