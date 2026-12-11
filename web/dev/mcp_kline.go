package dev

import (
	"context"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	utils2 "github.com/banbox/banexg/utils"
)

const (
	mcpKlineMaxBars  = 1500
	mcpIndicatorRows = 5000
)

var mcpKlineTF = regexp.MustCompile(`^[1-9]\d{0,3}[smhdw]$`)

type mcpKlineArgs struct {
	Market    string `json:"market,omitempty" jsonschema:"Market label of this runtime; omit to look the symbol up in every market"`
	Symbol    string `json:"symbol" jsonschema:"Symbol such as BTC/USDT:USDT"`
	Timeframe string `json:"timeframe" jsonschema:"Timeframe such as 1m, 1h, 1d"`
	FromMS    int64  `json:"from_ms"`
	ToMS      int64  `json:"to_ms"`
}

type mcpIndicatorArgs struct {
	Name   string      `json:"name" jsonschema:"Indicator name from get_indicator_catalog"`
	Kline  [][]float64 `json:"kline" jsonschema:"Rows of [time_ms, open, high, low, close, volume], at most 5000"`
	Params []float64   `json:"params,omitempty"`
}

// validMCPKlineRange checks symbol, timeframe and a bounded bar count.
func validMCPKlineRange(symbol, tf string, from, to int64) error {
	if strings.TrimSpace(symbol) == "" || len(symbol) > 100 {
		return mcpError("validation", "symbol", "expected a symbol of at most 100 bytes")
	}
	if !mcpKlineTF.MatchString(tf) {
		return mcpError("validation", "timeframe", "expected a timeframe such as 1m, 1h or 1d")
	}
	if from <= 0 || to <= from {
		return mcpError("validation", "from_ms", "expected a positive from_ms before to_ms")
	}
	secs, err := utils2.TFToSecSafe(tf)
	if err != nil || secs <= 0 {
		return mcpError("validation", "timeframe", "unsupported timeframe")
	}
	if (to-from)/(int64(secs)*1000) > mcpKlineMaxBars {
		return mcpError("validation", "to_ms", "range covers more than "+strconv.Itoa(mcpKlineMaxBars)+" bars; split it into pages")
	}
	return nil
}

func (s *DevServer) registerMCPKline(r *mcp.Registry) {
	mcp.Register(r, "get_kline", "Read adjusted K-line candles of one symbol from the local data store. Use it to inspect price context around a signal or gap; keep the range within 1500 bars", mcp.Read,
		func(ctx context.Context, args mcpKlineArgs, _ *mcp.Source) (any, error) {
			if len(args.Market) > 64 {
				return nil, mcpError("validation", "market", "expected a market label")
			}
			if err := validMCPKlineRange(args.Symbol, args.Timeframe, args.FromMS, args.ToMS); err != nil {
				return nil, err
			}
			query := url.Values{"symbol": {args.Symbol}, "timeframe": {args.Timeframe},
				"from": {strconv.FormatInt(args.FromMS, 10)}, "to": {strconv.FormatInt(args.ToMS, 10)}}
			setQuery(query, "market", strings.TrimSpace(args.Market))
			return mcp.CallFiber(ctx, base.HistHandler(s.Data), mcp.FiberCall{Query: query})
		})
	mcp.Register(r, "get_indicator_catalog", "List the cloud indicators that calc_indicator can compute", mcp.Read,
		func(ctx context.Context, _ struct{}, _ *mcp.Source) (any, error) {
			return mcp.CallFiber(ctx, base.IndicatorCatalogHandler(), mcp.FiberCall{})
		})
	mcp.Register(r, "calc_indicator", "Compute one technical indicator over the supplied candles without touching stored data. Use it to check an indicator's values before writing a strategy; pass at most 5000 rows", mcp.Read,
		func(ctx context.Context, args mcpIndicatorArgs, _ *mcp.Source) (any, error) {
			if strings.TrimSpace(args.Name) == "" || len(args.Name) > 64 {
				return nil, mcpError("validation", "name", "expected an indicator name")
			}
			if len(args.Kline) == 0 || len(args.Kline) > mcpIndicatorRows || len(args.Params) > 32 {
				return nil, mcpError("validation", "kline", "provide 1 to 5000 candle rows and at most 32 parameters")
			}
			for _, row := range args.Kline {
				if len(row) < 6 || len(row) > 16 {
					return nil, mcpError("validation", "kline", "each row needs [time_ms, open, high, low, close, volume]")
				}
			}
			body := map[string]any{"name": args.Name, "kline": args.Kline, "params": args.Params}
			if args.Params == nil {
				body["params"] = []float64{}
			}
			return mcp.CallFiber(ctx, base.CalcIndHandler(), mcp.FiberCall{Method: "POST", Body: body})
		})
}
