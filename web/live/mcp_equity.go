package live

import (
	"context"
	"slices"

	"github.com/banbox/banbot/web/mcp"
)

type liveMCPEquityArgs struct {
	Kind      string `json:"kind,omitempty" jsonschema:"bot (default) or exchange"`
	StartMS   int64  `json:"start_ms,omitempty"`
	EndMS     int64  `json:"end_ms,omitempty"`
	MaxPoints int    `json:"max_points,omitempty" jsonschema:"1 to 2000, default 600"`
}

type liveMCPGroupArgs struct {
	GroupBy   string `json:"group_by,omitempty" jsonschema:"symbol (default), strategy, enter_tag or exit_tag. Calendar periods are in get_performance"`
	Symbol    string `json:"symbol,omitempty"`
	Strategy  string `json:"strategy,omitempty"`
	EnterTag  string `json:"enter_tag,omitempty"`
	ExitTag   string `json:"exit_tag,omitempty"`
	StartTime string `json:"start_time,omitempty" jsonschema:"Date such as 20240131 in the display timezone"`
	EndTime   string `json:"end_time,omitempty"`
	Timezone  string `json:"timezone,omitempty"`
}

type liveMCPPairsArgs struct {
	StartMS int64 `json:"start_ms,omitempty"`
	EndMS   int64 `json:"end_ms,omitempty"`
}

func (h *apiHandlers) registerMCPEquity(r *mcp.Registry) {
	registerLiveRead(r, "get_equity_curve", "Read the stored equity curve of the bot (strategy profit) or the exchange account over time. Use it to see how the account value evolved; points are downsampled to max_points",
		func(ctx context.Context, account string, args liveMCPEquityArgs, _ *mcp.Source) (any, error) {
			kind := args.Kind
			if kind == "" {
				kind = equityKindBot
			}
			if kind != equityKindBot && kind != equityKindExchange {
				return nil, liveToolError("validation", "kind", "expected bot or exchange")
			}
			if err := liveRange(args.StartMS, args.EndMS); err != nil {
				return nil, err
			}
			if args.MaxPoints < 0 || args.MaxPoints > equityMaxPoints {
				return nil, liveToolError("validation", "max_points", "expected 1 to 2000")
			}
			if h.unboundAccount(account) {
				return nil, liveToolError("execution", "account", errNoAccountBinding)
			}
			maxPoints := args.MaxPoints
			if maxPoints == 0 {
				maxPoints = equityDefaultPoints
			}
			return h.readEquityCurve(ctx, account, equityCurveArgs{Kind: kind, Start: args.StartMS, Stop: args.EndMS, MaxPoints: maxPoints})
		})
	registerLiveRead(r, "get_today_stats", "Read today's counts and profit of open and closed bot orders. Use it for a quick daily summary",
		func(ctx context.Context, account string, _ liveMCPEmpty, _ *mcp.Source) (any, error) {
			return liveCore(h.todayStatsCore(ctx, account))
		})
	registerLiveRead(r, "get_statistics", "Read whole-history bot statistics: profit, win rate, profit factor, drawdown and best pair. Use it for an overall performance review",
		func(ctx context.Context, account string, _ liveMCPEmpty, _ *mcp.Source) (any, error) {
			return liveCore(h.statisticsCore(ctx, account))
		})
	registerLiveRead(r, "get_group_stats", "Read closed-order profit grouped by symbol, strategy or entry/exit tag, with optional filters. Use it to find which group earns or loses",
		func(ctx context.Context, account string, args liveMCPGroupArgs, _ *mcp.Source) (any, error) {
			if args.GroupBy != "" && !slices.Contains([]string{"symbol", "strategy", "enter_tag", "exit_tag"}, args.GroupBy) {
				return nil, liveToolError("validation", "group_by", "expected symbol, strategy, enter_tag or exit_tag")
			}
			for field, value := range map[string]string{"symbol": args.Symbol, "strategy": args.Strategy, "enter_tag": args.EnterTag,
				"exit_tag": args.ExitTag, "start_time": args.StartTime, "end_time": args.EndTime, "timezone": args.Timezone} {
				if !trimmedLen(value, 100) {
					return nil, liveToolError("validation", field, "value is too long")
				}
			}
			groupBy := map[string]string{"enter_tag": "enterTag", "exit_tag": "exitTag"}[args.GroupBy]
			if groupBy == "" {
				groupBy = args.GroupBy
			}
			return liveCore(h.groupStaCore(ctx, account, groupStaArgs{GroupBy: groupBy, Symbol: args.Symbol, Strategy: args.Strategy,
				EnterTag: args.EnterTag, ExitTag: args.ExitTag, StartTime: args.StartTime, EndTime: args.EndTime, Timezone: args.Timezone}))
		})
	registerLiveRead(r, "get_task_pairs", "List the symbols the bot traded in a time range with their order counts and profit. Use it to scope a performance review",
		func(ctx context.Context, account string, args liveMCPPairsArgs, _ *mcp.Source) (any, error) {
			if err := liveRange(args.StartMS, args.EndMS); err != nil {
				return nil, err
			}
			in := taskPairsArgs{}
			if args.StartMS > 0 {
				in.Start = args.StartMS
			}
			if args.EndMS > 0 {
				in.Stop = args.EndMS
			}
			return liveCore(h.taskPairsCore(ctx, account, in))
		})
}
