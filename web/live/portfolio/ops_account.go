package portfolio

import (
	"context"

	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/banbox/banbot/web/op"
)

// accountReadOps are the account reads shared by the dashboard routes (/api/bot/<path>) and the MCP tools.
// Those with gatewayReadExposure are the reads the fleet gateway may forward.
func (h *Portfolio) AccountReadOps() []op.Op {
	return []op.Op{
		common.AccountOp(h.Core, op.Meta{Name: "get_bot_info", Summary: "Read process and account entry status", Path: "/bot_info", Level: op.Read,
			Idempotent: true, Exposure: common.GatewayReadExposure},
			func(ctx context.Context, account string, _ struct{}) (*botInfo, error) {
				return h.readBotInfo(ctx, account)
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_balance", Summary: "Read the selected account balance", Path: "/balance", Level: op.Read,
			Idempotent: true, Exposure: common.GatewayReadExposure},
			func(ctx context.Context, account string, _ struct{}) (map[string]any, error) {
				return h.ReadBalance(ctx, account)
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_account_snapshot", Path: "/account_snapshot", Level: op.Read, Idempotent: true,
			Summary: "Read the selected account's cash per currency and positions (long/short quantity, average price, today/yesterday/sellable, base-currency values) from its ledger"},
			func(ctx context.Context, account string, _ struct{}) (*AccountSnapshotPayload, error) {
				return h.readAccountSnapshot(ctx, account)
			}),
		common.AccountOp(h.Core, op.Meta{Name: "list_strat_jobs", Summary: "List strategy tasks for the selected account", Path: "/stg_jobs", Level: op.Read,
			Idempotent: true, Exposure: common.GatewayReadExposure},
			func(ctx context.Context, account string, _ struct{}) (*stratJobs, error) {
				return h.readStratJobs(ctx, account)
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_today_stats", Path: "/today_num", Level: op.Read, Idempotent: true,
			Summary: "Read today's counts and profit of open and closed bot orders. Use it for a quick daily summary"},
			func(ctx context.Context, account string, _ struct{}) (*todayStats, error) {
				return h.todayStatsCore(ctx, account)
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_statistics", Path: "/statistics", Level: op.Read, Idempotent: true,
			Summary: "Read whole-history bot statistics: profit, win rate, profit factor, drawdown and best pair. Use it for an overall performance review"},
			func(ctx context.Context, account string, _ struct{}) (*accountStatistics, error) {
				return h.statisticsCore(ctx, account)
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_task_pairs", Path: "/task_pairs", Level: op.Read, Idempotent: true,
			Summary: "List the symbols the bot traded in a time range with their order counts and profit. Use it to scope a performance review"},
			func(ctx context.Context, account string, in taskPairsIn) (*taskPairsOut, error) {
				return h.taskPairsCore(ctx, account, taskPairsArgs{Start: in.StartMS, Stop: in.EndMS})
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_group_stats", Path: "/group_sta", Level: op.Read, Idempotent: true,
			Summary: "Read closed-order profit grouped by symbol, strategy or entry/exit tag, with optional filters. Use it to find which group earns or loses"},
			func(ctx context.Context, account string, in groupStatsIn) (op.Page[*GroupSta], error) {
				return h.groupStaCore(ctx, account, in)
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_performance", Path: "/performance", Level: op.Read, Idempotent: true, Exposure: common.GatewayReadExposure,
			Summary: "Read closed-order performance grouped by symbol or calendar period"},
			h.performance),
	}
}

type taskPairsIn struct {
	StartMS int64 `json:"start_ms,omitempty" query:"start_ms" validate:"gte=0"`
	EndMS   int64 `json:"end_ms,omitempty" query:"end_ms" validate:"gte=0"`
}

func (in *taskPairsIn) Validate() error { return common.LiveRange(in.StartMS, in.EndMS) }

type groupStatsIn struct {
	GroupBy   string `json:"group_by,omitempty" query:"group_by" validate:"omitempty,oneof=symbol strategy enter_tag exit_tag" jsonschema:"symbol (default), strategy, enter_tag or exit_tag. Calendar periods are in get_performance"`
	Symbol    string `json:"symbol,omitempty" query:"symbol" validate:"max=1000"`
	Strategy  string `json:"strategy,omitempty" query:"strategy" validate:"max=100"`
	EnterTag  string `json:"enter_tag,omitempty" query:"enter_tag" validate:"max=100"`
	ExitTag   string `json:"exit_tag,omitempty" query:"exit_tag" validate:"max=100"`
	StartTime string `json:"start_time,omitempty" query:"start_time" validate:"max=100" jsonschema:"Date such as 20240131 in the display timezone, or Unix milliseconds"`
	EndTime   string `json:"end_time,omitempty" query:"end_time" validate:"max=100"`
	Timezone  string `json:"timezone,omitempty" query:"timezone" validate:"max=100"`
}

type performanceIn struct {
	GroupBy  string   `json:"group_by" query:"group_by" validate:"required,oneof=symbol month week day" jsonschema:"symbol, month, week, or day"`
	Pairs    []string `json:"pairs,omitempty" query:"pairs" validate:"max=100"`
	StartMS  int64    `json:"start_ms,omitempty" query:"start_ms" validate:"gte=0"`
	EndMS    int64    `json:"end_ms,omitempty" query:"end_ms" validate:"gte=0"`
	Timezone string   `json:"timezone,omitempty" query:"timezone" validate:"max=100"`
}

func (in *performanceIn) Validate() error { return common.LiveRange(in.StartMS, in.EndMS) }

func (h *Portfolio) performance(ctx context.Context, account string, in performanceIn) (*performance, error) {
	if h.GatewayRead && (in.StartMS <= 0 || in.EndMS <= in.StartMS || in.EndMS-in.StartMS > gateway.MaxPerformanceWindow.Milliseconds()) {
		return nil, op.Invalid("range", "provide a positive time window of up to 31 days")
	}
	location, err := h.DisplayLocation(in.Timezone)
	if err != nil {
		return nil, op.Invalid("timezone", "invalid display timezone")
	}
	op.AnnotateSource(ctx, func(s *mcp.Source) {
		if task := h.TaskID(account); task > 0 {
			s.TaskID = &task
		}
		s.Timezone = location.String()
		if in.StartMS > 0 {
			s.StartMS = &in.StartMS
		}
		if in.EndMS > 0 {
			s.EndMS = &in.EndMS
		}
	})
	return h.readPerformance(ctx, account, performanceArgs{GroupBy: in.GroupBy, Pairs: in.Pairs, Start: in.StartMS, Stop: in.EndMS},
		location, true)
}
