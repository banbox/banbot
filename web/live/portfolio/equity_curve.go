package portfolio

import (
	"context"
	"math"
	"sort"

	"github.com/banbox/banbot/biz/trader"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

const (
	EquityKindBot       = "bot"
	equityKindExchange  = "exchange"
	EquityDefaultPoints = 600
	equityMaxPoints     = 2000
)

type EquityCurveArgs struct {
	Kind      string `query:"kind"`
	Start     int64  `query:"start"`
	Stop      int64  `query:"stop"`
	MaxPoints int    `query:"max_points"`
}

type equityAvailable struct {
	Bot      bool `json:"bot"`
	Exchange bool `json:"exchange"`
}

type equityBotPoint struct {
	T    int64   `json:"t"`
	V    float64 `json:"v"`
	PnL  float64 `json:"pnl"`
	Open int     `json:"open"`
}

type equityExchangePoint struct {
	T int64   `json:"t"`
	V float64 `json:"v"`
}

type EquityCurveResp struct {
	Kind       string          `json:"kind"`
	Currency   string          `json:"currency"`
	IntervalMS int64           `json:"interval_ms"`
	Available  equityAvailable `json:"available"`
	Base       *float64        `json:"base,omitempty"`
	Points     any             `json:"points"`
	// HistoryShared says the curve holds points of other accounts, from before they got their own history.
	HistoryShared bool `json:"history_shared_across_accounts,omitempty"`
}

func (h *Portfolio) sharedSince(account string) int64 {
	if h.Deps.Orders == nil {
		return 0
	}
	return h.Deps.Orders.GetTask(account).Owner().SharedSince
}

func (h *Portfolio) EnvReal() bool {
	return h.Deps.Core != nil && h.Deps.Core.IsReal()
}

func (h *Portfolio) ReadEquityCurve(ctx context.Context, account string, args EquityCurveArgs) (*EquityCurveResp, error) {
	// snapshots are stored per task: those of a task that several accounts shared are not split by account
	resp := &EquityCurveResp{Kind: args.Kind, IntervalMS: trader.EquityIntervalMS, HistoryShared: h.TaskShared(account)}
	in, err := trader.CollectEquityInputs(ctx, h.Deps, account, true)
	if err != nil {
		// The stored history is still readable without a live reading.
		log.Warn("equity curve: live reading fail", zap.String("account", account), zap.Error(err))
		in.TaskID, in.Real = h.TaskID(account), h.EnvReal()
	}
	resp.Available = equityAvailable{Bot: in.TaskID > 0, Exchange: in.Real}
	resp.Currency = in.Currency
	resp.Points = []equityBotPoint{}
	if args.Kind == equityKindExchange {
		resp.Points = []equityExchangePoint{}
	}
	if in.TaskID <= 0 || (args.Kind == equityKindExchange && !in.Real) {
		return resp, nil
	}

	var rows []*ormo.EquitySnapshot
	var baseCap float64
	var haveBase bool
	_, conn, cerr := h.OrderReadConn(ctx)
	if cerr != nil {
		return nil, cerr
	}
	rows, cerr = ormo.ListEquitySnapshots(ctx, conn, in.TaskID, args.Start, args.Stop)
	if cerr == nil {
		var cur string
		baseCap, cur, haveBase, cerr = ormo.LoadEquityBaseSince(ctx, conn, in.TaskID, h.sharedSince(account))
		if resp.Currency == "" {
			resp.Currency = cur
		}
	}
	conn.Close()
	if cerr != nil {
		return nil, cerr
	}
	if resp.Currency == "" && len(rows) > 0 {
		resp.Currency = rows[len(rows)-1].Currency
	}
	if !haveBase {
		// No history yet: anchor the live point on the current account equity.
		if in.EquityValid {
			baseCap, haveBase = in.Equity-in.BotPnL, true
		}
	}
	now := h.NowMS()
	inRange := now >= args.Start && (args.Stop <= 0 || now <= args.Stop)
	lastTs := int64(0)

	switch args.Kind {
	case EquityKindBot:
		pts := make([]equityBotPoint, 0, len(rows)+1)
		for _, r := range rows {
			pts = append(pts, equityBotPoint{T: r.TsMS, V: r.BotEquity, PnL: r.BotPnL, Open: r.OpenOrders})
			lastTs = r.TsMS
		}
		if inRange && now > lastTs {
			// Not stored: the live end of the curve.
			pts = append(pts, equityBotPoint{T: now, V: baseCap + in.BotPnL, PnL: in.BotPnL, Open: in.OpenOrders})
		}
		resp.Base = &baseCap
		keep := DownsampleIndexes(len(pts), args.MaxPoints, func(i int) float64 { return pts[i].V })
		out := make([]equityBotPoint, 0, len(keep))
		for _, i := range keep {
			out = append(out, pts[i])
		}
		resp.Points = out
	default:
		pts := make([]equityExchangePoint, 0, len(rows)+1)
		for _, r := range rows {
			if r.AccountEquity != nil {
				pts = append(pts, equityExchangePoint{T: r.TsMS, V: *r.AccountEquity})
				lastTs = r.TsMS
			}
		}
		if eq, ok := in.ExchangeEquity(); ok && inRange && now > lastTs {
			pts = append(pts, equityExchangePoint{T: now, V: eq})
		}
		keep := DownsampleIndexes(len(pts), args.MaxPoints, func(i int) float64 { return pts[i].V })
		out := make([]equityExchangePoint, 0, len(keep))
		for _, i := range keep {
			out = append(out, pts[i])
		}
		resp.Points = out
	}
	if resp.Base != nil && (math.IsNaN(*resp.Base) || math.IsInf(*resp.Base, 0)) {
		resp.Base = nil
	}
	return resp, nil
}

// downsampleIndexes picks at most limit indexes of n points. It keeps the first
// and last point, the global minimum and maximum with their neighbours, and
// fills the rest at even spacing.
func DownsampleIndexes(n, limit int, val func(int) float64) []int {
	if n <= 0 {
		return nil
	}
	limit = max(limit, 8)
	if n <= limit {
		all := make([]int, n)
		for i := range all {
			all[i] = i
		}
		return all
	}
	set := make(map[int]struct{}, limit)
	minIdx, maxIdx := 0, 0
	for i := 1; i < n; i++ {
		if val(i) < val(minIdx) {
			minIdx = i
		}
		if val(i) > val(maxIdx) {
			maxIdx = i
		}
	}
	for _, i := range []int{0, n - 1, minIdx, maxIdx, minIdx - 1, minIdx + 1, maxIdx - 1, maxIdx + 1} {
		if i >= 0 && i < n {
			set[i] = struct{}{}
		}
	}
	slots := limit - len(set)
	for k := 0; k < slots; k++ {
		set[k*(n-1)/slots] = struct{}{}
	}
	keep := make([]int, 0, len(set))
	for i := range set {
		keep = append(keep, i)
	}
	sort.Ints(keep)
	return keep
}
