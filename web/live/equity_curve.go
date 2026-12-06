package live

import (
	"context"
	"math"
	"sort"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

const (
	equityKindBot       = "bot"
	equityKindExchange  = "exchange"
	equityDefaultPoints = 600
	equityMaxPoints     = 2000
)

type equityCurveArgs struct {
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

type equityCurveResp struct {
	Kind       string          `json:"kind"`
	Currency   string          `json:"currency"`
	IntervalMS int64           `json:"interval_ms"`
	Available  equityAvailable `json:"available"`
	Base       *float64        `json:"base,omitempty"`
	Points     any             `json:"points"`
}

func (h *apiHandlers) getEquityCurve(c *fiber.Ctx) error {
	data := new(equityCurveArgs)
	if err := base.VerifyArg(c, data, base.ArgQuery); err != nil {
		return err
	}
	if data.Kind == "" {
		data.Kind = equityKindBot
	}
	if data.Kind != equityKindBot && data.Kind != equityKindExchange {
		return fiber.NewError(fiber.StatusBadRequest, "kind must be bot or exchange")
	}
	if data.MaxPoints <= 0 {
		data.MaxPoints = equityDefaultPoints
	}
	data.MaxPoints = min(data.MaxPoints, equityMaxPoints)
	return wrapAccount(c, func(account string) error {
		resp, err := h.readEquityCurve(c.UserContext(), account, *data)
		if err != nil {
			return err
		}
		return c.JSON(resp)
	})
}

func (h *apiHandlers) envReal() bool {
	if h.runtime() {
		return h.deps.Core != nil && h.deps.Core.EnvReal
	}
	return core.EnvReal
}

func (h *apiHandlers) readEquityCurve(ctx context.Context, account string, args equityCurveArgs) (*equityCurveResp, error) {
	resp := &equityCurveResp{Kind: args.Kind, IntervalMS: biz.EquityIntervalMS}
	var in biz.EquityInputs
	var err *errs.Error
	if h.runtime() {
		in, err = biz.CollectEquityInputs(ctx, *h.deps, account, true)
	} else {
		in, err = biz.CollectLegacyEquityInputs(ctx, account)
	}
	if err != nil {
		// The stored history is still readable without a live reading.
		log.Warn("equity curve: live reading fail", zap.String("acc", account), zap.Error(err))
		in.TaskID, in.Real = h.taskID(account), h.envReal()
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
	_, conn, cerr := h.orderReadConn(ctx)
	if cerr != nil {
		return nil, cerr
	}
	rows, cerr = ormo.ListEquitySnapshots(ctx, conn, in.TaskID, args.Start, args.Stop)
	if cerr == nil {
		var cur string
		baseCap, cur, haveBase, cerr = ormo.LoadEquityBase(ctx, conn, in.TaskID)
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
	now := h.nowMS()
	inRange := now >= args.Start && (args.Stop <= 0 || now <= args.Stop)
	lastTs := int64(0)

	switch args.Kind {
	case equityKindBot:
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
		keep := downsampleIndexes(len(pts), args.MaxPoints, func(i int) float64 { return pts[i].V })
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
		keep := downsampleIndexes(len(pts), args.MaxPoints, func(i int) float64 { return pts[i].V })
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
func downsampleIndexes(n, limit int, val func(int) float64) []int {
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
