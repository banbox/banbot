package live

import (
	"context"
	"math"
	"sort"
	"strconv"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

type closePreviewArgs struct {
	Source  string  `json:"source" query:"source"`
	OrderID string  `json:"orderId" query:"orderId"`
	Symbol  string  `json:"symbol" query:"symbol"`
	Side    string  `json:"side" query:"side"`
	Amount  float64 `json:"amount" query:"amount"`
}

type closeImpact struct {
	OrderID  string   `json:"order_id,omitempty"`
	Symbol   string   `json:"symbol"`
	Side     string   `json:"side"`
	Quantity *float64 `json:"quantity"`
	Notional *float64 `json:"notional"`
	PnL      *float64 `json:"pnl"`
}

func (h *apiHandlers) regOrderReadAPI(api fiber.Router) {
	api.Get("/close_preview", h.getClosePreview)
	api.Get("/order_lifecycle", h.getOrderLifecycle)
}

type closePreviewOut struct {
	Account string        `json:"account"`
	Items   []closeImpact `json:"items"`
}

func (h *apiHandlers) getClosePreview(c *fiber.Ctx) error {
	var args closePreviewArgs
	if err := base.VerifyArg(c, &args, base.ArgQuery); err != nil {
		return err
	}
	return h.withStatusAccount(c, func(account string) error {
		res, err := h.closePreviewCore(c.UserContext(), account, args)
		if err != nil {
			return err
		}
		return c.JSON(res)
	})
}

// closePreviewCore previews what closing bot orders or an exchange position would do.
func (h *apiHandlers) closePreviewCore(_ context.Context, account string, args closePreviewArgs) (*closePreviewOut, error) {
	if err := h.checkStatusAccount(account); err != nil {
		return nil, err
	}
	var rows []closeImpact
	var err error
	switch args.Source {
	case "bot":
		var id int64
		if args.OrderID != "all" {
			var parseErr error
			id, parseErr = strconv.ParseInt(args.OrderID, 10, 64)
			if parseErr != nil || id <= 0 {
				return nil, fiber.NewError(fiber.StatusBadRequest, "invalid order ID")
			}
		}
		rows, err = h.botCloseImpact(account, id)
	case "position":
		rows, err = h.positionCloseImpact(account, args)
	default:
		return nil, fiber.NewError(fiber.StatusBadRequest, "invalid order source")
	}
	if err != nil {
		return nil, err
	}
	return &closePreviewOut{Account: account, Items: rows}, nil
}

type closeOrderSnapshot struct {
	impact       closeImpact
	entryAverage float64
	projected    bool
}

func snapshotCloseOrder(od *ormo.InOutOrder, id int64) (closeOrderSnapshot, bool) {
	if od == nil || od.IOrder == nil || od.Status >= ormo.InOutStatusFullExit || id > 0 && od.ID != id {
		return closeOrderSnapshot{}, false
	}
	row := closeImpact{OrderID: strconv.FormatInt(od.ID, 10), Symbol: od.Symbol, Side: banexg.PosSideLong}
	if od.Short {
		row.Side = banexg.PosSideShort
	}
	_, projected := od.Info["shared_lot"]
	snapshot := closeOrderSnapshot{impact: row, projected: projected}
	if od.Enter != nil {
		held := od.HoldAmount()
		if held >= 0 {
			snapshot.impact.Quantity = finiteImpact(held)
		}
		snapshot.entryAverage = od.Enter.Average
	}
	return snapshot, true
}

func (h *apiHandlers) botCloseImpact(account string, id int64) ([]closeImpact, error) {
	if err := h.requireDashboardOrderManager(account); err != nil {
		return nil, err
	}
	var snapshots []closeOrderSnapshot
	open, lock := h.openOrders(account)
	if lock == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	lock.Lock()
	for _, od := range open {
		if row, ok := snapshotCloseOrder(od, id); ok {
			snapshots = append(snapshots, row)
		}
	}
	lock.Unlock()
	if id > 0 && len(snapshots) == 0 {
		return nil, fiber.ErrNotFound
	}
	rows := make([]closeImpact, 0, len(snapshots))
	for _, snapshot := range snapshots {
		price, multiplier := h.price(snapshot.impact.Symbol), 0.0
		// the instrument decides the contract shape, its market the venue the contract size is read from
		var ins *orm.Instrument
		if h.deps.Symbols != nil {
			if found, err := h.deps.Symbols.Resolve(snapshot.impact.Symbol); err == nil {
				ins = found
			}
		}
		// linear forms (spot, linear perp / future) are sized in base units; inverse and option contracts have
		// no linear notional here
		if ins != nil && !ins.Inverse && (ins.Kind == orm.KindSpot || ins.IsContract() && ins.Kind != orm.KindOption) {
			multiplier = 1
			if snapshot.projected && ins.IsContract() {
				multiplier = 0
				if venue := h.symbolMarket(snapshot.impact.Symbol); venue != nil {
					if market, err := venue.PaperExchange().GetMarket(snapshot.impact.Symbol); err == nil && market != nil {
						multiplier = market.ContractSize
					}
				}
			}
		}
		rows = append(rows, snapshot.atMark(price, multiplier))
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Symbol == rows[j].Symbol {
			return rows[i].OrderID < rows[j].OrderID
		}
		return rows[i].Symbol < rows[j].Symbol
	})
	return rows, nil
}

func (snapshot closeOrderSnapshot) atMark(price, multiplier float64) closeImpact {
	row := snapshot.impact
	if row.Quantity == nil {
		return row
	}
	if *row.Quantity == 0 {
		row.Notional, row.PnL = finiteImpact(0), finiteImpact(0)
	} else if price > 0 && multiplier > 0 {
		size := *row.Quantity * multiplier
		row.Notional = finiteImpact(size * price)
		if snapshot.entryAverage > 0 {
			pnl := size * (price - snapshot.entryAverage)
			if row.Side == banexg.PosSideShort {
				pnl = -pnl
			}
			row.PnL = finiteImpact(pnl)
		}
	}
	return row
}

func (h *apiHandlers) positionCloseImpact(account string, args closePreviewArgs) ([]closeImpact, error) {
	all := args.Symbol == "all"
	if !all && (args.Symbol == "" || (args.Side != banexg.PosSideLong && args.Side != banexg.PosSideShort) ||
		args.Amount <= 0 || finiteImpact(args.Amount) == nil) {
		return nil, fiber.NewError(fiber.StatusBadRequest, "invalid position or quantity")
	}
	if _, _, backed, _ := h.executionAccount(account); backed {
		return nil, errs.NewMsg(core.ErrBadConfig, errExecutionOwnedPosition)
	}
	if h.unboundAccount(account) {
		return nil, errs.NewMsg(core.ErrBadConfig, errNoAccountBinding)
	}
	exchange, exgErr := h.accountExchange(account)
	if exgErr != nil {
		return nil, exgErr
	}
	var symbols []string
	if !all {
		symbols = []string{args.Symbol}
	}
	positions, err := exchange.FetchPositions(symbols, map[string]interface{}{banexg.ParamAccount: account})
	if err != nil {
		return nil, err
	}
	rows := make([]closeImpact, 0, len(positions))
	for _, pos := range positions {
		if pos == nil || pos.Contracts <= 0 || finiteImpact(pos.Contracts) == nil {
			continue
		}
		if all {
			rows = append(rows, projectClosePosition(pos, pos.Contracts))
		} else if pos.Symbol == args.Symbol && pos.Side == args.Side {
			if args.Amount > pos.Contracts {
				return nil, fiber.NewError(fiber.StatusConflict, "requested quantity exceeds current position")
			}
			return []closeImpact{projectClosePosition(pos, args.Amount)}, nil
		}
	}
	if !all {
		return nil, fiber.ErrNotFound
	}
	return rows, nil
}

func projectClosePosition(pos *banexg.Position, quantity float64) closeImpact {
	share := quantity / pos.Contracts
	row := closeImpact{Symbol: pos.Symbol, Side: pos.Side, Quantity: finiteImpact(quantity)}
	if pos.Notional != 0 {
		row.Notional = finiteImpact(math.Abs(pos.Notional) * share)
	}
	if pos.UnrealizedPnl != 0 || pos.MarkPrice > 0 && pos.MarkPrice == pos.EntryPrice {
		row.PnL = finiteImpact(pos.UnrealizedPnl * share)
	}
	return row
}

func finiteImpact(value float64) *float64 {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil
	}
	return &value
}
