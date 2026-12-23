package orders

import (
	"context"
	"math"
	"sort"
	"strconv"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg/rulemap"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

type closePreviewArgs struct {
	Source  string  `json:"source" query:"source" validate:"required,oneof=bot position" jsonschema:"bot (bot orders) or position (exchange positions)"`
	OrderID string  `json:"order_id,omitempty" query:"order_id" jsonschema:"For bot: an order ID or all"`
	Symbol  string  `json:"symbol,omitempty" query:"symbol" jsonschema:"For position: the symbol to close"`
	Side    string  `json:"side,omitempty" query:"side" validate:"omitempty,oneof=long short" jsonschema:"For position: long or short"`
	Amount  float64 `json:"amount,omitempty" query:"amount" validate:"gte=0" jsonschema:"For position: contracts to close"`
}

type CloseImpact struct {
	OrderID  string   `json:"order_id,omitempty"`
	Symbol   string   `json:"symbol"`
	Side     string   `json:"side"`
	Quantity *float64 `json:"quantity"`
	Notional *float64 `json:"notional"`
	PnL      *float64 `json:"pnl"`
	// Currency is the settlement coin that Notional and PnL of an inverse contract are in; empty for linear and
	// spot rows, whose amounts are in the quote currency.
	Currency string `json:"currency,omitempty"`
}

type closePreviewOut struct {
	Account string        `json:"account"`
	Items   []CloseImpact `json:"items"`
}

// closePreviewCore previews what closing bot orders or an exchange position would do.
func (h *Orders) closePreviewCore(_ context.Context, account string, args closePreviewArgs) (*closePreviewOut, error) {
	if err := h.CheckStatusAccount(account); err != nil {
		return nil, err
	}
	var rows []CloseImpact
	var err error
	switch args.Source {
	case "bot":
		var id int64
		if args.OrderID != "all" {
			var parseErr error
			id, parseErr = strconv.ParseInt(args.OrderID, 10, 64)
			if parseErr != nil || id <= 0 {
				return nil, op.Invalid("order_id", "expected a positive order ID or all")
			}
		}
		rows, err = h.botCloseImpact(account, id)
	case "position":
		rows, err = h.positionCloseImpact(account, args)
	default:
		return nil, op.Invalid("source", "expected bot or position")
	}
	if err != nil {
		return nil, err
	}
	return &closePreviewOut{Account: account, Items: rows}, nil
}

type closeOrderSnapshot struct {
	impact       CloseImpact
	entryAverage float64
	projected    bool
	// face is the quote value of one contract of an inverse order, 0 for linear and spot.
	face     float64
	currency string
}

func SnapshotCloseOrder(od *ormo.InOutOrder, id int64) (closeOrderSnapshot, bool) {
	if od == nil || od.IOrder == nil || od.Status >= ormo.InOutStatusFullExit || id > 0 && od.ID != id {
		return closeOrderSnapshot{}, false
	}
	row := CloseImpact{OrderID: strconv.FormatInt(od.ID, 10), Symbol: od.Symbol, Side: banexg.PosSideLong}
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
	if l := od.Ledger(); l != nil && l.Inverse {
		snapshot.face, snapshot.currency = od.Notional(1, 1), l.Currency
	}
	return snapshot, true
}

func (h *Orders) botCloseImpact(account string, id int64) ([]CloseImpact, error) {
	if err := h.RequireDashboardOrderManager(account); err != nil {
		return nil, err
	}
	var snapshots []closeOrderSnapshot
	open, lock := h.OpenOrders(account)
	if lock == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	lock.Lock()
	for _, od := range open {
		if row, ok := SnapshotCloseOrder(od, id); ok {
			snapshots = append(snapshots, row)
		}
	}
	lock.Unlock()
	if id > 0 && len(snapshots) == 0 {
		return nil, fiber.ErrNotFound
	}
	rows := make([]CloseImpact, 0, len(snapshots))
	for _, snapshot := range snapshots {
		price, multiplier := h.Price(snapshot.impact.Symbol), 0.0
		// the instrument decides the contract shape, its market the venue the contract size is read from
		var ins *orm.Instrument
		if h.Deps.Symbols != nil {
			if found, err := h.Deps.Symbols.Resolve(snapshot.impact.Symbol); err == nil {
				ins = found
			}
		}
		// linear forms (spot, linear perp / future) are sized in base units (lot-quoted ones in lots), inverse ones in
		// contracts of a fixed quote value; option contracts have no notional here
		if ins != nil && !ins.Inverse && (ins.Kind == orm.KindSpot || ins.IsContract() && ins.Kind != orm.KindOption) {
			multiplier = 1
			if snapshot.projected && ins.IsContract() {
				multiplier = 0
				if venue := h.SymbolMarket(snapshot.impact.Symbol); venue != nil {
					if market, err := venue.PaperExchange().GetMarket(snapshot.impact.Symbol); err == nil && market != nil {
						multiplier = rulemap.QtyMultiplier(market.Asset, market.Inverse, market.Option, market.ContractSize)
					}
				}
			}
		}
		if ins != nil && ins.Inverse && ins.IsContract() && ins.Kind != orm.KindOption {
			if snapshot.face == 0 {
				if venue := h.SymbolMarket(snapshot.impact.Symbol); venue != nil {
					if market, err := venue.PaperExchange().GetMarket(snapshot.impact.Symbol); err == nil && market != nil {
						snapshot.face = market.ContractSize
					}
				}
			}
			if snapshot.currency == "" {
				snapshot.currency = ins.Settle
			}
		}
		rows = append(rows, snapshot.AtMark(price, multiplier))
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Symbol == rows[j].Symbol {
			return rows[i].OrderID < rows[j].OrderID
		}
		return rows[i].Symbol < rows[j].Symbol
	})
	return rows, nil
}

func (snapshot closeOrderSnapshot) AtMark(price, multiplier float64) CloseImpact {
	row := snapshot.impact
	if row.Quantity == nil {
		return row
	}
	if snapshot.face > 0 {
		row.Currency = snapshot.currency
	}
	if *row.Quantity == 0 {
		row.Notional, row.PnL = finiteImpact(0), finiteImpact(0)
	} else if price > 0 && snapshot.face > 0 {
		value := *row.Quantity * snapshot.face / price
		row.Notional = finiteImpact(value)
		if snapshot.entryAverage > 0 {
			// a long inverse position gains the coins its quote value no longer costs: face/entry - face/price
			pnl := *row.Quantity*snapshot.face/snapshot.entryAverage - value
			if row.Side == banexg.PosSideShort {
				pnl = -pnl
			}
			row.PnL = finiteImpact(pnl)
		}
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

func (h *Orders) positionCloseImpact(account string, args closePreviewArgs) ([]CloseImpact, error) {
	all := args.Symbol == "all"
	if !all && (args.Symbol == "" || (args.Side != banexg.PosSideLong && args.Side != banexg.PosSideShort) ||
		args.Amount <= 0 || finiteImpact(args.Amount) == nil) {
		return nil, fiber.NewError(fiber.StatusBadRequest, "invalid position or quantity")
	}
	if _, _, backed, _ := h.ExecutionAccount(account); backed {
		return nil, errs.NewMsg(core.ErrBadConfig, common.ErrExecutionOwnedPosition)
	}
	if h.UnboundAccount(account) {
		return nil, errs.NewMsg(core.ErrBadConfig, common.ErrNoAccountBinding)
	}
	exchange, exgErr := h.AccountExchange(account)
	if exgErr != nil {
		return nil, exgErr
	}
	var symbols []string
	if !all {
		symbols = []string{args.Symbol}
	}
	fetcher, err := exgvenue.Require[banexg.PositionFetcher](exchange)
	if err != nil {
		return nil, err
	}
	positions, err := fetcher.FetchPositions(symbols, map[string]interface{}{banexg.ParamAccount: account})
	if err != nil {
		return nil, err
	}
	rows := make([]CloseImpact, 0, len(positions))
	for _, pos := range positions {
		if pos == nil || pos.Contracts <= 0 || finiteImpact(pos.Contracts) == nil {
			continue
		}
		if all {
			rows = append(rows, h.inSettleCoin(projectClosePosition(pos, pos.Contracts)))
		} else if pos.Symbol == args.Symbol && pos.Side == args.Side {
			if args.Amount > pos.Contracts {
				return nil, fiber.NewError(fiber.StatusConflict, "requested quantity exceeds current position")
			}
			return []CloseImpact{h.inSettleCoin(projectClosePosition(pos, args.Amount))}, nil
		}
	}
	if !all {
		return nil, fiber.ErrNotFound
	}
	return rows, nil
}

// inSettleCoin names the currency of the venue's notional and profit of an inverse position (its settlement coin).
func (h *Orders) inSettleCoin(row CloseImpact) CloseImpact {
	if h.Deps.Symbols != nil {
		if ins, err := h.Deps.Symbols.Resolve(row.Symbol); err == nil && ins.Inverse {
			row.Currency = ins.Settle
		}
	}
	return row
}

func projectClosePosition(pos *banexg.Position, quantity float64) CloseImpact {
	share := quantity / pos.Contracts
	row := CloseImpact{Symbol: pos.Symbol, Side: pos.Side, Quantity: finiteImpact(quantity)}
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
