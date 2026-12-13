package live

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/control"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/textx"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// accountWriteOps change account state without an approval step. Wallet refreshes and statement
// requests are also MCP tools; the others are dashboard routes only, because an agent reaches those
// effects through the approval flow (close_order, set_trading_switch ...).
func (h *apiHandlers) accountWriteOps() []op.Op {
	return []op.Op{
		accountWriteOp(h, "operate", op.Meta{Name: "refresh_wallet", Path: "/refresh_wallet", Method: "POST", Level: op.Operate,
			Summary: "Re-read the account wallet balances from the exchange and return them. Use it when get_balance looks stale; it does not trade"},
			func(ctx context.Context, account string, _ struct{}) (map[string]any, error) {
				return h.refreshWalletCore(ctx, account)
			}),
		accountWriteOp(h, "operate", op.Meta{Name: "start_trade_download", Path: "/start_trade_download", Method: "POST", Level: op.Operate,
			Summary: "Ask the exchange to prepare a trade or income statement for a date range and return its download ID; poll get_trade_download. Use it for accounting exports; the same key never starts a second export"},
			h.startTradeDownload),
		accountOp(h, op.Meta{Name: "get_trade_download", Path: "/trade_download", Level: op.Read, Idempotent: true,
			Summary: "Read the state of a statement requested with start_trade_download, including its download link when ready"},
			func(ctx context.Context, account string, in tradeDownloadIn) (json.RawMessage, error) {
				return h.downTradeCore(ctx, account, downloadReadArgs{ID: in.ID, Source: in.Source})
			}),
	}
}

// dashboardOnlyOps are the dashboard's trading routes; they are not MCP tools.
func (h *apiHandlers) dashboardOnlyOps() []op.Op {
	return []op.Op{
		accountWriteOp(h, "trade", op.Meta{Name: "calc_profits", Path: "/calc_profits", Method: "POST", Level: op.Trade,
			Summary: "Reprice the open bot orders at the latest exchange prices"},
			func(ctx context.Context, account string, _ struct{}) (op.Ack, error) {
				return op.Ack{OK: true}, h.calcProfits(account)
			}),
		accountWriteOp(h, "trade", op.Meta{Name: "exit_order", Path: "/exit_order", Method: "POST", Level: op.Trade,
			Summary: "Close one bot order, or all of them, at the market"}, h.exitOrder),
		accountWriteOp(h, "trade", op.Meta{Name: "close_exchange_position", Path: "/close_exg_pos", Method: "POST", Level: op.Trade,
			Summary: "Close an exchange position, or every position, with a market or limit order"}, h.closeExchangePosition),
		accountWriteOp(h, "trade", op.Meta{Name: "delay_entry", Path: "/delay_entry", Method: "POST", Level: op.Trade,
			Summary: "Pause new entries for a number of seconds"}, h.delayEntry),
	}
}

func (h *apiHandlers) calcProfits(acc string) error {
	openOds, lock := h.openOrders(acc)
	if lock == nil {
		return errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	if len(openOds) == 0 {
		return nil
	}
	lock.Lock()
	defer lock.Unlock()
	// each open order is priced on the data venue of its own market
	var markets []*exg.MarketCtx
	for _, od := range openOds {
		if market := h.deps.Symbols.MarketForSID(int32(od.Sid)); market != nil && !slices.Contains(markets, market) {
			markets = append(markets, market)
		}
	}
	prices := make(map[int32]float64)
	var points []marketstate.PricePoint
	for _, market := range markets {
		items, err := banexg.LastPrices(market.DataExchange(), nil, market.Params(map[string]interface{}{
			banexg.ParamAccount: acc,
		}))
		if err != nil {
			return err
		}
		for _, it := range items {
			// the symbols of one venue belong to that venue's market
			if ins, resolveErr := h.deps.Symbols.ResolveExchange(market.DataExchange(), it.Symbol); resolveErr == nil && ins != nil {
				prices[ins.ID] = it.Price
				points = append(points, marketstate.PricePoint{Ins: ins, Price: it.Price})
			}
		}
	}
	if h.deps.Market == nil || h.deps.Market.Prices == nil {
		return errs.NewMsg(core.ErrBadConfig, "runtime prices are required")
	}
	h.deps.Market.Prices.SetPricesAt(h.nowMS(), points, "")
	fails := make(map[string]bool)
	for _, od := range openOds {
		if price, ok := prices[int32(od.Sid)]; ok {
			od.UpdateProfits(price)
			if err := od.UpdateTrailing(price); err != nil {
				return err
			}
		} else {
			fails[od.Symbol] = true
		}
	}
	if len(fails) > 0 {
		log.Warn("fetch latest prices fail", zap.String("for", textx.MapToStr(fails, false, 0)))
	}
	return nil
}

// idempotencyKey is the key of a write: the input field, else the Idempotency-Key header of the request.
func idempotencyKey(ctx context.Context, field string) string {
	if field != "" {
		return field
	}
	p, _ := op.PrincipalFrom(ctx)
	return p.IdempotencyKey
}

type exitOrderIn struct {
	OrderID        string `json:"order_id" validate:"required,max=40" jsonschema:"A bot order ID, or all"`
	IdempotencyKey string `json:"idempotency_key,omitempty" validate:"max=128"`
}

// closeOutcome is the reply of the close routes: counts of closed and failed orders and the first error.
type closeOutcome struct {
	CloseNum   int    `json:"closeNum"`
	FailNum    int    `json:"failNum"`
	Idempotent bool   `json:"idempotent"`
	ErrMsg     string `json:"errMsg"`
}

func (h *apiHandlers) exitOrder(ctx context.Context, acc string, in exitOrderIn) (closeOutcome, error) {
	var orderID int64
	all := in.OrderID == "all"
	if !all {
		parsed, err := strconv.ParseInt(in.OrderID, 10, 64)
		if err != nil {
			return closeOutcome{}, op.Invalid("order_id", "invalid order id")
		}
		orderID = parsed
	}
	if err := h.requireDashboardOrderManager(acc); err != nil {
		return closeOutcome{}, err
	}
	p, _ := op.PrincipalFrom(ctx)
	res, err := h.remote.CloseOrders(control.RemoteCommand{
		Source:      control.RemoteSourceWeb,
		Actor:       strings.Clone(p.IP),
		Account:     strings.Clone(acc),
		Idempotency: idempotencyKey(ctx, in.IdempotencyKey),
		OrderID:     orderID,
		All:         all,
		Confirmed:   true,
		ExitTag:     core.ExitTagUserExit,
	})
	out := closeOutcome{}
	if err != nil {
		out.ErrMsg = err.Short()
	}
	if res != nil {
		out.CloseNum, out.FailNum, out.Idempotent = res.CloseNum, res.FailNum, res.Idempotent
	}
	return out, nil
}

type closePositionIn struct {
	Symbol         string  `json:"symbol" validate:"required" jsonschema:"A symbol, or all"`
	Side           string  `json:"side,omitempty" validate:"omitempty,oneof=long short"`
	Amount         float64 `json:"amount,omitempty" validate:"gte=0"`
	OrderType      string  `json:"order_type,omitempty"`
	Price          float64 `json:"price,omitempty" validate:"gte=0"`
	IdempotencyKey string  `json:"idempotency_key,omitempty" validate:"max=128"`
}

type closePositionOut struct {
	CloseNum   int  `json:"closeNum"`
	DoneNum    int  `json:"doneNum"`
	Idempotent bool `json:"idempotent"`
}

func (h *apiHandlers) closeExchangePosition(ctx context.Context, acc string, in closePositionIn) (closePositionOut, error) {
	if _, _, backed, _ := h.executionAccount(acc); backed {
		return closePositionOut{}, errs.NewMsg(core.ErrBadConfig, errExecutionOwnedPosition)
	}
	if h.unboundAccount(acc) {
		return closePositionOut{}, errs.NewMsg(core.ErrBadConfig, errNoAccountBinding)
	}
	exchange, exgErr := h.accountExchange(acc)
	if exgErr != nil {
		return closePositionOut{}, exgErr
	}
	p, _ := op.PrincipalFrom(ctx)
	doneNum := 0
	res, err := h.remote.Run(control.RemoteCommand{
		Source:      control.RemoteSourceWeb,
		Actor:       strings.Clone(p.IP),
		Account:     strings.Clone(acc),
		Action:      control.RemoteActionCloseOrder,
		Idempotency: idempotencyKey(ctx, in.IdempotencyKey),
		All:         in.Symbol == "all",
		Confirmed:   true,
		ExitTag:     core.ExitTagUserExit,
		ExecClose: func() (int, int, *errs.Error) {
			var reqs []closePositionIn
			if in.Symbol == "all" {
				posList, err := exchange.FetchPositions(nil, map[string]interface{}{banexg.ParamAccount: acc})
				if err != nil {
					return 0, 0, err
				}
				for _, pos := range posList {
					reqs = append(reqs, closePositionIn{Symbol: pos.Symbol, Side: pos.Side, Amount: pos.Contracts, OrderType: banexg.OdTypeMarket})
				}
			} else {
				reqs = append(reqs, in)
			}
			closeNum := 0
			for _, q := range reqs {
				side := "sell"
				if q.Side == "short" {
					side = "buy"
				}
				params := map[string]interface{}{
					banexg.ParamAccount:       acc,
					banexg.ParamClientOrderId: fmt.Sprintf("bandash_%v", rand.Intn(1000)),
				}
				if h.symbolIsContract(q.Symbol) {
					params[banexg.ParamPositionSide] = strings.ToUpper(q.Side)
				}
				odType, postOnly := core.VenueOrderType(q.OrderType)
				if postOnly {
					params[banexg.ParamPostOnly] = true
				}
				res, err := exchange.CreateOrder(q.Symbol, odType, side, q.Amount, q.Price, params)
				if err != nil {
					return closeNum, 0, err
				}
				if res.ID != "" {
					closeNum++
					if res.Filled == res.Amount {
						doneNum++
					}
				}
			}
			return closeNum, 0, nil
		},
	})
	if err != nil {
		return closePositionOut{}, err
	}
	return closePositionOut{CloseNum: res.CloseNum, DoneNum: doneNum, Idempotent: res.Idempotent}, nil
}

type delayEntryIn struct {
	Secs           float64 `json:"secs" validate:"gte=0"`
	IdempotencyKey string  `json:"idempotency_key,omitempty" validate:"max=128"`
}

type delayEntryOut struct {
	AllowTradeAt int64 `json:"allowTradeAt"`
	Idempotent   bool  `json:"idempotent"`
}

func (h *apiHandlers) delayEntry(ctx context.Context, acc string, in delayEntryIn) (delayEntryOut, error) {
	p, _ := op.PrincipalFrom(ctx)
	res, err := h.remote.Run(control.RemoteCommand{
		Source:      control.RemoteSourceWeb,
		Actor:       strings.Clone(p.IP),
		Account:     strings.Clone(acc),
		Action:      control.RemoteActionTradingSwitch,
		Idempotency: idempotencyKey(ctx, in.IdempotencyKey),
		UntilMS:     h.nowMS() + int64(in.Secs*1000),
	})
	if err != nil {
		return delayEntryOut{}, err
	}
	return delayEntryOut{AllowTradeAt: res.UntilMS, Idempotent: res.Idempotent}, nil
}

type startTradeDownloadIn struct {
	Source         string `json:"source" validate:"required" jsonschema:"Statement source offered by the exchange adapter, for example trade or income"`
	StartTime      string `json:"start_time" validate:"required,max=40" jsonschema:"Date or time such as 20240131 in the display timezone"`
	EndTime        string `json:"end_time" validate:"required,max=40"`
	Timezone       string `json:"timezone,omitempty" validate:"max=64"`
	IdempotencyKey string `json:"idempotency_key,omitempty" jsonschema:"Required for tools; reuse it only for the same request"`
}

func (in *startTradeDownloadIn) Validate() error {
	if !liveSymbolTxt.MatchString(in.Source) {
		return op.Invalid("source", "provide a source, start_time and end_time")
	}
	return nil
}

func (h *apiHandlers) startTradeDownload(ctx context.Context, acc string, in startTradeDownloadIn) (json.RawMessage, error) {
	run := func() (any, error) {
		return h.startDownTradeCore(ctx, acc, downloadStartArgs{Source: in.Source, StartTime: in.StartTime, EndTime: in.EndTime, Timezone: in.Timezone})
	}
	if !op.IsMCP(ctx) && idempotencyKey(ctx, in.IdempotencyKey) == "" {
		out, err := run()
		if err != nil {
			return nil, err
		}
		return out.(json.RawMessage), nil
	}
	in.IdempotencyKey = idempotencyKey(ctx, in.IdempotencyKey)
	out, err := h.writeJournal().Do("start_trade_download:"+acc, in.IdempotencyKey, in, run)
	if err != nil {
		return nil, err
	}
	return out.(json.RawMessage), nil
}

type tradeDownloadIn struct {
	ID     string `json:"id" query:"id" validate:"required,max=100" jsonschema:"Download ID returned by start_trade_download"`
	Source string `json:"source" query:"source" validate:"required,max=100"`
}

func (in *tradeDownloadIn) Validate() error {
	if !liveSymbolTxt.MatchString(in.ID) || !liveSymbolTxt.MatchString(in.Source) {
		return op.Invalid("id", "expected the ID and source of a started download")
	}
	return nil
}
