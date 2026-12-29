package orders

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// accountWriteOps change account state without an approval step. Wallet refreshes and statement
// requests are also MCP tools; the others are dashboard routes only, because an agent reaches those
// effects through the approval flow (close_order, set_trading_switch ...).
func (h *Orders) AccountWriteOps() []op.Op {
	return []op.Op{
		common.AccountWriteOp(h.Core, "operate", op.Meta{Name: "refresh_wallet", Path: "/refresh_wallet", Method: "POST", Level: op.Operate,
			Summary: "Re-read the account wallet balances from the exchange and return them. Use it when get_balance looks stale; it does not trade"},
			func(ctx context.Context, account string, _ struct{}) (*portfolio.BalancePayload, error) {
				if err := h.limitKey(ctx, "refresh_wallet"); err != nil {
					return nil, err
				}
				return h.refreshWalletCore(ctx, account)
			}),
		common.AccountWriteOp(h.Core, "operate", op.Meta{Name: "start_trade_download", Path: "/start_trade_download", Method: "POST", Level: op.Operate,
			Summary: "Ask the exchange to prepare a trade or income statement for a date range and return its download ID; poll get_trade_download. Use it for accounting exports; the same key never starts a second export"},
			h.startTradeDownload),
		common.AccountOp(h.Core, op.Meta{Name: "get_trade_download", Path: "/trade_download", Level: op.Read, Idempotent: true,
			Summary: "Read the state of a statement requested with start_trade_download, including its download link when ready"},
			func(ctx context.Context, account string, in tradeDownloadIn) (json.RawMessage, error) {
				// the reply carries the statement's download link
				if err := h.limitKey(ctx, "get_trade_download"); err != nil {
					return nil, err
				}
				if err := h.ownDownload(ctx, in.Source, in.ID); err != nil {
					return nil, err
				}
				return h.downTradeCore(ctx, account, downloadReadArgs{ID: in.ID, Source: in.Source})
			}),
	}
}

// dashboardOnlyOps are the dashboard's trading routes; they are not MCP tools.
func (h *Orders) DashboardOnlyOps() []op.Op {
	return append(h.PositionModeOps(), []op.Op{
		common.AccountWriteOp(h.Core, "trade", op.Meta{Name: "calc_profits", Path: "/calc_profits", Method: "POST", Level: op.Trade,
			Summary: "Reprice the open bot orders at the latest exchange prices"},
			func(ctx context.Context, account string, _ struct{}) (calcProfitsOut, error) {
				num, err := h.calcProfits(account)
				return calcProfitsOut{OK: true, Num: num}, err
			}),
		common.AccountWriteOp(h.Core, "trade", op.Meta{Name: "exit_order", Path: "/exit_order", Method: "POST", Level: op.Trade,
			Summary: "Close one bot order, or all of them, at the market"}, h.exitOrder),
		common.AccountWriteOp(h.Core, "trade", op.Meta{Name: "close_exchange_position", Path: "/close_exg_pos", Method: "POST", Level: op.Trade,
			Summary: "Close an exchange position, or every position, with a market or limit order"}, h.closeExchangePosition),
		common.AccountWriteOp(h.Core, "trade", op.Meta{Name: "delay_entry", Path: "/delay_entry", Method: "POST", Level: op.Trade,
			Summary: "Pause new entries for a number of seconds"}, h.delayEntry),
	}...)
}

func (h *Orders) calcProfits(acc string) (int, error) {
	openOds, lock := h.OpenOrders(acc)
	if lock == nil {
		return 0, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	if len(openOds) == 0 {
		return 0, nil
	}
	lock.Lock()
	defer lock.Unlock()
	// each open order is priced on the data venue of its own market
	var markets []*exgmarket.MarketCtx
	for _, od := range openOds {
		if market := h.Deps.Symbols.MarketForSID(int32(od.Sid)); market != nil && !slices.Contains(markets, market) {
			markets = append(markets, market)
		}
	}
	prices := make(map[int32]float64)
	var points []marketstate.PricePoint
	for _, market := range markets {
		items, err := exgvenue.FetchLastPrices(market.DataExchange(), nil, 0, market.Params(map[string]interface{}{
			banexg.ParamAccount: acc,
		}))
		if err != nil {
			return 0, err
		}
		for _, it := range items {
			// the symbols of one venue belong to that venue's market
			if ins, resolveErr := h.Deps.Symbols.ResolveExchange(market.DataExchange(), it.Symbol); resolveErr == nil && ins != nil {
				prices[ins.ID] = it.Price
				points = append(points, marketstate.PricePoint{Ins: ins, Price: it.Price})
			}
		}
	}
	if h.Deps.Market == nil || h.Deps.Market.Prices == nil {
		return 0, errs.NewMsg(core.ErrBadConfig, "runtime prices are required")
	}
	h.Deps.Market.Prices.SetPricesAt(h.NowMS(), points, "")
	updated := 0
	fails := make(map[string]bool)
	for _, od := range openOds {
		// the live table also keeps closed lots for a while, and a closed order is final
		if od.Status >= ormo.InOutStatusFullExit {
			continue
		}
		if price, ok := prices[int32(od.Sid)]; ok {
			od.UpdateProfits(price)
			if err := od.UpdateTrailing(price); err != nil {
				return updated, err
			}
			updated++
		} else {
			fails[od.Symbol] = true
		}
	}
	if len(fails) > 0 {
		log.Warn("fetch latest prices fail", zap.String("for", textx.MapToStr(fails, false, 0)))
	}
	return updated, nil
}

// calcProfitsOut reports how many open orders were repriced.
type calcProfitsOut struct {
	OK  bool `json:"ok"`
	Num int  `json:"num"`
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

func (h *Orders) exitOrder(ctx context.Context, acc string, in exitOrderIn) (closeOutcome, error) {
	var orderID int64
	all := in.OrderID == "all"
	if !all {
		parsed, err := strconv.ParseInt(in.OrderID, 10, 64)
		if err != nil {
			return closeOutcome{}, op.Invalid("order_id", "invalid order id")
		}
		orderID = parsed
	}
	if err := h.RequireDashboardOrderManager(acc); err != nil {
		return closeOutcome{}, err
	}
	p, _ := op.PrincipalFrom(ctx)
	res, err := h.Remote.CloseOrders(control.RemoteCommand{
		Source:      control.RemoteSourceWeb,
		Actor:       strings.Clone(p.IP),
		Account:     strings.Clone(acc),
		Idempotency: common.IdempotencyKey(ctx, in.IdempotencyKey),
		OrderID:     orderID,
		All:         all,
		Confirmed:   true,
		ExitTag:     core.ExitTagUserExit,
	})
	out := closeOutcome{}
	if err != nil {
		out.ErrMsg = userReason(err)
	}
	if res != nil {
		out.CloseNum, out.FailNum, out.Idempotent = res.CloseNum, res.FailNum, res.Idempotent
	}
	return out, nil
}

// userReason is the text of a failure the dashboard may show (web/mcp's classification): the message of a
// refusal, nothing of an internal failure.
func userReason(err *errs.Error) string {
	if mcp.CodeOfErrs(err) == mcp.CodeInternal {
		return "operation failed"
	}
	return err.Message()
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

func (h *Orders) closeExchangePosition(ctx context.Context, acc string, in closePositionIn) (closePositionOut, error) {
	if _, _, backed, _ := h.ExecutionAccount(acc); backed {
		return closePositionOut{}, errs.NewMsg(core.ErrBadConfig, common.ErrExecutionOwnedPosition)
	}
	if h.UnboundAccount(acc) {
		return closePositionOut{}, errs.NewMsg(core.ErrBadConfig, common.ErrNoAccountBinding)
	}
	exchange, exgErr := h.AccountExchange(acc)
	if exgErr != nil {
		return closePositionOut{}, exgErr
	}
	p, _ := op.PrincipalFrom(ctx)
	doneNum := 0
	res, err := h.Remote.Run(control.RemoteCommand{
		Source:      control.RemoteSourceWeb,
		Actor:       strings.Clone(p.IP),
		Account:     strings.Clone(acc),
		Action:      control.RemoteActionCloseOrder,
		Idempotency: common.IdempotencyKey(ctx, in.IdempotencyKey),
		All:         in.Symbol == "all",
		Confirmed:   true,
		ExitTag:     core.ExitTagUserExit,
		ExecClose: func() (int, int, *errs.Error) {
			if botlease.Process().Superseded() {
				return 0, 0, errs.New(core.ErrBadConfig, botlease.ErrSuperseded)
			}
			var reqs []closePositionIn
			trader, capErr := exgvenue.Require[banexg.OrderTrader](exchange)
			if capErr != nil {
				return 0, 0, capErr
			}
			if in.Symbol == "all" {
				positions, capErr := exgvenue.Require[banexg.PositionFetcher](exchange)
				if capErr != nil {
					return 0, 0, capErr
				}
				posList, err := positions.FetchPositions(nil, map[string]interface{}{banexg.ParamAccount: acc})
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
				if h.SymbolIsContract(q.Symbol) {
					params[banexg.ParamPositionSide] = strings.ToUpper(q.Side)
				}
				odType, postOnly := core.VenueOrderType(q.OrderType)
				if postOnly {
					params[banexg.ParamPostOnly] = true
				}
				res, err := trader.CreateOrder(q.Symbol, odType, side, q.Amount, q.Price, params)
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

func (h *Orders) delayEntry(ctx context.Context, acc string, in delayEntryIn) (delayEntryOut, error) {
	p, _ := op.PrincipalFrom(ctx)
	res, err := h.Remote.Run(control.RemoteCommand{
		Source:      control.RemoteSourceWeb,
		Actor:       remoteActor(p),
		Account:     strings.Clone(acc),
		Action:      control.RemoteActionTradingSwitch,
		Idempotency: common.IdempotencyKey(ctx, in.IdempotencyKey),
		UntilMS:     h.NowMS() + int64(in.Secs*1000),
	})
	if err != nil {
		return delayEntryOut{}, remoteError(err)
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
	if !common.LiveSymbolTxt.MatchString(in.Source) {
		return op.Invalid("source", "provide a source, start_time and end_time")
	}
	return nil
}

func (h *Orders) startTradeDownload(ctx context.Context, acc string, in startTradeDownloadIn) (json.RawMessage, error) {
	if err := h.limitKey(ctx, "start_trade_download"); err != nil {
		return nil, err
	}
	run := func() (any, error) {
		out, err := h.startDownTradeCore(ctx, acc, downloadStartArgs{Source: in.Source, StartTime: in.StartTime, EndTime: in.EndTime, Timezone: in.Timezone})
		if err == nil {
			// a replayed request does not run, so it never changes who started the download
			h.noteDownload(ctx, in.Source, out)
		}
		return out, err
	}
	if !op.IsMCP(ctx) && common.IdempotencyKey(ctx, in.IdempotencyKey) == "" {
		out, err := run()
		if err != nil {
			return nil, err
		}
		return out.(json.RawMessage), nil
	}
	in.IdempotencyKey = common.IdempotencyKey(ctx, in.IdempotencyKey)
	out, err := h.WriteJournal().Do("start_trade_download:"+acc, in.IdempotencyKey, in, run)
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
	if !common.LiveSymbolTxt.MatchString(in.ID) || !common.LiveSymbolTxt.MatchString(in.Source) {
		return op.Invalid("id", "expected the ID and source of a started download")
	}
	return nil
}
