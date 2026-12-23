package orders

import (
	"context"
	"sort"
	"strconv"
	"strings"

	"github.com/banbox/banbot/core"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// maxIncomeFetch is the largest income request: the page limit and the venue request cap.
const maxIncomeFetch = 1000

// orderReadOps are the order, position and income reads of an account (dashboard routes and MCP tools).
func (h *Orders) OrderReadOps() []op.Op {
	return []op.Op{
		common.AccountOp(h.Core, op.Meta{Name: "list_orders", Path: "/orders", Level: op.Read, Idempotent: true, Exposure: common.GatewayReadExposure,
			Paging:  &op.Paging{Max: 200, Default: 50},
			Summary: "List bot orders by descending ID for the selected account"}, h.listOrders),
		common.AccountOp(h.Core, op.Meta{Name: "list_exchange_orders", Path: "/exchange_orders", Level: op.Read, Idempotent: true,
			Paging:  &op.Paging{Max: 1000, Default: 100},
			Summary: "List the orders held by the exchange account itself, newest first (a Hub robot without credentials refuses)"}, h.listExchangeOrders),
		common.AccountOp(h.Core, op.Meta{Name: "get_exchange_positions", Path: "/exchange_positions", Level: op.Read, Idempotent: true,
			Summary: "Read the open positions held on the exchange account itself, which can differ from bot orders. Use it to reconcile exposure or find positions the bot did not open"},
			h.exchangePositions),
		common.AccountOp(h.Core, op.Meta{Name: "list_incomes", Path: "/incomes", Level: op.Read, Idempotent: true,
			Paging:  &op.Paging{Max: maxIncomeFetch, Default: 30},
			Summary: "Read the exchange income history (realized profit, fees, funding and rebates) of the account, oldest first from start_ms. Use it to reconcile profit or review commission rebates; it asks the exchange, so keep the limit small"},
			h.listIncomes),
		common.AccountOp(h.Core, op.Meta{Name: "get_close_preview", Path: "/close_preview", Level: op.Read, Idempotent: true,
			Summary: "Preview what closing bot orders or an exchange position would do (symbol, side, quantity, estimated profit) without closing anything. Use it before asking the user to approve a close"},
			func(ctx context.Context, account string, in closePreviewArgs) (*closePreviewOut, error) {
				return h.closePreviewCore(ctx, account, in)
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_trade_diagnostics", Path: "/trade_summary", Level: op.Read, Idempotent: true,
			Summary: "Read holding-duration buckets and realized drawdowns for closed bot orders"}, h.tradeDiagnostics),
	}
}

type listOrdersIn struct {
	op.PageIn
	Status    string `json:"status,omitempty" query:"status" validate:"omitempty,oneof=all active closed open wait his" jsonschema:"all, active, closed, open (filled), wait (unfilled) or his (closed)"`
	Symbol    string `json:"symbol,omitempty" query:"symbol" validate:"max=1000" jsonschema:"Comma separated symbols"`
	Strategy  string `json:"strategy,omitempty" query:"strategy" validate:"max=100"`
	Side      string `json:"side,omitempty" query:"side" validate:"omitempty,oneof=long short"`
	Timeframe string `json:"timeframe,omitempty" query:"timeframe" validate:"omitempty,tf"`
	EnterTag  string `json:"enter_tag,omitempty" query:"enter_tag" validate:"max=100"`
	ExitTag   string `json:"exit_tag,omitempty" query:"exit_tag" validate:"max=100"`
	StartMS   int64  `json:"start_ms,omitempty" query:"start_ms" validate:"gte=0" jsonschema:"Close time lower bound"`
	StopMS    int64  `json:"stop_ms,omitempty" query:"stop_ms" validate:"gte=0" jsonschema:"Close time upper bound"`
}

func (h *Orders) listOrders(ctx context.Context, account string, in listOrdersIn) (op.Page[*portfolio.BotOrder], error) {
	var none op.Page[*portfolio.BotOrder]
	before, err := op.ParseOffsetCursor(in.Cursor)
	if err != nil {
		return none, err
	}
	if h.UnboundAccount(account) {
		return none, op.Invalid("account", common.ErrNoAccountBinding)
	}
	status := in.Status
	if status == "closed" {
		status = "his"
	}
	orders, err := h.ReadBotOrders(ctx, account, portfolio.BotOrderArgs{
		Status: status, Symbols: in.Symbol, Strategy: in.Strategy, Dirt: in.Side, TimeFrame: in.Timeframe,
		EnterTag: in.EnterTag, ExitTag: in.ExitTag, StartMs: in.StartMS, StopMs: in.StopMS,
		AfterID: -before, Limit: in.Limit + 1,
	}, true)
	if err != nil {
		return none, err
	}
	op.AnnotateSource(ctx, func(s *mcp.Source) {
		if task := h.TaskID(account); task > 0 {
			s.TaskID = &task
		}
	})
	return op.NewPage(orders, in.Limit, func(last *portfolio.BotOrder) string { return op.IntCursor(last.ID) }), nil
}

type exchangeOrdersIn struct {
	Symbol  string `json:"symbol" query:"symbol" validate:"required,max=1000" jsonschema:"Comma separated symbols"`
	Side    string `json:"side,omitempty" query:"side" validate:"omitempty,oneof=long short"`
	StartMS int64  `json:"start_ms,omitempty" query:"start_ms" validate:"gte=0"`
	Limit   int    `json:"limit,omitempty" query:"limit"`
}

// exchangeAccount resolves the venue of the account for the reads that ask the exchange itself.
func (h *Orders) exchangeAccount(account string) (banexg.Venue, error) {
	if _, _, _, remote := h.ExecutionAccount(account); remote {
		return nil, errs.NewMsg(core.ErrBadConfig, common.ErrHubPrivateData)
	}
	if h.UnboundAccount(account) {
		return nil, errs.NewMsg(core.ErrBadConfig, common.ErrNoAccountBinding)
	}
	exchange, exgErr := h.AccountExchange(account)
	if exgErr != nil {
		return nil, exgErr
	}
	return exchange, nil
}

func (h *Orders) listExchangeOrders(_ context.Context, account string, in exchangeOrdersIn) (op.Page[*banexg.Order], error) {
	var none op.Page[*banexg.Order]
	exchange, err := h.exchangeAccount(account)
	if err != nil {
		return none, err
	}
	fetcher, fetchErr := exgvenue.Require[banexg.OrderFetcher](exchange)
	if fetchErr != nil {
		return none, fetchErr
	}
	orders, fetchErr := fetcher.FetchOrders(in.Symbol, in.StartMS, in.Limit, map[string]interface{}{banexg.ParamAccount: account})
	if fetchErr != nil {
		return none, fetchErr
	}
	algoOrders, algoErr := fetcher.FetchOrders(in.Symbol, in.StartMS, in.Limit, map[string]interface{}{
		banexg.ParamAccount: account, banexg.ParamAlgoOrder: true,
	})
	if algoErr != nil {
		log.Error("fetch algo orders fail", zap.Error(algoErr))
	} else {
		orders = append(orders, algoOrders...)
	}
	if in.Side != "" {
		kept := make([]*banexg.Order, 0, len(orders))
		for _, od := range orders {
			if od.PositionSide == in.Side {
				kept = append(kept, od)
			}
		}
		orders = kept
	}
	sort.Slice(orders, func(i, j int) bool { return orders[i].Timestamp > orders[j].Timestamp })
	return op.NewPage(orders, 0, nil), nil
}

type exchangePositionsIn struct {
	Symbols string `json:"symbols,omitempty" query:"symbols" validate:"max=1000" jsonschema:"Comma separated symbols; empty reads all positions"`
}

func (in *exchangePositionsIn) Validate() error {
	for _, symbol := range strings.Split(in.Symbols, ",") {
		if in.Symbols != "" && !common.LiveSymbolTxt.MatchString(strings.TrimSpace(symbol)) {
			return op.Invalid("symbols", "expected symbols such as BTC/USDT:USDT")
		}
	}
	return nil
}

func (h *Orders) exchangePositions(_ context.Context, account string, in exchangePositionsIn) (op.Page[*banexg.Position], error) {
	var none op.Page[*banexg.Position]
	var symbols []string
	if in.Symbols != "" {
		symbols = strings.Split(in.Symbols, ",")
	}
	exchange, err := h.exchangeAccount(account)
	if err != nil {
		return none, err
	}
	fetcher, fetchErr := exgvenue.Require[banexg.PositionFetcher](exchange)
	if fetchErr != nil {
		return none, fetchErr
	}
	positions, fetchErr := fetcher.FetchPositions(symbols, map[string]interface{}{banexg.ParamAccount: account})
	if fetchErr != nil {
		return none, fetchErr
	}
	return op.NewPage(positions, 0, nil), nil
}

type listIncomesIn struct {
	op.PageIn
	Type    string `json:"type" query:"type" validate:"required" jsonschema:"Income type such as REALIZED_PNL, COMMISSION, FUNDING_FEE or a rebate type; names come from the exchange"`
	Symbol  string `json:"symbol,omitempty" query:"symbol"`
	StartMS int64  `json:"start_ms,omitempty" query:"start_ms" validate:"gte=0"`
}

func (in *listIncomesIn) Validate() error {
	if !common.LiveIncomeTyp.MatchString(in.Type) {
		return op.Invalid("type", "expected an income type such as REALIZED_PNL")
	}
	if in.Symbol != "" && !common.LiveSymbolTxt.MatchString(in.Symbol) {
		return op.Invalid("symbol", "expected a symbol such as BTC/USDT:USDT")
	}
	return nil
}

func (h *Orders) listIncomes(_ context.Context, account string, in listIncomesIn) (op.Page[*banexg.Income], error) {
	var none op.Page[*banexg.Income]
	exchange, err := h.exchangeAccount(account)
	if err != nil {
		return none, err
	}
	fetcher, fetchErr := exgvenue.Require[banexg.IncomeFetcher](exchange)
	if fetchErr != nil {
		return none, fetchErr
	}
	return incomePage(in.Cursor, in.StartMS, in.Limit, maxIncomeFetch, func(since int64, limit int) ([]*banexg.Income, *errs.Error) {
		return fetcher.FetchIncomeHistory(in.Type, in.Symbol, since, limit, map[string]interface{}{
			banexg.ParamAccount: account,
		})
	})
}

type tradeDiagnosticsIn struct {
	StartMS   int64    `json:"start_ms,omitempty" query:"start_ms" validate:"gte=0"`
	EndMS     int64    `json:"end_ms,omitempty" query:"end_ms" validate:"gte=0"`
	Symbols   []string `json:"symbols,omitempty" query:"symbols" validate:"max=100"`
	Strategy  string   `json:"strategy,omitempty" query:"strategy"`
	Timeframe string   `json:"timeframe,omitempty" query:"timeframe"`
	Side      string   `json:"side,omitempty" query:"side" validate:"omitempty,oneof=long short" jsonschema:"long or short"`
	EnterTag  string   `json:"enter_tag,omitempty" query:"enter_tag"`
	ExitTag   string   `json:"exit_tag,omitempty" query:"exit_tag"`
}

func (in *tradeDiagnosticsIn) Validate() error {
	if in.EndMS > 0 && in.EndMS <= in.StartMS {
		return op.Invalid("range", "provide a valid time range")
	}
	return nil
}

func (h *Orders) tradeDiagnostics(ctx context.Context, account string, in tradeDiagnosticsIn) (ormo.TradeSummary, error) {
	query := ormo.GetOrdersArgs{
		TaskID: h.TaskID(account), Status: 2, Limit: common.MaxSummaryOrders + 1,
		Strategy: in.Strategy, EnterTag: in.EnterTag, ExitTag: in.ExitTag,
		CloseAfter: in.StartMS, CloseBefore: in.EndMS, TimeFrame: in.Timeframe, Pairs: in.Symbols,
	}
	switch in.Side {
	case "long":
		query.Dirt = core.OdDirtLong
	case "short":
		query.Dirt = core.OdDirtShort
	}
	op.AnnotateSource(ctx, func(s *mcp.Source) {
		if in.StartMS > 0 {
			s.StartMS = &in.StartMS
		}
		if in.EndMS > 0 {
			s.EndMS = &in.EndMS
		}
	})
	if query.TaskID <= 0 {
		return ormo.SummarizeTrades(nil), nil
	}
	op.AnnotateSource(ctx, func(s *mcp.Source) { s.TaskID = &query.TaskID })
	orders, err := h.TradeSummaryOrders(ctx, query)
	if err != nil {
		return ormo.TradeSummary{}, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Field: "orders", Reason: "order history unavailable"}
	}
	if len(orders) > common.MaxSummaryOrders {
		return ormo.TradeSummary{}, op.Invalid("range", "narrow the date range to at most "+strconv.Itoa(common.MaxSummaryOrders)+" closed orders")
	}
	// drawdowns are in the base currency, as the profit statistics are; orders without a recorded settlement
	// currency count as base currency
	return ormo.SummarizeTradesIn(orders, h.Deps.BaseConv(account, orders)), nil
}
